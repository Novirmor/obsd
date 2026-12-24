package ingest

import (
	"bytes"
	"fmt"
	"math"
	"strings"
	"sync"

	"github.com/prometheus/prometheus/model/value"
	"github.com/prometheus/prometheus/prompb"
	"google.golang.org/protobuf/encoding/protowire"

	"github.com/novirmor/obsd/internal/model"
)

const (
	maxPooledRawBytes    = 4 << 20
	maxPooledDecodeBytes = 8 << 20
	maxInternEntries     = 4096
)

var (
	rawBufPool = sync.Pool{
		New: func() any { return new(bytes.Buffer) },
	}
	snappyBufPool = sync.Pool{
		New: func() any {
			b := make([]byte, 0, 64<<10)
			return &b
		},
	}
	internMapPool = sync.Pool{
		New: func() any { return make(map[string]string, 256) },
	}
)

func getRawBuf(hint int64) *bytes.Buffer {
	b := rawBufPool.Get().(*bytes.Buffer)
	b.Reset()
	if hint > 0 && hint <= maxPooledRawBytes && b.Cap() < int(hint) {
		b.Grow(int(hint))
	}
	return b
}

func putRawBuf(b *bytes.Buffer) {
	if b.Cap() <= maxPooledRawBytes {
		b.Reset()
		rawBufPool.Put(b)
	}
}

func getSnappyBuf() *[]byte {
	bp := snappyBufPool.Get().(*[]byte)
	*bp = (*bp)[:0]
	return bp
}

func putSnappyBuf(bp *[]byte) {
	if cap(*bp) <= maxPooledDecodeBytes {
		*bp = (*bp)[:0]
		snappyBufPool.Put(bp)
	}
}

type stringInterner struct {
	m map[string]string
}

func getInterner() stringInterner {
	m := internMapPool.Get().(map[string]string)
	clear(m)
	return stringInterner{m: m}
}

func (s stringInterner) release() {
	if len(s.m) <= maxInternEntries {
		clear(s.m)
		internMapPool.Put(s.m)
	}
}

func (s stringInterner) get(b []byte) string {
	if len(b) == 0 {
		return ""
	}
	if v, ok := s.m[string(b)]; ok {
		return v
	}
	v := string(b)
	if len(s.m) < maxInternEntries {
		s.m[v] = v
	}
	return v
}

func decodeRemoteWriteV1(buf []byte, size int, cache *seriesCache) (series []Series, meta []Metadata, outSize, rejected int, err error) {
	intern := getInterner()
	defer intern.release()

	estSeries := max(len(buf)/160, 16)
	series = make([]Series, 0, estSeries)
	var labelArena []model.Label // allocated for the first series that is not cached
	sampleArena := make([]Sample, 0, estSeries)

	var (
		badSeries string
		badErr    error
		hp        prompb.Histogram
		mm        prompb.MetricMetadata
	)

	known := cache.begin(len(buf))
	defer known.done()

	for len(buf) > 0 {
		num, typ, n := protowire.ConsumeTag(buf)
		if n < 0 {
			return nil, nil, 0, 0, fmt.Errorf("protobuf: %w", protowire.ParseError(n))
		}
		buf = buf[n:]
		switch {
		case num == 1 && typ == protowire.BytesType:
			tsBytes, m := protowire.ConsumeBytes(buf)
			if m < 0 {
				return nil, nil, 0, 0, fmt.Errorf("protobuf: %w", protowire.ParseError(m))
			}
			buf = buf[m:]
			s, smps, ok := known.find(tsBytes, sampleArena)
			sampleArena = smps
			if ok {
				series = append(series, s)
				continue
			}
			if labelArena == nil {
				labelArena = make([]model.Label, 0, estSeries*8)
			}
			var tsRej int
			s, labelArena, sampleArena, tsRej, badSeries, badErr, err = decodeRW1TimeSeries(
				tsBytes, intern, labelArena, sampleArena, &hp, badSeries, badErr,
			)
			if err != nil {
				return nil, nil, 0, 0, err
			}
			rejected += tsRej
			known.add(tsBytes, &s)
			series = append(series, s)
		case num == 3 && typ == protowire.BytesType:
			mmBytes, m := protowire.ConsumeBytes(buf)
			if m < 0 {
				return nil, nil, 0, 0, fmt.Errorf("protobuf: %w", protowire.ParseError(m))
			}
			buf = buf[m:]
			mm.Reset()
			if err := mm.Unmarshal(mmBytes); err != nil {
				return nil, nil, 0, 0, fmt.Errorf("protobuf: %w", err)
			}
			meta = append(meta, Metadata{
				Metric: mm.MetricFamilyName,
				Type:   strings.ToLower(mm.Type.String()),
				Unit:   mm.Unit,
				Help:   mm.Help,
			})
		default:
			m := protowire.ConsumeFieldValue(num, typ, buf)
			if m < 0 {
				return nil, nil, 0, 0, fmt.Errorf("protobuf: %w", protowire.ParseError(m))
			}
			buf = buf[m:]
		}
	}

	if badErr != nil {
		return nil, nil, 0, rejected, fmt.Errorf("series %s has an invalid native histogram: %w", badSeries, badErr)
	}
	return series, meta, size, 0, nil
}

func consumeWireBytes(buf []byte) (val, rest []byte, err error) {
	v, m := protowire.ConsumeBytes(buf)
	if m < 0 {
		return nil, nil, fmt.Errorf("protobuf: %w", protowire.ParseError(m))
	}
	return v, buf[m:], nil
}

func decodeRW1TimeSeries(
	buf []byte,
	intern stringInterner,
	labelArena []model.Label,
	sampleArena []Sample,
	hp *prompb.Histogram,
	badSeries string,
	badErr error,
) (Series, []model.Label, []Sample, int, string, error, error) {
	lStart := len(labelArena)
	sStart := len(sampleArena)
	var hs []HistogramSample
	var rejected int

	for len(buf) > 0 {
		num, typ, n := protowire.ConsumeTag(buf)
		if n < 0 {
			return Series{}, labelArena, sampleArena, 0, badSeries, badErr, fmt.Errorf("protobuf: %w", protowire.ParseError(n))
		}
		buf = buf[n:]
		if typ != protowire.BytesType || (num != 1 && num != 2 && num != 4) {
			m := protowire.ConsumeFieldValue(num, typ, buf)
			if m < 0 {
				return Series{}, labelArena, sampleArena, 0, badSeries, badErr, fmt.Errorf("protobuf: %w", protowire.ParseError(m))
			}
			buf = buf[m:]
			continue
		}
		field, rest, err := consumeWireBytes(buf)
		if err != nil {
			return Series{}, labelArena, sampleArena, 0, badSeries, badErr, err
		}
		buf = rest
		switch num {
		case 1:
			lbl, err := decodeRW1Label(field, intern)
			if err != nil {
				return Series{}, labelArena, sampleArena, 0, badSeries, badErr, err
			}
			labelArena = append(labelArena, lbl)
		case 2:
			smp, err := decodeRW1Sample(field)
			if err != nil {
				return Series{}, labelArena, sampleArena, 0, badSeries, badErr, err
			}
			sampleArena = append(sampleArena, smp)
		case 4:
			h, rej, bs, be, err := decodeRW1Histogram(field, hp, labelArena[lStart:len(labelArena):len(labelArena)], badSeries, badErr)
			if err != nil {
				return Series{}, labelArena, sampleArena, 0, badSeries, badErr, err
			}
			badSeries, badErr = bs, be
			if rej {
				rejected++
			} else {
				hs = append(hs, h)
			}
		}
	}

	lEnd := len(labelArena)
	sEnd := len(sampleArena)
	var ls model.Labels
	if lEnd > lStart {
		ls = labelArena[lStart:lEnd:lEnd]
	}
	var smps []Sample
	if sEnd > sStart {
		smps = sampleArena[sStart:sEnd:sEnd]
	}
	return Series{Labels: ls, Samples: smps, Histograms: hs}, labelArena, sampleArena, rejected, badSeries, badErr, nil
}

func decodeRW1Histogram(
	hb []byte,
	hp *prompb.Histogram,
	ls model.Labels,
	badSeries string,
	badErr error,
) (HistogramSample, bool, string, error, error) {
	hp.Reset()
	if err := hp.Unmarshal(hb); err != nil {
		return HistogramSample{}, false, badSeries, badErr, fmt.Errorf("protobuf: %w", err)
	}
	h, err := RemoteHistogram(hp)
	if err != nil {
		if badErr == nil {
			badSeries = ls.Normalize().String()
			badErr = fmt.Errorf("histogram at %d: %w", hp.Timestamp, err)
		}
		return HistogramSample{}, true, badSeries, badErr, nil
	}
	return h, false, badSeries, badErr, nil
}

func decodeRW1Label(buf []byte, intern stringInterner) (model.Label, error) {
	var lbl model.Label
	for len(buf) > 0 {
		num, typ, n := protowire.ConsumeTag(buf)
		if n < 0 {
			return lbl, fmt.Errorf("protobuf: %w", protowire.ParseError(n))
		}
		buf = buf[n:]
		if (num == 1 || num == 2) && typ == protowire.BytesType {
			v, m := protowire.ConsumeBytes(buf)
			if m < 0 {
				return lbl, fmt.Errorf("protobuf: %w", protowire.ParseError(m))
			}
			buf = buf[m:]
			if num == 1 {
				lbl.Name = intern.get(v)
			} else {
				lbl.Value = intern.get(v)
			}
		} else {
			m := protowire.ConsumeFieldValue(num, typ, buf)
			if m < 0 {
				return lbl, fmt.Errorf("protobuf: %w", protowire.ParseError(m))
			}
			buf = buf[m:]
		}
	}
	return lbl, nil
}

func decodeRW1Sample(buf []byte) (Sample, error) {
	var smp Sample
	for len(buf) > 0 {
		num, typ, n := protowire.ConsumeTag(buf)
		if n < 0 {
			return smp, fmt.Errorf("protobuf: %w", protowire.ParseError(n))
		}
		buf = buf[n:]
		switch {
		case num == 1 && typ == protowire.Fixed64Type:
			v, m := protowire.ConsumeFixed64(buf)
			if m < 0 {
				return smp, fmt.Errorf("protobuf: %w", protowire.ParseError(m))
			}
			buf = buf[m:]
			smp.V = math.Float64frombits(v)
			smp.Stale = value.IsStaleNaN(smp.V)
		case num == 2 && typ == protowire.VarintType:
			v, m := protowire.ConsumeVarint(buf)
			if m < 0 {
				return smp, fmt.Errorf("protobuf: %w", protowire.ParseError(m))
			}
			buf = buf[m:]
			smp.T = int64(v)
		default:
			m := protowire.ConsumeFieldValue(num, typ, buf)
			if m < 0 {
				return smp, fmt.Errorf("protobuf: %w", protowire.ParseError(m))
			}
			buf = buf[m:]
		}
	}
	return smp, nil
}
