package ingest

import (
	"fmt"
	"net/http"
	"strings"

	"github.com/prometheus/prometheus/model/value"
	writev2 "github.com/prometheus/prometheus/prompb/io/prometheus/write/v2"

	"github.com/novirmor/obsd/internal/model"
)

// IsRemoteWriteV2 reports whether r carries a Prometheus Remote Write 2.0 payload.
func IsRemoteWriteV2(r *http.Request) bool {
	return strings.Contains(r.Header.Get("Content-Type"), "io.prometheus.write.v2")
}

func lookupSym(symbols []string, ref uint32) (string, error) {
	if int(ref) >= len(symbols) {
		return "", fmt.Errorf("symbol ref %d out of range (len=%d)", ref, len(symbols))
	}
	return symbols[ref], nil
}

func rw2MetricType(t writev2.Metadata_MetricType) string {
	switch t {
	case writev2.Metadata_METRIC_TYPE_COUNTER:
		return "counter"
	case writev2.Metadata_METRIC_TYPE_GAUGE:
		return "gauge"
	case writev2.Metadata_METRIC_TYPE_HISTOGRAM:
		return "histogram"
	case writev2.Metadata_METRIC_TYPE_GAUGEHISTOGRAM:
		return "gaugehistogram"
	case writev2.Metadata_METRIC_TYPE_STATESET:
		return "stateset"
	case writev2.Metadata_METRIC_TYPE_INFO:
		return "info"
	case writev2.Metadata_METRIC_TYPE_SUMMARY:
		return "summary"
	default:
		return "unknown"
	}
}

func decodeRW2Labels(symbols []string, refs []uint32, idx int) (model.Labels, error) {
	if len(refs)%2 != 0 {
		return nil, fmt.Errorf("timeseries[%d]: odd labels_refs length %d", idx, len(refs))
	}
	ls := make(model.Labels, len(refs)/2)
	for j := 0; j < len(refs); j += 2 {
		k, err := lookupSym(symbols, refs[j])
		if err != nil {
			return nil, fmt.Errorf("timeseries[%d] label name: %w", idx, err)
		}
		v, err := lookupSym(symbols, refs[j+1])
		if err != nil {
			return nil, fmt.Errorf("timeseries[%d] label value: %w", idx, err)
		}
		ls[j/2] = model.Label{Name: k, Value: v}
	}
	return ls, nil
}

func decodeRW2Metadata(symbols []string, ls model.Labels, md writev2.Metadata, idx int) (Metadata, bool, error) {
	if md.Type == writev2.Metadata_METRIC_TYPE_UNSPECIFIED && md.HelpRef == 0 && md.UnitRef == 0 {
		return Metadata{}, false, nil
	}
	help, err := lookupSym(symbols, md.HelpRef)
	if err != nil {
		return Metadata{}, false, fmt.Errorf("timeseries[%d] help_ref: %w", idx, err)
	}
	unit, err := lookupSym(symbols, md.UnitRef)
	if err != nil {
		return Metadata{}, false, fmt.Errorf("timeseries[%d] unit_ref: %w", idx, err)
	}
	name := ls.Normalize().Get(model.MetricName)
	if name == "" {
		return Metadata{}, false, nil
	}
	return Metadata{
		Metric: name,
		Type:   rw2MetricType(md.Type),
		Unit:   unit,
		Help:   help,
	}, true, nil
}

func decodeRemoteWriteV2(buf []byte, rawSize int) (series []Series, meta []Metadata, size, rejected int, err error) {
	var req writev2.Request
	if err := req.Unmarshal(buf); err != nil {
		return nil, nil, 0, 0, fmt.Errorf("protobuf v2: %w", err)
	}
	series = make([]Series, 0, len(req.Timeseries))
	var badSeries string
	var badErr error
	for i := range req.Timeseries {
		ts := &req.Timeseries[i]
		ls, err := decodeRW2Labels(req.Symbols, ts.LabelsRefs, i)
		if err != nil {
			return nil, nil, 0, 0, err
		}
		smps := make([]Sample, len(ts.Samples))
		for j, s := range ts.Samples {
			smps[j] = Sample{T: s.Timestamp, V: s.Value, Stale: value.IsStaleNaN(s.Value)}
		}
		hs := make([]HistogramSample, 0, len(ts.Histograms))
		for j := range ts.Histograms {
			hp := &ts.Histograms[j]
			h, err := FloatHistogramSample(hp.Timestamp, hp.ToFloatHistogram())
			if err != nil {
				rejected++
				if badErr == nil {
					badSeries, badErr = ls.Normalize().String(), fmt.Errorf("histogram at %d: %w", hp.Timestamp, err)
				}
				continue
			}
			hs = append(hs, h)
		}
		if md, ok, err := decodeRW2Metadata(req.Symbols, ls, ts.Metadata, i); err != nil {
			return nil, nil, 0, 0, err
		} else if ok {
			meta = append(meta, md)
		}
		if len(smps) == 0 && len(hs) == 0 {
			continue // e.g. exemplar-only TimeSeries
		}
		series = append(series, Series{Labels: ls, Samples: smps, Histograms: hs})
	}
	if badErr != nil {
		return nil, nil, 0, rejected, fmt.Errorf("series %s has an invalid native histogram: %w", badSeries, badErr)
	}
	return series, meta, rawSize, 0, nil
}
