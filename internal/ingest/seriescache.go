package ingest

// Remote-write senders repeat the same label sets, byte for byte, in every
// request. seriesCache remembers the series id and metric name of a label
// set by a hash of its encoded bytes, so that a known series costs one map
// lookup instead of decoding, interning, sorting and hashing its labels.

import (
	"hash/maphash"
	"sync"

	"google.golang.org/protobuf/encoding/protowire"

	"github.com/novirmor/obsd/internal/model"
)

// rawLabelsKey is a 128-bit hash of a series' encoded labels. The seeds are
// random per process, so a sender cannot construct a collision; the series
// id itself has 64 bits.
type rawLabelsKey [2]uint64

type cachedSeries struct {
	id   uint64
	name string
}

type seriesCache struct {
	seeds [2]maphash.Seed
	max   int

	mu sync.RWMutex
	m  map[rawLabelsKey]cachedSeries
}

func newSeriesCache(entries int) *seriesCache {
	return &seriesCache{
		seeds: [2]maphash.Seed{maphash.MakeSeed(), maphash.MakeSeed()},
		max:   entries, m: map[rawLabelsKey]cachedSeries{},
	}
}

func (c *seriesCache) key(raw []byte) rawLabelsKey {
	return rawLabelsKey{maphash.Bytes(c.seeds[0], raw), maphash.Bytes(c.seeds[1], raw)}
}

// decodeCache is one request's view of the cache. It holds the read lock
// until done, so a request locks twice at most, not once per series. A nil
// *decodeCache never finds a series.
type decodeCache struct {
	c     *seriesCache
	fresh map[rawLabelsKey]cachedSeries
	size  int    // of the request: an upper bound for arena
	arena []byte // label bytes of the series found: the request buffer is pooled
}

func (c *seriesCache) begin(size int) *decodeCache {
	if c == nil {
		return nil
	}
	c.mu.RLock()
	return &decodeCache{c: c, size: size}
}

// done releases the read lock and publishes the series this request decoded
// in full.
func (d *decodeCache) done() {
	if d == nil {
		return
	}
	d.c.mu.RUnlock()
	if len(d.fresh) == 0 {
		return
	}
	d.c.mu.Lock()
	defer d.c.mu.Unlock()
	if len(d.c.m)+len(d.fresh) > d.c.max {
		// Bounded: a forgotten series is only decoded in full again.
		d.c.m = map[rawLabelsKey]cachedSeries{}
	}
	for k, v := range d.fresh {
		if len(d.c.m) >= d.c.max {
			break
		}
		d.c.m[k] = v
	}
}

// add remembers a fully decoded series. A series without a name is left
// out: the writer rejects it.
func (d *decodeCache) add(tsBytes []byte, s *Series) {
	if d == nil || len(s.Labels) == 0 {
		return
	}
	raw, _, n := leadingLabels(tsBytes)
	if raw == nil || n != len(s.Labels) { // more labels follow the samples
		return
	}
	s.Labels = s.Labels.Normalize()
	name := s.Labels.Get(model.MetricName)
	if name == "" {
		return
	}
	if d.fresh == nil {
		d.fresh = map[rawLabelsKey]cachedSeries{}
	}
	d.fresh[d.c.key(raw)] = cachedSeries{id: s.Labels.Hash(), name: name}
}

// find decodes a time series whose labels are known. It handles the shape
// every sender uses, all labels and then float samples; for anything else,
// malformed input included, ok is false and the caller decodes in full.
func (d *decodeCache) find(tsBytes []byte, samples []Sample) (s Series, _ []Sample, ok bool) {
	if d == nil {
		return Series{}, samples, false
	}
	raw, rest, _ := leadingLabels(tsBytes)
	if raw == nil {
		return Series{}, samples, false
	}
	known, ok := d.c.m[d.c.key(raw)]
	if !ok {
		return Series{}, samples, false
	}
	start := len(samples)
	for len(rest) > 0 {
		num, typ, n := protowire.ConsumeTag(rest)
		if n < 0 || num != 2 || typ != protowire.BytesType {
			return Series{}, samples[:start], false
		}
		field, m := protowire.ConsumeBytes(rest[n:])
		if m < 0 {
			return Series{}, samples[:start], false
		}
		smp, err := decodeRW1Sample(field)
		if err != nil {
			return Series{}, samples[:start], false
		}
		samples = append(samples, smp)
		rest = rest[n+m:]
	}
	if d.arena == nil {
		d.arena = make([]byte, 0, d.size)
	}
	at := len(d.arena)
	d.arena = append(d.arena, raw...)
	s = Series{known: known, rawLabels: d.arena[at:len(d.arena):len(d.arena)]}
	if end := len(samples); end > start {
		s.Samples = samples[start:end:end]
	}
	return s, samples, true
}

// leadingLabels splits an encoded TimeSeries after its first run of n label
// fields. raw is nil when there is none.
func leadingLabels(ts []byte) (raw, rest []byte, n int) {
	rest = ts
	for len(rest) > 0 && rest[0] == labelTag {
		_, m := protowire.ConsumeBytes(rest[1:])
		if m < 0 {
			return nil, nil, 0
		}
		rest = rest[1+m:]
		n++
	}
	if n == 0 {
		return nil, nil, 0
	}
	return ts[:len(ts)-len(rest)], rest, n
}

// labelTag is the one-byte tag of TimeSeries.labels: field 1, bytes.
const labelTag = 1<<3 | byte(protowire.BytesType)

// identity returns the series id, metric name and, unless the series came
// from the cache, its normalized labels.
func (s *Series) identity() (id uint64, name string, ls model.Labels) {
	if s.rawLabels != nil {
		return s.known.id, s.known.name, nil
	}
	ls = s.Labels.Normalize()
	if name = ls.Get(model.MetricName); name != "" {
		id = ls.Hash()
	}
	return id, name, ls
}

// decodeKnownLabels decodes the labels of a series found in the cache. The
// same bytes were decoded without an error when the series was added.
func (s *Series) decodeKnownLabels() model.Labels {
	intern := stringInterner{m: map[string]string{}}
	var ls model.Labels
	for raw := s.rawLabels; len(raw) > 0; {
		field, m := protowire.ConsumeBytes(raw[1:])
		if m < 0 {
			break
		}
		if l, err := decodeRW1Label(field, intern); err == nil {
			ls = append(ls, l)
		}
		raw = raw[1+m:]
	}
	return ls.Normalize()
}

// expand fills in the labels of a series found in the cache.
func (s *Series) expand() {
	if s.rawLabels != nil {
		s.Labels, s.rawLabels = s.decodeKnownLabels(), nil
	}
}
