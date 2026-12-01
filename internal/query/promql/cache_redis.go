package promql

import (
	"context"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"math"
	"time"

	"github.com/redis/go-redis/v9"

	"github.com/novirmor/obsd/internal/model"
)

// Shared results cache for deployments with more than one querier: the
// entries live in Redis, and so do the late-write marks (taken by the
// ingesters, checked by the queriers). Entries expire after a TTL. Run
// Redis with maxmemory and maxmemory-policy volatile-lru: only keys with a
// TTL (entries) may be evicted. Evicting a late-write mark or the sequence
// would let stale entries pass as fresh; with volatile-lru a Redis full of
// marks makes marking fail, and late writes are refused instead.

const (
	redisEntryTTL = time.Hour
	redisEntryMax = 8 << 20 // larger entries are not stored
)

// EnableSharedResultsCache turns the cache on with Redis for entries and
// marks. The ingesters must mark into the same Redis
// (store.EnableRedisLateMarks).
func (e *Engine) EnableSharedResultsCache(c redis.UniversalClient) error {
	max, late, err := cacheOptions()
	if err != nil || max == 0 {
		return err
	}
	e.st.EnableRedisLateMarks(late, c)
	e.cache = &resultsCache{late: late, entries: &redisEntries{c}}
	return nil
}

type redisEntries struct{ c redis.UniversalClient }

func redisEntryKey(key string) string {
	h := sha256.Sum256([]byte(key))
	return "obsd:rc:" + hex.EncodeToString(h[:])
}

func (r *redisEntries) get(ctx context.Context, key string) *cacheEntry {
	b, err := r.c.Get(ctx, redisEntryKey(key)).Bytes()
	if err != nil {
		return nil
	}
	ent, err := decodeEntry(b)
	if err != nil || ent.key != key { // a hash collision must not serve another query
		return nil
	}
	return ent
}

func (r *redisEntries) put(ctx context.Context, ent *cacheEntry) {
	b := encodeEntry(ent)
	if len(b) > redisEntryMax {
		return
	}
	r.c.Set(ctx, redisEntryKey(ent.key), b, redisEntryTTL)
}

func (r *redisEntries) drop(ctx context.Context, key string) {
	r.c.Del(ctx, redisEntryKey(key))
}

func encodeEntry(ent *cacheEntry) []byte {
	b := make([]byte, 0, ent.size)
	b = appendStr(b, ent.key)
	b = binary.AppendVarint(b, ent.from)
	b = binary.AppendVarint(b, ent.to)
	b = binary.AppendVarint(b, ent.seq)
	b = binary.AppendUvarint(b, uint64(len(ent.series)))
	for _, s := range ent.series {
		b = binary.AppendUvarint(b, uint64(len(s.Labels)))
		for _, l := range s.Labels {
			b = appendStr(appendStr(b, l.Name), l.Value)
		}
		b = binary.AppendUvarint(b, uint64(len(s.Points)))
		for _, p := range s.Points {
			b = binary.AppendVarint(b, p.T)
			b = binary.LittleEndian.AppendUint64(b, math.Float64bits(p.V))
		}
	}
	return b
}

func appendStr(b []byte, s string) []byte {
	return append(binary.AppendUvarint(b, uint64(len(s))), s...)
}

var errEntry = errors.New("corrupt cache entry")

func decodeEntry(b []byte) (*cacheEntry, error) {
	d := entryDecoder{b: b}
	ent := &cacheEntry{key: d.str(), from: d.varint(), to: d.varint(), seq: d.varint()}
	n := d.count()
	ent.series = make([]Series, 0, n)
	for range n {
		ls := make(model.Labels, d.count())
		for i := range ls {
			ls[i] = model.Label{Name: d.str(), Value: d.str()}
		}
		pts := make([]Point, d.count())
		for i := range pts {
			pts[i] = Point{T: d.varint(), V: math.Float64frombits(d.u64())}
		}
		ent.series = append(ent.series, Series{Labels: ls, Points: pts})
	}
	if d.err != nil || len(d.b) != 0 {
		return nil, errEntry
	}
	ent.size = int64(len(b))
	return ent, nil
}

type entryDecoder struct {
	b   []byte
	err error
}

func (d *entryDecoder) fail() { d.err, d.b = errEntry, nil }

func (d *entryDecoder) varint() int64 {
	v, n := binary.Varint(d.b)
	if n <= 0 {
		d.fail()
		return 0
	}
	d.b = d.b[n:]
	return v
}

func (d *entryDecoder) count() int {
	v, n := binary.Uvarint(d.b)
	if n <= 0 || v > uint64(len(d.b)) {
		d.fail()
		return 0
	}
	d.b = d.b[n:]
	return int(v)
}

func (d *entryDecoder) u64() uint64 {
	if len(d.b) < 8 {
		d.fail()
		return 0
	}
	v := binary.LittleEndian.Uint64(d.b)
	d.b = d.b[8:]
	return v
}

func (d *entryDecoder) str() string {
	n := d.count()
	if d.err != nil || n > len(d.b) {
		d.fail()
		return ""
	}
	s := string(d.b[:n])
	d.b = d.b[n:]
	return s
}
