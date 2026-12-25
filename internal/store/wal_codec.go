package store

// WAL record encoding: a write group's batches as tagged values (walVersion).

import (
	"encoding/binary"
	"fmt"
	"hash/crc32"
	"math"
	"slices"
	"time"

	"github.com/klauspost/compress/s2"

	"github.com/novirmor/obsd/internal/model"
)

// Batch encoding. Values carry a one-byte type tag; only the types the row
// builders produce are accepted, so an unexpected type fails the request
// before it is acknowledged.
const (
	tagNil byte = iota
	tagString
	tagUint64
	tagInt64
	tagInt32
	tagFloat64
	tagBool
	tagTime
	tagLabels
	tagStrings
	// Added by walVersion 2.
	tagUint8
	tagFloats
	tagSpans
)

// walVersion 2 adds value tags for float lists and native-histogram span
// lists. Version-1 records still replay: the version byte is per record, and
// the v2 tags never appear in a v1 record.
const walVersion = 2

// walVersionCompressed wraps the batches of a walVersion record in one S2
// block. Only local segments use it: a shared Redis log may be taken over by
// a peer of an older version, and peer frames are compressed already.
const walVersionCompressed = 3

// appendWALFrame appends a segment frame for an encoded record: its length
// and CRC, then the record, compressed when that makes it smaller.
func appendWALFrame(dst, record []byte) []byte {
	const header = 8
	at := len(dst)
	body := record[1:]
	dst = slices.Grow(dst, header+1+max(s2.MaxEncodedLen(len(body)), len(body)))
	dst = append(dst[:at+header], walVersionCompressed)
	packed := s2.Encode(dst[at+header+1:cap(dst)], body) //nolint:staticcheck // SA1019: MinLZ blocks would be a new wire and WAL format
	if len(packed) < len(body) {
		dst = dst[:at+header+1+len(packed)]
	} else {
		dst = append(dst[:at+header], record...)
	}
	payload := dst[at+header:]
	binary.LittleEndian.PutUint32(dst[at:], uint32(len(payload)))
	binary.LittleEndian.PutUint32(dst[at+4:], crc32.Checksum(payload, castagnoli))
	return dst
}

// unpackBatches returns the batches of a walVersionCompressed record.
func unpackBatches(p []byte) ([]byte, error) {
	n, err := s2.DecodedLen(p)
	if err != nil {
		return nil, fmt.Errorf("wal record: %w", err)
	}
	if n > walMaxRecord {
		return nil, fmt.Errorf("wal record of %d bytes, at most %d", n, walMaxRecord)
	}
	raw, err := s2.Decode(nil, p)
	if err != nil {
		return nil, fmt.Errorf("wal record: %w", err)
	}
	return raw, nil
}

// encodeBatch appends b to buf.
func encodeBatch(buf []byte, b *Batch) ([]byte, error) {
	buf = slices.Grow(buf, len(b.SampleTenant)+16+len(b.Samples)*25)
	buf = appendString(buf, b.SampleTenant)
	buf = binary.AppendUvarint(buf, uint64(len(b.Samples)))
	for _, p := range b.Samples {
		buf = binary.LittleEndian.AppendUint64(buf, p.SeriesID)
		buf = binary.LittleEndian.AppendUint64(buf, uint64(p.T))
		buf = binary.LittleEndian.AppendUint64(buf, math.Float64bits(p.V))
		if p.Stale {
			buf = append(buf, 1)
		} else {
			buf = append(buf, 0)
		}
	}
	buf = binary.AppendUvarint(buf, uint64(len(b.Rows)))
	for t, rows := range b.Rows {
		buf = appendString(buf, t.Name)
		buf = binary.AppendUvarint(buf, uint64(len(rows)))
		for _, r := range rows {
			buf = binary.AppendUvarint(buf, uint64(len(r)))
			for _, v := range r {
				var err error
				if buf, err = appendValue(buf, v); err != nil {
					return nil, fmt.Errorf("wal encode %s: %w", t.Name, err)
				}
			}
		}
	}
	buf = binary.AppendVarint(buf, b.Bytes)
	return buf, nil
}

func appendString(buf []byte, s string) []byte {
	buf = binary.AppendUvarint(buf, uint64(len(s)))
	return append(buf, s...)
}

func appendValue(buf []byte, v any) ([]byte, error) {
	switch v := v.(type) {
	case nil:
		return append(buf, tagNil), nil
	case string:
		return appendString(append(buf, tagString), v), nil
	case uint64:
		return binary.LittleEndian.AppendUint64(append(buf, tagUint64), v), nil
	case int64:
		return binary.AppendVarint(append(buf, tagInt64), v), nil
	case int32:
		return binary.AppendVarint(append(buf, tagInt32), int64(v)), nil
	case float64:
		return binary.LittleEndian.AppendUint64(append(buf, tagFloat64), math.Float64bits(v)), nil
	case bool:
		if v {
			return append(buf, tagBool, 1), nil
		}
		return append(buf, tagBool, 0), nil
	case time.Time:
		// Row builders pass UTC times; the hot columns are TIMESTAMP (UTC).
		return binary.AppendVarint(append(buf, tagTime), v.UnixNano()), nil
	case model.Labels:
		buf = binary.AppendUvarint(append(buf, tagLabels), uint64(len(v)))
		for _, l := range v {
			buf = appendString(appendString(buf, l.Name), l.Value)
		}
		return buf, nil
	case []string:
		buf = binary.AppendUvarint(append(buf, tagStrings), uint64(len(v)))
		for _, s := range v {
			buf = appendString(buf, s)
		}
		return buf, nil
	case uint8:
		return append(buf, tagUint8, v), nil
	case []float64:
		buf = binary.AppendUvarint(append(buf, tagFloats), uint64(len(v)))
		for _, f := range v {
			buf = binary.LittleEndian.AppendUint64(buf, math.Float64bits(f))
		}
		return buf, nil
	case []HistogramSpan:
		buf = binary.AppendUvarint(append(buf, tagSpans), uint64(len(v)))
		for _, s := range v {
			buf = binary.AppendVarint(buf, int64(s.O))
			buf = binary.AppendUvarint(buf, uint64(s.L))
		}
		return buf, nil
	default:
		return nil, fmt.Errorf("unsupported value type %T", v)
	}
}

// decodeBatches decodes a record payload: a version byte, then batches.
func decodeBatches(p []byte, tables map[string]*Table) ([]*Batch, error) {
	d := decoder{p: p}
	switch v := d.byte(); v {
	case 1, walVersion:
	case walVersionCompressed:
		var err error
		if d.p, err = unpackBatches(d.p); err != nil {
			return nil, err
		}
	default:
		return nil, fmt.Errorf("wal record version %d", v)
	}
	var out []*Batch
	for d.err == nil && len(d.p) > 0 {
		b := d.batch(tables)
		if d.err != nil {
			break
		}
		out = append(out, b)
	}
	return out, d.err
}

type decoder struct {
	p   []byte
	err error
}

func (d *decoder) fail(format string, args ...any) {
	if d.err == nil {
		d.err = fmt.Errorf("wal decode: "+format, args...)
	}
	d.p = nil
}

func (d *decoder) byte() byte {
	if len(d.p) < 1 {
		d.fail("short record")
		return 0
	}
	b := d.p[0]
	d.p = d.p[1:]
	return b
}

func (d *decoder) u64() uint64 {
	if len(d.p) < 8 {
		d.fail("short record")
		return 0
	}
	v := binary.LittleEndian.Uint64(d.p)
	d.p = d.p[8:]
	return v
}

func (d *decoder) uvarint() uint64 {
	v, n := binary.Uvarint(d.p)
	if n <= 0 {
		d.fail("bad uvarint")
		return 0
	}
	d.p = d.p[n:]
	return v
}

func (d *decoder) varint() int64 {
	v, n := binary.Varint(d.p)
	if n <= 0 {
		d.fail("bad varint")
		return 0
	}
	d.p = d.p[n:]
	return v
}

// count reads a length and checks it against the bytes left (each element
// takes at least one byte), so a bad length cannot allocate wildly.
func (d *decoder) count() int {
	n := d.uvarint()
	if n > uint64(len(d.p)) {
		d.fail("length %d past end", n)
		return 0
	}
	return int(n)
}

func (d *decoder) string() string {
	n := d.count()
	if d.err != nil {
		return ""
	}
	s := string(d.p[:n])
	d.p = d.p[n:]
	return s
}

func (d *decoder) batch(tables map[string]*Table) *Batch {
	b := &Batch{SampleTenant: d.string()}
	if n := d.count(); n > 0 {
		b.Samples = make([]MetricPoint, n)
		for i := range b.Samples {
			b.Samples[i] = MetricPoint{SeriesID: d.u64(), T: int64(d.u64()), V: math.Float64frombits(d.u64()), Stale: d.byte() == 1}
		}
	}
	for range d.count() {
		name := d.string()
		t := tables[name]
		if t == nil && d.err == nil {
			d.fail("unknown table %q", name)
		}
		rows := make([][]any, d.count())
		for i := range rows {
			r := make([]any, d.count())
			for j := range r {
				r[j] = d.value()
			}
			rows[i] = r
		}
		if d.err != nil {
			return nil
		}
		if b.Rows == nil {
			b.Rows = map[*Table][][]any{}
		}
		b.Rows[t] = rows
	}
	b.Bytes = d.varint()
	return b
}

func (d *decoder) value() any {
	switch tag := d.byte(); tag {
	case tagNil:
		return nil
	case tagString:
		return d.string()
	case tagUint64:
		return d.u64()
	case tagInt64:
		return d.varint()
	case tagInt32:
		return int32(d.varint())
	case tagFloat64:
		return math.Float64frombits(d.u64())
	case tagBool:
		return d.byte() == 1
	case tagTime:
		return time.Unix(0, d.varint()).UTC()
	case tagLabels:
		ls := make(model.Labels, d.count())
		for i := range ls {
			ls[i] = model.Label{Name: d.string(), Value: d.string()}
		}
		return ls
	case tagStrings:
		ss := make([]string, d.count())
		for i := range ss {
			ss[i] = d.string()
		}
		return ss
	case tagUint8:
		return d.byte()
	case tagFloats:
		fs := make([]float64, d.count())
		for i := range fs {
			fs[i] = math.Float64frombits(d.u64())
		}
		return fs
	case tagSpans:
		ss := make([]HistogramSpan, d.count())
		for i := range ss {
			ss[i] = HistogramSpan{O: int32(d.varint()), L: uint32(d.uvarint())}
		}
		return ss
	default:
		d.fail("unknown value tag %d", tag)
		return nil
	}
}
