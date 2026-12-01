package store

import (
	"errors"
	"fmt"
	"sync"
	"time"
	"unicode/utf8"

	"github.com/novirmor/obsd/internal/model"
)

// Row validation before append. Checking a request against the hot
// columns up front means an append cannot fail halfway for a reason in
// the request, so no copy of the buffered requests is kept to redo the
// others (that copy was ~500 bytes per buffered row of Go heap).

type valueCheck func(v any) bool

var rowChecks sync.Map // *Table → []valueCheck in hot-row order

func checksFor(t *Table) []valueCheck {
	if c, ok := rowChecks.Load(t); ok {
		return c.([]valueCheck)
	}
	var cs []valueCheck
	for _, c := range t.Columns {
		if _, derived := t.Derive[c.Name]; derived {
			continue
		}
		switch {
		case c.Dict:
			cs = append(cs, func(v any) bool { _, ok := v.(model.Labels); return ok })
		case c.Map: // keys and values
			strs := func(v any) bool { _, ok := v.([]string); return ok || v == nil }
			cs = append(cs, strs, strs)
		default:
			cs = append(cs, scalarCheck(c.Type))
		}
	}
	rowChecks.Store(t, cs)
	return cs
}

func scalarCheck(typ string) valueCheck {
	switch typ {
	case "VARCHAR":
		return func(v any) bool { _, ok := v.(string); return ok || v == nil }
	case "UBIGINT":
		return func(v any) bool { _, ok := v.(uint64); return ok || v == nil }
	case "UTINYINT":
		return func(v any) bool { _, ok := v.(uint8); return ok || v == nil }
	case "BIGINT":
		return func(v any) bool { _, ok := v.(int64); return ok || v == nil }
	case "INTEGER":
		return func(v any) bool { _, ok := v.(int32); return ok || v == nil }
	case "DOUBLE":
		return func(v any) bool { _, ok := v.(float64); return ok || v == nil }
	case "BOOLEAN":
		return func(v any) bool { _, ok := v.(bool); return ok || v == nil }
	case "DOUBLE[]":
		return func(v any) bool { _, ok := v.([]float64); return ok || v == nil }
	case "STRUCT(o INTEGER, l UINTEGER)[]":
		return func(v any) bool { _, ok := v.([]HistogramSpan); return ok || v == nil }
	case "TIMESTAMP", "TIMESTAMP_NS", "DATE":
		return func(v any) bool { _, ok := v.(time.Time); return ok || v == nil }
	default:
		panic("store: no validation for column type " + typ)
	}
}

// ErrInvalidUTF8 refuses a request with a string that is not valid UTF-8.
// DuckDB rejects such a value only when the hot generation is materialized,
// which would fail the whole signal; the request is refused up front
// instead, as Prometheus refuses invalid label values.
var ErrInvalidUTF8 = errors.New("invalid UTF-8")

// validUTF8 reports whether every string in v (a value of a hot row) is
// valid UTF-8.
func validUTF8(v any) bool {
	switch x := v.(type) {
	case string:
		return utf8.ValidString(x)
	case []string:
		for _, s := range x {
			if !utf8.ValidString(s) {
				return false
			}
		}
	case model.Labels:
		return x.ValidUTF8()
	}
	return true
}

// validateBatch checks every row of b against its table's hot columns.
func validateBatch(sb *signalBuf, b *Batch) error {
	if len(b.Samples) > 0 && sb.name != SignalMetrics {
		return fmt.Errorf("samples in a %s batch", sb.name)
	}
	for t, rows := range b.Rows {
		if t.Signal != sb.name {
			return fmt.Errorf("table %s not in signal %s", t.Name, sb.name)
		}
		cs := checksFor(t)
		for _, r := range rows {
			if len(r) != len(cs) {
				return fmt.Errorf("append %s: row has %d values, want %d", t.Name, len(r), len(cs))
			}
			for i, check := range cs {
				if !check(r[i]) {
					return fmt.Errorf("append %s: value %d has type %T", t.Name, i, r[i])
				}
				if !validUTF8(r[i]) {
					return fmt.Errorf("%w: %s value %d", ErrInvalidUTF8, t.Name, i)
				}
			}
		}
	}
	return nil
}
