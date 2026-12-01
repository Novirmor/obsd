// Package model holds the internal, protocol-neutral data types.
package model

import (
	"slices"
	"strings"
	"sync"

	"github.com/cespare/xxhash/v2"
)

const MetricName = "__name__"

type Label struct{ Name, Value string }

// Labels is a label set kept sorted by name with no empty values.
type Labels []Label

// FromMap builds a sorted label set, dropping empty values.
func FromMap(m map[string]string) Labels {
	ls := make(Labels, 0, len(m))
	for k, v := range m {
		if v != "" {
			ls = append(ls, Label{k, v})
		}
	}
	slices.SortFunc(ls, func(a, b Label) int { return strings.Compare(a.Name, b.Name) })
	return ls
}

// Normalize sorts, drops empty values and de-duplicates (last wins).
func (ls Labels) Normalize() Labels {
	slices.SortStableFunc(ls, func(a, b Label) int { return strings.Compare(a.Name, b.Name) })
	out := ls[:0]
	for i, l := range ls {
		if i+1 < len(ls) && ls[i+1].Name == l.Name {
			continue
		}
		if l.Value != "" {
			out = append(out, l)
		}
	}
	return out
}

func (ls Labels) Get(name string) string {
	for _, l := range ls {
		if l.Name == name {
			return l.Value
		}
	}
	return ""
}

func (ls Labels) Map() map[string]string {
	m := make(map[string]string, len(ls))
	for _, l := range ls {
		m[l.Name] = l.Value
	}
	return m
}

func (ls Labels) KV() (keys, vals []string) {
	keys = make([]string, len(ls))
	vals = make([]string, len(ls))
	for i, l := range ls {
		keys[i], vals[i] = l.Name, l.Value
	}
	return
}

// hashBuf pools the canonical byte string Hash feeds to xxhash, so the
// per-series hash costs no allocation.
var hashBuf = sync.Pool{New: func() any { b := make([]byte, 0, 256); return &b }}

// Hash is a stable 64-bit identity of the label set: each name, 0xff, each
// value, 0xfe, in label order.
func (ls Labels) Hash() uint64 {
	bp := hashBuf.Get().(*[]byte)
	b := (*bp)[:0]
	for _, l := range ls {
		b = append(b, l.Name...)
		b = append(b, 0xff)
		b = append(b, l.Value...)
		b = append(b, 0xfe)
	}
	h := xxhash.Sum64(b)
	*bp = b
	hashBuf.Put(bp)
	return h
}

func (ls Labels) String() string {
	var b strings.Builder
	b.WriteByte('{')
	for i, l := range ls {
		if i > 0 {
			b.WriteString(", ")
		}
		b.WriteString(l.Name)
		b.WriteString(`="`)
		b.WriteString(strings.ReplaceAll(strings.ReplaceAll(l.Value, `\`, `\\`), `"`, `\"`))
		b.WriteByte('"')
	}
	b.WriteByte('}')
	return b.String()
}

// Size approximates the in-memory footprint of the label set.
func (ls Labels) Size() int {
	n := 0
	for _, l := range ls {
		n += len(l.Name) + len(l.Value) + 16
	}
	return n
}
