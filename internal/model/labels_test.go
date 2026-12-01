package model

import (
	"slices"
	"testing"
)

func TestFromMapAndAccessors(t *testing.T) {
	ls := FromMap(map[string]string{
		"env":      "prod",
		"__name__": "http_requests_total",
		"empty":    "",
		"app":      "api",
	})
	want := Labels{
		{Name: MetricName, Value: "http_requests_total"},
		{Name: "app", Value: "api"},
		{Name: "env", Value: "prod"},
	}
	if !slices.Equal(ls, want) {
		t.Fatalf("FromMap() = %v, want %v", ls, want)
	}
	if got := ls.Get("app"); got != "api" {
		t.Fatalf("Get(app) = %q, want api", got)
	}
	if got := ls.Get("missing"); got != "" {
		t.Fatalf("Get(missing) = %q, want empty", got)
	}

	m := ls.Map()
	if len(m) != 3 || m[MetricName] != "http_requests_total" || m["env"] != "prod" {
		t.Fatalf("Map() = %v", m)
	}
	keys, vals := ls.KV()
	if !slices.Equal(keys, []string{MetricName, "app", "env"}) || !slices.Equal(vals, []string{"http_requests_total", "api", "prod"}) {
		t.Fatalf("KV() = %v, %v", keys, vals)
	}
	if ls.Size() <= 0 {
		t.Fatalf("Size() = %d, want > 0", ls.Size())
	}
}

func TestNormalizeAndString(t *testing.T) {
	raw := Labels{
		{Name: "b", Value: "1"},
		{Name: "a", Value: `x"y\z`},
		{Name: "b", Value: "2"},
		{Name: "c", Value: ""},
	}
	got := raw.Normalize()
	want := Labels{
		{Name: "a", Value: `x"y\z`},
		{Name: "b", Value: "2"},
	}
	if !slices.Equal(got, want) {
		t.Fatalf("Normalize() = %v, want %v", got, want)
	}
	if s := got.String(); s != `{a="x\"y\\z", b="2"}` {
		t.Fatalf("String() = %q", s)
	}
}

func TestHashStabilityAndBoundarySafety(t *testing.T) {
	a := FromMap(map[string]string{"a": "bc"})
	b := FromMap(map[string]string{"ab": "c"})
	if a.Hash() == b.Hash() {
		t.Fatalf("Hash collided between %v and %v", a, b)
	}

	c := Labels{{Name: "z", Value: "1"}, {Name: "a", Value: "2"}}.Normalize()
	d := FromMap(map[string]string{"a": "2", "z": "1"})
	if c.Hash() != d.Hash() {
		t.Fatalf("Hash mismatch: %d != %d", c.Hash(), d.Hash())
	}
}
