package main

import (
	"math"
	"testing"
)

func TestParseMem(t *testing.T) {
	for in, want := range map[string]float64{
		"1.5GiB": 1.5, "512MiB": 0.5, "1048576KiB": 1, "1073741824B": 1, "2GB": 2e9 / (1 << 30), "0B": 0,
	} {
		if got := parseMem(in); math.Abs(got-want) > 1e-9 {
			t.Errorf("parseMem(%q) = %v, want %v", in, got, want)
		}
	}
}
