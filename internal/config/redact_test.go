package config

import (
	"strings"
	"testing"
)

func TestRedactDSN(t *testing.T) {
	cases := map[string]string{
		"host=pg dbname=d user=u password=s3cret":            "host=pg dbname=d user=u password=<redacted>",
		"host=pg password = 'a b\\'c' user=u":                "host=pg password = <redacted> user=u",
		"PASSWORD=x":                                         "PASSWORD=<redacted>",
		"postgres://u:s3cret@pg:5432/d?sslmode=disable":      "postgres://u:<redacted>@pg:5432/d?sslmode=disable",
		"postgresql://u@pg/d?password=s3cret":                "postgresql://u@pg/d?password=<redacted>",
		"./data/catalog.ducklake":                            "./data/catalog.ducklake",
		"ducklake:postgres:host=pg password=s3cret dbname=d": "ducklake:postgres:host=pg password=<redacted> dbname=d",
	}
	for in, want := range cases {
		got := RedactDSN(in)
		if got != want {
			t.Errorf("RedactDSN(%q) = %q, want %q", in, got, want)
		}
		if strings.Contains(got, "s3cret") {
			t.Errorf("RedactDSN(%q) leaks the password: %q", in, got)
		}
	}
}
