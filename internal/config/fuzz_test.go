package config

import (
	"os"
	"path/filepath"
	"strconv"
	"testing"
)

// FuzzParseByteSize: any text is a size or an error, and a size printed
// back in plain bytes parses to the same value.
func FuzzParseByteSize(f *testing.F) {
	for _, s := range []string{"64MB", "1GiB", "0", " 2 kb", "-1", "9223372036854775807", "1e3MB", "MB"} {
		f.Add(s)
	}
	f.Fuzz(func(t *testing.T, s string) {
		n, err := ParseByteSize(s)
		if err != nil {
			return
		}
		back, err := ParseByteSize(strconv.FormatInt(n, 10))
		if err != nil || back != n {
			t.Fatalf("ParseByteSize(%q) = %d, but %d parses to %d (%v)", s, n, n, back, err)
		}
	})
}

// FuzzLoad: any config file loads or fails with an error. A config that
// loads passes its own validation, so obsd never starts on one it rejects.
func FuzzLoad(f *testing.F) {
	f.Add("preset: small\n")
	f.Add("preset: large\ningest:\n  max_request_bytes: 1KB\nstorage:\n  catalog: {type: postgres, dsn: \"host=x password=y\"}\n")
	f.Add("server: [1, 2]\n")
	f.Add("preset: nope\n")
	f.Add("query:\n  timeout: -5s\n  max_concurrent: -1\n")
	dir := f.TempDir()
	path := filepath.Join(dir, "obsd.yaml")
	f.Fuzz(func(t *testing.T, yaml string) {
		if err := os.WriteFile(path, []byte(yaml), 0o600); err != nil {
			t.Fatal(err)
		}
		cfg, err := Load(path, "")
		if err != nil {
			return
		}
		if err := cfg.Validate(); err != nil {
			t.Fatalf("Load accepted a config Validate rejects: %v\n%s", err, yaml)
		}
		_ = RedactDSN(cfg.Storage.Catalog.DSN)
	})
}
