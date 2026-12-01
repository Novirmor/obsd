package store

import (
	"strings"
	"testing"

	"github.com/novirmor/obsd/internal/config"
	"github.com/novirmor/obsd/internal/sqlb"
)

func TestRedactSetupStatements(t *testing.T) {
	cfg := config.CatalogConfig{Type: "postgres", DSN: "host=pg dbname=d user=u password=s3cret"}
	uri, err := catalogAttachURI(cfg)
	if err != nil {
		t.Fatal(err)
	}
	attach := sqlb.Fmt("ATTACH IF NOT EXISTS %s AS lake (DATA_PATH 's3://b/p/')", sqlb.Str(uri)).String()
	for _, q := range []string{attach, "CREATE OR REPLACE SECRET obs_s3 (TYPE s3, KEY_ID 'k', SECRET 's3cret')"} {
		if got := redact(q); strings.Contains(got, "s3cret") {
			t.Errorf("redact(%q) leaks the password: %q", q, got)
		}
	}
}
