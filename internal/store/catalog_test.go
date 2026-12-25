package store_test

import (
	"context"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/novirmor/obsd/internal/model"
	"github.com/novirmor/obsd/internal/store"
	"github.com/novirmor/obsd/internal/testutil"
)

// TestCatalogBackends runs a write/flush/read cycle on the sqlite catalog and,
// when OBS_TEST_PG_DSN is set, on Postgres.
func TestCatalogBackends(t *testing.T) {
	type tc struct{ typ, dsn string }
	cases := []tc{{"sqlite", ""}}
	if dsn := os.Getenv("OBS_TEST_PG_DSN"); dsn != "" {
		cases = append(cases, tc{"postgres", dsn})
	}
	for _, c := range cases {
		t.Run(c.typ, func(t *testing.T) {
			cfg := testutil.Config(t)
			cfg.Storage.Catalog.Type = c.typ
			cfg.Storage.Catalog.DSN = c.dsn
			if c.typ == "sqlite" {
				cfg.Storage.Catalog.DSN = filepath.Join(t.TempDir(), "cat.sqlite")
			}
			s := testutil.Store(t, cfg)
			ctx := context.Background()
			ls := model.Labels{{Name: "__name__", Value: "up"}}
			var b store.Batch
			tenant := "cat-" + time.Now().Format("150405.000000")
			b.Add(store.MetricsSamples, store.SampleRow(tenant, ls.Hash(), time.Now().UnixMilli(), 1, false))
			if err := s.Append(store.SignalMetrics, &b); err != nil {
				t.Fatal(err)
			}
			if err := s.Flush(ctx); err != nil {
				t.Fatal(err)
			}
			sn, _ := s.Acquire(ctx)
			defer sn.Release()
			var n int
			if err := s.DB.QueryRow("SELECT count(*) FROM "+sn.From(ctx, store.MetricsSamples).String()+" WHERE tenant_id = ?", tenant).Scan(&n); err != nil {
				t.Fatal(err)
			}
			if n != 1 {
				t.Fatalf("rows = %d", n)
			}
		})
	}
}
