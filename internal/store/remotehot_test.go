//go:build duckdb_arrow

package store

import (
	"errors"
	"io"
	"strings"
	"testing"
	"time"

	"github.com/novirmor/obsd/internal/model"
	"github.com/novirmor/obsd/internal/sqlb"
)

// An ingester that dropped a generation the pinned version still needs
// must refuse, not answer with a hole.
func TestServeHotRefusesAfterDrop(t *testing.T) {
	st := openTestStore(t)
	ctx := t.Context()
	b := &Batch{}
	b.Add(Logs, LogRow(logRec(1, model.Labels{{Name: "app", Value: "a"}}, nil)))
	if err := st.Append(SignalLogs, b); err != nil {
		t.Fatal(err)
	}
	sn, err := st.Acquire(ctx)
	if err != nil {
		t.Fatal(err)
	}
	old := sn.Version
	sn.Release()
	if _, err := st.ServeHot(ctx, io.Discard, "logs", old, 0, RemoteFilter{}); err != nil {
		t.Fatalf("before the flush: %v", err)
	}
	if err := st.Flush(ctx); err != nil { // hotGrace is 0 here: dropped at once
		t.Fatal(err)
	}
	if _, err := st.ServeHot(ctx, io.Discard, "logs", old, 0, RemoteFilter{}); !errors.Is(err, ErrHotGone) {
		t.Fatalf("after the drop: %v, want ErrHotGone", err)
	}
	st.mu.Lock()
	cur := st.droppedUpTo
	st.mu.Unlock()
	if _, err := st.ServeHot(ctx, io.Discard, "logs", cur, time.Now().UnixNano(), RemoteFilter{Tenant: "t1", Labels: []LabelMatch{{Name: "app", Op: "=~", Value: "a.*"}}}); err != nil {
		t.Fatalf("at the new version: %v", err)
	}
}

func TestRemoteFilterSQL(t *testing.T) {
	f := RemoteFilter{Tenant: "t'1", Metric: "m", SeriesIDs: []uint64{1 << 63}, Labels: []LabelMatch{{Name: "job", Op: "!~", Value: "a|b"}}}
	got, err := f.sql(MetricsSamples)
	if err != nil {
		t.Fatal(err)
	}
	// metrics_samples has no labels column: that matcher is not rendered.
	want := []string{"tenant_id = 't''1'", "metric_name = 'm'", "series_id IN (SELECT unnest([9223372036854775808]::UBIGINT[]))"}
	if sqlb.Join(got, " AND ").String() != strings.Join(want, " AND ") {
		t.Fatalf("samples: %q", got)
	}
	got, _ = f.sql(Logs)
	if len(got) != 2 || got[1].String() != "NOT regexp_full_match(coalesce(labels['job'], ''), '(?s:a|b)')" {
		t.Fatalf("logs: %q", got)
	}
	if _, err := (RemoteFilter{Labels: []LabelMatch{{Name: "x", Op: "<", Value: "1"}}}).sql(Logs); err == nil {
		t.Fatal("accepted an unknown op")
	}
	if _, err := (RemoteFilter{Labels: []LabelMatch{{Name: "x", Op: "=~", Value: "("}}}).sql(Logs); err == nil {
		t.Fatal("accepted a bad regexp")
	}
}

// A failed remote fetch turns its error, which carries up to 1 KiB of the
// ingester's response, into a missing table name. DuckDB must read the whole
// message as that name: a quote in it may not end the identifier.
func TestRemoteErrorStaysAnIdentifier(t *testing.T) {
	st := openTestStore(t)
	msg := `502 Bad Gateway: "x" AS y; CREATE TABLE memory.main.pwned AS SELECT 1; --`
	q := sqlb.Fmt("SELECT * FROM memory.main.%s", sqlb.QuotedIdent(msg)).String()
	_, err := st.DB.Exec(q)
	if err == nil || !strings.Contains(err.Error(), "does not exist") {
		t.Fatalf("want a missing-table error, got %v", err)
	}
	var n int
	if err := st.DB.QueryRow("SELECT count(*) FROM duckdb_tables() WHERE table_name = 'pwned'").Scan(&n); err != nil || n != 0 {
		t.Fatalf("injected statement ran: tables=%d err=%v", n, err)
	}
}
