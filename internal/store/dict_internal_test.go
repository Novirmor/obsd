package store

import (
	"context"
	"fmt"
	"io"
	"log/slog"
	"path/filepath"
	"slices"
	"testing"
	"time"

	"github.com/novirmor/obsd/internal/config"
	"github.com/novirmor/obsd/internal/model"
)

func openTestStore(t *testing.T) *Store {
	t.Helper()
	cfg, err := config.LoadPreset("small")
	if err != nil {
		t.Fatal(err)
	}
	dir := t.TempDir()
	cfg.Storage.LocalDataPath = filepath.Join(dir, "data")
	cfg.Storage.Catalog.DSN = filepath.Join(dir, "catalog")
	st, err := Open(t.Context(), cfg, slog.New(slog.NewTextHandler(io.Discard, nil)))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { st.Close(context.Background()) }) // t.Context is canceled in Cleanup
	return st
}

func logRec(i int, labels, attrs model.Labels) *LogRecord {
	ts := time.Unix(1_800_000_000, int64(i)).UTC()
	return &LogRecord{Tenant: "t1", Ts: ts, ObservedTs: ts, StreamID: labels.Hash(), ServiceName: "svc", Labels: labels, Attrs: attrs, Body: fmt.Sprint("line ", i)}
}

// Dict columns round-trip through hot and lake with the same maps as before
// (an empty set is an empty map, not NULL), and each distinct set is
// written once per generation.
func TestDictColumnsRoundTrip(t *testing.T) {
	st := openTestStore(t)
	ctx := t.Context()
	a := model.Labels{{Name: "app", Value: "a"}, {Name: "env", Value: "prod"}}
	b := model.Labels{{Name: "app", Value: "b"}}
	lvl := model.Labels{{Name: "level", Value: "error"}}
	var batch Batch
	for i := range 100 {
		labels, attrs := a, model.Labels{}
		if i%2 == 1 {
			labels, attrs = b, lvl
		}
		batch.Add(Logs, LogRow(logRec(i, labels, attrs)))
	}
	if err := st.Append(SignalLogs, &batch); err != nil {
		t.Fatal(err)
	}
	st.makeVisible()
	g := st.signals[SignalLogs].cur
	for k, want := range map[int]int{0: 2, 1: 2} { // labels: a, b; attrs: {}, level
		var n int
		if err := st.DB.QueryRowContext(ctx, "SELECT count(*) FROM memory.main."+g.dicts[Logs][k].name).Scan(&n); err != nil || n != want {
			t.Fatalf("dictionary %d rows = %d (%v), want %d", k, n, err, want)
		}
	}
	check := func(stage string) {
		t.Helper()
		sn, err := st.Acquire(ctx)
		if err != nil {
			t.Fatal(err)
		}
		defer sn.Release()
		rows, err := st.DB.QueryContext(ctx, "SELECT labels::VARCHAR, attrs::VARCHAR, attrs IS NULL, count(*) FROM "+sn.From(ctx, Logs).String()+" GROUP BY ALL ORDER BY 1")
		if err != nil {
			t.Fatal(err)
		}
		defer rows.Close()
		var got []string
		for rows.Next() {
			var l, a string
			var null bool
			var n int
			if err := rows.Scan(&l, &a, &null, &n); err != nil {
				t.Fatal(err)
			}
			got = append(got, fmt.Sprintf("%s %s null=%v n=%d", l, a, null, n))
		}
		if err := rows.Err(); err != nil {
			t.Fatal(err)
		}
		want := []string{"{app=a, env=prod} {} null=false n=50", "{app=b} {level=error} null=false n=50"}
		if fmt.Sprint(got) != fmt.Sprint(want) {
			t.Fatalf("%s:\n got %v\nwant %v", stage, got, want)
		}
	}
	check("hot")
	if err := st.Flush(ctx); err != nil {
		t.Fatal(err)
	}
	check("lake")
}

// A failed request must not leave dictionary ids marked as written, and
// must not take its group neighbours down with it: a retry with the same
// labels has to find its dictionary entry.
func TestDictFailedGroupRetry(t *testing.T) {
	st := openTestStore(t)
	ctx := t.Context()
	ls := model.Labels{{Name: "app", Value: "retry"}}
	other := model.Labels{{Name: "app", Value: "other"}}
	good := &Batch{}
	good.Add(Logs, LogRow(logRec(1, other, nil)))
	// Valid dictionary columns, so their ids are appended before the row
	// itself fails on the body column.
	badRow := LogRow(logRec(2, ls, model.Labels{{Name: "k", Value: "v"}}))
	badRow[len(badRow)-1] = struct{}{}
	bad := &Batch{}
	bad.Add(Logs, badRow)
	sb := st.signals[SignalLogs]
	errs, _ := st.appendGroup(sb, []writeRequest{{batch: good}, {batch: bad}})
	if errs[0] != nil || errs[1] == nil {
		t.Fatalf("group errors = %v, want [nil, error]", errs)
	}
	retry := &Batch{}
	retry.Add(Logs, LogRow(logRec(3, ls, model.Labels{{Name: "k", Value: "v"}})))
	if err := st.Append(SignalLogs, retry); err != nil {
		t.Fatal(err)
	}
	sn, err := st.Acquire(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer sn.Release()
	rows, err := st.DB.QueryContext(ctx, "SELECT labels::VARCHAR, attrs::VARCHAR FROM "+sn.From(ctx, Logs).String()+" ORDER BY ts")
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	var got []string
	for rows.Next() {
		var l, a string
		if err := rows.Scan(&l, &a); err != nil {
			t.Fatal(err)
		}
		got = append(got, l+" "+a)
	}
	if err := rows.Err(); err != nil {
		t.Fatal(err)
	}
	if want := []string{"{app=other} {}", "{app=retry} {k=v}"}; !slices.Equal(got, want) {
		t.Fatalf("rows = %q, want %q", got, want)
	}
}

// Pending dictionary entries reach the hot dictionary by each of the three
// paths (drained past dictArrowMax, made visible, inserted at rotation by
// materializeArrow), and every row keeps its own attribute set, in the hot
// buffer and the lake.
func TestDictArrowEntriesPendingAtRotation(t *testing.T) {
	st := openTestStore(t)
	ctx := t.Context()
	labels := model.Labels{{Name: "app", Value: "uniq"}}
	appendN := func(from, to int) {
		var b Batch
		for i := from; i < to; i++ {
			b.Add(Logs, LogRow(logRec(i, labels, model.Labels{{Name: "req", Value: fmt.Sprint(i)}})))
		}
		if err := st.Append(SignalLogs, &b); err != nil {
			t.Fatal(err)
		}
	}
	check := func(stage string, want int) {
		t.Helper()
		sn, err := st.Acquire(ctx)
		if err != nil {
			t.Fatal(err)
		}
		defer sn.Release()
		var n, distinct, bad int
		q := "SELECT count(*), count(DISTINCT attrs::VARCHAR), count(*) FILTER (WHERE attrs IS NULL OR attrs['req'] <> regexp_extract(body, '[0-9]+$')) FROM " + sn.From(ctx, Logs).String()
		if err := st.DB.QueryRowContext(ctx, q).Scan(&n, &distinct, &bad); err != nil {
			t.Fatal(err)
		}
		if n != want || distinct != want || bad != 0 {
			t.Fatalf("%s: rows=%d distinct attrs=%d mismatched=%d, want %d, %d, 0", stage, n, distinct, bad, want, want)
		}
	}
	appendN(0, dictArrowMax+10) // drained while appending
	appendN(dictArrowMax+10, dictArrowMax+310)
	st.makeVisible() // the next 300 through flushAppenders
	check("hot", dictArrowMax+310)
	appendN(dictArrowMax+310, dictArrowMax+610)
	if err := st.Flush(ctx); err != nil { // the rest through materializeArrow
		t.Fatal(err)
	}
	check("lake", dictArrowMax+610)
}
