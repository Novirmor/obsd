package store

import (
	"context"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/novirmor/obsd/internal/model"
)

func TestFromSinceSkipsLakeOnlyWhenSafe(t *testing.T) {
	st := openTestStore(t)
	ctx := t.Context()
	old := time.Now().Add(-time.Hour).UTC().Truncate(time.Millisecond)
	recent := time.Now().UTC().Truncate(time.Millisecond)
	write := func(ts time.Time, body string) {
		b := &Batch{}
		r := logRec(0, model.Labels{{Name: "app", Value: "a"}}, nil)
		r.Ts, r.ObservedTs, r.Body = ts, ts, body
		b.Add(Logs, LogRow(r))
		if err := st.Append(SignalLogs, b); err != nil {
			t.Fatal(err)
		}
	}
	count := func(sn *Snapshot, fromNs int64) (int, bool) {
		rel := sn.FromSince(ctx, Logs, fromNs, RemoteFilter{}).String()
		var n int
		if err := st.DB.QueryRowContext(ctx, "SELECT count(*) FROM "+rel+" WHERE ts >= make_timestamp_ns("+itoa(fromNs)+")").Scan(&n); err != nil {
			t.Fatal(err)
		}
		return n, !strings.Contains(rel, "lake.logs")
	}
	write(old, "old")
	if err := st.Flush(ctx); err != nil {
		t.Fatal(err)
	}
	write(recent, "recent")

	sn, err := st.Acquire(ctx)
	if err != nil {
		t.Fatal(err)
	}
	// After the lake's newest row: hot only, and still complete.
	if n, hotOnly := count(sn, old.Add(time.Minute).UnixNano()); n != 1 || !hotOnly {
		t.Fatalf("recent window: n=%d hotOnly=%v, want 1 true", n, hotOnly)
	}
	// Reaching into the lake's range: lake included.
	if n, hotOnly := count(sn, old.UnixNano()); n != 2 || hotOnly {
		t.Fatalf("wide window: n=%d hotOnly=%v, want 2 false", n, hotOnly)
	}
	// Bounds read at the pinned version stay exact for it after later
	// commits: a row written and flushed since is still hot for this
	// snapshot, and the hot-only relation still finds both.
	write(recent.Add(time.Second), "newer")
	if err := st.Flush(ctx); err != nil {
		t.Fatal(err)
	}
	if n, hotOnly := count(sn, old.Add(time.Minute).UnixNano()); n != 2 || !hotOnly {
		t.Fatalf("pinned snapshot after a later flush: n=%d hotOnly=%v, want 2 true", n, hotOnly)
	}
	sn.Release()

	// A snapshot whose version the catalog has moved past before its first
	// bounds read: the stats describe a later state, so the lake stays.
	sn, err = st.Acquire(ctx)
	if err != nil {
		t.Fatal(err)
	}
	write(recent.Add(2*time.Second), "newest")
	if err := st.Flush(ctx); err != nil {
		t.Fatal(err)
	}
	if n, hotOnly := count(sn, old.Add(time.Minute).UnixNano()); n != 3 || hotOnly {
		t.Fatalf("stale snapshot: n=%d hotOnly=%v, want 3 false", n, hotOnly)
	}
	sn.Release()

	// Fresh snapshot: the flushed rows are now in the lake, whose max moved.
	sn, err = st.Acquire(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	defer sn.Release()
	if n, hotOnly := count(sn, old.Add(time.Minute).UnixNano()); n != 3 || hotOnly {
		t.Fatalf("after the flushes: n=%d hotOnly=%v, want 3 false", n, hotOnly)
	}
	if n, hotOnly := count(sn, recent.Add(time.Hour).UnixNano()); n != 0 || !hotOnly {
		t.Fatalf("future window: n=%d hotOnly=%v, want 0 true", n, hotOnly)
	}
}

func itoa(n int64) string { return strconv.FormatInt(n, 10) }
