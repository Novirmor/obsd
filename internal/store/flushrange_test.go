package store

import (
	"context"
	"errors"
	"strings"
	"testing"

	"github.com/novirmor/obsd/internal/model"
)

// A failure in one range must roll back the whole tagged DuckLake
// transaction; a retry without new writes commits exactly one snapshot
// containing every row. The snapshot pinned before the flush keeps reading
// the generation from the hot buffer.
func TestOversizedLogFlushRollsBackAndRetries(t *testing.T) {
	st := openTestStore(t)
	ctx := context.Background()
	st.cfg.Ingest.HotMaxBytes = 1024 // split above 4 KiB; ranges aim at 2 KiB

	var b Batch
	for i := 0; i < 6; i++ {
		ls := model.Labels{{Name: "app", Value: "range"}, {Name: "i", Value: string(rune('a' + i))}}
		r := logRec(i, ls, model.Labels{{Name: "k", Value: "v"}})
		r.Body = strings.Repeat("x", 4096) + string(rune('a'+i))
		b.Add(Logs, LogRow(r))
	}
	b.Bytes = 6 * 4096
	if err := st.Append(SignalLogs, &b); err != nil {
		t.Fatal(err)
	}
	// Pin a view before the flush: it must still see the hot generation
	// after the commit.
	sn, err := st.Acquire(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer sn.Release()
	var pre int64
	if err := st.DB.QueryRowContext(ctx, currentSnapshotSQL).Scan(&pre); err != nil {
		t.Fatal(err)
	}

	calls := 0
	flushRangeHook = func(*Table, int64, int64) error {
		calls++
		if calls == 2 {
			return errors.New("injected range failure")
		}
		return nil
	}
	t.Cleanup(func() { flushRangeHook = nil })
	if err := st.Flush(ctx); err == nil || !strings.Contains(err.Error(), "injected range failure") {
		t.Fatalf("Flush = %v, want the injected range failure", err)
	}
	if calls < 2 {
		t.Fatalf("range hook called %d times, want at least 2", calls)
	}
	var afterFail int64
	if err := st.DB.QueryRowContext(ctx, currentSnapshotSQL).Scan(&afterFail); err != nil {
		t.Fatal(err)
	}
	if afterFail != pre {
		t.Fatalf("snapshot after rollback = %d, want %d", afterFail, pre)
	}
	var lakeRows int
	if err := st.DB.QueryRowContext(ctx, "SELECT count(*) FROM lake.logs").Scan(&lakeRows); err != nil {
		t.Fatal(err)
	}
	if lakeRows != 0 {
		t.Fatalf("lake rows after rollback = %d, want 0", lakeRows)
	}

	flushRangeHook = nil
	if err := st.Flush(ctx); err != nil {
		t.Fatal(err)
	}
	var afterRetry int64
	if err := st.DB.QueryRowContext(ctx, currentSnapshotSQL).Scan(&afterRetry); err != nil {
		t.Fatal(err)
	}
	if afterRetry != pre+1 {
		t.Fatalf("snapshot after retry = %d, want %d (one commit)", afterRetry, pre+1)
	}
	var rows, bodies int
	if err := st.DB.QueryRowContext(ctx, "SELECT count(*), count(DISTINCT body) FROM lake.logs").Scan(&rows, &bodies); err != nil {
		t.Fatal(err)
	}
	if rows != 6 || bodies != 6 {
		t.Fatalf("lake rows=%d distinct bodies=%d, want 6/6", rows, bodies)
	}
	// The pre-flush snapshot still reads the generation from hot.
	var visible int
	if err := st.DB.QueryRowContext(ctx, "SELECT count(*) FROM "+sn.From(ctx, Logs).String()).Scan(&visible); err != nil {
		t.Fatal(err)
	}
	if visible != 6 {
		t.Fatalf("pinned view rows = %d, want 6", visible)
	}
}

// A normal-size log generation keeps the single INSERT: the split must not
// change the Parquet layout of ordinary workloads.
func TestNormalLogFlushDoesNotSplit(t *testing.T) {
	st := openTestStore(t)
	ctx := context.Background()
	st.cfg.Ingest.HotMaxBytes = 1 << 20
	var b Batch
	for i := 0; i < 100; i++ {
		b.Add(Logs, LogRow(logRec(i, model.Labels{{Name: "app", Value: "one"}}, model.Labels{})))
	}
	b.Bytes = 100 * 100 // far below 4x the hot target
	if err := st.Append(SignalLogs, &b); err != nil {
		t.Fatal(err)
	}
	calls := 0
	flushRangeHook = func(*Table, int64, int64) error {
		calls++
		return nil
	}
	t.Cleanup(func() { flushRangeHook = nil })
	if err := st.Flush(ctx); err != nil {
		t.Fatal(err)
	}
	if calls != 0 {
		t.Fatalf("normal flush used %d ranges, want the single INSERT", calls)
	}
}
