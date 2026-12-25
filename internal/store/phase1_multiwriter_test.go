//go:build duckdb_arrow

package store

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"math"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	"github.com/redis/go-redis/v9"

	"github.com/novirmor/obsd/internal/config"
	"github.com/novirmor/obsd/internal/model"
)

func TestFlushSettlesAmbiguousAndConflictCommitsImmediately(t *testing.T) {
	t.Run("ambiguous_landed_commit_resolves_on_retry_without_duplication", func(t *testing.T) {
		st := openTestStore(t)
		ctx := t.Context()
		b := Batch{SampleTenant: "t1", Bytes: 40, Samples: []MetricPoint{{SeriesID: 11, T: 1000, V: 42}}}
		if err := st.Append(SignalMetrics, &b); err != nil {
			t.Fatal(err)
		}
		flushCommitted = func(_ error) error {
			return errors.New("simulated connection drop after commit")
		}
		err := st.Flush(ctx)
		flushCommitted = nil
		if err == nil {
			t.Fatal("expected ambiguous commit error on first Flush")
		}
		if err := st.Flush(ctx); err != nil {
			t.Fatalf("second Flush failed to resolve ambiguous commit: %v", err)
		}
		st.mu.Lock()
		committing, unresolved := st.committing, st.unresolved
		st.mu.Unlock()
		if committing || unresolved != nil {
			t.Fatalf("committing=%v unresolved=%v, want false/nil", committing, unresolved)
		}
		var n int
		if err := st.DB.QueryRowContext(ctx, "SELECT count(*) FROM lake.metrics_samples").Scan(&n); err != nil || n != 1 {
			t.Fatalf("lake rows = %d (err=%v), want 1", n, err)
		}
	})

	t.Run("conflict_clears_committing_and_retries_once", func(t *testing.T) {
		st := openTestStore(t)
		ctx := t.Context()
		b := Batch{SampleTenant: "t1", Bytes: 40, Samples: []MetricPoint{{SeriesID: 22, T: 2000, V: 99}}}
		if err := st.Append(SignalMetrics, &b); err != nil {
			t.Fatal(err)
		}
		var attempts atomic.Int64
		flushBeforeCommit = func(tx *sql.Tx) error {
			if attempts.Add(1) == 1 {
				_ = tx.Rollback()
				return errors.New("TransactionContext Error: Failed to commit DuckLake transaction. Transaction conflict")
			}
			return tx.Commit()
		}
		t.Cleanup(func() { flushBeforeCommit = nil })

		if err := st.Flush(ctx); err != nil {
			t.Fatalf("Flush conflict retry failed: %v", err)
		}
		if got := attempts.Load(); got != 2 {
			t.Fatalf("attempts = %d, want 2", got)
		}
		if got := st.FlushConflicts(); got != 1 {
			t.Fatalf("FlushConflicts() = %d, want 1", got)
		}
		st.mu.Lock()
		committing := st.committing
		st.mu.Unlock()
		if committing {
			t.Fatal("committing stayed true after conflict retry")
		}
		var n int
		if err := st.DB.QueryRowContext(ctx, "SELECT count(*) FROM lake.metrics_samples").Scan(&n); err != nil || n != 1 {
			t.Fatalf("lake rows = %d (err=%v), want 1", n, err)
		}
	})
}

func TestRedisMaintenanceLeaseElectionAndFailover(t *testing.T) {
	mr := miniredis.RunT(t)
	ctx := t.Context()

	s1 := openTestStore(t)
	s2 := openTestStore(t)
	c1 := redis.NewClient(&redis.Options{Addr: mr.Addr()})
	c2 := redis.NewClient(&redis.Options{Addr: mr.Addr()})
	t.Cleanup(func() {
		_ = c1.Close()
		_ = c2.Close()
	})
	s1.EnableRedisMaintenanceLease(c1)
	s2.EnableRedisMaintenanceLease(c2)

	var runs1, runs2 int
	ran, err := s1.TryRunMaintenance(ctx, 5*time.Minute, func(context.Context) error {
		runs1++
		return nil
	})
	if err != nil || !ran || runs1 != 1 {
		t.Fatalf("s1 first run: ran=%v err=%v runs1=%d", ran, err, runs1)
	}
	// Key must carry NO TTL so volatile-lru cache eviction never drops it.
	if ttl := mr.TTL(redisCompactLeaderKey); ttl != 0 {
		t.Fatalf("obsd:compact:leader has TTL %v, want 0 (no EXPIRE)", ttl)
	}

	// s2 sees s1's active lease and skips without error.
	ran, err = s2.TryRunMaintenance(ctx, 5*time.Minute, func(context.Context) error {
		runs2++
		return nil
	})
	if err != nil || ran || runs2 != 0 {
		t.Fatalf("s2 while s1 holds lease: ran=%v err=%v runs2=%d", ran, err, runs2)
	}

	// Advance Valkey's server clock past the 5m hold window: s2 takes over on crash!
	mr.SetTime(time.Now().Add(6 * time.Minute))
	ran, err = s2.TryRunMaintenance(ctx, 5*time.Minute, func(context.Context) error {
		runs2++
		return nil
	})
	if err != nil || !ran || runs2 != 1 {
		t.Fatalf("s2 after lease expiry: ran=%v err=%v runs2=%d", ran, err, runs2)
	}

	// Clean Close() by the current leader releases the lease immediately.
	if err := s2.Close(ctx); err != nil {
		t.Fatal(err)
	}
	ran, err = s1.TryRunMaintenance(ctx, time.Minute, func(context.Context) error {
		runs1++
		return nil
	})
	if err != nil || !ran || runs1 != 2 {
		t.Fatalf("s1 after s2 Close(): ran=%v err=%v runs1=%d", ran, err, runs1)
	}
}

func newServeHotServer(t *testing.T, st *Store, onRequest func()) *httptest.Server {
	t.Helper()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if onRequest != nil {
			onRequest()
		}
		q := r.URL.Query()
		v, _ := strconv.ParseInt(q.Get("version"), 10, 64)
		from := int64(math.MinInt64)
		if fs := q.Get("from"); fs != "" {
			from, _ = strconv.ParseInt(fs, 10, 64)
		}
		var f RemoteFilter
		_ = json.NewDecoder(r.Body).Decode(&f)
		w.Header().Set("Content-Type", hotContentType)
		if _, err := st.ServeHot(r.Context(), w, q.Get("table"), v, from, f); err != nil {
			http.Error(w, err.Error(), http.StatusInternalServerError)
		}
	}))
	t.Cleanup(srv.Close)
	return srv
}

func openSharedSQLiteRoleStore(t *testing.T, dataDir, catPath string, roles []string, remotes string, hotTimeout string) *Store {
	t.Helper()
	t.Setenv("OBSD_WAL_DIR", "off")
	t.Setenv("OBSD_INGESTER_URLS", remotes)
	t.Setenv("OBSD_HOT_READ_TIMEOUT", hotTimeout)
	cfg, err := config.LoadPreset("small")
	if err != nil {
		t.Fatal(err)
	}
	cfg.Roles = roles
	cfg.Storage.LocalDataPath = dataDir
	cfg.Storage.Catalog.Type = "sqlite"
	cfg.Storage.Catalog.DSN = catPath
	st, err := Open(context.Background(), cfg, slog.New(slog.NewTextHandler(io.Discard, nil)))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = st.Close(context.Background()) })
	return st
}

// Proves that a querier fetches hot rows from multiple ingesters in parallel
// (3-party rendezvous barrier) and enforces OBSD_HOT_READ_TIMEOUT without
// leaking temporary tables when one peer fails.
func TestParallelRemoteHotFanOutAndTimeout(t *testing.T) {
	root := t.TempDir()
	dataDir := filepath.Join(root, "data")
	catPath := filepath.Join(root, "cat.sqlite")
	ctx := t.Context()

	// Create 3 independent ingesters sharing one SQLite DuckLake catalog.
	ing := make([]*Store, 3)
	for i := range ing {
		ing[i] = openSharedSQLiteRoleStore(t, dataDir, catPath, []string{"ingest"}, "", "2s")
	}

	// Flush 1 row to the lake from ingester 0, then leave 1 unflushed hot row on each of the 3 ingesters.
	b0 := &Batch{}
	b0.Add(Logs, LogRow(logRec(0, model.Labels{{Name: "app", Value: "svc"}}, nil)))
	if err := ing[0].Append(SignalLogs, b0); err != nil {
		t.Fatal(err)
	}
	if err := ing[0].Flush(ctx); err != nil {
		t.Fatal(err)
	}
	for i := range ing {
		bh := &Batch{}
		bh.Add(Logs, LogRow(logRec(10+i, model.Labels{{Name: "app", Value: "svc"}}, nil)))
		if err := ing[i].Append(SignalLogs, bh); err != nil {
			t.Fatal(err)
		}
	}

	// 3-party barrier: only releases once all 3 ingesters have an in-flight /internal/v1/hot call at once!
	var arrived atomic.Int32
	allArrived := make(chan struct{})
	var closeOnce sync.Once
	srvs := make([]string, 3)
	for i := range ing {
		s := newServeHotServer(t, ing[i], func() {
			if arrived.Add(1) >= 3 {
				closeOnce.Do(func() { close(allArrived) })
			}
			select {
			case <-allArrived:
			case <-time.After(1500 * time.Millisecond):
			}
		})
		srvs[i] = s.URL
	}

	q := openSharedSQLiteRoleStore(t, dataDir, catPath, []string{"query"}, strings.Join(srvs, ","), "1s")
	sn, err := q.Acquire(ctx, SignalLogs)
	if err != nil {
		t.Fatal(err)
	}
	var count int
	if err := q.DB.QueryRowContext(ctx, "SELECT count(*) FROM "+sn.From(ctx, Logs).String()).Scan(&count); err != nil {
		sn.Release()
		t.Fatalf("parallel hot query failed (sequential fan-out would time out on 3-party barrier): %v", err)
	}
	sn.Release()
	if count != 4 {
		t.Fatalf("merged lake + 3 hot ingesters count = %d, want 4", count)
	}

	// Timeout & no-leak check: replace peer #3 with a stalled handler exceeding OBSD_HOT_READ_TIMEOUT=60ms.
	unblockStalled := make(chan struct{})
	stalled := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.Copy(io.Discard, r.Body)
		select {
		case <-r.Context().Done():
		case <-unblockStalled:
		}
	}))
	t.Cleanup(func() {
		close(unblockStalled)
		stalled.CloseClientConnections()
		stalled.Close()
	})

	fast0 := newServeHotServer(t, ing[0], nil)
	fast1 := newServeHotServer(t, ing[1], nil)
	qTimeout := openSharedSQLiteRoleStore(t, dataDir, catPath, []string{"query"}, strings.Join([]string{fast0.URL, fast1.URL, stalled.URL}, ","), "60ms")

	t0 := time.Now()
	sn2, err := qTimeout.Acquire(ctx, SignalLogs)
	if err != nil {
		t.Fatal(err)
	}
	err = qTimeout.DB.QueryRowContext(ctx, "SELECT count(*) FROM "+sn2.From(ctx, Logs).String()).Scan(&count)
	sn2.Release()
	elapsed := time.Since(t0)
	if err == nil {
		t.Fatal("expected stalled peer to fail hot read")
	}
	if elapsed > 2*time.Second {
		t.Fatalf("timeout took %v, want ~60ms (well below 2s)", elapsed)
	}
	var leaked int
	if err := qTimeout.DB.QueryRowContext(ctx, "SELECT count(*) FROM duckdb_tables() WHERE table_name LIKE 'remote_hot_%'").Scan(&leaked); err != nil || leaked != 0 {
		t.Fatalf("leaked remote_hot_* tables after partial failure = %d (err=%v), want 0", leaked, err)
	}
}
