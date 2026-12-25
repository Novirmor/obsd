//go:build duckdb_arrow

package store

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"path/filepath"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	"github.com/redis/go-redis/v9"

	"github.com/novirmor/obsd/internal/config"
	"github.com/novirmor/obsd/internal/model"
)

func openPhase3RoleStore(t *testing.T, dataDir, catPath string, roles []string, nodeID string, extraEnv map[string]string) *Store {
	t.Helper()
	t.Setenv("OBSD_WAL_DIR", "off")
	t.Setenv("OBSD_NODE_ID", nodeID)
	t.Setenv("OBSD_LEASE_HEARTBEAT", "100ms")
	t.Setenv("OBSD_LEASE_TTL", "1s")
	for k, v := range extraEnv {
		t.Setenv(k, v)
	}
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

func TestRedisWALWriteCompressionAndCleanup(t *testing.T) {
	mr := miniredis.RunT(t)
	rc := redis.NewClient(&redis.Options{Addr: mr.Addr()})
	t.Cleanup(func() { _ = rc.Close() })

	root := t.TempDir()
	ctx := t.Context()
	st := openPhase3RoleStore(t, filepath.Join(root, "data"), filepath.Join(root, "cat.sqlite"),
		[]string{"ingest"}, "ing-wal-1", map[string]string{"OBSD_WAL_BACKEND": "redis"})
	if err := st.EnableRedisWAL(ctx, rc); err != nil {
		t.Fatalf("EnableRedisWAL: %v", err)
	}
	// Stop background takeover watcher for deterministic key inspection.
	st.stopTakeover()

	ts := time.Date(2026, 12, 1, 10, 0, 0, 0, time.UTC)
	bm := &Batch{
		SampleTenant: "t1",
		Bytes:        64,
		Samples:      []MetricPoint{{SeriesID: 101, T: ts.UnixMilli(), V: 7.5}},
	}
	bm.Add(MetricsSeries, SeriesRow("t1", Day(ts), 101, "up", model.Labels{{Name: "__name__", Value: "up"}}))
	if err := st.Append(SignalMetrics, bm); err != nil {
		t.Fatal(err)
	}
	bl := &Batch{}
	bl.Add(Logs, LogRow(logRec(10, model.Labels{{Name: "app", Value: "api"}}, nil)))
	if err := st.Append(SignalLogs, bl); err != nil {
		t.Fatal(err)
	}
	bt := &Batch{}
	bt.Add(Spans, SpanRow(&SpanRecord{
		Tenant: "t1", TraceID: "0102030405060708090a0b0c0d0e0f10", SpanID: "0102030405060708",
		ServiceName: "api", Name: "GET /", Start: ts, End: ts.Add(time.Millisecond),
	}))
	if err := st.Append(SignalTraces, bt); err != nil {
		t.Fatal(err)
	}

	segsKey := redisWALSegsKey("ing-wal-1")
	members, err := rc.SMembers(ctx, segsKey).Result()
	if err != nil || len(members) != 3 {
		t.Fatalf("segs members = %v (err=%v), want 3", members, err)
	}
	if ttl := mr.TTL(segsKey); ttl != 0 {
		t.Fatalf("segsKey TTL = %v, want 0 (no-TTL)", ttl)
	}

	tables := map[string]*Table{}
	for _, sig := range []string{SignalMetrics, SignalLogs, SignalTraces} {
		for _, tb := range SignalTables(sig) {
			tables[tb.Name] = tb
		}
	}

	var decodedTotal int
	for _, sig := range []string{SignalMetrics, SignalLogs, SignalTraces} {
		sb := st.signals[sig]
		sb.mu.Lock()
		seg := sb.cur.walSegs[0]
		sb.mu.Unlock()

		segKey := redisWALSegKey("ing-wal-1", sig, seg)
		if ttl := mr.TTL(segKey); ttl != 0 {
			t.Fatalf("%s TTL = %v, want 0 (no-TTL)", segKey, ttl)
		}
		raw, err := rc.LRange(ctx, segKey, 0, -1).Result()
		if err != nil || len(raw) == 0 {
			t.Fatalf("LRange(%s) = %d (err=%v), want >0", segKey, len(raw), err)
		}
		frame := []byte(raw[0])
		if frame[0] != redisWALCodecS2 {
			t.Fatalf("codec byte = %d, want %d (S2)", frame[0], redisWALCodecS2)
		}
		batches, err := decodeRedisWALFrame(frame, tables)
		if err != nil {
			t.Fatalf("decodeRedisWALFrame(%s): %v", sig, err)
		}
		decodedTotal += len(batches)

		// Corrupting one byte must trigger CRC-32C mismatch.
		corrupt := append([]byte(nil), frame...)
		corrupt[len(corrupt)-1] ^= 0xff
		if _, err := decodeRedisWALFrame(corrupt, tables); err == nil {
			t.Fatalf("expected CRC-32C error on corrupted %s frame", sig)
		}
	}
	if decodedTotal != 3 {
		t.Fatalf("decodedTotal = %d, want 3", decodedTotal)
	}

	if err := st.Flush(ctx); err != nil {
		t.Fatalf("Flush: %v", err)
	}
	after, err := rc.SMembers(ctx, segsKey).Result()
	if err != nil || len(after) != 0 {
		t.Fatalf("segs after Flush = %v (err=%v), want empty", after, err)
	}
}

func TestOrphanWALTakeoverExactOnce(t *testing.T) {
	mr := miniredis.RunT(t)
	rc := redis.NewClient(&redis.Options{Addr: mr.Addr()})
	t.Cleanup(func() { _ = rc.Close() })

	root := t.TempDir()
	dataDir := filepath.Join(root, "data")
	catPath := filepath.Join(root, "cat.sqlite")
	ctx := t.Context()

	ing1 := openPhase3RoleStore(t, dataDir, catPath, []string{"ingest"}, "ing-dead",
		map[string]string{"OBSD_WAL_BACKEND": "redis", "OBSD_ADVERTISE_URL": "http://127.0.0.1:19001"})
	if err := ing1.EnableRedisCluster(ctx, rc); err != nil {
		t.Fatal(err)
	}
	if err := ing1.EnableRedisWAL(ctx, rc); err != nil {
		t.Fatal(err)
	}
	ing1.stopTakeover()

	ts := time.Date(2026, 12, 1, 10, 0, 0, 0, time.UTC)
	bm := &Batch{
		SampleTenant: "t1",
		Bytes:        128,
		Samples: []MetricPoint{
			{SeriesID: 201, T: ts.UnixMilli(), V: 11},
			{SeriesID: 201, T: ts.Add(time.Second).UnixMilli(), V: 22},
		},
	}
	bm.Add(MetricsSeries, SeriesRow("t1", Day(ts), 201, "req_total", model.Labels{{Name: "__name__", Value: "req_total"}}))
	if err := ing1.Append(SignalMetrics, bm); err != nil {
		t.Fatal(err)
	}
	bl := &Batch{}
	bl.Add(Logs, LogRow(logRec(20, model.Labels{{Name: "app", Value: "auth"}}, nil)))
	bl.Add(Logs, LogRow(logRec(21, model.Labels{{Name: "app", Value: "auth"}}, nil)))
	if err := ing1.Append(SignalLogs, bl); err != nil {
		t.Fatal(err)
	}
	bt := &Batch{}
	bt.Add(Spans, SpanRow(&SpanRecord{
		Tenant: "t1", TraceID: "1102030405060708090a0b0c0d0e0f10", SpanID: "1102030405060708",
		ServiceName: "auth", Name: "op1", Start: ts, End: ts.Add(time.Millisecond),
	}))
	bt.Add(Spans, SpanRow(&SpanRecord{
		Tenant: "t1", TraceID: "2102030405060708090a0b0c0d0e0f10", SpanID: "2102030405060708",
		ServiceName: "auth", Name: "op2", Start: ts, End: ts.Add(2 * time.Millisecond),
	}))
	if err := ing1.Append(SignalTraces, bt); err != nil {
		t.Fatal(err)
	}

	// Simulate hard crash (SIGKILL): stop cluster heartbeat without deregistering or flushing.
	ing1.stopCluster(ctx, false)
	mr.SetTime(time.Now().Add(3 * time.Second))

	ing2 := openPhase3RoleStore(t, dataDir, catPath, []string{"ingest"}, "ing-survivor",
		map[string]string{"OBSD_WAL_BACKEND": "redis", "OBSD_ADVERTISE_URL": "http://127.0.0.1:19002"})
	if err := ing2.EnableRedisCluster(ctx, rc); err != nil {
		t.Fatal(err)
	}
	if err := ing2.EnableRedisWAL(ctx, rc); err != nil {
		t.Fatal(err)
	}
	ing2.stopTakeover()

	ok, err := ing2.TakeoverOrphanOnce(ctx)
	if err != nil || !ok {
		t.Fatalf("TakeoverOrphanOnce = (%v, %v), want (true, nil)", ok, err)
	}

	// Second call must be a no-op (exact-once, zero duplicates).
	ok2, err := ing2.TakeoverOrphanOnce(ctx)
	if err != nil || ok2 {
		t.Fatalf("second TakeoverOrphanOnce = (%v, %v), want (false, nil)", ok2, err)
	}

	var samples, series, logs, spans int
	if err := ing2.DB.QueryRowContext(ctx, "SELECT count(*) FROM lake.metrics_samples").Scan(&samples); err != nil || samples != 2 {
		t.Fatalf("metrics_samples = %d (err=%v), want 2", samples, err)
	}
	if err := ing2.DB.QueryRowContext(ctx, "SELECT count(*) FROM lake.metrics_series").Scan(&series); err != nil || series != 1 {
		t.Fatalf("metrics_series = %d (err=%v), want 1", series, err)
	}
	if err := ing2.DB.QueryRowContext(ctx, "SELECT count(*) FROM lake.logs").Scan(&logs); err != nil || logs != 2 {
		t.Fatalf("logs = %d (err=%v), want 2", logs, err)
	}
	if err := ing2.DB.QueryRowContext(ctx, "SELECT count(*) FROM lake.spans").Scan(&spans); err != nil || spans != 2 {
		t.Fatalf("spans = %d (err=%v), want 2", spans, err)
	}

	okCnt, errCnt, rowsBySig := ing2.TakeoverStats()
	if okCnt != 1 || errCnt != 0 || rowsBySig[SignalMetrics] != 3 || rowsBySig[SignalLogs] != 2 || rowsBySig[SignalTraces] != 2 {
		t.Fatalf("TakeoverStats = (%d, %d, %v), want (1, 0, {metrics:3 logs:2 traces:2})", okCnt, errCnt, rowsBySig)
	}
	if rem, _ := rc.SMembers(ctx, redisWALSegsKey("ing-dead")).Result(); len(rem) != 0 {
		t.Fatalf("dead node segs still present: %v", rem)
	}
	if _, err := rc.HGet(ctx, redisIngestersKey, "ing-dead").Result(); !errors.Is(err, redis.Nil) {
		t.Fatalf("dead node still in obsd:ingesters: err=%v", err)
	}
}

func TestQuerierWaitAndRetryOnTakeoverAndPartialFallback(t *testing.T) {
	mr := miniredis.RunT(t)
	rc := redis.NewClient(&redis.Options{Addr: mr.Addr()})
	t.Cleanup(func() { _ = rc.Close() })

	root := t.TempDir()
	dataDir := filepath.Join(root, "data")
	catPath := filepath.Join(root, "cat.sqlite")
	ctx := t.Context()

	ing1 := openPhase3RoleStore(t, dataDir, catPath, []string{"ingest"}, "ing-dead-q",
		map[string]string{"OBSD_WAL_BACKEND": "redis", "OBSD_ADVERTISE_URL": "http://127.0.0.1:1"})
	if err := ing1.EnableRedisCluster(ctx, rc); err != nil {
		t.Fatal(err)
	}
	if err := ing1.EnableRedisWAL(ctx, rc); err != nil {
		t.Fatal(err)
	}
	ing1.stopTakeover()

	// Flush 1 row to the lake, then leave 1 row only in WAL/hot buffer.
	b0 := &Batch{}
	b0.Add(Logs, LogRow(logRec(1, model.Labels{{Name: "app", Value: "web"}}, nil)))
	if err := ing1.Append(SignalLogs, b0); err != nil {
		t.Fatal(err)
	}
	if err := ing1.Flush(ctx); err != nil {
		t.Fatal(err)
	}
	b1 := &Batch{}
	b1.Add(Logs, LogRow(logRec(2, model.Labels{{Name: "app", Value: "web"}}, nil)))
	if err := ing1.Append(SignalLogs, b1); err != nil {
		t.Fatal(err)
	}

	ing1.stopCluster(ctx, false)
	mr.SetTime(time.Now().Add(3 * time.Second))

	ing2 := openPhase3RoleStore(t, dataDir, catPath, []string{"ingest"}, "ing-rec-q",
		map[string]string{"OBSD_WAL_BACKEND": "redis", "OBSD_ADVERTISE_URL": "http://127.0.0.1:1"})
	if err := ing2.EnableRedisCluster(ctx, rc); err != nil {
		t.Fatal(err)
	}
	if err := ing2.EnableRedisWAL(ctx, rc); err != nil {
		t.Fatal(err)
	}
	ing2.stopTakeover()
	// Deregister ing2 so only ing1 (dead, unreachable) is in obsd:ingesters.
	ing2.stopCluster(ctx, true)

	// Case A: Querier waits during OBSD_HOT_READ_WAIT, ing2 takes over after 100ms -> complete 2 rows, no warning.
	qWait := openPhase3RoleStore(t, dataDir, catPath, []string{"query"}, "q-wait",
		map[string]string{"OBSD_HOT_READ_WAIT": "2s", "OBSD_HOT_READ_STRICT": "off", "OBSD_HOT_READ_TIMEOUT": "100ms"})
	if err := qWait.EnableRedisCluster(ctx, rc); err != nil {
		t.Fatal(err)
	}

	takeoverDone := make(chan error, 1)
	go func() {
		time.Sleep(100 * time.Millisecond)
		_, err := ing2.TakeoverOrphanOnce(ctx)
		takeoverDone <- err
	}()

	sn, err := qWait.Acquire(ctx, SignalLogs)
	if err != nil {
		t.Fatalf("qWait.Acquire: %v", err)
	}
	var count int
	if err := qWait.DB.QueryRowContext(ctx, "SELECT count(*) FROM "+sn.From(ctx, Logs).String()).Scan(&count); err != nil {
		sn.Release()
		t.Fatalf("qWait query: %v", err)
	}
	warnings := sn.Warnings()
	sn.Release()
	if err := <-takeoverDone; err != nil {
		t.Fatalf("takeover goroutine: %v", err)
	}
	if count != 2 {
		t.Fatalf("qWait count = %d, want 2 (1 lake + 1 recovered WAL)", count)
	}
	if len(warnings) != 0 {
		t.Fatalf("qWait warnings = %v, want none", warnings)
	}
	if retries, partial := qWait.HotReadStats(); retries == 0 || partial != 0 {
		t.Fatalf("qWait HotReadStats = (retries=%d, partial=%d), want retries>0, partial=0", retries, partial)
	}

	// Case B: Dead ingester stays unreachable past OBSD_HOT_READ_WAIT=100ms.
	deadReg, _ := json.Marshal(IngesterEntry{
		URL: "http://127.0.0.1:1", State: clusterStateActive, BeatMs: 1,
	})
	_ = rc.HSet(ctx, redisIngestersKey, "ing-still-dead", string(deadReg)).Err()

	qPartial := openPhase3RoleStore(t, dataDir, catPath, []string{"query"}, "q-partial",
		map[string]string{"OBSD_HOT_READ_WAIT": "100ms", "OBSD_HOT_READ_STRICT": "off", "OBSD_HOT_READ_TIMEOUT": "40ms"})
	if err := qPartial.EnableRedisCluster(ctx, rc); err != nil {
		t.Fatal(err)
	}
	snP, err := qPartial.Acquire(ctx, SignalLogs)
	if err != nil {
		t.Fatalf("qPartial.Acquire: %v", err)
	}
	var countP int
	if err := qPartial.DB.QueryRowContext(ctx, "SELECT count(*) FROM "+snP.From(ctx, Logs).String()).Scan(&countP); err != nil {
		snP.Release()
		t.Fatalf("qPartial query: %v", err)
	}
	warnP := snP.Warnings()
	snP.Release()
	if countP != 2 || len(warnP) == 0 {
		t.Fatalf("qPartial count=%d warnings=%v, want count=2 and non-empty warning", countP, warnP)
	}
	if _, partial := qPartial.HotReadStats(); partial != 1 {
		t.Fatalf("qPartial partial=%d, want 1", partial)
	}

	qStrict := openPhase3RoleStore(t, dataDir, catPath, []string{"query"}, "q-strict",
		map[string]string{"OBSD_HOT_READ_WAIT": "100ms", "OBSD_HOT_READ_STRICT": "on", "OBSD_HOT_READ_TIMEOUT": "40ms"})
	if err := qStrict.EnableRedisCluster(ctx, rc); err != nil {
		t.Fatal(err)
	}
	snS, err := qStrict.Acquire(ctx, SignalLogs)
	if err == nil {
		var countS int
		err = qStrict.DB.QueryRowContext(ctx, "SELECT count(*) FROM "+snS.From(ctx, Logs).String()).Scan(&countS)
		snS.Release()
	}
	if err == nil {
		t.Fatal("qStrict expected error when OBSD_HOT_READ_STRICT=on and peer unreachable")
	}
}

func TestEnableRedisWALReplacesLocalWAL(t *testing.T) {
	mr := miniredis.RunT(t)
	rc := redis.NewClient(&redis.Options{Addr: mr.Addr()})
	t.Cleanup(func() { _ = rc.Close() })

	root := t.TempDir()
	ctx := t.Context()
	// Start with a real local WAL directory (not "off"), matching split mode
	// before EnableRedisWAL switches to Valkey.
	t.Setenv("OBSD_WAL_DIR", filepath.Join(root, "wal"))
	t.Setenv("OBSD_WAL_BACKEND", "redis")
	t.Setenv("OBSD_NODE_ID", "ing-local-to-redis")
	cfg, err := config.LoadPreset("small")
	if err != nil {
		t.Fatal(err)
	}
	cfg.Roles = []string{"ingest"}
	cfg.Storage.LocalDataPath = filepath.Join(root, "data")
	cfg.Storage.Catalog.Type = "sqlite"
	cfg.Storage.Catalog.DSN = filepath.Join(root, "cat.sqlite")
	st, err := Open(ctx, cfg, slog.New(slog.NewTextHandler(io.Discard, nil)))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = st.Close(context.Background()) })

	if err := st.EnableRedisWAL(ctx, rc); err != nil {
		t.Fatalf("EnableRedisWAL: %v", err)
	}
	st.stopTakeover()

	bl := &Batch{}
	bl.Add(Logs, LogRow(logRec(1, model.Labels{{Name: "app", Value: "api"}}, nil)))
	if err := st.Append(SignalLogs, bl); err != nil {
		t.Fatalf("Append after EnableRedisWAL (must not hit closed local WAL): %v", err)
	}
	if members, err := rc.SMembers(ctx, redisWALSegsKey("ing-local-to-redis")).Result(); err != nil || len(members) != 1 {
		t.Fatalf("segs = %v (err=%v), want 1", members, err)
	}
	if err := st.Flush(ctx); err != nil {
		t.Fatalf("Flush: %v", err)
	}
	if members, err := rc.SMembers(ctx, redisWALSegsKey("ing-local-to-redis")).Result(); err != nil || len(members) != 0 {
		t.Fatalf("segs after Flush = %v (err=%v), want empty", members, err)
	}
}
