//go:build duckdb_arrow

package store

import (
	"path/filepath"
	"slices"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	"github.com/redis/go-redis/v9"

	"github.com/novirmor/obsd/internal/model"
)

func TestRedisClusterRegistryLifecycleAndOrphanDetection(t *testing.T) {
	mr := miniredis.RunT(t)
	ctx := t.Context()

	t.Setenv("OBSD_NODE_ID", "ing-node-1")
	t.Setenv("OBSD_ADVERTISE_URL", "http://10.0.0.11:9090/")
	t.Setenv("OBSD_LEASE_HEARTBEAT", "100ms")
	t.Setenv("OBSD_LEASE_TTL", "500ms")

	root := t.TempDir()
	st := openSharedSQLiteRoleStore(t, filepath.Join(root, "data"), filepath.Join(root, "cat.sqlite"), []string{"ingest"}, "", "2s")
	c := redis.NewClient(&redis.Options{Addr: mr.Addr()})
	t.Cleanup(func() { _ = c.Close() })

	if err := st.EnableRedisCluster(ctx, c); err != nil {
		t.Fatal(err)
	}
	if ttl := mr.TTL(redisIngestersKey); ttl != 0 {
		t.Fatalf("obsd:ingesters TTL = %v, want 0 (no EXPIRE)", ttl)
	}

	counts := st.ClusterIngesterCounts(ctx)
	if counts[clusterStateActive] != 1 || counts[clusterStateDraining] != 0 || counts[clusterStateOrphaned] != 0 {
		t.Fatalf("initial counts = %+v, want active=1 draining=0 orphaned=0", counts)
	}

	st.BeginDrain(ctx)
	counts = st.ClusterIngesterCounts(ctx)
	if counts[clusterStateDraining] != 1 || counts[clusterStateActive] != 0 {
		t.Fatalf("draining counts = %+v, want draining=1 active=0", counts)
	}

	// Stop heartbeat loop without deregistering (simulates crash / freeze),
	// then advance Valkey server time past OBSD_LEASE_TTL.
	st.stopCluster(ctx, false)
	mr.SetTime(time.Now().Add(2 * time.Second))
	counts = st.ClusterIngesterCounts(ctx)
	if counts[clusterStateOrphaned] != 1 {
		t.Fatalf("orphaned counts = %+v, want orphaned=1", counts)
	}

	// Re-registering and closing cleanly removes the entry from obsd:ingesters.
	if err := st.EnableRedisCluster(ctx, c); err != nil {
		t.Fatal(err)
	}
	if err := st.Close(ctx); err != nil {
		t.Fatal(err)
	}
	counts = st.ClusterIngesterCounts(ctx)
	if counts[clusterStateActive] != 0 || counts[clusterStateDraining] != 0 || counts[clusterStateOrphaned] != 0 {
		t.Fatalf("after clean Close() counts = %+v, want all zero", counts)
	}
}

func TestDynamicQuerierDiscoveryViaValkey(t *testing.T) {
	mr := miniredis.RunT(t)
	ctx := t.Context()
	root := t.TempDir()
	dataDir := filepath.Join(root, "data")
	catPath := filepath.Join(root, "cat.sqlite")

	// Start 2 ingesters sharing a SQLite catalog, and advertise their httptest URLs in Valkey.
	i1 := openSharedSQLiteRoleStore(t, dataDir, catPath, []string{"ingest"}, "", "2s")
	i2 := openSharedSQLiteRoleStore(t, dataDir, catPath, []string{"ingest"}, "", "2s")
	srv1 := newServeHotServer(t, i1, nil)
	srv2 := newServeHotServer(t, i2, nil)

	i1.advertiseURL, i2.advertiseURL = srv1.URL, srv2.URL
	c1 := redis.NewClient(&redis.Options{Addr: mr.Addr()})
	c2 := redis.NewClient(&redis.Options{Addr: mr.Addr()})
	cq := redis.NewClient(&redis.Options{Addr: mr.Addr()})
	t.Cleanup(func() {
		_ = c1.Close()
		_ = c2.Close()
		_ = cq.Close()
	})
	if err := i1.EnableRedisCluster(ctx, c1); err != nil {
		t.Fatal(err)
	}
	if err := i2.EnableRedisCluster(ctx, c2); err != nil {
		t.Fatal(err)
	}

	// Flush 1 row to lake from i1, then leave 1 hot row on i1 and 1 hot row on i2.
	b0 := &Batch{}
	b0.Add(Logs, LogRow(logRec(0, model.Labels{{Name: "app", Value: "dyn"}}, nil)))
	if err := i1.Append(SignalLogs, b0); err != nil {
		t.Fatal(err)
	}
	if err := i1.Flush(ctx); err != nil {
		t.Fatal(err)
	}
	for idx, ing := range []*Store{i1, i2} {
		bh := &Batch{}
		bh.Add(Logs, LogRow(logRec(10+idx, model.Labels{{Name: "app", Value: "dyn"}}, nil)))
		if err := ing.Append(SignalLogs, bh); err != nil {
			t.Fatal(err)
		}
	}

	// Querier with EMPTY OBSD_INGESTER_URLS discovers both ingesters from Valkey.
	q := openSharedSQLiteRoleStore(t, dataDir, catPath, []string{"query"}, "", "2s")
	if err := q.EnableRedisCluster(ctx, cq); err != nil {
		t.Fatal(err)
	}
	sn, err := q.Acquire(ctx, SignalLogs)
	if err != nil {
		t.Fatal(err)
	}
	var count int
	err = q.DB.QueryRowContext(ctx, "SELECT count(*) FROM "+sn.From(ctx, Logs).String()).Scan(&count)
	sn.Release()
	if err != nil || count != 3 {
		t.Fatalf("dynamic discovery count = %d (err=%v), want 3", count, err)
	}

	// Static OBSD_INGESTER_URLS fallback when obsd:ingesters is empty.
	mr.FlushAll()
	qFallback := openSharedSQLiteRoleStore(t, dataDir, catPath, []string{"query"}, srv1.URL+","+srv2.URL, "2s")
	cf := redis.NewClient(&redis.Options{Addr: mr.Addr()})
	t.Cleanup(func() { _ = cf.Close() })
	if err := qFallback.EnableRedisCluster(ctx, cf); err != nil {
		t.Fatal(err)
	}
	sn2, err := qFallback.Acquire(ctx, SignalLogs)
	if err != nil {
		t.Fatal(err)
	}
	err = qFallback.DB.QueryRowContext(ctx, "SELECT count(*) FROM "+sn2.From(ctx, Logs).String()).Scan(&count)
	sn2.Release()
	if err != nil || count != 3 {
		t.Fatalf("static fallback count = %d (err=%v), want 3", count, err)
	}
}

func TestHotHistogramMetricPropagationInSplitMode(t *testing.T) {
	mr := miniredis.RunT(t)
	ctx := t.Context()
	root := t.TempDir()
	dataDir := filepath.Join(root, "data")
	catPath := filepath.Join(root, "cat.sqlite")

	ing := openSharedSQLiteRoleStore(t, dataDir, catPath, []string{"ingest"}, "", "2s")
	qry := openSharedSQLiteRoleStore(t, dataDir, catPath, []string{"query"}, "", "2s")

	ci := redis.NewClient(&redis.Options{Addr: mr.Addr()})
	cq := redis.NewClient(&redis.Options{Addr: mr.Addr()})
	t.Cleanup(func() {
		_ = ci.Close()
		_ = cq.Close()
	})
	ing.EnableRedisHistSync(ci)
	qry.EnableRedisHistSync(cq)

	// Note an unflushed native-histogram metric on the ingester without flushing to lake.
	ing.NoteHistogramMetric("tenant-a", "rpc_duration_seconds")
	if err := ing.histSync.publish(ctx); err != nil {
		t.Fatal(err)
	}

	if ttl := mr.TTL(redisHistNamesKey); ttl != 0 {
		t.Fatalf("obsd:hist:names TTL = %v, want 0 (no EXPIRE)", ttl)
	}
	if ttl := mr.TTL(redisHistSeqKey); ttl != 0 {
		t.Fatalf("obsd:hist:seq TTL = %v, want 0 (no EXPIRE)", ttl)
	}

	sn, err := qry.Acquire(ctx, SignalMetrics)
	if err != nil {
		t.Fatal(err)
	}
	defer sn.Release()
	names, err := sn.HistogramMetricNames(ctx, "tenant-a")
	if err != nil {
		t.Fatal(err)
	}
	if !slices.Contains(names, "rpc_duration_seconds") {
		t.Fatalf("querier HistogramMetricNames = %v, want rpc_duration_seconds", names)
	}
}

func TestPhase2EnvValidation(t *testing.T) {
	t.Setenv("OBSD_ADVERTISE_URL", "")
	t.Setenv("OBSD_NODE_ID", "")
	t.Setenv("OBSD_LEASE_HEARTBEAT", "")
	t.Setenv("OBSD_LEASE_TTL", "")

	url, hb, ttl, id, err := clusterEnvOptions()
	if err != nil || url != "" || hb != 500*time.Millisecond || ttl != 2*time.Second || len(id) != 16 {
		t.Fatalf("defaults = (%q, %v, %v, %q, %v)", url, hb, ttl, id, err)
	}

	t.Setenv("OBSD_ADVERTISE_URL", "not-a-url")
	if _, _, _, _, err := clusterEnvOptions(); err == nil {
		t.Fatal("accepted invalid OBSD_ADVERTISE_URL")
	}

	t.Setenv("OBSD_ADVERTISE_URL", "http://ingester-1:9090/")
	t.Setenv("OBSD_NODE_ID", "ing-1!")
	t.Setenv("OBSD_LEASE_HEARTBEAT", "500ms")
	t.Setenv("OBSD_LEASE_TTL", "1s") // < 3 * 500ms
	if _, _, _, _, err := clusterEnvOptions(); err == nil {
		t.Fatal("accepted OBSD_LEASE_TTL < 3 * OBSD_LEASE_HEARTBEAT")
	}

	t.Setenv("OBSD_LEASE_TTL", "1500ms")
	url, hb, ttl, id, err = clusterEnvOptions()
	if err != nil || url != "http://ingester-1:9090" || hb != 500*time.Millisecond || ttl != 1500*time.Millisecond || id != "ing-1" {
		t.Fatalf("valid override = (%q, %v, %v, %q, %v)", url, hb, ttl, id, err)
	}
}
