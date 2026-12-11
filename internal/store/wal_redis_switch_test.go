//go:build duckdb_arrow

package store

import (
	"testing"

	"github.com/alicebob/miniredis/v2"
	"github.com/redis/go-redis/v9"
)

// Rows replayed from the local WAL are in no Valkey segment. Switching to the
// redis WAL must not drop the local segments while those rows are only in
// memory: a crash right after the switch must lose nothing and duplicate
// nothing.
func TestEnableRedisWALKeepsReplayedLocalRows(t *testing.T) {
	mr := miniredis.RunT(t)
	rc := redis.NewClient(&redis.Options{Addr: mr.Addr()})
	t.Cleanup(func() { _ = rc.Close() })

	dir := t.TempDir()
	s := walStore(t, dir)
	for i := range 5 {
		walWrite(t, s, i)
	}
	crash(t, s)

	// Upgrade: the restarted ingester replays the local WAL, then switches
	// to the Valkey WAL, then dies before its first flush.
	t.Setenv("OBSD_WAL_BACKEND", "redis")
	t.Setenv("OBSD_NODE_ID", "ing-upgrade")
	s = walStore(t, dir)
	if err := s.EnableRedisWAL(t.Context(), rc); err != nil {
		t.Fatalf("EnableRedisWAL: %v", err)
	}
	s.stopTakeover()
	crash(t, s)

	t.Setenv("OBSD_WAL_BACKEND", "local")
	s = walStore(t, dir)
	defer s.Close(t.Context())
	if sm, lg, named := walCounts(t, s); sm != 5 || lg != 5 || named != 5 {
		t.Fatalf("after switch and crash: samples=%d logs=%d named=%d, want 5 each", sm, lg, named)
	}
}

// OBSD_WAL_BACKEND=auto keeps the local WAL even on Postgres with Valkey
// configured: the shared WAL must be chosen explicitly.
func TestEnableRedisWALAutoStaysLocal(t *testing.T) {
	mr := miniredis.RunT(t)
	rc := redis.NewClient(&redis.Options{Addr: mr.Addr()})
	t.Cleanup(func() { _ = rc.Close() })

	t.Setenv("OBSD_WAL_BACKEND", "auto")
	s := walStore(t, t.TempDir())
	defer s.Close(t.Context())
	s.cfg.Storage.Catalog.Type = "postgres" // only the switch reads it
	if err := s.EnableRedisWAL(t.Context(), rc); err != nil {
		t.Fatalf("EnableRedisWAL: %v", err)
	}
	for sig, sb := range s.signals {
		if _, ok := sb.wal.(*walWriter); !ok {
			t.Fatalf("%s: wal = %T, want the local *walWriter", sig, sb.wal)
		}
	}
	if keys := mr.Keys(); len(keys) != 0 {
		t.Fatalf("valkey keys = %v, want none", keys)
	}
}
