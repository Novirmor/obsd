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
