package store_test

import (
	"context"
	"os"
	"path/filepath"
	"slices"
	"testing"
	"time"

	"github.com/novirmor/obsd/internal/store"
	"github.com/novirmor/obsd/internal/testutil"
)

func names(t *testing.T, dir string) []string {
	t.Helper()
	entries, err := os.ReadDir(dir)
	if err != nil {
		t.Fatal(err)
	}
	var out []string
	for _, e := range entries {
		out = append(out, e.Name())
	}
	return out
}

// Only backups past the limit and partial ones go; the lake, the kept backups
// and anything else in the directory stay.
func TestPruneBackups(t *testing.T) {
	ctx := context.Background()
	cfg := backupConfig(t, "duckdb")
	st := testutil.Store(t, cfg)
	mustExec(t, st, `INSERT INTO lake.logs SELECT 't', TIMESTAMP_NS '2026-12-01 00:00:00' + to_microseconds(i), NULL, 7, 's', '', 0, map(['a'],['b']), map([],[]), '', '', 'body ' || i FROM range(100) r(i)`)
	dir := filepath.Join(t.TempDir(), "backups")
	if at, err := store.LastBackup(dir); err != nil || !at.IsZero() {
		t.Fatalf("no directory: %v, %v", at, err)
	}
	start := time.Date(2026, 12, 20, 3, 0, 0, 0, time.UTC)
	for i := range 3 {
		if _, err := st.Backup(ctx, dir, start.AddDate(0, 0, i)); err != nil {
			t.Fatal(err)
		}
	}
	for _, d := range []string{"obsd-20261225T030000.000Z.partial", "obsd-notes", "other"} {
		if err := os.Mkdir(filepath.Join(dir, d), 0o755); err != nil {
			t.Fatal(err)
		}
	}
	if at, err := store.LastBackup(dir); err != nil || !at.Equal(start.AddDate(0, 0, 2)) {
		t.Fatalf("last backup: %v, %v", at, err)
	}
	removed, err := st.PruneBackups(dir, 2)
	if err != nil || len(removed) != 2 {
		t.Fatalf("removed %v, %v", removed, err)
	}
	want := []string{"obsd-20261221T030000.000Z", "obsd-20261222T030000.000Z", "obsd-notes", "other"}
	if got := names(t, dir); !slices.Equal(got, want) {
		t.Fatalf("left %v, want %v", got, want)
	}
	// The deleted backup shared its files with the lake by hard links.
	if n := scan[int](t, st, "SELECT count(body) FROM lake.logs"); n != 100 {
		t.Fatalf("%d rows in the lake after pruning", n)
	}
	restored := backupConfig(t, "duckdb")
	if _, err := store.Restore(ctx, restored, filepath.Join(dir, want[0])); err != nil {
		t.Fatalf("restore a kept backup: %v", err)
	}
	if n := scan[int](t, testutil.Store(t, restored), "SELECT count(body) FROM lake.logs"); n != 100 {
		t.Fatalf("%d rows restored", n)
	}
}
