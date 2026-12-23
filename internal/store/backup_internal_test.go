package store

import (
	"context"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/novirmor/obsd/internal/model"
)

// Maintenance removes files, so it and a backup's copy exclude each other.
func TestBackupExcludesMaintenance(t *testing.T) {
	st := openTestStore(t)
	ctx := context.Background()
	dir := t.TempDir()
	for name, fn := range map[string]func() error{
		"compact": func() error { return st.Compact(ctx, time.Now()) },
		"backup":  func() error { _, err := st.Backup(ctx, dir, time.Now()); return err },
	} {
		st.lakeFilesMu.Lock()
		done := make(chan error, 1)
		go func() { done <- fn() }()
		select {
		case err := <-done:
			st.lakeFilesMu.Unlock()
			t.Errorf("%s did not wait: %v", name, err)
			continue
		case <-time.After(300 * time.Millisecond):
		}
		st.lakeFilesMu.Unlock()
		if err := <-done; err != nil {
			t.Errorf("%s: %v", name, err)
		}
	}
}

// A restore next to the surviving WAL directory also brings back the writes
// acknowledged after the backup, each row once.
func TestRestoreReplaysSurvivingWAL(t *testing.T) {
	dir := t.TempDir()
	ctx := context.Background()
	st := walStore(t, dir)
	write := func(from, to int) {
		t.Helper()
		var b Batch
		for i := from; i < to; i++ {
			b.Add(Logs, LogRow(logRec(i, model.Labels{{Name: "app", Value: "a"}}, nil)))
		}
		if err := st.Append(SignalLogs, &b); err != nil {
			t.Fatal(err)
		}
	}
	write(0, 10)
	info, err := st.Backup(ctx, filepath.Join(dir, "backups"), time.Now())
	if err != nil {
		t.Fatal(err)
	}
	write(10, 25)
	cfg := st.cfg
	crash(t, st)
	for _, p := range []string{cfg.Storage.Catalog.DSN, cfg.Storage.LocalDataPath} {
		if err := os.RemoveAll(p); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := Restore(ctx, cfg, info.Path); err != nil {
		t.Fatal(err)
	}
	st = walStore(t, dir)
	defer st.Close(ctx)
	if err := st.Flush(ctx); err != nil {
		t.Fatal(err)
	}
	var n, distinct int
	if err := st.DB.QueryRow("SELECT count(*), count(DISTINCT body) FROM lake.logs").Scan(&n, &distinct); err != nil {
		t.Fatal(err)
	}
	if n != 25 || distinct != 25 {
		t.Fatalf("%d rows, %d distinct, want 25", n, distinct)
	}
}
