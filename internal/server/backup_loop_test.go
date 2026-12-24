package server

import (
	"context"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/novirmor/obsd/internal/testutil"
)

func backupServer(t *testing.T) *Server {
	t.Helper()
	s, err := New(context.Background(), testutil.Config(t), slog.New(slog.NewTextHandler(io.Discard, nil)))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { s.Store.Close(context.Background()) })
	return s
}

func metricsText(s *Server) string {
	w := httptest.NewRecorder()
	s.Handler().ServeHTTP(w, httptest.NewRequest(http.MethodGet, "/metrics", nil))
	return w.Body.String()
}

// runLoop runs the backup loop until done answers true.
func runLoop(t *testing.T, s *Server, done func() bool) {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	stopped := make(chan struct{})
	go func() { defer close(stopped); _ = s.backupLoop(ctx) }()
	defer func() { cancel(); <-stopped }()
	for deadline := time.Now().Add(20 * time.Second); !done(); {
		if time.Now().After(deadline) {
			t.Fatal("the backup loop did not get there in time")
		}
		time.Sleep(5 * time.Millisecond)
	}
}

func TestScheduledBackups(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "backups")
	t.Setenv("OBSD_BACKUP_DIR", dir)
	t.Setenv("OBSD_BACKUP_INTERVAL", "1h")
	t.Setenv("OBSD_BACKUP_KEEP", "2")
	s := backupServer(t)
	if !strings.Contains(metricsText(s), "obsd_backup_last_success_timestamp_seconds 0\n") {
		t.Fatal("want 0 before the first backup")
	}
	s.backups.interval = time.Millisecond
	count := func() int {
		entries, _ := os.ReadDir(dir)
		return len(entries)
	}
	runLoop(t, s, func() bool { return s.backups.done.Load() >= 4 })
	if _, err := s.Store.PruneBackups(dir, s.backups.keep); err != nil { // the loop may have stopped before its last one
		t.Fatal(err)
	}
	if n := count(); n != 2 {
		t.Fatalf("%d backups left, want 2", n)
	}

	// After a restart the newest backup is still fresh, so none is added.
	s = backupServer(t)
	if last := s.backups.last.Load(); time.Since(time.Unix(last, 0)) > time.Minute {
		t.Fatalf("last backup after a restart: %d", last)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 200*time.Millisecond)
	defer cancel()
	if err := s.backupLoop(ctx); err != nil || s.backups.done.Load() != 0 {
		t.Fatalf("a restart made %d backups, %v", s.backups.done.Load(), err)
	}
}

// A failed backup is counted, keeps the old ones and leaves the time of the
// last good one alone, which is what an alert looks at.
func TestScheduledBackupFails(t *testing.T) {
	parent := t.TempDir()
	t.Setenv("OBSD_BACKUP_DIR", filepath.Join(parent, "file", "backups"))
	t.Setenv("OBSD_BACKUP_INTERVAL", "1h")
	s := backupServer(t)
	if err := os.WriteFile(filepath.Join(parent, "file"), nil, 0o600); err != nil {
		t.Fatal(err)
	}
	runLoop(t, s, func() bool { return s.backups.failed.Load() == 1 })
	text := metricsText(s)
	for _, want := range []string{"obsd_backup_errors_total 1\n", "obsd_backups_total 0\n", "obsd_backup_last_success_timestamp_seconds 0\n"} {
		if !strings.Contains(text, want) {
			t.Errorf("no %q in the metrics", want)
		}
	}
}

func TestBackupSettings(t *testing.T) {
	for name, env := range map[string]map[string]string{
		"interval without directory": {"OBSD_BACKUP_INTERVAL": "24h"},
		"interval too short":         {"OBSD_BACKUP_DIR": t.TempDir(), "OBSD_BACKUP_INTERVAL": "1s"},
		"keep nothing":               {"OBSD_BACKUP_DIR": t.TempDir(), "OBSD_BACKUP_KEEP": "0"},
	} {
		t.Run(name, func(t *testing.T) {
			for k, v := range env {
				t.Setenv(k, v)
			}
			if _, err := backupsFromEnv(testutil.Config(t)); err == nil {
				t.Fatal("accepted")
			}
		})
	}
}
