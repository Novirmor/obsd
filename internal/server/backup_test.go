package server

import (
	"context"
	"encoding/json"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"testing"

	"github.com/novirmor/obsd/internal/config"
	"github.com/novirmor/obsd/internal/store"
	"github.com/novirmor/obsd/internal/testutil"
)

func TestBackupEndpoint(t *testing.T) {
	log := slog.New(slog.NewTextHandler(io.Discard, nil))
	post := func(s *Server) *httptest.ResponseRecorder {
		w := httptest.NewRecorder()
		s.Handler().ServeHTTP(w, httptest.NewRequest(http.MethodPost, "/api/v1/admin/backup", nil))
		return w
	}
	open := func(cfg *config.Config) *Server {
		t.Helper()
		s, err := New(context.Background(), cfg, log)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { s.Store.Close(context.Background()) })
		return s
	}
	if w := post(open(testutil.Config(t))); w.Code != http.StatusNotFound {
		t.Fatalf("without OBSD_BACKUP_DIR: %d", w.Code)
	}

	dir := filepath.Join(t.TempDir(), "backups")
	t.Setenv("OBSD_BACKUP_DIR", dir)
	w := post(open(testutil.Config(t)))
	var info store.BackupInfo
	if err := json.Unmarshal(w.Body.Bytes(), &info); err != nil || w.Code != http.StatusOK {
		t.Fatalf("%d %s", w.Code, w.Body)
	}
	if st, err := os.Stat(info.Path); err != nil || !st.IsDir() || filepath.Dir(info.Path) != dir {
		t.Fatalf("path %q: %v", info.Path, err)
	}

	noCompact := testutil.Config(t)
	noCompact.Roles = []string{"ingest", "query"}
	onS3 := testutil.Config(t)
	onS3.Storage.LocalDataPath = ""
	for _, cfg := range []*config.Config{noCompact, onS3} {
		if s, err := New(context.Background(), cfg, log); err == nil {
			s.Store.Close(context.Background())
			t.Errorf("roles %v, data path %q: accepted", cfg.Roles, cfg.Storage.LocalDataPath)
		}
	}
}
