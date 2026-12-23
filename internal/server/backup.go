package server

import (
	"errors"
	"net/http"
	"os"
	"time"

	"github.com/novirmor/obsd/internal/api/apiutil"
	"github.com/novirmor/obsd/internal/config"
	"github.com/novirmor/obsd/internal/store"
)

// backupDirFromEnv returns the directory POST /api/v1/admin/backup writes to;
// empty turns the endpoint off.
func backupDirFromEnv(cfg *config.Config) (string, error) {
	dir := os.Getenv("OBSD_BACKUP_DIR")
	if dir == "" {
		return "", nil
	}
	// Another process with one of these roles could hold unflushed rows or
	// remove files during the copy.
	if !cfg.HasRole("ingest") || !cfg.HasRole("compact") {
		return "", errors.New("OBSD_BACKUP_DIR needs the ingest and compact roles in one process")
	}
	if err := store.CheckBackupConfig(cfg); err != nil {
		return "", errors.Join(errors.New("OBSD_BACKUP_DIR is set"), err)
	}
	return dir, nil
}

func (s *Server) serveBackup(w http.ResponseWriter, r *http.Request) {
	info, err := s.Store.Backup(r.Context(), s.backupDir, time.Now())
	switch {
	case errors.Is(err, store.ErrBackupRunning):
		http.Error(w, err.Error(), http.StatusConflict)
	case err != nil:
		s.log.Error("backup failed", "err", err)
		http.Error(w, err.Error(), http.StatusInternalServerError)
	default:
		apiutil.WriteJSON(w, http.StatusOK, info)
	}
}
