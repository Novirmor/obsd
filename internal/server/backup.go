package server

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"os"
	"sync/atomic"
	"time"

	"github.com/novirmor/obsd/internal/api/apiutil"
	"github.com/novirmor/obsd/internal/config"
	"github.com/novirmor/obsd/internal/envvar"
	"github.com/novirmor/obsd/internal/store"
)

// backupRetry is the longest wait before a failed scheduled backup runs again.
const backupRetry = 5 * time.Minute

type backups struct {
	dir      string        // OBSD_BACKUP_DIR; empty: no backups
	interval time.Duration // OBSD_BACKUP_INTERVAL; 0: only on request
	keep     int           // OBSD_BACKUP_KEEP

	last         *atomic.Int64 // Unix time of the newest complete backup; 0: none
	done, failed *atomic.Int64
}

// backupsFromEnv reads the backup settings and finds the newest backup.
func backupsFromEnv(cfg *config.Config) (b backups, err error) {
	if b.interval, err = envvar.Duration("OBSD_BACKUP_INTERVAL", 0, time.Minute, false); err != nil {
		return b, err
	}
	keep, err := envvar.Int("OBSD_BACKUP_KEEP", 7, 1)
	if err != nil {
		return b, err
	}
	b.keep = int(keep)
	b.dir = os.Getenv("OBSD_BACKUP_DIR")
	if b.dir == "" {
		if b.interval > 0 {
			return b, errors.New("OBSD_BACKUP_INTERVAL needs OBSD_BACKUP_DIR")
		}
		return b, nil
	}
	// Another process with one of these roles could hold unflushed rows or
	// remove files during the copy.
	if !cfg.HasRole("ingest") || !cfg.HasRole("compact") {
		return b, errors.New("OBSD_BACKUP_DIR needs the ingest and compact roles in one process")
	}
	if err := store.CheckBackupConfig(cfg); err != nil {
		return b, errors.Join(errors.New("OBSD_BACKUP_DIR is set"), err)
	}
	last, err := store.LastBackup(b.dir)
	if err != nil {
		return b, fmt.Errorf("OBSD_BACKUP_DIR: %w", err)
	}
	b.last, b.done, b.failed = new(atomic.Int64), new(atomic.Int64), new(atomic.Int64)
	if !last.IsZero() {
		b.last.Store(last.Unix())
	}
	return b, nil
}

// backup writes one backup and counts it.
func (s *Server) backup(ctx context.Context) (store.BackupInfo, error) {
	now := time.Now()
	info, err := s.Store.Backup(ctx, s.backups.dir, now)
	switch {
	case err == nil:
		s.backups.done.Add(1)
		s.backups.last.Store(now.Unix())
	case !errors.Is(err, store.ErrBackupRunning) && ctx.Err() == nil:
		s.backups.failed.Add(1)
		s.log.Error("backup failed", "err", err)
	}
	return info, err
}

// backupLoop writes a backup whenever the newest one is older than the
// interval. The age comes from the directory, so a restart neither skips a
// backup nor adds one. Old backups go only after a new one is complete.
func (s *Server) backupLoop(ctx context.Context) error {
	b := &s.backups
	wait := time.Until(time.Unix(b.last.Load(), 0).Add(b.interval))
	for {
		select {
		case <-ctx.Done():
			return nil
		case <-time.After(wait):
		}
		// A backup on request may have come first.
		if wait = time.Until(time.Unix(b.last.Load(), 0).Add(b.interval)); wait > 0 {
			continue
		}
		if _, err := s.backup(ctx); err != nil {
			wait = min(b.interval, backupRetry)
			continue
		}
		wait = b.interval
		removed, err := s.Store.PruneBackups(b.dir, b.keep)
		if len(removed) > 0 {
			s.log.Info("deleted old backups", "paths", removed)
		}
		if err != nil {
			s.log.Error("delete old backups (will retry after the next backup)", "err", err)
		}
	}
}

func (s *Server) serveBackup(w http.ResponseWriter, r *http.Request) {
	info, err := s.backup(r.Context())
	switch {
	case errors.Is(err, store.ErrBackupRunning):
		http.Error(w, err.Error(), http.StatusConflict)
	case err != nil:
		http.Error(w, err.Error(), http.StatusInternalServerError)
	default:
		apiutil.WriteJSON(w, http.StatusOK, info)
	}
}

func (s *Server) backupMetrics(p *promText) {
	if s.backups.dir == "" {
		return
	}
	p.gauge("obsd_backup_last_success_timestamp_seconds", "Unix time of the newest complete backup in the backup directory (0: none).", s.backups.last.Load())
	p.counter("obsd_backups_total", "Backups completed.", s.backups.done.Load())
	p.counter("obsd_backup_errors_total", "Failed backups.", s.backups.failed.Load())
}
