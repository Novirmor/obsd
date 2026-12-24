package store

import (
	"errors"
	"io/fs"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"time"
)

const (
	backupPrefix  = "obsd-"
	backupPartial = ".partial" // suffix of a backup that is not complete
)

type backupEntry struct {
	name    string
	at      time.Time
	partial bool
}

// listBackups returns the backups in dir, oldest first. Only names that
// Backup writes count, so nothing else in dir is ever touched.
func listBackups(dir string) ([]backupEntry, error) {
	entries, err := os.ReadDir(dir)
	if errors.Is(err, fs.ErrNotExist) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	var out []backupEntry
	for _, e := range entries {
		name, partial := strings.CutSuffix(e.Name(), backupPartial)
		stamp, ok := strings.CutPrefix(name, backupPrefix)
		at, err := time.Parse(backupTimeForm, stamp)
		if !ok || err != nil || !e.IsDir() {
			continue
		}
		out = append(out, backupEntry{name: e.Name(), at: at, partial: partial})
	}
	slices.SortFunc(out, func(a, b backupEntry) int { return a.at.Compare(b.at) })
	return out, nil
}

// LastBackup returns when the newest complete backup in dir was started, or
// the zero time when there is none.
func LastBackup(dir string) (time.Time, error) {
	list, err := listBackups(dir)
	var last time.Time
	for _, b := range list {
		if !b.partial {
			last = b.at
		}
	}
	return last, err
}

// PruneBackups deletes all but the newest keep complete backups in dir, and
// what crashed backups left behind. It returns the paths it deleted.
func (s *Store) PruneBackups(dir string, keep int) ([]string, error) {
	if !s.backupMu.TryLock() {
		return nil, ErrBackupRunning // a partial backup may be the running one
	}
	defer s.backupMu.Unlock()
	list, err := listBackups(dir)
	if err != nil {
		return nil, err
	}
	complete := 0
	var removed []string
	var errs []error
	for _, b := range slices.Backward(list) {
		if !b.partial {
			complete++
			if complete <= max(keep, 1) {
				continue
			}
		}
		path := filepath.Join(dir, b.name)
		if err := removeBackup(path, b.partial); err != nil {
			errs = append(errs, err)
			continue
		}
		removed = append(removed, path)
	}
	return removed, errors.Join(errs...)
}

// removeBackup takes the final name away first, so that a deletion cut short
// never leaves a directory that looks like a complete backup.
func removeBackup(path string, partial bool) error {
	if !partial {
		if err := os.Rename(path, path+backupPartial); err != nil {
			return err
		}
		path += backupPartial
	}
	return os.RemoveAll(path)
}
