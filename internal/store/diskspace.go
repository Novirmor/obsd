package store

import (
	"errors"
	"os"
	"path/filepath"
	"slices"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/novirmor/obsd/internal/config"
	"github.com/novirmor/obsd/internal/envvar"
)

// A full disk would end a WAL write or a flush in the middle, and a failed hot
// buffer refuses everything until a restart. The guard refuses new writes while
// there is still room for the flushes that empty the WAL.

// ErrDiskLow refuses a write while a disk has less free space than
// OBSD_DISK_MIN_FREE_BYTES. Callers may retry.
var ErrDiskLow = errors.New("disk almost full: writes are refused until space is free, retry later")

const diskCheckInterval = time.Second

// DiskSpace is one volume that holds data of this process.
type DiskSpace struct {
	Path       string // the first of its directories
	Free, Size uint64
	Min        uint64 // writes are refused below it, 0: never
}

type diskGuard struct {
	paths []string
	min   int64 // -1: a share of the volume
	stat  func(path string) (free, size uint64, err error)
	low   atomic.Bool
	last  atomic.Pointer[[]DiskSpace]
}

// newDiskGuard watches the volumes of the WAL, of local Parquet files and of a
// catalog file.
func newDiskGuard(cfg *config.Config, walDir string) (*diskGuard, error) {
	least, err := envvar.Bytes("OBSD_DISK_MIN_FREE_BYTES", -1)
	if err != nil {
		return nil, err
	}
	g := &diskGuard{min: least, stat: statDisk}
	dirs := []string{walDir, cfg.Storage.LocalDataPath}
	if c := cfg.Storage.Catalog; c.Type != "postgres" && c.DSN != "" {
		dirs = append(dirs, filepath.Dir(c.DSN))
	}
	var devices []uint64
	for _, d := range dirs {
		if d == "" {
			continue
		}
		fi, err := os.Stat(d)
		if err != nil {
			continue // not a local directory, or not made yet
		}
		if st, ok := fi.Sys().(*syscall.Stat_t); ok {
			if slices.Contains(devices, st.Dev) {
				continue
			}
			devices = append(devices, st.Dev)
		}
		g.paths = append(g.paths, d)
	}
	return g, nil
}

func statDisk(path string) (free, size uint64, err error) {
	var st syscall.Statfs_t
	if err := syscall.Statfs(path, &st); err != nil {
		return 0, 0, err
	}
	return st.Bavail * uint64(st.Bsize), st.Blocks * uint64(st.Bsize), nil
}

// minFree is the limit for a volume of this size: 5 % of it, at most 1 GiB,
// unless set.
func (g *diskGuard) minFree(size uint64) uint64 {
	if g.min >= 0 {
		return uint64(g.min)
	}
	return min(size/20, 1<<30)
}

// check reads the free space. Writes come back once there is a tenth more than
// the limit, so that they do not flap around it.
func (g *diskGuard) check() (spaces []DiskSpace, changed bool) {
	was := g.low.Load()
	low := false
	for _, p := range g.paths {
		free, size, err := g.stat(p)
		if err != nil {
			continue // the write itself reports a broken volume
		}
		d := DiskSpace{Path: p, Free: free, Size: size, Min: g.minFree(size)}
		spaces = append(spaces, d)
		limit := d.Min
		if was {
			limit += d.Min / 10
		}
		low = low || free < limit
	}
	g.last.Store(&spaces)
	g.low.Store(low)
	return spaces, low != was
}

// startDiskGuard reads the free space now and then once a second.
func (s *Store) startDiskGuard(stop <-chan struct{}) {
	report := func() {
		spaces, changed := s.disk.check()
		if !changed {
			return
		}
		if s.disk.low.Load() {
			s.log.Error("disk almost full: refusing writes; queries, flushes and retention go on", "disks", spaces)
		} else {
			s.log.Info("disk space is back: accepting writes", "disks", spaces)
		}
	}
	report()
	if len(s.disk.paths) == 0 {
		return
	}
	go func() {
		t := time.NewTicker(diskCheckInterval)
		defer t.Stop()
		for {
			select {
			case <-stop:
				return
			case <-t.C:
				report()
			}
		}
	}()
}

// Disks returns the volumes of this process as last read, and whether writes
// are refused.
func (s *Store) Disks() (spaces []DiskSpace, low bool) {
	if p := s.disk.last.Load(); p != nil {
		spaces = *p
	}
	return spaces, s.disk.low.Load()
}
