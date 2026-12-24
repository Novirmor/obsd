// Package access secures obsd's listeners and the traffic between nodes: TLS
// and bearer tokens.
package access

import (
	"bytes"
	"crypto/sha256"
	"log/slog"
	"os"
	"sync"
	"time"
)

// reloadEvery is how old a value read from files may get before a use reads
// them again.
const reloadEvery = 10 * time.Second

// watched is a value parsed from files that may change while obsd runs. It
// compares contents, not times, so that a Kubernetes secret's symlink swap
// is seen too. An unreadable or invalid file keeps the last good value.
type watched[T any] struct {
	paths []string
	parse func(contents [][]byte) (T, error)
	log   *slog.Logger
	now   func() time.Time

	mu      sync.Mutex
	value   T
	sum     [sha256.Size]byte
	checked time.Time
	failing bool
}

func watch[T any](log *slog.Logger, parse func([][]byte) (T, error), paths ...string) (*watched[T], error) {
	w := &watched[T]{paths: paths, parse: parse, log: log, now: time.Now}
	contents, sum, err := w.read()
	if err != nil {
		return nil, err
	}
	if w.value, err = parse(contents); err != nil {
		return nil, err
	}
	w.sum, w.checked = sum, w.now()
	return w, nil
}

func (w *watched[T]) read() ([][]byte, [sha256.Size]byte, error) {
	contents := make([][]byte, len(w.paths))
	for i, p := range w.paths {
		b, err := os.ReadFile(p)
		if err != nil {
			return nil, [sha256.Size]byte{}, err
		}
		contents[i] = b
	}
	return contents, sha256.Sum256(bytes.Join(contents, []byte{0})), nil
}

func (w *watched[T]) get() T {
	w.mu.Lock()
	defer w.mu.Unlock()
	now := w.now()
	if now.Sub(w.checked) < reloadEvery {
		return w.value
	}
	w.checked = now
	contents, sum, err := w.read()
	if err == nil && sum == w.sum {
		w.failing = false
		return w.value
	}
	var v T
	if err == nil {
		v, err = w.parse(contents)
	}
	if err != nil {
		if !w.failing {
			w.log.Error("reload failed, keeping the last good files", "files", w.paths, "err", err)
		}
		w.failing = true
		return w.value
	}
	w.value, w.sum, w.failing = v, sum, false
	w.log.Info("reloaded", "files", w.paths)
	return w.value
}
