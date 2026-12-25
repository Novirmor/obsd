package store

import (
	"errors"
	"testing"
	"time"
)

func appendSample(t *testing.T, s *Store, id uint64) error {
	t.Helper()
	b := Batch{SampleTenant: "t1", Bytes: 40, Samples: []MetricPoint{{SeriesID: id, T: time.Now().UnixMilli(), V: 1}}}
	return s.Append(SignalMetrics, &b)
}

// countSamples counts metrics_samples rows through a read view, lake + hot.
func countSamples(t *testing.T, s *Store) int {
	t.Helper()
	sn, err := s.Acquire(t.Context(), SignalMetrics)
	if err != nil {
		t.Fatal(err)
	}
	defer sn.Release()
	var n int
	if err := s.DB.QueryRow("SELECT count(*) FROM " + sn.From(t.Context(), MetricsSamples).String()).Scan(&n); err != nil {
		t.Fatal(err)
	}
	return n
}

func lakeSamples(t *testing.T, s *Store) int {
	t.Helper()
	var n int
	if err := s.DB.QueryRow("SELECT count(*) FROM lake.metrics_samples").Scan(&n); err != nil {
		t.Fatal(err)
	}
	return n
}

// A commit that lands but reports an error must not be committed again by
// the retry, and readers must see its rows exactly once meanwhile.
func TestAmbiguousFlushCommitIsNotRepeated(t *testing.T) {
	s := openTestStore(t)
	if err := appendSample(t, s, 1); err != nil {
		t.Fatal(err)
	}
	flushCommitted = func(error) error { return errors.New("connection reset after COMMIT") }
	err := s.Flush(t.Context())
	flushCommitted = nil
	if err == nil {
		t.Fatal("flush with a failed commit reported success")
	}
	if got := countSamples(t, s); got != 1 {
		t.Fatalf("while unresolved: read view has %d samples, want 1", got)
	}
	if err := s.Flush(t.Context()); err != nil {
		t.Fatal(err)
	}
	if got := lakeSamples(t, s); got != 1 {
		t.Fatalf("lake has %d samples after the retry, want 1 (commit repeated)", got)
	}
	if got := countSamples(t, s); got != 1 {
		t.Fatalf("after resolve: read view has %d samples, want 1", got)
	}
	if s.backlog.Load() != 0 {
		t.Fatalf("backlog = %d after resolve, want 0", s.backlog.Load())
	}
}

// A commit that did not land is retried by the next flush.
func TestUnlandedFlushCommitIsRetried(t *testing.T) {
	s := openTestStore(t)
	if err := appendSample(t, s, 1); err != nil {
		t.Fatal(err)
	}
	gens, err := s.rotatePending(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	var pre int64
	if err := s.DB.QueryRow(currentSnapshotSQL).Scan(&pre); err != nil {
		t.Fatal(err)
	}
	s.mu.Lock()
	s.committing, s.preCommit = true, pre
	s.mu.Unlock()
	s.setUnresolved("flush-never-committed", pre, len(gens))
	if err := s.Flush(t.Context()); err != nil {
		t.Fatal(err)
	}
	if got := lakeSamples(t, s); got != 1 {
		t.Fatalf("lake has %d samples, want 1", got)
	}
	if s.unresolved != nil || s.committing {
		t.Fatal("flush left the commit unresolved")
	}
}

// Writes are refused while rotated generations wait for the lake beyond
// the backlog limit, and accepted again once a flush commits them.
func TestBacklogRefusesWrites(t *testing.T) {
	s := openTestStore(t)
	s.backlogMax = 1
	if err := appendSample(t, s, 1); err != nil {
		t.Fatal(err)
	}
	if _, err := s.rotatePending(t.Context()); err != nil { // as a failing flush leaves them
		t.Fatal(err)
	}
	if err := appendSample(t, s, 2); !errors.Is(err, ErrBacklog) {
		t.Fatalf("append over the backlog limit: err = %v, want ErrBacklog", err)
	}
	if err := s.Flush(t.Context()); err != nil {
		t.Fatal(err)
	}
	if err := appendSample(t, s, 2); err != nil {
		t.Fatalf("append after the backlog drained: %v", err)
	}
}
