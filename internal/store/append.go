package store

// Write path: requests are validated, written to the WAL and appended to
// the current hot generation, then made visible by an appender flush.

import (
	"database/sql/driver"
	"errors"
	"fmt"
	"slices"
	"time"

	"github.com/novirmor/obsd/internal/model"
)

// Batch is a set of hot-table rows for one signal. Row values follow the
// table's hot column order (see rows.go helpers).
type Batch struct {
	Rows map[*Table][][]any
	// Metrics writers keep the frequent fixed-width sample payload typed.
	// Rows remains the path for metadata, other signals and generic callers.
	SampleTenant string
	Samples      []MetricPoint
	Bytes        int64
}

type MetricPoint struct {
	SeriesID uint64
	T        int64 // Unix milliseconds
	V        float64
	Stale    bool
}

func (b *Batch) Add(t *Table, row []any) {
	if b.Rows == nil {
		b.Rows = map[*Table][][]any{}
	}
	b.Rows[t] = append(b.Rows[t], row)
}

func (b *Batch) Len() int {
	n := len(b.Samples)
	for _, r := range b.Rows {
		n += len(r)
	}
	return n
}

var ErrClosed = errors.New("store closed")

// ErrBacklog refuses a write while the lake flush is too far behind (the
// object store or the catalog is failing or slow). Clients should retry.
var ErrBacklog = errors.New("hot buffer backlog full: the lake flush is behind, retry later")

// Append writes a batch into the current hot generation; every snapshot
// acquired after Append returns sees its rows.
func (s *Store) Append(signal string, b *Batch) error {
	s.admission.RLock()
	defer s.admission.RUnlock()
	if s.closed.Load() {
		return ErrClosed
	}
	if s.backlogMax > 0 && s.backlog.Load() >= s.backlogMax {
		return ErrBacklog
	}
	sb := s.signals[signal]
	if sb == nil || (len(b.Samples) > 0 && signal != SignalMetrics) {
		return fmt.Errorf("invalid signal for batch: %q", signal)
	}
	for t := range b.Rows {
		if t.Signal != signal {
			return fmt.Errorf("table %s not in signal %s", t.Name, signal)
		}
	}
	req := writeRequest{b, make(chan error, 1)}
	sb.writes <- req
	return <-req.done
}

type writeRequest struct {
	batch *Batch
	done  chan error
}

// Only coalesce requests already waiting. A lone request never waits for
// a timer. (Waiting up to 1 ms for more requests under concurrency was
// measured and rejected: clients are closed-loop, so a group of four
// writers never filled and every group paid the full wait — small-job
// ingest -35 to -55%.) Bound both the queue and the amount of work before rotation can run.
func (sb *signalBuf) writeLoop(s *Store) {
	var carry *writeRequest
	timer := time.NewTimer(time.Hour)
	timer.Stop()
	for {
		first, nextCarry, ok := sb.nextWriteRequest(s, carry, timer)
		carry = nextCarry
		if !ok {
			return
		}
		if first.batch == nil {
			continue // flushed on appendLag timer
		}
		var group [8]writeRequest
		n, nextCarry := sb.drainWriteGroup(first, &group)
		carry = nextCarry
		errs, recs := s.appendGroup(sb, group[:n])
		sb.groups.Add(1)
		sb.grouped.Add(int64(n))
		sb.dispatchWriteResult(group[:n], errs, recs)
	}
}

func (sb *signalBuf) nextWriteRequest(s *Store, carry *writeRequest, timer *time.Timer) (writeRequest, *writeRequest, bool) {
	if carry != nil {
		return *carry, nil, true
	}
	if !sb.dirty.Load() {
		first, ok := <-sb.writes
		return first, nil, ok
	}
	// Unflushed rows: make them visible after appendLag even if no
	// query asks for them first.
	timer.Reset(s.appendLag)
	select {
	case first, ok := <-sb.writes:
		timer.Stop()
		return first, nil, ok
	case <-timer.C:
		sb.mu.Lock()
		_ = s.flushAppenders(sb) // logged and kept for later requests by failAppenders
		sb.mu.Unlock()
		return writeRequest{}, nil, true
	}
}

func (sb *signalBuf) drainWriteGroup(first writeRequest, group *[8]writeRequest) (int, *writeRequest) {
	const maxBytes = 1 << 20
	group[0] = first
	n, bytes := 1, first.batch.Bytes
	for n < len(group) && bytes < maxBytes {
		select {
		case next, ok := <-sb.writes:
			if !ok {
				return n, nil
			}
			if bytes+next.batch.Bytes > maxBytes {
				return n, &next
			}
			group[n] = next
			n++
			bytes += next.batch.Bytes
		default:
			return n, nil
		}
	}
	return n, nil
}

func (sb *signalBuf) dispatchWriteResult(group []writeRequest, errs []error, recs [][]byte) {
	job := walJob{recs: recs}
	for i, r := range group {
		if recs != nil && errs[i] == nil {
			job.done = append(job.done, r.done)
		} else {
			r.done <- errs[i]
		}
	}
	if recs != nil {
		// The syncer acknowledges once the record is durable. Meanwhile
		// this loop appends the next group: append and fsync overlap.
		sb.walCh <- job
	}
}

// appendGroup appends a group of requests to the current generation's
// appenders without flushing them: the appender flush (and, for a shared
// group, a transaction) is a fixed cost of 0.3-1.5 ms that dominated
// ingest, and it contends across signals inside DuckDB. Buffered rows
// become visible at the next flushAppenders: when a query acquires a
// snapshot, after appendLag, past appendFlushRows, or at rotation. An ACK
// means the rows are in the hot buffer, as before; they were never durable
// before the lake flush.
//
// A request that fails validation is refused before any of it is appended,
// so it leaves no rows behind and its neighbours are unaffected.
//
// With a WAL, recs are the group's encoded records (nil when nothing was
// accepted); the accepted requests are acknowledged once they are synced.
func (s *Store) appendGroup(sb *signalBuf, group []writeRequest) (errs []error, recs [][]byte) {
	sb.mu.Lock()
	defer sb.mu.Unlock()
	errs = make([]error, len(group))
	if checkSignalFailed(sb, errs) {
		return errs, nil
	}
	g := sb.cur
	var bytes int64
	var accepted int
	if sb.wal != nil {
		recs = [][]byte{initWalRecord(sb)}
	}
	for i, req := range group {
		nextRecs, rows, err, fatal := s.appendGroupReq(sb, g, req, recs)
		if fatal != nil {
			return s.failGroup(sb, errs, fatal), nil
		}
		recs = nextRecs
		if err != nil {
			errs[i] = err
			continue
		}
		sb.unflushedRows += rows
		g.rows += rows
		bytes += req.batch.Bytes
		accepted++
	}
	if accepted == 0 {
		recs = nil
	}
	if err := s.finishAppendGroup(sb, bytes); err != nil {
		for i := range errs {
			if errs[i] == nil {
				errs[i] = err
			}
		}
		return errs, nil
	}
	return errs, recs
}

func checkSignalFailed(sb *signalBuf, errs []error) bool {
	if sb.failed == nil && sb.wal != nil {
		if err := sb.wal.failure(); err != nil {
			sb.failed = fmt.Errorf("hot buffer %s unusable: %w", sb.name, err)
		}
	}
	if sb.failed == nil {
		return false
	}
	for i := range errs {
		errs[i] = sb.failed
	}
	return true
}

func initWalRecord(sb *signalBuf) []byte {
	if sb.wal == nil {
		return nil
	}
	var rec []byte
	select {
	case rec = <-sb.recPool:
	default:
	}
	return append(rec[:0], walVersion) // owned by the syncer once handed over
}

// ErrRequestTooLarge refuses a request whose WAL record would exceed
// walMaxRecord: replay could not read it back. It is not retryable.
var ErrRequestTooLarge = errors.New("request too large for one write-ahead log record")

func (s *Store) appendGroupReq(sb *signalBuf, g *gen, req writeRequest, recs [][]byte) ([][]byte, int64, error, error) {
	if err := validateBatch(sb, req.batch); err != nil {
		return recs, 0, err, nil // nothing of it appended
	}
	if sb.wal != nil {
		var err error
		if recs, err = encodeWALRequest(sb, recs, req.batch); err != nil {
			return recs, 0, err, nil
		}
	}
	rows, err := s.appendBatch(sb, g, req.batch)
	if err != nil {
		// A validated request failed inside DuckDB (out of memory, a
		// bug): part of it may be buffered, so the signal stops. The
		// acknowledged writes are in the WAL for the restart.
		return nil, 0, nil, err
	}
	return recs, rows, nil, nil
}

// encodeWALRequest appends b to the group's last record, or to a new one
// when it would push that record past walMaxRecord. On error recs are as
// before the call.
func encodeWALRequest(sb *signalBuf, recs [][]byte, b *Batch) ([][]byte, error) {
	last := len(recs) - 1
	rec := recs[last]
	mark := len(rec)
	enc, err := encodeBatch(rec, b)
	if err != nil {
		// enc is nil on error; rec still holds the earlier requests
		// (encodeBatch may have written into its spare capacity).
		recs[last] = rec[:mark]
		return recs, err
	}
	if len(enc) <= walMaxRecord {
		recs[last] = enc
		return recs, nil
	}
	recs[last] = enc[:mark]
	if mark > 1 { // the record holds earlier requests: try a record of its own
		fresh, err := encodeBatch(initWalRecord(sb), b)
		if err != nil {
			return recs, err
		}
		if len(fresh) <= walMaxRecord {
			return append(recs, fresh), nil
		}
	}
	return recs, fmt.Errorf("%w: %d bytes encoded, limit %d", ErrRequestTooLarge, len(enc)-mark+1, walMaxRecord)
}

func (s *Store) finishAppendGroup(sb *signalBuf, bytes int64) error {
	sb.dirty.Store(sb.unflushedRows > 0)
	if sb.unflushedRows >= s.appendFlushRows || s.appendLag <= 0 {
		if err := s.flushAppenders(sb); err != nil {
			return err
		}
	} else if err := s.drainDictArrow(sb); err != nil {
		return s.failAppenders(sb, err)
	}
	if limit := s.hotMax[sb.name]; sb.bytes.Add(bytes) >= limit && limit > 0 {
		select {
		case sb.flushReq <- struct{}{}:
		default:
		}
	}
	return nil
}

// failGroup marks the signal unusable and fails the whole group.
func (s *Store) failGroup(sb *signalBuf, errs []error, err error) []error {
	sb.failRows(err)
	s.log.Error("hot buffer failed", "signal", sb.name, "err", err)
	for j := range errs {
		errs[j] = sb.failed
	}
	return errs
}

// appendBatch appends one request's rows to g's appenders (unflushed).
// Caller holds sb.mu. On error some rows may already be buffered; the
// caller must reappend.
func (s *Store) appendBatch(sb *signalBuf, g *gen, b *Batch) (int64, error) {
	if sb.name == SignalMetrics {
		// Before the rows can be visible: a cached result computed from a
		// snapshot that includes them read the sequence after this mark.
		if err := s.markLate(b); err != nil {
			return 0, fmt.Errorf("results cache late-write marks: %w", err)
		}
	}
	if err := appendBatchSamples(g, b); err != nil {
		return 0, err
	}
	var newSeries []seriesRow
	for t, rows := range b.Rows {
		if err := s.ensureHotTable(sb, g, t); err != nil {
			return 0, err
		}
		if t == MetricsSeries && !s.series.off() {
			for _, r := range rows {
				newSeries = append(newSeries, seriesRowOf(r))
			}
		}
		if buf := g.arrow[t]; buf != nil {
			if err := appendArrowRows(buf, rows, g.dicts[t]); err != nil {
				return 0, err
			}
			continue
		}
		if err := appendAppenderRows(sb, g, t, rows); err != nil {
			return 0, err
		}
	}
	if len(newSeries) > 0 {
		// Before the rows are visible and before the ACK: the index may hold
		// a series without visible samples (a harmless superset), never the
		// reverse.
		g.seriesMu.Lock()
		g.series = append(g.series, newSeries...)
		g.seriesMu.Unlock()
	}
	return int64(b.Len()), nil
}

func appendBatchSamples(g *gen, b *Batch) error {
	if len(b.Samples) == 0 {
		return nil
	}
	if buf := g.arrow[MetricsSamples]; buf != nil {
		if err := appendArrowSamples(buf, b); err != nil {
			return fmt.Errorf("append samples: %w", err)
		}
		return nil
	}
	app := g.apps[MetricsSamples]
	for _, p := range b.Samples {
		var value driver.Value
		if !p.Stale {
			value = p.V
		}
		if err := app.AppendRow(b.SampleTenant, p.SeriesID, time.UnixMilli(p.T).UTC(), value); err != nil {
			return fmt.Errorf("append samples: %w", err)
		}
	}
	return nil
}

func (s *Store) ensureHotTable(sb *signalBuf, g *gen, t *Table) error {
	if g.arrow[t] != nil || g.apps[t] != nil {
		return nil
	}
	if !t.Lazy {
		return fmt.Errorf("table %s not in signal %s", t.Name, sb.name)
	}
	return s.createHotTable(sb, g, t)
}

func appendAppenderRows(sb *signalBuf, g *gen, t *Table, rows [][]any) error {
	app := g.apps[t]
	if app == nil {
		return fmt.Errorf("table %s not in signal %s", t.Name, sb.name)
	}
	dicts, dictPos := g.dicts[t], t.dictPositions()
	for _, r := range rows {
		// The appender copies values; reuse the scratch slice to avoid
		// one allocation per row on the hot ingest path.
		if cap(sb.scratch) < len(r) {
			sb.scratch = make([]driver.Value, len(r))
		}
		scratch := sb.scratch[:len(r)]
		for i, v := range r {
			scratch[i] = v
		}
		if err := resolveRowDicts(t, r, scratch, dicts, dictPos); err != nil {
			return err
		}
		if err := app.AppendRow(scratch...); err != nil {
			return fmt.Errorf("append %s: %w", t.Name, err)
		}
	}
	return nil
}

func resolveRowDicts(t *Table, r []any, scratch []driver.Value, dicts []*genDict, dictPos []int) error {
	for k, pos := range dictPos {
		if pos >= len(r) {
			return fmt.Errorf("append %s: row has %d values, too few for column %s", t.Name, len(r), t.dictColumns()[k].Name)
		}
		ls, ok := r[pos].(model.Labels)
		if !ok {
			return fmt.Errorf("append %s: column %s wants model.Labels, got %T", t.Name, t.dictColumns()[k].Name, r[pos])
		}
		id := ls.Hash()
		d := dicts[k]
		if _, ok := d.seen[id]; !ok {
			keys, vals := ls.KV()
			if err := d.app.AppendRow(id, keys, vals); err != nil {
				return fmt.Errorf("append %s: %w", d.name, err)
			}
			// Marked seen before the flush: a row and its entry
			// become visible in the same flushAppenders, entry first.
			d.seen[id] = struct{}{}
		}
		scratch[pos] = id
	}
	return nil
}

// flushAppenders makes buffered rows visible: dictionaries first, then the
// tables in flush order (metrics_series before metrics_samples), so a
// reader between two appender flushes may see an entry without its rows,
// never rows without their entry. Caller holds sb.mu.
func (s *Store) flushAppenders(sb *signalBuf) error {
	if !sb.dirty.Load() {
		return nil
	}
	g := sb.cur
	ordered := orderedTables(g)
	for _, t := range ordered {
		for _, d := range g.dicts[t] {
			if d.arrow != nil {
				if err := s.flushVia(sb.conn, sb.arrow, d.arrow, d.app); err != nil {
					return s.failAppenders(sb, err)
				}
			}
			if err := d.app.Flush(); err != nil {
				return s.failAppenders(sb, fmt.Errorf("append flush %s: %w", d.name, err))
			}
		}
	}
	for _, t := range ordered {
		if buf := g.arrow[t]; buf != nil {
			if err := s.insertArrowOn(sb.conn, sb.arrow, g, t, buf); err != nil {
				return s.failAppenders(sb, err)
			}
			continue
		}
		if err := g.apps[t].Flush(); err != nil {
			return s.failAppenders(sb, fmt.Errorf("append flush %s: %w", t.Name, err))
		}
	}
	sb.resetUnflushed()
	sb.appenderFlushes.Add(1)
	return nil
}

// failAppenders handles an appender flush error. Acknowledged rows may be
// partly lost, so the signal stops accepting writes instead of carrying on
// with a hole; the error is logged and returned to every later request.
func (s *Store) failAppenders(sb *signalBuf, err error) error {
	sb.failRows(err)
	sb.dirty.Store(false)
	s.log.Error("hot buffer failed", "signal", sb.name, "err", err)
	return sb.failed
}

// failRows marks the signal unusable for writes and reads. Caller holds sb.mu.
func (sb *signalBuf) failRows(err error) {
	failed := fmt.Errorf("hot buffer %s unusable: %w", sb.name, err)
	sb.failed = failed
	sb.lostRows.Store(&failed)
}

// resetUnflushed records that the buffered rows are visible.
func (sb *signalBuf) resetUnflushed() {
	sb.unflushedRows = 0
	sb.dirty.Store(false)
}

// makeVisible flushes the buffered rows of the given signals (all of them
// when none is named), so a snapshot sees every acknowledged write. A
// query names only the signal it reads: a metrics query does not pay for
// flushing logs and traces inside its critical path.
//
// It fails when a signal has lost acknowledged rows: a query would otherwise
// return an incomplete result without saying so. A restart recovers the rows
// from the WAL (see Failed).
func (s *Store) makeVisible(signals ...string) error {
	for _, sb := range s.signals {
		if len(signals) > 0 && !slices.Contains(signals, sb.name) {
			continue
		}
		if sb.dirty.Load() {
			sb.mu.Lock()
			err := s.flushAppenders(sb)
			sb.mu.Unlock()
			if err != nil {
				return err
			}
		}
		if err := sb.lostRows.Load(); err != nil {
			return *err
		}
	}
	return nil
}

// WriteGroups reports, per signal, write groups, the requests they carried
// and the appender flushes that made them visible.
func (s *Store) WriteGroups() map[string][3]int64 {
	out := map[string][3]int64{}
	for k, sb := range s.signals {
		out[k] = [3]int64{sb.groups.Load(), sb.grouped.Load(), sb.appenderFlushes.Load()}
	}
	return out
}

// WALReplay reports, per signal, what WAL recovery replayed at open: rows
// replayed, bytes skipped at a torn tail, and 1 when either happened (an
// unclean shutdown) else 0.
func (s *Store) WALReplay() map[string][3]int64 {
	out := make(map[string][3]int64, len(s.walReplay))
	for k, v := range s.walReplay {
		out[k] = v
	}
	return out
}

// Failed reports a signal whose hot buffer stopped accepting writes (an
// appender or WAL failure). It stays failed until the process restarts:
// health checks use it so an orchestrator restarts the process, and WAL
// replay recovers the acknowledged writes.
func (s *Store) Failed() error {
	for _, sig := range []string{SignalMetrics, SignalLogs, SignalTraces} {
		sb := s.signals[sig]
		sb.mu.Lock()
		err := sb.failed
		if err == nil && sb.wal != nil {
			err = sb.wal.failure()
		}
		sb.mu.Unlock()
		if err != nil {
			return err
		}
	}
	return nil
}

// Backlog reports the estimated bytes of rotated generations waiting for a
// lake commit, and the limit past which writes are refused (0: none).
func (s *Store) Backlog() (bytes, limit int64) { return s.backlog.Load(), s.backlogMax }

// HotBytes reports the approximate bytes buffered per signal.
func (s *Store) HotBytes() map[string]int64 {
	out := map[string]int64{}
	for k, sb := range s.signals {
		out[k] = sb.bytes.Load()
	}
	return out
}
