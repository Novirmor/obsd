package store

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/novirmor/obsd/internal/config"
	"github.com/novirmor/obsd/internal/model"
)

func TestWALBatchEncoding(t *testing.T) {
	ts := time.Date(2026, 11, 22, 10, 0, 0, 123456789, time.UTC)
	in := &Batch{SampleTenant: "t1", Samples: []MetricPoint{{SeriesID: 1<<63 + 5, T: -3, V: 2.5}, {SeriesID: 2, T: 4, Stale: true}}, Bytes: 77}
	in.Add(Logs, LogRow(&LogRecord{
		Tenant: "t1", Ts: ts, ObservedTs: ts, StreamID: 9, SeverityNumber: -2,
		Labels: model.Labels{{Name: "app", Value: "a"}}, Attrs: model.Labels{}, Body: "héllo",
	}))
	in.Add(MetricsSeries, SeriesRow("t1", Day(ts), 3, "m", model.Labels{{Name: "__name__", Value: "m"}}))
	in.Add(MetricsSamples, []any{"t1", uint64(3), ts, nil})
	in.Add(MetricsHistograms, HistogramRow("t1", HistogramPoint{
		SeriesID: 3, T: ts.UnixMilli(), Schema: -1, ZeroThreshold: 0.01, ZeroCount: 2, Count: 3, Sum: 4,
		CounterResetHint: 1, PosSpans: []HistogramSpan{{O: 1, L: 2}}, PosBuckets: []float64{1.5, 2.5},
		NegSpans: []HistogramSpan{{O: -1, L: 1}}, NegBuckets: []float64{3.5}, CustomValues: []float64{},
	}))
	in.Add(Spans, []any{int64(-7), 1.5, true, false})
	buf, err := encodeBatch([]byte{walVersion}, in)
	if err != nil {
		t.Fatal(err)
	}
	buf, err = encodeBatch(buf, &Batch{})
	if err != nil {
		t.Fatal(err)
	}
	tables := map[string]*Table{}
	for _, sig := range []string{SignalMetrics, SignalLogs, SignalTraces} {
		for _, tb := range SignalTables(sig) {
			tables[tb.Name] = tb
		}
	}
	out, err := decodeBatches(buf, tables)
	if err != nil {
		t.Fatal(err)
	}
	if len(out) != 2 || !reflect.DeepEqual(out[0], in) || out[1].Len() != 0 {
		t.Fatalf("round trip:\n got %#v\nwant %#v", out[0], in)
	}
	if _, err := encodeBatch(nil, &Batch{Rows: map[*Table][][]any{Logs: {{struct{}{}}}}}); err == nil {
		t.Fatal("encoded an unsupported value type")
	}
	for cut := 2; cut < len(buf)-4; cut += 7 { // the last 4 bytes are the empty batch
		if _, err := decodeBatches(buf[:cut], tables); err == nil {
			t.Fatalf("decoded a record cut at %d", cut)
		}
	}
}

// walStore opens a store whose lake, catalog and WAL live under dir.
func walStore(t *testing.T, dir string) *Store {
	t.Helper()
	t.Setenv("OBSD_WAL_DIR", filepath.Join(dir, "wal"))
	cfg, err := config.LoadPreset("small")
	if err != nil {
		t.Fatal(err)
	}
	cfg.Storage.LocalDataPath = filepath.Join(dir, "data")
	cfg.Storage.Catalog.DSN = filepath.Join(dir, "catalog")
	st, err := Open(context.Background(), cfg, slog.New(slog.NewTextHandler(io.Discard, nil)))
	if err != nil {
		t.Fatal(err)
	}
	return st
}

// crash stops a store the way a killed process would leave it: the hot
// buffer is gone, nothing is flushed, the WAL files stay as written.
func crash(t *testing.T, s *Store) {
	t.Helper()
	s.closed.Store(true)
	for _, sb := range s.signals {
		close(sb.writes)
	}
	close(s.gcStop)
	<-s.gcDone
	for _, sb := range s.signals {
		sb.mu.Lock()
		for _, t := range sb.tables {
			if app := sb.cur.apps[t]; app != nil {
				app.Clear()
				app.Close()
			}
			for _, d := range sb.cur.dicts[t] {
				d.app.Clear()
				d.app.Close()
			}
		}
		close(sb.walCh)
		<-sb.walEnd
		if lw, ok := sb.wal.(*walWriter); ok {
			lw.stopSync() // no final fsync: what the kernel has is what survives
			if lw.f != nil {
				lw.f.Close()
			}
		}
		sb.conn.Close()
		sb.mu.Unlock()
	}
	if err := s.DB.Close(); err != nil {
		t.Fatal(err)
	}
	s.cn.Close()
}

func walWrite(t *testing.T, s *Store, i int) {
	t.Helper()
	ls := model.Labels{{Name: "__name__", Value: "m"}, {Name: "i", Value: "x"}}
	b := &Batch{SampleTenant: "t1", Samples: []MetricPoint{{SeriesID: ls.Hash(), T: int64(1000 + i), V: float64(i)}}}
	b.Add(MetricsSeries, SeriesRow("t1", Day(time.UnixMilli(1000)), ls.Hash(), "m", ls))
	if err := s.Append(SignalMetrics, b); err != nil {
		t.Fatal(err)
	}
	l := &Batch{}
	l.Add(Logs, LogRow(logRec(i, model.Labels{{Name: "app", Value: "a"}}, model.Labels{{Name: "k", Value: "v"}})))
	if err := s.Append(SignalLogs, l); err != nil {
		t.Fatal(err)
	}
}

// walCounts reports visible samples and log lines, and the samples whose
// series resolve (the metrics_series join).
func walCounts(t *testing.T, s *Store) (samples, logs, named int) {
	t.Helper()
	ctx := context.Background()
	sn, err := s.Acquire(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer sn.Release()
	if err := s.DB.QueryRowContext(ctx, "SELECT count(*), count(metric_name) FROM "+sn.From(ctx, MetricsSamples).String()).Scan(&samples, &named); err != nil {
		t.Fatal(err)
	}
	if err := s.DB.QueryRowContext(ctx, "SELECT count(*) FROM "+sn.From(ctx, Logs).String()+" WHERE labels::VARCHAR = '{app=a}' AND attrs::VARCHAR = '{k=v}'").Scan(&logs); err != nil {
		t.Fatal(err)
	}
	return
}

func segmentFiles(t *testing.T, dir, signal string) []string {
	t.Helper()
	segs, err := listSegments(filepath.Join(dir, "wal", signal))
	if err != nil {
		t.Fatal(err)
	}
	return segs
}

func TestWALReplayAfterCrash(t *testing.T) {
	dir := t.TempDir()
	s := walStore(t, dir)
	for i := range 5 {
		walWrite(t, s, i)
	}
	crash(t, s)

	s = walStore(t, dir)
	if sm, lg, named := walCounts(t, s); sm != 5 || lg != 5 || named != 5 {
		t.Fatalf("after replay: samples=%d logs=%d named=%d, want 5 each", sm, lg, named)
	}
	if wr := s.WALReplay(); wr[SignalMetrics][0] != 10 || wr[SignalMetrics][2] != 1 || wr[SignalLogs][0] != 5 || wr[SignalLogs][2] != 1 {
		t.Fatalf("replay stats after crash: %+v, want 10 and 5 replayed rows, unclean=1", wr)
	}
	walWrite(t, s, 5)
	if err := s.Flush(context.Background()); err != nil {
		t.Fatal(err)
	}
	walWrite(t, s, 6)
	crash(t, s)

	// Flushed rows come from the lake only, unflushed ones from the WAL.
	s = walStore(t, dir)
	if sm, lg, _ := walCounts(t, s); sm != 7 || lg != 7 {
		t.Fatalf("after flush and second crash: samples=%d logs=%d, want 7", sm, lg)
	}
	if err := s.Close(context.Background()); err != nil {
		t.Fatal(err)
	}
	for _, sig := range []string{SignalMetrics, SignalLogs, SignalTraces} {
		if segs := segmentFiles(t, dir, sig); len(segs) != 0 {
			t.Fatalf("%s segments left after a clean close: %v", sig, segs)
		}
	}
	s = walStore(t, dir)
	defer s.Close(context.Background())
	if sm, lg, _ := walCounts(t, s); sm != 7 || lg != 7 {
		t.Fatalf("after clean restart: samples=%d logs=%d, want 7", sm, lg)
	}
	for sig, wr := range s.WALReplay() {
		if wr != [3]int64{0, 0, 0} {
			t.Fatalf("replay stats after clean restart, %s: %+v, want all zero", sig, wr)
		}
	}
}

// A crash between the lake commit and the segment removal must not replay
// the committed segment.
func TestWALCommittedSegmentNotReplayed(t *testing.T) {
	dir := t.TempDir()
	s := walStore(t, dir)
	for i := range 3 {
		walWrite(t, s, i)
	}
	segDir := filepath.Join(dir, "wal", SignalMetrics)
	segs := segmentFiles(t, dir, SignalMetrics)
	saved := map[string][]byte{}
	for _, seg := range segs {
		b, err := os.ReadFile(filepath.Join(segDir, seg+".wal"))
		if err != nil {
			t.Fatal(err)
		}
		saved[seg] = b
	}
	if err := s.Flush(context.Background()); err != nil {
		t.Fatal(err)
	}
	crash(t, s)
	for seg, b := range saved { // as if the removal never happened
		if err := os.WriteFile(filepath.Join(segDir, seg+".wal"), b, 0o644); err != nil {
			t.Fatal(err)
		}
	}
	s = walStore(t, dir)
	defer s.Close(context.Background())
	if sm, lg, _ := walCounts(t, s); sm != 3 || lg != 3 {
		t.Fatalf("samples=%d logs=%d, want 3: a committed segment was replayed", sm, lg)
	}
	for _, seg := range segmentFiles(t, dir, SignalMetrics) {
		if _, ok := saved[seg]; ok {
			t.Fatalf("committed segment %s not removed at start", seg)
		}
	}
}

// A torn last record (the process died mid-write) ends the replay; the
// records before it survive.
func TestWALTornTail(t *testing.T) {
	dir := t.TempDir()
	s := walStore(t, dir)
	for i := range 2 {
		walWrite(t, s, i)
	}
	seg := s.signals[SignalMetrics].wal.(*walWriter).seg
	crash(t, s)
	p := filepath.Join(dir, "wal", SignalMetrics, seg+".wal")
	f, err := os.OpenFile(p, os.O_APPEND|os.O_WRONLY, 0)
	if err != nil {
		t.Fatal(err)
	}
	f.Write([]byte{200, 0, 0, 0, 1, 2, 3}) // a header promising more than follows
	f.Close()
	s = walStore(t, dir)
	defer s.Close(context.Background())
	if sm, lg, _ := walCounts(t, s); sm != 2 || lg != 2 {
		t.Fatalf("samples=%d logs=%d, want 2", sm, lg)
	}
	if wr := s.WALReplay(); wr[SignalMetrics][0] != 4 || wr[SignalMetrics][1] == 0 || wr[SignalMetrics][2] != 1 {
		t.Fatalf("replay stats after torn tail: %+v, want 4 rows, torn bytes > 0, unclean=1", wr)
	}
	if _, err := os.Stat(p + ".torn"); err != nil {
		t.Fatalf("no copy of the torn segment kept: %v", err)
	}
	if segs := segmentFiles(t, dir, SignalMetrics); slices.ContainsFunc(segs, func(id string) bool { return strings.Contains(id, "torn") }) {
		t.Fatalf("the .torn copy is listed as a segment: %v", segs)
	}
}

func TestFlushRequestsSharedChannel(t *testing.T) {
	s := openTestStore(t)
	first := s.FlushRequests()
	if s.FlushRequests() != first {
		t.Fatal("FlushRequests returned a new channel on the second call")
	}
}

// failure() is called by appendGroup on every write group: it must not
// wait behind an fsync or a record write, or the whole signal stalls (G0
// attributed 54% of mutex delay to that).
func TestWALFailureDoesNotWaitForWriterLock(t *testing.T) {
	w := &walWriter{}
	w.mu.Lock()
	defer w.mu.Unlock()
	done := make(chan error, 1)
	go func() { done <- w.failure() }()
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("failure() = %v, want nil", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("failure() blocked on walWriter.mu")
	}
}

// A write must be acknowledged while an fsync is in progress: the batch
// fsync loop holds syncMu across f.Sync, and the write/ack path must not
// need it.
func TestWALWriteDoesNotWaitForFsync(t *testing.T) {
	dir := t.TempDir()
	s := walStore(t, dir)
	defer s.Close(context.Background())
	sb := s.signals[SignalLogs]
	lw := sb.wal.(*walWriter)
	lw.syncMu.Lock()
	defer lw.syncMu.Unlock()

	done := make(chan error, 1)
	go func() {
		rec := logRec(1, model.Labels{{Name: "app", Value: "a"}}, model.Labels{})
		b := &Batch{}
		b.Add(Logs, LogRow(rec))
		done <- s.Append(SignalLogs, b)
	}()
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("Append during fsync: %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("Append blocked while an fsync was in progress")
	}
}

func TestWALDefaultDir(t *testing.T) {
	cfg, err := config.LoadPreset("small")
	if err != nil {
		t.Fatal(err)
	}
	cfg.Storage.Catalog.Type, cfg.Storage.Catalog.DSN = "duckdb", "/data/catalog.ducklake"
	t.Setenv("OBSD_WAL_DIR", "")
	if o, _ := walOptionsFromEnv(cfg); o.dir != "/data/catalog.ducklake.obsd-wal" || o.sync != walSyncBatch {
		t.Fatalf("file catalog: %+v", o)
	}
	cfg.Storage.Catalog.Type, cfg.Storage.Catalog.DSN = "postgres", "host=pg"
	cfg.Query.DuckDB.TempDir = "/data/spill"
	if o, _ := walOptionsFromEnv(cfg); o.dir != "/data/wal" {
		t.Fatalf("server catalog: %+v", o)
	}
	cfg.Query.DuckDB.TempDir = ""
	if o, _ := walOptionsFromEnv(cfg); o.dir != "" {
		t.Fatalf("no local disk: %+v", o)
	}
	t.Setenv("OBSD_WAL_DIR", "off")
	cfg.Storage.Catalog.Type, cfg.Storage.Catalog.DSN = "duckdb", "/data/catalog.ducklake"
	if o, _ := walOptionsFromEnv(cfg); o.dir != "" {
		t.Fatalf("off: %+v", o)
	}
	t.Setenv("OBSD_WAL_DIR", "")
	cfg.Roles = []string{"query"}
	if o, _ := walOptionsFromEnv(cfg); o.dir != "" {
		t.Fatalf("query-only: %+v", o)
	}
}

func sampleBatch(n, base int) *Batch {
	b := &Batch{SampleTenant: "t1", Bytes: int64(40 * n)}
	for i := range n {
		b.Samples = append(b.Samples, MetricPoint{SeriesID: 7, T: int64(base + i), V: float64(i)})
	}
	return b
}

// A write group whose requests do not fit one record is split across
// records, each within walMaxRecord, and a request too large for a record
// of its own is refused: replay reads every acknowledged request back.
func TestWALRecordLimit(t *testing.T) {
	defer func(v int) { walMaxRecord = v }(walMaxRecord)
	walMaxRecord = 1000
	dir := t.TempDir()
	s := walStore(t, dir)
	if err := s.Append(SignalMetrics, sampleBatch(100, 0)); !errors.Is(err, ErrRequestTooLarge) {
		t.Fatalf("oversized request: err = %v, want ErrRequestTooLarge", err)
	}
	// Two requests that fit a record alone but not together, in one group.
	sb := s.signals[SignalMetrics]
	group := []writeRequest{{sampleBatch(30, 0), make(chan error, 1)}, {sampleBatch(30, 100), make(chan error, 1)}}
	errs, recs := s.appendGroup(sb, group)
	if len(recs) != 2 {
		t.Fatalf("group encoded into %d records, want 2", len(recs))
	}
	for _, r := range recs {
		if len(r) > walMaxRecord {
			t.Fatalf("record of %d bytes exceeds the limit %d", len(r), walMaxRecord)
		}
	}
	sb.dispatchWriteResult(group, errs, recs)
	for _, r := range group {
		if err := <-r.done; err != nil {
			t.Fatal(err)
		}
	}
	crash(t, s)
	s = walStore(t, dir)
	defer s.Close(context.Background())
	if wr := s.WALReplay(); wr[SignalMetrics][0] != 60 || wr[SignalMetrics][1] != 0 {
		t.Fatalf("replay stats: %+v, want 60 rows and no torn bytes", wr)
	}
}

func badLogBatch(i int) *Batch {
	b := &Batch{}
	rec := logRec(i, model.Labels{{Name: "app", Value: "a"}}, nil)
	rec.Body = "bad \xc3 byte"
	b.Add(Logs, LogRow(rec))
	return b
}

// One string that is not valid UTF-8 used to be acknowledged, then fail
// the hot generation's materialization and so the whole signal, again on
// every restart from the WAL. It is refused up front now, and a replayed
// record of that kind is dropped.
func TestInvalidUTF8RefusedAndSkippedOnReplay(t *testing.T) {
	dir := t.TempDir()
	s := walStore(t, dir)
	if err := s.Append(SignalLogs, badLogBatch(0)); !errors.Is(err, ErrInvalidUTF8) {
		t.Fatalf("append with invalid UTF-8: err = %v, want ErrInvalidUTF8", err)
	}
	walWrite(t, s, 1)
	// A record written before the check existed: straight into the WAL.
	sb := s.signals[SignalLogs]
	rec, err := encodeBatch([]byte{walVersion}, badLogBatch(2))
	if err != nil {
		t.Fatal(err)
	}
	sb.walBarrier()
	if err := sb.wal.write([][]byte{rec}); err != nil {
		t.Fatal(err)
	}
	walWrite(t, s, 3)
	crash(t, s)
	s = walStore(t, dir)
	defer s.Close(context.Background())
	if err := s.Failed(); err != nil {
		t.Fatalf("replay failed the store: %v", err)
	}
	if err := s.Flush(context.Background()); err != nil {
		t.Fatalf("flush after replay: %v", err)
	}
	if _, lg, _ := walCounts(t, s); lg != 2 {
		t.Fatalf("log lines after replay = %d, want the 2 valid ones", lg)
	}
}
