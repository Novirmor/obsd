package store

// Write-ahead log for the hot buffer, one per signal.
//
// A write group is encoded and appended to the signal's current segment
// before its requests are acknowledged, so an acknowledged write survives a
// process crash before the next lake flush. OBSD_WAL_SYNC picks what an
// ACK also survives: "batch" (default) attempts fsync on a ticker, but ACK
// does not wait for it, so a power loss can lose acknowledged writes; "always"
// fsyncs before every ACK (~0.7-0.9 ms on a local SSD, paid per closed-loop
// client); "off" leaves syncing to the kernel. Each hot generation owns the
// segments whose records it holds. A lake flush names those segments in its
// commit (commit_extra_info "wal:<node>:<seg>,..."), so the catalog says
// atomically which segments are in the lake. Only then are their files
// removed. On start, segments the catalog does not name are replayed into
// the first generation, which then owns them: every acknowledged write
// reaches the lake exactly once, even if the process dies between the
// commit and the removal.
//
// Record: u32 payload length, u32 CRC-32C of the payload, payload (see
// encodeBatch). A torn tail (short or bad record) ends a segment's replay.

import (
	"crypto/rand"
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/klauspost/compress/s2"

	"github.com/novirmor/obsd/internal/config"
	"github.com/novirmor/obsd/internal/envvar"
)

var castagnoli = crc32.MakeTable(crc32.Castagnoli)

// walMaxRecord bounds one record (a write group is at most ~1 MiB of
// request bytes; encoding stays within a small factor of that).
// Writers enforce it too (appendGroupReq): replay treats a longer record
// as a torn tail, so one that was written could never be read back.
var walMaxRecord = 256 << 20 // a variable for tests

// walSink is the persistence backend for hot-buffer write-ahead segments.
// Local disk uses *walWriter; split Valkey WAL uses *redisWALWriter.
type walSink interface {
	start() (string, error)
	write(payloads [][]byte) error
	failure() error
	fail(err error)
	startSync()
	close() error
	removeSegment(seg string) error
}

// walOptions come from the environment; a config field would change the
// -print-config output.
// The WAL is on by default for processes with the ingest role (see
// walDefaultDir); OBSD_WAL_DIR=off or OBSD_WAL_BACKEND=off turns it off.
type walOptions struct {
	dir     string // empty: no local WAL
	sync    walSync
	backend string
}

type walSync int

const (
	walSyncBatch walSync = iota
	walSyncAlways
	walSyncOff
)

// walSyncEvery is the batch mode's fsync interval.
const walSyncEvery = 10 * time.Millisecond

func walOptionsFromEnv(cfg *config.Config) (walOptions, error) {
	backend, err := envvar.Enum("OBSD_WAL_BACKEND", "auto", "auto", "local", "redis", "off")
	if err != nil {
		return walOptions{}, err
	}
	o := walOptions{dir: os.Getenv("OBSD_WAL_DIR"), backend: backend}
	switch {
	case o.dir == "off" || backend == "off":
		o.dir = ""
	case o.dir == "" && cfg.HasRole("ingest"):
		o.dir = walDefaultDir(cfg)
	}
	mode, err := envvar.Enum("OBSD_WAL_SYNC", "batch", "batch", "always", "off")
	if err != nil {
		return o, err
	}
	switch mode {
	case "always":
		o.sync = walSyncAlways
	case "off":
		o.sync = walSyncOff
	}
	return o, nil
}

// walDefaultDir places the WAL beside a file catalog (<dsn>.obsd-wal): its
// segments are named by that catalog's commits, so the two belong
// together. With a server catalog (postgres) it goes beside the DuckDB
// temp directory; with neither there is no local disk to use and the WAL
// stays off.
func walDefaultDir(cfg *config.Config) string {
	c := cfg.Storage.Catalog
	switch c.Type {
	case "duckdb", "sqlite":
		if c.DSN != "" && !strings.HasPrefix(c.DSN, ":") {
			return c.DSN + ".obsd-wal" // not ".wal": DuckDB keeps its own log there
		}
	}
	if t := cfg.Query.DuckDB.TempDir; t != "" {
		return filepath.Join(filepath.Dir(filepath.Clean(t)), "wal")
	}
	return ""
}

// walNode returns this WAL directory's node id, creating it once. Several
// processes may share a catalog; each one's segments are named by its node.
func walNode(dir string) (string, error) {
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return "", err
	}
	p := filepath.Join(dir, "node")
	b, err := os.ReadFile(p)
	if err == nil {
		if id := strings.TrimSpace(string(b)); id != "" {
			return id, nil
		}
	} else if !errors.Is(err, os.ErrNotExist) {
		return "", err
	}
	id := strings.ToLower(rand.Text()[:16])
	tmp := p + ".tmp"
	if err := os.WriteFile(tmp, []byte(id+"\n"), 0o644); err != nil {
		return "", err
	}
	if err := syncFile(tmp); err != nil {
		return "", err
	}
	if err := os.Rename(tmp, p); err != nil {
		return "", err
	}
	return id, syncDir(dir)
}

func syncFile(p string) error {
	f, err := os.Open(p)
	if err != nil {
		return err
	}
	defer f.Close()
	return f.Sync()
}

func syncDir(dir string) error {
	d, err := os.Open(dir)
	if err != nil {
		return err
	}
	defer d.Close()
	return d.Sync()
}

// walWriter appends to one signal's current segment. The syncer writes;
// segment switches happen behind a barrier (see signalBuf.walBarrier).
// A batch-mode fsync loop runs on its own goroutine: a slow fsync must not
// delay record writes or acknowledgements (G1).
type walWriter struct {
	dir  string // per-signal directory
	sync walSync

	mu    sync.Mutex
	dirty bool // written since the last fsync (batch mode)
	f     *os.File
	seg   string
	off   int64
	last  int64 // last segment id, to keep ids increasing within a process
	buf   []byte

	// syncMu serialises fsync with segment close/start, so the sync loop
	// never touches a file that is being closed. Writes do not take it:
	// WriteAt and Sync may run concurrently on the same file.
	syncMu sync.Mutex

	// broken is sticky and read without a lock: appendGroup checks it on
	// every group and must never wait behind an fsync or a write.
	broken atomic.Pointer[walFailure]

	stop, done chan struct{} // batch-mode fsync loop; nil otherwise
}

type walFailure struct{ err error }

// walJob is one write group's records and the requests it acknowledges,
// or (barrier != nil) a marker the syncer closes once everything before it
// is written. A group usually fits one record; it takes more when the next
// request would push a record past walMaxRecord. A request never spans
// records.
type walJob struct {
	recs    [][]byte
	done    []chan error
	barrier chan struct{}
}

// failure reports the sticky error, if any. It takes no lock: the write
// loop calls it before every group and must not wait for an fsync.
func (w *walWriter) failure() error {
	if p := w.broken.Load(); p != nil {
		return p.err
	}
	return nil
}

// fail records the first sticky error; later errors are ignored.
func (w *walWriter) fail(err error) {
	w.broken.CompareAndSwap(nil, &walFailure{err: err})
}

// syncLoop writes queued records, coalescing whatever is waiting into one
// write. In always mode it fsyncs before acknowledging; batch mode fsyncs
// on the separate loop started by newWALWriter, so a slow fsync never
// delays a record write or an acknowledgement. Rows are appended before
// their record is durable, so a query may see a row just before it is
// acknowledged; if the log then fails, the signal stops accepting writes
// (the rows of the failed requests stay in the hot buffer: a client retry
// may duplicate them).
func (sb *signalBuf) syncLoop() {
	defer close(sb.walEnd)
	w := sb.wal
	var jobs []walJob
	var recs [][]byte
	for {
		job, ok := <-sb.walCh
		if !ok {
			return
		}
		jobs = sb.drainWalJobs(job, jobs[:0])
		recs = recs[:0]
		for _, j := range jobs {
			recs = append(recs, j.recs...)
		}
		var err error
		if len(recs) > 0 {
			err = w.write(recs)
		}
		sb.finishWalJobs(jobs, err)
		clear(jobs)
	}
}

func (sb *signalBuf) drainWalJobs(first walJob, jobs []walJob) []walJob {
	jobs = append(jobs, first)
	for len(jobs) < cap(sb.walCh) {
		select {
		case j, ok := <-sb.walCh:
			if !ok {
				return jobs
			}
			jobs = append(jobs, j)
		default:
			return jobs
		}
	}
	return jobs
}

func (sb *signalBuf) finishWalJobs(jobs []walJob, err error) {
	for _, j := range jobs {
		for _, d := range j.done {
			d <- err
		}
		if j.barrier != nil {
			close(j.barrier)
		}
		for _, rec := range j.recs {
			select {
			case sb.recPool <- rec[:0]:
			default:
			}
		}
	}
}

// syncDirty fsyncs what batch mode has written since the last fsync. It
// runs on its own goroutine and holds no lock across f.Sync: writes go on
// concurrently. syncMu keeps a segment from closing mid-fsync.
func (w *walWriter) syncDirty() {
	w.syncMu.Lock()
	defer w.syncMu.Unlock()
	w.mu.Lock()
	if !w.dirty || w.f == nil || w.failure() != nil {
		w.mu.Unlock()
		return
	}
	f := w.f
	w.dirty = false
	w.mu.Unlock()
	if err := f.Sync(); err != nil {
		w.fail(fmt.Errorf("wal sync: %w", err))
	}
}

// fsyncLoop periodically syncs the current segment in batch mode. A write
// racing with the sync may or may not be covered by it; the next tick picks
// it up because write sets dirty again.
func (w *walWriter) fsyncLoop() {
	defer close(w.done)
	t := time.NewTicker(walSyncEvery)
	defer t.Stop()
	for {
		select {
		case <-w.stop:
			return // closeSeg syncs; a crash simulation must not
		case <-t.C:
			w.syncDirty()
		}
	}
}

// stopSync stops the batch fsync loop, if one runs. It must be called
// before closing the current segment outside close()/start().
func (w *walWriter) stopSync() {
	if w.stop != nil {
		close(w.stop)
		<-w.done
		w.stop = nil
	}
}

// walBarrier returns once every record queued before it is written.
func (sb *signalBuf) walBarrier() {
	b := make(chan struct{})
	sb.walCh <- walJob{barrier: b}
	<-b
}

func newWALWriter(root, signal string, sync walSync) (*walWriter, error) {
	dir := filepath.Join(root, signal)
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return nil, err
	}
	return &walWriter{dir: dir, sync: sync}, nil
}

// startSync starts the batch-mode fsync loop once the store is ready.
func (w *walWriter) startSync() {
	if w.sync != walSyncBatch || w.stop != nil {
		return
	}
	w.stop, w.done = make(chan struct{}), make(chan struct{})
	go w.fsyncLoop()
}

func (w *walWriter) path(seg string) string { return filepath.Join(w.dir, seg+".wal") }

func (w *walWriter) removeSegment(seg string) error {
	err := os.Remove(w.path(seg))
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	return err
}

// start opens a new, empty segment and returns its id.
func (w *walWriter) start() (string, error) {
	w.syncMu.Lock()
	defer w.syncMu.Unlock()
	w.mu.Lock()
	defer w.mu.Unlock()
	if err := w.closeSegLocked(); err != nil {
		return "", err
	}
	id := max(time.Now().UnixNano(), w.last+1)
	for {
		seg := fmt.Sprintf("%016x", id)
		f, err := os.OpenFile(w.path(seg), os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0o644)
		if errors.Is(err, os.ErrExist) {
			id++
			continue
		}
		if err != nil {
			return "", fmt.Errorf("wal segment: %w", err)
		}
		if err := syncDir(w.dir); err != nil {
			f.Close()
			return "", fmt.Errorf("wal segment: %w", err)
		}
		w.f, w.seg, w.off, w.last = f, seg, 0, id
		return seg, nil
	}
}

// closeSeg syncs and closes the current segment, if any.
func (w *walWriter) closeSeg() error {
	w.syncMu.Lock()
	defer w.syncMu.Unlock()
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.closeSegLocked()
}

// close stops the batch fsync loop, then syncs and closes the segment.
func (w *walWriter) close() error {
	w.stopSync()
	return w.closeSeg()
}

func (w *walWriter) closeSegLocked() error {
	if w.f == nil {
		return nil
	}
	f := w.f
	w.f = nil
	err := f.Sync()
	return errors.Join(err, f.Close())
}

// write appends one record per payload and syncs them together. On
// failure the segment is truncated back, so no partial record stays, and
// the writer turns broken: acknowledged rows are already in the hot
// buffer, so the signal must stop rather than carry on with a hole.
func (w *walWriter) write(payloads [][]byte) error {
	w.mu.Lock()
	defer w.mu.Unlock()
	if err := w.failure(); err != nil {
		return err
	}
	if w.f == nil {
		err := errors.New("wal: no open segment")
		w.fail(err)
		return err
	}
	need := 0
	for _, p := range payloads {
		need += 8 + len(p)
	}
	rec := slices.Grow(w.buf[:0], need)
	for _, p := range payloads {
		rec = binary.LittleEndian.AppendUint32(rec, uint32(len(p)))
		rec = binary.LittleEndian.AppendUint32(rec, crc32.Checksum(p, castagnoli))
		rec = append(rec, p...)
	}
	w.buf = rec
	_, err := w.f.WriteAt(rec, w.off)
	if err == nil && w.sync == walSyncAlways {
		err = w.f.Sync()
	}
	if err != nil {
		werr := fmt.Errorf("wal write: %w", err)
		if terr := w.f.Truncate(w.off); terr != nil {
			werr = errors.Join(werr, terr)
		}
		w.fail(werr)
		return werr
	}
	w.off += int64(len(rec))
	w.dirty = w.sync == walSyncBatch
	if cap(w.buf) > 4<<20 {
		w.buf = nil // do not pin a burst's buffer
	}
	return nil
}

// EncodeBatchWire encodes b into an S2-compressed wire frame for peer forwarding.
func EncodeBatchWire(b *Batch) ([]byte, error) {
	raw, err := encodeBatch([]byte{walVersion}, b)
	if err != nil {
		return nil, err
	}
	return s2.Encode(nil, raw), nil
}

// DecodeBatchWire decodes an S2-compressed wire frame produced by EncodeBatchWire.
func DecodeBatchWire(frame []byte, signal string) (*Batch, error) {
	n, err := s2.DecodedLen(frame)
	if err != nil {
		return nil, fmt.Errorf("wire batch length: %w", err)
	}
	if n > walMaxRecord {
		return nil, fmt.Errorf("wire batch too large (%d > %d)", n, walMaxRecord)
	}
	raw, err := s2.Decode(nil, frame)
	if err != nil {
		return nil, fmt.Errorf("wire batch decompress: %w", err)
	}
	if len(raw) < 1 || raw[0] != walVersion {
		return nil, fmt.Errorf("unsupported wire batch version")
	}
	tables := map[string]*Table{}
	for _, tb := range SignalTables(signal) {
		tables[tb.Name] = tb
	}
	batches, err := decodeBatches(raw, tables)
	if err != nil {
		return nil, fmt.Errorf("wire batch decode: %w", err)
	}
	if len(batches) == 0 {
		return &Batch{}, nil
	}
	return batches[0], nil
}
