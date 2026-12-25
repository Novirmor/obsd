package store

import (
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"sync"
	"sync/atomic"
	"time"

	"github.com/klauspost/compress/s2"
	"github.com/redis/go-redis/v9"
)

// Shared Valkey write-ahead log for split ingesters.
//
// Each batch record is S2-compressed, checksummed with CRC-32C, and appended to
// obsd:wal:<node>:<signal>:<seg> (tracked in obsd:wal:<node>:segs). Keys carry
// no EXPIRE TTL so volatile-lru cache eviction never drops uncommitted records.
// Once a DuckLake flush commits the segment, removeSegment deletes the list.

const (
	redisWALCodecS2 byte = 1
	redisWALHeader       = 1 + 4 + 4
	redisWALTimeout      = 2 * time.Second
)

func redisWALSegsKey(node string) string {
	return "obsd:wal:" + node + ":segs"
}

func redisWALSegKey(node, signal, seg string) string {
	return "obsd:wal:" + node + ":" + signal + ":" + seg
}

func redisWALMember(signal, seg string) string {
	return signal + ":" + seg
}

func encodeRedisWALFrame(payload []byte) []byte {
	comp := s2.Encode(nil, payload) //nolint:staticcheck // SA1019: MinLZ blocks would be a new wire and WAL format
	out := make([]byte, redisWALHeader+len(comp))
	out[0] = redisWALCodecS2
	binary.LittleEndian.PutUint32(out[1:5], uint32(len(comp)))
	binary.LittleEndian.PutUint32(out[5:9], crc32.Checksum(comp, castagnoli))
	copy(out[9:], comp)
	return out
}

func decodeRedisWALFrame(frame []byte, tables map[string]*Table) ([]*Batch, error) {
	if len(frame) < redisWALHeader {
		return nil, fmt.Errorf("short redis wal frame (%d bytes)", len(frame))
	}
	if frame[0] != redisWALCodecS2 {
		return nil, fmt.Errorf("unsupported redis wal codec %d", frame[0])
	}
	n := binary.LittleEndian.Uint32(frame[1:5])
	if int(n) > walMaxRecord || len(frame) != redisWALHeader+int(n) {
		return nil, fmt.Errorf("invalid redis wal frame length %d (have %d)", n, len(frame)-redisWALHeader)
	}
	comp := frame[redisWALHeader:]
	if crc32.Checksum(comp, castagnoli) != binary.LittleEndian.Uint32(frame[5:9]) {
		return nil, errors.New("redis wal frame checksum mismatch")
	}
	raw, err := s2.Decode(nil, comp)
	if err != nil {
		return nil, fmt.Errorf("s2 decode: %w", err)
	}
	return decodeBatches(raw, tables)
}

type redisWALWriter struct {
	c            redis.UniversalClient
	node         string
	signal       string
	waitReplicas int

	mu     sync.Mutex
	seg    string
	last   int64
	broken atomic.Pointer[walFailure]
}

func newRedisWALWriter(c redis.UniversalClient, node, signal string, waitReplicas int) *redisWALWriter {
	return &redisWALWriter{
		c:            c,
		node:         node,
		signal:       signal,
		waitReplicas: waitReplicas,
	}
}

func (w *redisWALWriter) failure() error {
	if p := w.broken.Load(); p != nil {
		return p.err
	}
	return nil
}

func (w *redisWALWriter) fail(err error) {
	w.broken.CompareAndSwap(nil, &walFailure{err: err})
}

func (w *redisWALWriter) startSync() {}

func (w *redisWALWriter) close() error { return nil }

func (w *redisWALWriter) start() (string, error) {
	w.mu.Lock()
	defer w.mu.Unlock()
	id := max(time.Now().UnixNano(), w.last+1)
	w.last = id
	w.seg = fmt.Sprintf("%016x", id)
	return w.seg, nil
}

func (w *redisWALWriter) write(payloads [][]byte) error {
	if len(payloads) == 0 {
		return nil
	}
	w.mu.Lock()
	seg := w.seg
	w.mu.Unlock()
	if seg == "" {
		return errors.New("redis wal: no active segment")
	}
	frames := make([]any, len(payloads))
	for i, p := range payloads {
		frames[i] = encodeRedisWALFrame(p)
	}
	ctx, cancel := context.WithTimeout(context.Background(), redisWALTimeout)
	defer cancel()
	pipe := w.c.Pipeline()
	pipe.SAdd(ctx, redisWALSegsKey(w.node), redisWALMember(w.signal, seg))
	pipe.RPush(ctx, redisWALSegKey(w.node, w.signal, seg), frames...)
	var waitCmd *redis.Cmd
	if w.waitReplicas > 0 {
		waitCmd = pipe.Do(ctx, "WAIT", w.waitReplicas, 1000)
	}
	if _, err := pipe.Exec(ctx); err != nil {
		return fmt.Errorf("redis wal write: %w", err)
	}
	if waitCmd != nil {
		acked, err := waitCmd.Int64()
		if err != nil {
			return fmt.Errorf("redis wal wait: %w", err)
		}
		if acked < int64(w.waitReplicas) {
			return fmt.Errorf("redis wal wait: %d/%d replicas acknowledged", acked, w.waitReplicas)
		}
	}
	return nil
}

func (w *redisWALWriter) removeSegment(seg string) error {
	ctx, cancel := context.WithTimeout(context.Background(), redisWALTimeout)
	defer cancel()
	pipe := w.c.Pipeline()
	pipe.Del(ctx, redisWALSegKey(w.node, w.signal, seg))
	pipe.SRem(ctx, redisWALSegsKey(w.node), redisWALMember(w.signal, seg))
	_, err := pipe.Exec(ctx)
	return err
}

// EnableRedisWAL switches ingest write-ahead logging to Valkey (when enabled by
// OBSD_WAL_BACKEND) and starts the background orphan WAL takeover watcher.
func (s *Store) EnableRedisWAL(ctx context.Context, c redis.UniversalClient) error {
	if !s.cfg.HasRole("ingest") {
		return nil
	}
	switch s.walBackend {
	case "off", "local":
		return nil
	case "auto":
		// The shared WAL is only as durable as the Valkey behind it, and the
		// cache-style Valkey of a 0.1 split (no AOF, small maxmemory) is not.
		// Switching the WAL there must be an explicit choice.
		s.log.Info("write-ahead log stays local; set OBSD_WAL_BACKEND=redis for the shared Valkey WAL (multi-ingester HA)")
		return nil
	}
	// Rows replayed from the local WAL at start-up are only in memory and in
	// the local segments; the Valkey WAL does not hold them. Commit them to
	// the lake (under the local WAL node id, which the next start-up checks)
	// before those segments are dropped.
	if s.hasReplayedRows() {
		if err := s.Flush(ctx); err != nil {
			return fmt.Errorf("flush the replayed local wal before switching to the redis wal: %w", err)
		}
	}
	s.warnRedisWALDurability(ctx, c)
	s.walNode = s.leaseNodeID
	for _, sig := range []string{SignalMetrics, SignalLogs, SignalTraces} {
		sb := s.signals[sig]
		if sb == nil {
			continue
		}
		sb.mu.Lock()
		hadWAL := sb.wal != nil
		if hadWAL {
			sb.walBarrier()
			close(sb.walCh)
			<-sb.walEnd
			old := sb.wal
			for _, seg := range sb.cur.walSegs {
				_ = old.removeSegment(seg)
			}
			sb.cur.walSegs = nil
			_ = old.close()
		}
		rw := newRedisWALWriter(c, s.walNode, sig, s.walWaitReplicas)
		seg, err := rw.start()
		if err != nil {
			sb.mu.Unlock()
			return err
		}
		sb.wal = rw
		sb.cur.walSegs = append(sb.cur.walSegs, seg)
		sb.walCh, sb.walEnd = make(chan walJob, 16), make(chan struct{})
		if sb.recPool == nil {
			sb.recPool = make(chan []byte, 32)
		}
		go sb.syncLoop()
		sb.mu.Unlock()
	}
	s.log.Info("write-ahead log", "backend", "redis", "node", s.walNode, "wait_replicas", s.walWaitReplicas)
	s.startTakeoverLoop(c)
	return nil
}

// hasReplayedRows reports whether start-up recovery put rows from the local
// WAL into a hot generation that has not been flushed yet.
func (s *Store) hasReplayedRows() bool {
	for _, n := range s.walReplay {
		if n[0] > 0 {
			return true
		}
	}
	return false
}

// warnRedisWALDurability logs when the Valkey holding the WAL keeps it only
// in memory: a Valkey restart would then lose acknowledged, unflushed writes.
// CONFIG may be disabled (managed services); then nothing is logged.
func (s *Store) warnRedisWALDurability(ctx context.Context, c redis.UniversalClient) {
	if s.walWaitReplicas > 0 {
		return
	}
	cctx, cancel := context.WithTimeout(ctx, redisWALTimeout)
	defer cancel()
	cfg, err := c.ConfigGet(cctx, "appendonly").Result()
	if err != nil {
		return
	}
	if cfg["appendonly"] == "no" {
		s.log.Warn("redis wal: Valkey runs without AOF and OBSD_WAL_REDIS_WAIT_REPLICAS=0; a Valkey restart loses acknowledged writes not yet flushed (enable appendonly with appendfsync always, or replicas)")
	}
}
