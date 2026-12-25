package store

import (
	"context"
	"crypto/rand"
	"database/sql/driver"
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"

	"github.com/duckdb/duckdb-go/v2"
	"github.com/redis/go-redis/v9"

	"github.com/novirmor/obsd/internal/sqlb"
)

const (
	takeoverPollInterval = 500 * time.Millisecond
	takeoverClaimHold    = 10 * time.Second
)

func (s *Store) startTakeoverLoop(c redis.UniversalClient) {
	s.walClientMu.Lock()
	s.walClient = c
	if s.takeoverStop != nil {
		s.walClientMu.Unlock()
		return
	}
	s.takeoverStop = make(chan struct{})
	s.takeoverDone = make(chan struct{})
	stop, done := s.takeoverStop, s.takeoverDone
	s.walClientMu.Unlock()

	go func() {
		defer close(done)
		t := time.NewTicker(takeoverPollInterval)
		defer t.Stop()
		for {
			select {
			case <-stop:
				return
			case <-t.C:
				tctx, cancel := context.WithTimeout(context.Background(), takeoverClaimHold)
				if _, err := s.TakeoverOrphanOnce(tctx); err != nil && s.log != nil {
					s.log.Warn("orphan wal takeover failed", "err", err)
				}
				cancel()
			}
		}
	}()
}

func (s *Store) stopTakeover() {
	s.walClientMu.Lock()
	stop, done := s.takeoverStop, s.takeoverDone
	s.takeoverStop, s.takeoverDone = nil, nil
	s.walClientMu.Unlock()
	if stop != nil {
		close(stop)
		<-done
	}
}

// TakeoverOrphanOnce claims at most one expired ingester from obsd:ingesters,
// replays its uncommitted Valkey WAL segments into DuckLake exactly once, and
// removes the dead node's registration and WAL keys.
func (s *Store) TakeoverOrphanOnce(ctx context.Context) (bool, error) {
	s.walClientMu.Lock()
	wc := s.walClient
	s.walClientMu.Unlock()
	if s.cluster == nil || wc == nil {
		return false, nil
	}
	deadNode, epoch, ok, err := s.cluster.claimOrphan(ctx, takeoverClaimHold)
	if err != nil || !ok {
		return false, err
	}
	if err := s.takeoverNode(ctx, wc, deadNode, epoch); err != nil {
		s.walTakeoverErr.Add(1)
		return false, err
	}
	s.walTakeoverOK.Add(1)
	return true, nil
}

func (s *Store) takeoverNode(ctx context.Context, wc redis.UniversalClient, deadNode string, epoch int64) error {
	committed, err := committedSegments(ctx, s.DB, deadNode)
	if err != nil {
		return err
	}
	members, err := wc.SMembers(ctx, redisWALSegsKey(deadNode)).Result()
	if err != nil && !errors.Is(err, redis.Nil) {
		return fmt.Errorf("list orphan wal segments: %w", err)
	}
	bySig, allSegs, uncommIDs := groupOrphanSegments(members, committed)
	if len(uncommIDs) > 0 {
		if err := s.replayOrphanToLake(ctx, wc, deadNode, bySig, uncommIDs); err != nil {
			return err
		}
	}
	if len(allSegs) > 0 {
		pipe := wc.Pipeline()
		for _, pair := range allSegs {
			pipe.Del(ctx, redisWALSegKey(deadNode, pair[0], pair[1]))
		}
		pipe.Del(ctx, redisWALSegsKey(deadNode))
		if _, err := pipe.Exec(ctx); err != nil {
			return fmt.Errorf("cleanup orphan wal keys: %w", err)
		}
	}
	return s.cluster.finishTakeover(ctx, deadNode, epoch)
}

func groupOrphanSegments(members []string, committed map[string]bool) (bySig map[string][]string, all [][2]string, uncommittedIDs []string) {
	bySig = map[string][]string{}
	for _, m := range members {
		sig, seg, ok := strings.Cut(m, ":")
		if !ok || sig == "" || seg == "" {
			continue
		}
		all = append(all, [2]string{sig, seg})
		if committed[seg] {
			continue
		}
		bySig[sig] = append(bySig[sig], seg)
		uncommittedIDs = append(uncommittedIDs, seg)
	}
	for sig := range bySig {
		slices.Sort(bySig[sig])
	}
	slices.Sort(uncommittedIDs)
	return bySig, all, uncommittedIDs
}

type recoveryGen struct {
	sb   *signalBuf
	gen  *gen
	rows int64
}

func (s *Store) replayOrphanToLake(ctx context.Context, wc redis.UniversalClient, deadNode string, bySig map[string][]string, segIDs []string) error {
	var recs []recoveryGen
	defer func() {
		for _, rg := range recs {
			s.dropGenTables(context.Background(), rg.gen)
			if rg.sb != nil && rg.sb.conn != nil {
				_ = rg.sb.conn.Close()
			}
		}
	}()

	for _, sig := range []string{SignalMetrics, SignalLogs, SignalTraces} {
		segs := bySig[sig]
		if len(segs) == 0 {
			continue
		}
		rg, err := s.buildRecoveryGen(ctx, wc, deadNode, sig, segs)
		if err != nil {
			return err
		}
		if rg.gen.rows > 0 {
			recs = append(recs, rg)
		} else {
			s.dropGenTables(ctx, rg.gen)
			_ = rg.sb.conn.Close()
		}
	}
	if len(recs) == 0 {
		return nil
	}
	if err := s.commitRecoveryGens(ctx, deadNode, segIDs, recs); err != nil {
		return err
	}
	for _, rg := range recs {
		if c := s.walTakeoverRows[rg.sb.name]; c != nil {
			c.Add(rg.rows)
		}
	}
	return nil
}

func (s *Store) buildRecoveryGen(ctx context.Context, wc redis.UniversalClient, deadNode, sig string, segs []string) (recoveryGen, error) {
	conn, err := s.DB.Conn(ctx)
	if err != nil {
		return recoveryGen{}, err
	}
	sb := &signalBuf{name: sig, tables: SignalTables(sig), conn: conn}
	if err := conn.Raw(func(dc any) error {
		var aerr error
		sb.arrow, aerr = duckdb.NewArrowFromConn(dc.(driver.Conn))
		return aerr
	}); err != nil {
		_ = conn.Close()
		return recoveryGen{}, err
	}
	g, err := s.newScratchGen(ctx, sb)
	if err != nil {
		_ = conn.Close()
		return recoveryGen{}, err
	}
	tables := make(map[string]*Table, len(sb.tables))
	for _, t := range sb.tables {
		tables[t.Name] = t
	}
	var totalRows int64
	for _, seg := range segs {
		frames, err := wc.LRange(ctx, redisWALSegKey(deadNode, sig, seg), 0, -1).Result()
		if err != nil {
			s.dropGenTables(ctx, g)
			_ = conn.Close()
			return recoveryGen{}, fmt.Errorf("read orphan wal %s/%s: %w", sig, seg, err)
		}
		for _, raw := range frames {
			batches, err := decodeRedisWALFrame([]byte(raw), tables)
			if err != nil {
				s.dropGenTables(ctx, g)
				_ = conn.Close()
				return recoveryGen{}, fmt.Errorf("decode orphan wal %s/%s: %w", sig, seg, err)
			}
			for _, b := range batches {
				if err := validateBatch(sb, b); err != nil {
					continue
				}
				n, err := s.appendBatch(sb, g, b)
				if err != nil {
					s.dropGenTables(ctx, g)
					_ = conn.Close()
					return recoveryGen{}, err
				}
				g.rows += n
				g.bytes += b.Bytes
				totalRows += n
				if err := s.noteTakeoverMetadata(b); err != nil {
					s.dropGenTables(ctx, g)
					_ = conn.Close()
					return recoveryGen{}, err
				}
			}
		}
	}
	if err := closeRecoveryGenAppenders(sb, g); err != nil {
		s.dropGenTables(ctx, g)
		_ = conn.Close()
		return recoveryGen{}, err
	}
	if err := s.materializeArrow(sb, g); err != nil {
		s.dropGenTables(ctx, g)
		_ = conn.Close()
		return recoveryGen{}, err
	}
	return recoveryGen{sb: sb, gen: g, rows: totalRows}, nil
}

func closeRecoveryGenAppenders(sb *signalBuf, g *gen) error {
	for _, ds := range g.dicts {
		for _, d := range ds {
			if err := d.app.Close(); err != nil {
				return err
			}
		}
	}
	g.dicts = nil
	for _, app := range g.apps {
		if err := app.Close(); err != nil {
			return err
		}
	}
	g.apps = nil
	_ = sb
	return nil
}

func (s *Store) noteTakeoverMetadata(b *Batch) error {
	if len(b.Samples) > 0 || len(b.Rows[MetricsHistograms]) > 0 {
		if err := s.markLate(b); err != nil {
			return err
		}
	}
	if rows := b.Rows[MetricsSeries]; len(rows) > 0 && s.histSync != nil {
		// Series rows carry metric_name in column 3 when histograms are present.
		if len(b.Rows[MetricsHistograms]) > 0 {
			for _, r := range rows {
				if len(r) >= 4 {
					tenant, _ := r[0].(string)
					metric, _ := r[3].(string)
					s.NoteHistogramMetric(tenant, metric)
				}
			}
		}
	}
	return nil
}

func (s *Store) commitRecoveryGens(ctx context.Context, deadNode string, segIDs []string, recs []recoveryGen) error {
	s.flushMu.Lock()
	defer s.flushMu.Unlock()
	conn, err := s.DB.Conn(ctx)
	if err != nil {
		return err
	}
	defer conn.Close()

	const maxAttempts = 5
	for attempt := 1; attempt <= maxAttempts; attempt++ {
		tx, err := conn.BeginTx(ctx, nil)
		if err != nil {
			return err
		}
		token := "takeover-" + rand.Text()
		tag := sqlb.Fmt("CALL lake.set_commit_message('obsd', %s, extra_info => %s)",
			sqlb.Str(token), sqlb.Str(walCommitInfo(deadNode, segIDs)))
		if _, err := tx.ExecContext(ctx, tag.String()); err != nil {
			_ = tx.Rollback()
			return fmt.Errorf("tag takeover commit: %w", err)
		}
		for _, rg := range recs {
			for _, t := range orderedTables(rg.gen) {
				if err := s.flushTable(ctx, tx, rg.gen, t); err != nil {
					_ = tx.Rollback()
					return fmt.Errorf("flush takeover %s: %w", t.Name, err)
				}
			}
		}
		if err := s.publishLate(ctx); err != nil {
			_ = tx.Rollback()
			return err
		}
		if s.histSync != nil {
			_ = s.histSync.publish(ctx)
		}
		err = tx.Commit()
		if err == nil {
			return nil
		}
		if attempt == maxAttempts || !isRetryableFlushConflict(err) {
			return err
		}
		time.Sleep(time.Duration(30*attempt) * time.Millisecond)
	}
	return nil
}

// TakeoverStats returns (ok, err, rowsBySignal) for self-metrics.
func (s *Store) TakeoverStats() (ok, errs int64, rows map[string]int64) {
	rows = map[string]int64{}
	for sig, c := range s.walTakeoverRows {
		rows[sig] = c.Load()
	}
	return s.walTakeoverOK.Load(), s.walTakeoverErr.Load(), rows
}
