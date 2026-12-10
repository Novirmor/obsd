package store

// Hot generations: the in-memory DuckDB tables, dictionaries and appenders
// a generation writes to.

import (
	"context"
	"database/sql/driver"
	"fmt"

	"github.com/duckdb/duckdb-go/v2"
)

// newGen creates fresh hot tables and appenders for a signal. Caller holds sb.mu (or is in Open).
func (s *Store) newGen(ctx context.Context, sb *signalBuf) error {
	g, err := s.newScratchGen(ctx, sb)
	if err != nil {
		return err
	}
	sb.cur = g
	s.mu.Lock()
	s.live = append(s.live, g)
	s.mu.Unlock()
	return nil
}

// newScratchGen creates a generation's in-memory hot tables without adding it
// to s.live (used by orphan WAL takeover before committing directly to lake).
func (s *Store) newScratchGen(ctx context.Context, sb *signalBuf) (*gen, error) {
	_ = ctx
	s.mu.Lock()
	s.genSeq++
	id := s.genSeq
	s.mu.Unlock()
	g := &gen{id: id, signal: sb.name, names: map[*Table]string{}, apps: map[*Table]*duckdb.Appender{}, dicts: map[*Table][]*genDict{}, arrow: map[*Table]*arrowBuf{}}
	for _, t := range sb.tables {
		if t.Lazy {
			continue // created with its first row (see appendBatch)
		}
		if err := s.createHotTable(sb, g, t); err != nil {
			return nil, err
		}
	}
	return g, nil
}

func (s *Store) dropGenTables(ctx context.Context, g *gen) {
	if g == nil {
		return
	}
	for t, name := range g.names {
		_, _ = s.DB.ExecContext(ctx, dropHotSQL(name).String())
		for _, c := range t.dictColumns() {
			_, _ = s.DB.ExecContext(ctx, dropHotSQL(dictName(name, c.Name)).String())
		}
	}
}

// createHotTable creates t's hot table, dictionaries and appenders in g.
// Caller holds sb.mu (or is in Open).
func (s *Store) createHotTable(sb *signalBuf, g *gen, t *Table) error {
	ctx := context.Background()
	name := fmt.Sprintf("hot_%s_%d", t.Name, g.id)
	if _, err := sb.conn.ExecContext(ctx, t.hotDDL(name).String()); err != nil {
		return fmt.Errorf("create hot table: %w", err)
	}
	buf, columnar := newArrowBuf(t)
	for _, c := range t.dictColumns() {
		d := &genDict{name: dictName(name, c.Name), seen: map[uint64]struct{}{}}
		if columnar {
			d.arrow = newDictArrowBuf(d.name)
			g.dictArrow = append(g.dictArrow, d.arrow)
		}
		if _, err := sb.conn.ExecContext(ctx, dictDDL(d.name).String()); err != nil {
			return fmt.Errorf("create hot dictionary: %w", err)
		}
		err := sb.conn.Raw(func(dc any) error {
			var err error
			d.app, err = duckdb.NewAppender(dc.(driver.Conn), "memory", "main", d.name)
			return err
		})
		if err != nil {
			return fmt.Errorf("appender %s: %w", d.name, err)
		}
		g.dicts[t] = append(g.dicts[t], d)
	}
	if columnar {
		g.names[t] = name
		g.arrow[t] = buf
		return nil
	}
	var app *duckdb.Appender
	err := sb.conn.Raw(func(dc any) error {
		var err error
		app, err = duckdb.NewAppender(dc.(driver.Conn), "memory", "main", name)
		return err
	})
	if err != nil {
		return fmt.Errorf("appender %s: %w", name, err)
	}
	g.names[t] = name
	g.apps[t] = app
	return nil
}
