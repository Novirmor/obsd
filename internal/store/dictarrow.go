package store

// Columnar dictionary entries. A table whose rows are Arrow-buffered (see
// arrowbuf.go) keeps its new dictionary entries pending as (id, labels)
// instead of appending each one at once: the appender sets every key and
// value string with its own cgo call, which made dictionary appends most of
// the Go-side ingest cost when every span or log line carries a new
// attribute set. When the rows are made visible, a large pending batch goes
// in as one Arrow insert and a small one through the appender
// (dictArrowMin).
//
// Entries must be visible no later than the rows that reference them, so
// flushAppenders and materializeArrow insert a generation's dictionary
// entries before its row buffers. Pending entries keep the batch's label
// slices; nothing reuses those after Append returns.

import (
	"context"
	"database/sql"
	"fmt"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/duckdb/duckdb-go/v2"

	"github.com/novirmor/obsd/internal/model"
	"github.com/novirmor/obsd/internal/sqlb"
)

// dictArrowSchema matches dictDDL: id UBIGINT, k VARCHAR[], v VARCHAR[].
var dictArrowSchema = arrow.NewSchema([]arrow.Field{
	{Name: "id", Type: arrow.PrimitiveTypes.Uint64},
	{Name: "k", Type: arrow.ListOf(arrow.BinaryTypes.String), Nullable: true},
	{Name: "v", Type: arrow.ListOf(arrow.BinaryTypes.String), Nullable: true},
}, nil)

// dictArrowMin is the smallest pending batch worth an Arrow insert while the
// appender is still open. An Arrow insert costs a view registration and an
// INSERT statement, about 0.3 ms; the appender costs about 1.2 µs per
// entry. Smaller batches (light traffic, or visibility forced by a read)
// stay on the appender. At rotation the appenders are closed, so the rest
// always goes in as Arrow.
const dictArrowMin = 256

// dictArrowMax bounds the entries left pending between appends. Under
// steady traffic rows are made visible only every OBSD_APPEND_FLUSH_ROWS
// rows, and pending entries keep their batches' label slices alive (the
// appender copied them out at once), so a long queue costs GC under a
// tight GOMEMLIMIT. Inserting an entry before its rows is allowed.
const dictArrowMax = 4096

type dictEntry struct {
	id uint64
	ls model.Labels
}

// dictArrowBuf holds the dictionary entries appended since the last insert.
type dictArrowBuf struct {
	name    string // hot dictionary table
	pending []dictEntry
}

func newDictArrowBuf(name string) *dictArrowBuf { return &dictArrowBuf{name: name} }

func (d *dictArrowBuf) append(id uint64, ls model.Labels) {
	d.pending = append(d.pending, dictEntry{id: id, ls: ls})
}

func (d *dictArrowBuf) release() { d.pending = nil }

// record builds the pending entries as one Arrow record.
func (d *dictArrowBuf) record() arrow.RecordBatch {
	rb := array.NewRecordBuilder(arrowAlloc, dictArrowSchema)
	defer rb.Release()
	ids := rb.Field(0).(*array.Uint64Builder)
	k := rb.Field(1).(*array.ListBuilder)
	v := rb.Field(2).(*array.ListBuilder)
	ks := k.ValueBuilder().(*array.StringBuilder)
	vs := v.ValueBuilder().(*array.StringBuilder)
	n := 0
	for _, e := range d.pending {
		n += len(e.ls)
	}
	ids.Reserve(len(d.pending))
	k.Reserve(len(d.pending))
	v.Reserve(len(d.pending))
	ks.Reserve(n)
	vs.Reserve(n)
	for _, e := range d.pending {
		ids.Append(e.id)
		k.Append(true)
		v.Append(true)
		for _, l := range e.ls {
			ks.Append(l.Name)
			vs.Append(l.Value)
		}
	}
	return rb.NewRecordBatch()
}

// flushVia makes d's pending entries visible through the open appender app
// when there are few of them, else as one Arrow insert. The caller flushes
// app afterwards.
func (s *Store) flushVia(conn *sql.Conn, ar *duckdb.Arrow, d *dictArrowBuf, app *duckdb.Appender) error {
	if len(d.pending) >= dictArrowMin {
		return s.insertDictArrowOn(conn, ar, d)
	}
	for _, e := range d.pending {
		keys, vals := e.ls.KV()
		if err := app.AppendRow(e.id, keys, vals); err != nil {
			return fmt.Errorf("append %s: %w", d.name, err)
		}
	}
	clear(d.pending)
	d.pending = d.pending[:0]
	return nil
}

// drainDictArrow inserts the pending entries of sb's current generation
// whose queue has reached dictArrowMax. Called under sb.mu.
func (s *Store) drainDictArrow(sb *signalBuf) error {
	for _, d := range sb.cur.dictArrow {
		if len(d.pending) >= dictArrowMax {
			if err := s.insertDictArrowOn(sb.conn, sb.arrow, d); err != nil {
				return err
			}
		}
	}
	return nil
}

// insertDictArrowOn inserts d's buffered entries into its hot dictionary.
func (s *Store) insertDictArrowOn(conn *sql.Conn, ar *duckdb.Arrow, d *dictArrowBuf) error {
	if len(d.pending) == 0 {
		return nil
	}
	rec := d.record()
	defer rec.Release()
	reader, err := array.NewRecordReader(dictArrowSchema, []arrow.RecordBatch{rec})
	if err != nil {
		return fmt.Errorf("insert %s: %w", d.name, err)
	}
	view := fmt.Sprintf("arrow_%s_%d", d.name, s.arrowSeq.Add(1))
	release, err := ar.RegisterView(reader, view)
	if err != nil {
		reader.Release()
		return fmt.Errorf("insert %s: %w", d.name, err)
	}
	_, ierr := conn.ExecContext(context.Background(),
		sqlb.Fmt("INSERT INTO memory.main.%s (id, k, v) SELECT id, k, v FROM %s", sqlb.Ident(d.name), sqlb.Ident(view)).String())
	release()
	reader.Release()
	clear(d.pending) // drop the label references
	d.pending = d.pending[:0]
	if ierr != nil {
		return fmt.Errorf("insert %s: %w", d.name, ierr)
	}
	return nil
}

// releaseDictArrow drops g's dictionary buffers.
func (g *gen) releaseDictArrow() {
	for _, d := range g.dictArrow {
		d.release()
	}
	g.dictArrow = nil
}
