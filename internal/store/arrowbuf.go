package store

// Columnar hot-buffer appends.
//
// The DuckDB appender writes one value per cgo call (duckdb-go's
// DataChunk.SetValue); on the span path that is about 30% of ingest CPU
// (docs/results/ack-anatomy-20261129.md). Tables whose columns are
// scalars, Dict columns or Map columns are buffered as Arrow instead:
// values go into one RecordBuilder per table per generation (pure Go,
// no cgo per value), and flushAppenders/rotate insert the whole
// generation with a single
//
//	INSERT INTO hot (...) SELECT ... FROM <registered view>
//
// which DuckDB executes vectorized with no per-value crossings. Rows
// still become visible only when the buffer is inserted (queries call
// makeVisible), and the dictionary appenders stay as they are: they are
// written once per label set, not per row. Tables with list/struct
// columns (metrics_histograms) keep the appender.

import (
	"context"
	"database/sql"
	"fmt"
	"strings"
	"time"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/duckdb/duckdb-go/v2"
	"github.com/novirmor/obsd/internal/model"

	"github.com/novirmor/obsd/internal/sqlb"
)

// arrowBuf accumulates one generation's rows for one table. Guarded by
// the signal's mu, like the appenders. rb resets itself on NewRecord, so
// one builder serves the whole generation.
type arrowBuf struct {
	schema *arrow.Schema
	specs  []arrowSpec
	rb     *array.RecordBuilder
	rows   int64
}

// arrowKind is the value encoding of one hot-table field.
type arrowKind int

const (
	akString    arrowKind = iota
	akTimestamp           // TIMESTAMP, TIMESTAMP_NS or DATE
	akUint64
	akInt64
	akInt32
	akFloat64
	akBool
	akDict // model.Labels -> id in the generation's dictionary, _id UBIGINT
	akList // one VARCHAR[] half of a Map column
)

// arrowSpec maps one Arrow field to its hot-row position.
type arrowSpec struct {
	kind arrowKind
	name string // hot column name
	pos  int    // position in the hot row
	dict int    // index among the table's Dict columns, for akDict
	typ  string // Column.Type, for akTimestamp
}

// arrowScalarType maps a hot column type to an Arrow type.
func arrowScalarType(t string) (arrow.DataType, arrowKind, bool) {
	switch t {
	case "VARCHAR":
		return arrow.BinaryTypes.String, akString, true
	case "TIMESTAMP":
		return arrow.FixedWidthTypes.Timestamp_us, akTimestamp, true
	case "TIMESTAMP_NS":
		return arrow.FixedWidthTypes.Timestamp_ns, akTimestamp, true
	case "DATE":
		return arrow.FixedWidthTypes.Date32, akTimestamp, true
	case "UBIGINT":
		return arrow.PrimitiveTypes.Uint64, akUint64, true
	case "BIGINT":
		return arrow.PrimitiveTypes.Int64, akInt64, true
	case "INTEGER":
		return arrow.PrimitiveTypes.Int32, akInt32, true
	case "DOUBLE":
		return arrow.PrimitiveTypes.Float64, akFloat64, true
	case "BOOLEAN":
		return arrow.FixedWidthTypes.Boolean, akBool, true
	}
	return nil, 0, false
}

// arrowSpecs builds the Arrow schema of t's hot table, mirroring hotDDL,
// or reports false for column types the columnar path does not cover.
func (t *Table) arrowSpecs() ([]arrowSpec, *arrow.Schema, bool) {
	var specs []arrowSpec
	var fields []arrow.Field
	pos, dict := 0, 0
	add := func(sp arrowSpec, at arrow.DataType) {
		sp.pos = pos
		specs = append(specs, sp)
		fields = append(fields, arrow.Field{Name: sp.name, Type: at, Nullable: true})
	}
	for _, c := range t.Columns {
		if _, derived := t.Derive[c.Name]; derived {
			continue
		}
		switch {
		case c.Dict:
			add(arrowSpec{kind: akDict, name: c.Name + "_id", dict: dict}, arrow.PrimitiveTypes.Uint64)
			pos++
			dict++
		case c.Map:
			lt := arrow.ListOf(arrow.BinaryTypes.String)
			add(arrowSpec{kind: akList, name: c.Name + "_k"}, lt)
			pos++
			add(arrowSpec{kind: akList, name: c.Name + "_v"}, lt)
			pos++
		default:
			at, kind, ok := arrowScalarType(c.Type)
			if !ok {
				return nil, nil, false
			}
			add(arrowSpec{kind: kind, name: c.Name, typ: c.Type}, at)
			pos++
		}
	}
	return specs, arrow.NewSchema(fields, nil), true
}

// newArrowBuf prepares a columnar buffer for t, or reports false when the
// table must keep the appender.
func newArrowBuf(t *Table) (*arrowBuf, bool) {
	specs, schema, ok := t.arrowSpecs()
	if !ok {
		return nil, false
	}
	return &arrowBuf{schema: schema, specs: specs, rb: array.NewRecordBuilder(arrowAlloc, schema)}, true
}

// hotColumnNames is the hot table's column list, comma separated.
func (t *Table) hotColumnNames() string {
	var cols []string
	for _, c := range t.Columns {
		if _, derived := t.Derive[c.Name]; derived {
			continue
		}
		switch {
		case c.Dict:
			cols = append(cols, c.Name+"_id")
		case c.Map:
			cols = append(cols, c.Name+"_k", c.Name+"_v")
		default:
			cols = append(cols, c.Name)
		}
	}
	return strings.Join(cols, ", ")
}

func arrowTypeErr(column string, want string, v any) error {
	return fmt.Errorf("append %s: wants %s, got %T", column, want, v)
}

// appendArrowRows buffers rows for t and resolves Dict columns against the
// generation's dictionaries, writing a dictionary row the first time an id
// is seen. Caller holds sb.mu. On error some of the batch's values may
// already be buffered, like the appender path (the caller re-appends).
func appendArrowRows(buf *arrowBuf, rows [][]any, dicts []*genDict) error {
	if len(rows) == 0 {
		return nil
	}
	rb := buf.rb
	rb.Reserve(len(rows))
	for _, r := range rows {
		for i, sp := range buf.specs {
			if sp.pos >= len(r) {
				return fmt.Errorf("append %s: row has %d values, too few for column %s", sp.name, len(r), sp.name)
			}
			if err := appendArrowCell(rb, i, sp, r[sp.pos], dicts); err != nil {
				return err
			}
		}
	}
	buf.rows += int64(len(rows))
	return nil
}

func appendArrowCell(rb *array.RecordBuilder, i int, sp arrowSpec, v any, dicts []*genDict) error {
	switch sp.kind {
	case akString:
		if v == nil {
			rb.Field(i).(*array.StringBuilder).AppendNull()
			return nil
		}
		s, ok := v.(string)
		if !ok {
			return arrowTypeErr(sp.name, "string", v)
		}
		rb.Field(i).(*array.StringBuilder).Append(s)
	case akTimestamp:
		tv, ok := v.(time.Time)
		if !ok {
			return arrowTypeErr(sp.name, "time.Time", v)
		}
		if sp.typ == "DATE" {
			rb.Field(i).(*array.Date32Builder).Append(arrow.Date32FromTime(tv))
		} else {
			rb.Field(i).(*array.TimestampBuilder).AppendTime(tv)
		}
	case akUint64:
		u, ok := v.(uint64)
		if !ok {
			return arrowTypeErr(sp.name, "uint64", v)
		}
		rb.Field(i).(*array.Uint64Builder).Append(u)
	case akInt64:
		n, ok := v.(int64)
		if !ok {
			return arrowTypeErr(sp.name, "int64", v)
		}
		rb.Field(i).(*array.Int64Builder).Append(n)
	case akInt32:
		n, ok := v.(int32)
		if !ok {
			return arrowTypeErr(sp.name, "int32", v)
		}
		rb.Field(i).(*array.Int32Builder).Append(n)
	case akFloat64:
		if v == nil {
			rb.Field(i).(*array.Float64Builder).AppendNull()
			return nil
		}
		f, ok := v.(float64)
		if !ok {
			return arrowTypeErr(sp.name, "float64", v)
		}
		rb.Field(i).(*array.Float64Builder).Append(f)
	case akBool:
		b, ok := v.(bool)
		if !ok {
			return arrowTypeErr(sp.name, "bool", v)
		}
		rb.Field(i).(*array.BooleanBuilder).Append(b)
	case akDict:
		return appendArrowDictCell(rb.Field(i).(*array.Uint64Builder), sp, v, dicts)
	case akList:
		ss, ok := v.([]string)
		if !ok {
			return arrowTypeErr(sp.name, "[]string", v)
		}
		lb := rb.Field(i).(*array.ListBuilder)
		lb.Append(true)
		vb := lb.ValueBuilder().(*array.StringBuilder)
		for _, s := range ss {
			vb.Append(s)
		}
	}
	return nil
}

func appendArrowDictCell(ub *array.Uint64Builder, sp arrowSpec, v any, dicts []*genDict) error {
	ls, ok := v.(model.Labels)
	if !ok {
		return arrowTypeErr(sp.name, "model.Labels", v)
	}
	id := ls.Hash()
	d := dicts[sp.dict]
	if _, seen := d.seen[id]; !seen {
		if d.arrow != nil {
			d.arrow.append(id, ls)
		} else {
			keys, vals := ls.KV()
			if err := d.app.AppendRow(id, keys, vals); err != nil {
				return fmt.Errorf("append %s: %w", d.name, err)
			}
		}
		// Marked seen before the flush: a row and its entry
		// become visible in the same flushAppenders, entry first.
		d.seen[id] = struct{}{}
	}
	ub.Append(id)
	return nil
}

// appendArrowSamples buffers a metrics batch's samples. The field order is
// MetricsSamples' hot schema: tenant_id, series_id, ts, value.
func appendArrowSamples(buf *arrowBuf, b *Batch) error {
	if len(b.Samples) == 0 {
		return nil
	}
	rb := buf.rb
	rb.Reserve(len(b.Samples))
	tenant := rb.Field(0).(*array.StringBuilder)
	tenant.ReserveData(len(b.Samples) * len(b.SampleTenant))
	series := rb.Field(1).(*array.Uint64Builder)
	ts := rb.Field(2).(*array.TimestampBuilder)
	value := rb.Field(3).(*array.Float64Builder)
	for _, p := range b.Samples {
		tenant.Append(b.SampleTenant)
		series.Append(p.SeriesID)
		ts.Append(arrow.Timestamp(p.T * 1000))
		if p.Stale {
			value.AppendNull()
		} else {
			value.Append(p.V)
		}
	}
	buf.rows += int64(len(b.Samples))
	return nil
}

// release drops the buffered rows and the builder; used when a generation
// is discarded.
func (buf *arrowBuf) release() {
	if buf.rb != nil {
		buf.rb.Release()
		buf.rb = nil
	}
	buf.rows = 0
}

// insertArrowOn writes buf's rows into g's hot table with one vectorized
// INSERT and releases them. conn and ar must belong together; the caller
// owns conn. It does not take sb.mu: the rotated generation is materialized
// on a pool connection after the swap.
func (s *Store) insertArrowOn(conn *sql.Conn, ar *duckdb.Arrow, g *gen, t *Table, buf *arrowBuf) error {
	if buf.rows == 0 {
		return nil
	}
	rec := buf.rb.NewRecordBatch()
	defer rec.Release()
	reader, err := array.NewRecordReader(buf.schema, []arrow.RecordBatch{rec})
	if err != nil {
		return fmt.Errorf("insert %s: %w", t.Name, err)
	}
	view := fmt.Sprintf("arrow_%s_%d_%d", t.Name, g.id, s.arrowSeq.Add(1))
	release, err := ar.RegisterView(reader, view)
	if err != nil {
		reader.Release()
		return fmt.Errorf("insert %s: %w", t.Name, err)
	}
	cols := sqlb.Expr(t.hotColumnNames())
	_, ierr := conn.ExecContext(context.Background(),
		sqlb.Fmt("INSERT INTO memory.main.%s (%s) SELECT %s FROM %s", sqlb.Ident(g.names[t]), cols, cols, sqlb.Ident(view)).String())
	release()
	reader.Release()
	buf.rows = 0
	if ierr != nil {
		return fmt.Errorf("insert %s: %w", t.Name, ierr)
	}
	return nil
}
