package store

import (
	"slices"

	"github.com/novirmor/obsd/internal/sqlb"
)

// Column describes one logical column. Map columns are MAP(VARCHAR,VARCHAR)
// in the lake and a pair of parallel VARCHAR[] lists in the hot tables, so the
// Go appender controls entry order (labels are kept sorted).
//
// A Dict map column is stored in the hot table as <name>_id UBIGINT, the
// label-set hash, with each distinct set written once per generation to a
// dictionary table (id, k, v). List columns dominate the appender's per-row
// cost (~2 µs per k/v pair on a span row) while stream labels, resources and
// many attribute sets repeat across rows. Rows carry such a column as
// model.Labels; the store does the encoding. The lake shape is unchanged.
type Column struct {
	Name string
	Type string
	Map  bool
	Dict bool
}

// Table is a lake table with its hot-buffer twin.
type Table struct {
	Name        string
	Signal      string
	Columns     []Column
	PartitionBy string // DuckLake partition spec
	SortBy      string // ORDER BY applied when flushing
	TimeCol     string // used for retention
	DayCol      bool   // TimeCol is a DATE (no timestamp)

	// Derive lists columns that are NOT stored in the hot table (to keep the
	// per-row appender cheap: every VARCHAR write is a cgo call). The map
	// value is the SQL expression over the join aliases "h" (hot table) and
	// "s" (series lookup), e.g. "s.metric_name". From() joins the series
	// relation; flush joins lake.metrics_series.
	Derive map[string]string

	// Lazy creates the hot table and appender on the first row instead of
	// with every generation. A table that is usually empty (native
	// histograms in a float-only workload) then costs no memory or catalog
	// entries on the hot path.
	Lazy bool

	// flushOrder inserts tables with a smaller value first within one flush
	// transaction, so derived columns can join tables flushed earlier
	// (metrics_series before metrics_samples).
	flushOrder int
}

const (
	SignalMetrics = "metrics"
	SignalLogs    = "logs"
	SignalTraces  = "traces"
)

var (
	MetricsSamples = &Table{
		Name: "metrics_samples", Signal: SignalMetrics,
		Columns: []Column{
			{Name: "tenant_id", Type: "VARCHAR"},
			{Name: "metric_name", Type: "VARCHAR"},
			{Name: "series_id", Type: "UBIGINT"},
			{Name: "ts", Type: "TIMESTAMP"},
			{Name: "value", Type: "DOUBLE"}, // NULL = staleness marker
		},
		PartitionBy: "tenant_id, year(ts), month(ts), day(ts)",
		SortBy:      "tenant_id, metric_name, series_id, ts",
		TimeCol:     "ts",
		// metric_name is derived from the series table: writing it per row
		// would double the cgo crossings on the hottest ingest path.
		Derive:     map[string]string{"metric_name": "s.metric_name"},
		flushOrder: 3,
	}
	MetricsSeries = &Table{
		Name: "metrics_series", Signal: SignalMetrics,
		Columns: []Column{
			{Name: "tenant_id", Type: "VARCHAR"},
			{Name: "day", Type: "DATE"},
			{Name: "series_id", Type: "UBIGINT"},
			{Name: "metric_name", Type: "VARCHAR"},
			{Name: "labels", Map: true}, // includes __name__, sorted by key
		},
		PartitionBy: "tenant_id, day",
		SortBy:      "tenant_id, metric_name, series_id",
		TimeCol:     "day", DayCol: true,
		flushOrder: 1,
	}
	MetricsMetadata = &Table{
		Name: "metrics_metadata", Signal: SignalMetrics,
		Columns: []Column{
			{Name: "tenant_id", Type: "VARCHAR"},
			{Name: "day", Type: "DATE"},
			{Name: "metric_name", Type: "VARCHAR"},
			{Name: "type", Type: "VARCHAR"},
			{Name: "unit", Type: "VARCHAR"},
			{Name: "help", Type: "VARCHAR"},
		},
		PartitionBy: "tenant_id",
		SortBy:      "tenant_id, metric_name",
		TimeCol:     "day", DayCol: true,
		flushOrder: 2,
	}
	// MetricsHistograms holds native histograms in float-histogram form
	// (absolute bucket counts), in the same series_id space as
	// metrics_samples. A series may switch between float and histogram
	// samples; queries merge the two tables.
	MetricsHistograms = &Table{
		Name: "metrics_histograms", Signal: SignalMetrics,
		Columns: []Column{
			{Name: "tenant_id", Type: "VARCHAR"},
			{Name: "metric_name", Type: "VARCHAR"},
			{Name: "series_id", Type: "UBIGINT"},
			{Name: "ts", Type: "TIMESTAMP"},
			{Name: "schema", Type: "INTEGER"},
			{Name: "zero_threshold", Type: "DOUBLE"},
			{Name: "zero_count", Type: "DOUBLE"},
			{Name: "count", Type: "DOUBLE"},
			{Name: "sum", Type: "DOUBLE"},
			{Name: "counter_reset_hint", Type: "UTINYINT"},
			{Name: "pos_spans", Type: "STRUCT(o INTEGER, l UINTEGER)[]"},
			{Name: "pos_buckets", Type: "DOUBLE[]"},
			{Name: "neg_spans", Type: "STRUCT(o INTEGER, l UINTEGER)[]"},
			{Name: "neg_buckets", Type: "DOUBLE[]"},
			{Name: "custom_values", Type: "DOUBLE[]"},
			{Name: "stale", Type: "BOOLEAN"},
		},
		PartitionBy: "tenant_id, year(ts), month(ts), day(ts)",
		SortBy:      "tenant_id, metric_name, series_id, ts",
		TimeCol:     "ts",
		Derive:      map[string]string{"metric_name": "s.metric_name"},
		Lazy:        true,
		flushOrder:  3,
	}
	Logs = &Table{
		Name: "logs", Signal: SignalLogs,
		Columns: []Column{
			{Name: "tenant_id", Type: "VARCHAR"},
			{Name: "ts", Type: "TIMESTAMP_NS"},
			{Name: "observed_ts", Type: "TIMESTAMP_NS"},
			{Name: "stream_id", Type: "UBIGINT"},
			{Name: "service_name", Type: "VARCHAR"},
			{Name: "severity_text", Type: "VARCHAR"},
			{Name: "severity_number", Type: "INTEGER"},
			{Name: "labels", Map: true, Dict: true}, // Loki stream labels
			{Name: "attrs", Map: true, Dict: true},  // structured metadata
			{Name: "trace_id", Type: "VARCHAR"},
			{Name: "span_id", Type: "VARCHAR"},
			{Name: "body", Type: "VARCHAR"},
		},
		PartitionBy: "tenant_id, year(ts), month(ts), day(ts)",
		SortBy:      "tenant_id, service_name, stream_id, ts",
		TimeCol:     "ts",
	}
	Spans = &Table{
		Name: "spans", Signal: SignalTraces,
		Columns: []Column{
			{Name: "tenant_id", Type: "VARCHAR"},
			{Name: "trace_id", Type: "VARCHAR"},
			{Name: "span_id", Type: "VARCHAR"},
			{Name: "parent_span_id", Type: "VARCHAR"},
			{Name: "trace_state", Type: "VARCHAR"},
			{Name: "service_name", Type: "VARCHAR"},
			{Name: "name", Type: "VARCHAR"},
			{Name: "kind", Type: "VARCHAR"},
			{Name: "start_ts", Type: "TIMESTAMP_NS"},
			{Name: "end_ts", Type: "TIMESTAMP_NS"},
			{Name: "duration_ns", Type: "BIGINT"},
			{Name: "status_code", Type: "VARCHAR"},
			{Name: "status_message", Type: "VARCHAR"},
			{Name: "scope_name", Type: "VARCHAR"},
			{Name: "scope_version", Type: "VARCHAR"},
			{Name: "resource_attrs", Map: true, Dict: true},
			{Name: "attrs", Map: true, Dict: true},
			{Name: "events", Type: "VARCHAR"}, // JSON array
			{Name: "links", Type: "VARCHAR"},  // JSON array
		},
		PartitionBy: "tenant_id, year(start_ts), month(start_ts), day(start_ts)",
		SortBy:      "tenant_id, trace_id, start_ts",
		TimeCol:     "start_ts",
	}

	AllTables = []*Table{MetricsSamples, MetricsSeries, MetricsMetadata, MetricsHistograms, Logs, Spans}
)

// SignalTables returns the tables belonging to a signal.
func SignalTables(signal string) []*Table {
	var out []*Table
	for _, t := range AllTables {
		if t.Signal == signal {
			out = append(out, t)
		}
	}
	return out
}

func (t *Table) lakeDDL() sqlb.SQL {
	cols := make([]sqlb.SQL, 0, len(t.Columns))
	for _, c := range t.Columns {
		typ := sqlb.Expr(c.Type)
		if c.Map {
			typ = sqlb.Fmt("MAP(VARCHAR, VARCHAR)")
		}
		cols = append(cols, sqlb.Fmt("%s %s", sqlb.Ident(c.Name), typ))
	}
	return sqlb.Fmt("CREATE TABLE IF NOT EXISTS lake.%s (%s)", sqlb.Ident(t.Name), sqlb.Join(cols, ", "))
}

func (t *Table) hotDDL(name string) sqlb.SQL {
	var cols []sqlb.SQL
	for _, c := range t.Columns {
		if _, derived := t.Derive[c.Name]; derived {
			continue
		}
		col := sqlb.Ident(c.Name)
		if c.Dict {
			cols = append(cols, sqlb.Fmt("%s_id UBIGINT", col))
			continue
		}
		if c.Map {
			cols = append(cols, sqlb.Fmt("%s_k VARCHAR[]", col), sqlb.Fmt("%s_v VARCHAR[]", col))
			continue
		}
		cols = append(cols, sqlb.Fmt("%s %s", col, sqlb.Expr(c.Type)))
	}
	return sqlb.Fmt("CREATE TABLE memory.main.%s (%s)", sqlb.Ident(name), sqlb.Join(cols, ", "))
}

// dictColumns are the Dict columns in hot-row order.
func (t *Table) dictColumns() []Column {
	var out []Column
	for _, c := range t.Columns {
		if c.Dict {
			out = append(out, c)
		}
	}
	return out
}

// dictPositions are the row indexes of the Dict columns in a hot row as the
// row builders produce it (derived columns absent, non-Dict maps as k, v).
func (t *Table) dictPositions() []int {
	var out []int
	pos := 0
	for _, c := range t.Columns {
		if _, derived := t.Derive[c.Name]; derived {
			continue
		}
		switch {
		case c.Dict:
			out = append(out, pos)
			pos++
		case c.Map:
			pos += 2
		default:
			pos++
		}
	}
	return out
}

// dictName is the dictionary table of Dict column col for hot table name.
func dictName(name, col string) string { return name + "_" + col + "_dict" }

func dictDDL(name string) sqlb.SQL {
	return sqlb.Fmt("CREATE TABLE memory.main.%s (id UBIGINT, k VARCHAR[], v VARCHAR[])", sqlb.Ident(name))
}

// hotSource is the FROM clause over hot table name, aliased h, with each
// dictionary joined as d_<col>. A dictionary may hold an id twice after a
// failed append was retried; GROUP BY keeps the join 1:1.
func (t *Table) hotSource(name string) sqlb.SQL {
	dicts := t.dictColumns()
	parts := make([]sqlb.SQL, 0, 1+len(dicts))
	parts = append(parts, sqlb.Fmt("memory.main.%s h", sqlb.Ident(name)))
	for _, c := range dicts {
		col := sqlb.Ident(c.Name)
		parts = append(parts, sqlb.Fmt(" LEFT JOIN (SELECT id, any_value(k) AS k, any_value(v) AS v FROM memory.main.%s GROUP BY id) d_%s ON d_%s.id = h.%s_id",
			sqlb.Ident(dictName(name, c.Name)), col, col, col))
	}
	return sqlb.Concat(parts...)
}

// only returns t with just the named columns, in schema order, for building
// a projection; without names it is t itself. An unknown name panics: names
// come from the query engines, never from a request.
func (t *Table) only(names []string) *Table {
	if len(names) == 0 {
		return t
	}
	read := *t
	read.Columns = nil
	for _, c := range t.Columns {
		if slices.Contains(names, c.Name) {
			read.Columns = append(read.Columns, c)
		}
	}
	for _, name := range names {
		if !slices.ContainsFunc(read.Columns, func(c Column) bool { return c.Name == name }) {
			panic("store: no column " + name + " in " + t.Name)
		}
	}
	return &read
}

// lakeProjection is the column list of the lake table.
func (t *Table) lakeProjection() sqlb.SQL {
	cols := make([]sqlb.SQL, 0, len(t.Columns))
	for _, c := range t.Columns {
		cols = append(cols, sqlb.Ident(c.Name))
	}
	return sqlb.Join(cols, ", ")
}

// hotProjection converts a hot table row (from hotSource) to the lake shape.
func (t *Table) hotProjection() sqlb.SQL {
	var cols []sqlb.SQL
	for _, c := range t.Columns {
		col := sqlb.Ident(c.Name)
		switch {
		case c.Dict:
			cols = append(cols, sqlb.Fmt("map(d_%s.k, d_%s.v) AS %s", col, col, col))
		case c.Map:
			cols = append(cols, sqlb.Fmt("map(h.%s_k, h.%s_v) AS %s", col, col, col))
		default:
			cols = append(cols, sqlb.Fmt("h.%s AS %s", col, col))
		}
	}
	return sqlb.Join(cols, ", ")
}

// hotDerivedSelect is hotProjection for a table whose hot twin lacks derived
// columns: plain columns come from alias h, derived ones from the series
// lookup joined as s.
func (t *Table) hotDerivedSelect() sqlb.SQL {
	var cols []sqlb.SQL
	for _, c := range t.Columns {
		col := sqlb.Ident(c.Name)
		if expr, derived := t.Derive[c.Name]; derived {
			cols = append(cols, sqlb.Fmt("%s AS %s", sqlb.Expr(expr), col))
			continue
		}
		if c.Map {
			cols = append(cols, sqlb.Fmt("map(h.%s_k, h.%s_v) AS %s", col, col, col))
			continue
		}
		cols = append(cols, sqlb.Fmt("h.%s", col))
	}
	return sqlb.Join(cols, ", ")
}

// Schema text as SQL: the partition spec, the flush order and the retention
// column come from the table definitions above.
func (t *Table) ident() sqlb.SQL       { return sqlb.Ident(t.Name) }
func (t *Table) sortBy() sqlb.SQL      { return sqlb.Expr(t.SortBy) }
func (t *Table) partitionBy() sqlb.SQL { return sqlb.Expr(t.PartitionBy) }
func (t *Table) timeCol() sqlb.SQL     { return sqlb.Ident(t.TimeCol) }
