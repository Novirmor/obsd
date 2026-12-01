package store

import (
	"encoding/json"
	"fmt"
	"regexp"

	"github.com/novirmor/obsd/internal/sqlb"
)

// RemoteFilter narrows what a querier fetches from the ingesters' hot
// data. It is structured on purpose: the ingester builds the SQL from it
// and never runs SQL it was sent, since the endpoint must not become a
// way into its database. A zero filter fetches everything (still bounded
// by the snapshot and the time lower bound). Conditions on a column the
// table lacks are ignored: the filter only ever narrows, and every reader
// applies its full predicate itself.
type RemoteFilter struct {
	Tenant    string       `json:"tenant,omitempty"`
	Metric    string       `json:"metric,omitempty"`     // metric_name =
	SeriesIDs []uint64     `json:"series_ids,omitempty"` // series_id IN
	Labels    []LabelMatch `json:"labels,omitempty"`     // on the labels map
	// Raw asks for metrics_samples as tenant_id, series_id, ts, value
	// straight from the hot tables, without the derived metric_name: that
	// column needs a join against the lake's metrics_series on the
	// ingester (~12 ms per request) and the series-resolved readers do
	// not use it. Metric is then not applied.
	Raw bool `json:"raw,omitempty"`
}

// LabelMatch is a Prometheus-style matcher: Op is =, !=, =~ or !~.
type LabelMatch struct {
	Name  string `json:"name"`
	Op    string `json:"op"`
	Value string `json:"value"`
}

func (f RemoteFilter) key() string {
	b, _ := json.Marshal(f)
	return string(b)
}

func (t *Table) hasColumn(name string) bool {
	for _, c := range t.Columns {
		if c.Name == name {
			return true
		}
	}
	return false
}

// sql renders f as conditions over t's lake columns.
func (f RemoteFilter) sql(t *Table) ([]sqlb.SQL, error) {
	var conds []sqlb.SQL
	if f.Tenant != "" && t.hasColumn("tenant_id") {
		conds = append(conds, sqlb.Fmt("tenant_id = %s", sqlb.Str(f.Tenant)))
	}
	if f.Metric != "" && t.hasColumn("metric_name") {
		conds = append(conds, sqlb.Fmt("metric_name = %s", sqlb.Str(f.Metric)))
	}
	if len(f.SeriesIDs) > 0 && t.hasColumn("series_id") {
		ids := make([]sqlb.SQL, len(f.SeriesIDs))
		for i, id := range f.SeriesIDs {
			ids[i] = sqlb.Int(id)
		}
		conds = append(conds, sqlb.Fmt("series_id IN (SELECT unnest([%s]::UBIGINT[]))", sqlb.Join(ids, ",")))
	}
	if len(f.Labels) > 0 && t.hasColumn("labels") {
		lc, err := f.labelConds(sqlb.Fmt("labels"))
		if err != nil {
			return nil, err
		}
		conds = append(conds, lc...)
	}
	return conds, nil
}

// labelConds renders the label matchers over the map expression labels.
func (f RemoteFilter) labelConds(labels sqlb.SQL) ([]sqlb.SQL, error) {
	var conds []sqlb.SQL
	for _, m := range f.Labels {
		col := sqlb.Fmt("coalesce(%s[%s], '')", labels, sqlb.Str(m.Name))
		switch m.Op {
		case "=":
			conds = append(conds, sqlb.Fmt("%s = %s", col, sqlb.Str(m.Value)))
		case "!=":
			conds = append(conds, sqlb.Fmt("%s <> %s", col, sqlb.Str(m.Value)))
		case "=~", "!~":
			re := "(?s:" + m.Value + ")"
			if _, err := regexp.Compile(re); err != nil {
				return nil, fmt.Errorf("label matcher %s: %w", m.Name, err)
			}
			c := sqlb.Fmt("regexp_full_match(%s, %s)", col, sqlb.Str(re))
			if m.Op == "!~" {
				c = sqlb.Fmt("NOT %s", c)
			}
			conds = append(conds, c)
		default:
			return nil, fmt.Errorf("label matcher op %q", m.Op)
		}
	}
	return conds, nil
}
