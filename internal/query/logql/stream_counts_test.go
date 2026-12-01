package logql_test

import (
	"context"
	"fmt"
	"sort"
	"testing"
	"time"

	"github.com/grafana/loki/pkg/push"

	"github.com/novirmor/obsd/internal/ingest"
	"github.com/novirmor/obsd/internal/query/logql"
	"github.com/novirmor/obsd/internal/store"
	"github.com/novirmor/obsd/internal/testutil"
)

// Structured metadata is part of the metric group key. A stream with
// constant metadata can be counted per stream; one whose metadata changes
// between lines must be split by it (the row-level path). Half of each
// stream is in the lake, half hot.
func TestCountsWithStructuredMetadata(t *testing.T) {
	st := testutil.Store(t, nil)
	conv := ingest.NewLogsConverter(nil)
	base := time.Now().Add(-5 * time.Minute).Truncate(time.Second)
	var req push.PushRequest
	constant := push.Stream{Labels: `{app="const"}`}
	mixed := push.Stream{Labels: `{app="mixed"}`}
	for i := range 40 {
		ts := base.Add(time.Duration(i) * time.Second)
		constant.Entries = append(constant.Entries, push.Entry{
			Timestamp: ts, Line: fmt.Sprint("c", i),
			StructuredMetadata: push.LabelsAdapter{{Name: "tier", Value: "gold"}},
		})
		level := "info"
		if i%4 == 0 {
			level = "error"
		}
		mixed.Entries = append(mixed.Entries, push.Entry{
			Timestamp: ts, Line: fmt.Sprint("m", i),
			StructuredMetadata: push.LabelsAdapter{{Name: "level", Value: level}},
		})
	}
	req.Streams = []push.Stream{constant, mixed}
	b, n, err := conv.ConvertLoki("t1", &req)
	if err != nil || n != 80 {
		t.Fatal(err, n)
	}
	rows := b.Rows[store.Logs]
	first, second := &store.Batch{Rows: map[*store.Table][][]any{}}, &store.Batch{Rows: map[*store.Table][][]any{}}
	for i, r := range rows {
		if i%2 == 0 {
			first.Add(store.Logs, r)
		} else {
			second.Add(store.Logs, r)
		}
	}
	if err := st.Append(store.SignalLogs, first); err != nil {
		t.Fatal(err)
	}
	if err := st.Flush(context.Background()); err != nil {
		t.Fatal(err)
	}
	if err := st.Append(store.SignalLogs, second); err != nil {
		t.Fatal(err)
	}
	eng := logql.NewEngine(st, logql.Options{})
	at := base.Add(2 * time.Minute)
	// Two streams, changing metadata, mixed hot/lake, overlapping 10s
	// windows ending 5s before the evaluation time. Only the m* lines
	// match. The lower bound is exclusive; empty steps must be absent.
	reqCount := logql.Request{
		Query: `sum(count_over_time({app=~"const|mixed"} |= "m" [10s] offset 5s))`,
		Start: base, End: base.Add(55 * time.Second), Step: 5 * time.Second,
	}
	res, err := eng.Query(t.Context(), "t1", reqCount)
	if err != nil || len(res.Series) != 1 || len(res.Series[0].Labels) != 0 {
		t.Fatalf("global count: result=%v err=%v", res, err)
	}
	wantCounts := []int{1, 6, 10, 10, 10, 10, 10, 10, 9, 4}
	points := res.Series[0].Points
	if len(points) != len(wantCounts) {
		t.Fatalf("global count points: %v", points)
	}
	for i, n := range wantCounts {
		if points[i].T != base.Add(time.Duration(i+1)*5*time.Second).UnixMilli() || points[i].V != float64(n) {
			t.Fatalf("global count point %d: %v, want %d", i, points[i], n)
		}
	}
	reqCount.Instant = true
	if empty, err := eng.Query(t.Context(), "t1", reqCount); err != nil || len(empty.Series) != 0 {
		t.Fatalf("empty instant: result=%v err=%v", empty, err)
	}
	for query, want := range map[string]map[string]float64{
		`sum by (tier) (count_over_time({app="const"}[10m]))`:  {`{tier="gold"}`: 40},
		`sum by (level) (count_over_time({app="mixed"}[10m]))`: {`{level="error"}`: 10, `{level="info"}`: 30},
		`sum by (app, level, tier) (count_over_time({app=~"const|mixed"}[10m]))`: {
			`{app="const", tier="gold"}`: 40, `{app="mixed", level="error"}`: 10, `{app="mixed", level="info"}`: 30,
		},
		`sum by (level) (bytes_over_time({app="mixed"}[10m]))`: {`{level="error"}`: 27, `{level="info"}`: 83}, // "m0".."m39": 2 or 3 bytes
	} {
		res, err := eng.Query(context.Background(), "t1", logql.Request{Query: query, Start: at, End: at, Instant: true})
		if err != nil {
			t.Fatalf("%s: %v", query, err)
		}
		got := map[string]float64{}
		for _, s := range res.Series {
			for _, p := range s.Points {
				got[s.Labels.String()] += p.V
			}
		}
		if fmt.Sprint(sorted(got)) != fmt.Sprint(sorted(want)) {
			t.Errorf("%s:\n got %v\nwant %v", query, sorted(got), sorted(want))
		}
	}
}

func sorted(m map[string]float64) []string {
	var out []string
	for k, v := range m {
		out = append(out, fmt.Sprintf("%s=%.4g", k, v))
	}
	sort.Strings(out)
	return out
}
