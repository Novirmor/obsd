package logql_test

import (
	"context"
	"fmt"
	"slices"
	"testing"
	"time"

	"github.com/grafana/loki/pkg/push"

	"github.com/novirmor/obsd/internal/ingest"
	"github.com/novirmor/obsd/internal/query/logql"
	"github.com/novirmor/obsd/internal/store"
	"github.com/novirmor/obsd/internal/testutil"
)

type metaStream struct {
	tenant, labels string
	at             []time.Duration // line times after base
}

func appendStreams(t *testing.T, st *store.Store, base time.Time, streams []metaStream) {
	t.Helper()
	conv := ingest.NewLogsConverter(nil)
	for _, s := range streams {
		ps := push.Stream{Labels: s.labels}
		for i, d := range s.at {
			ps.Entries = append(ps.Entries, push.Entry{Timestamp: base.Add(d), Line: fmt.Sprintf("line %d", i)})
		}
		b, _, err := conv.ConvertLoki(s.tenant, &push.PushRequest{Streams: []push.Stream{ps}})
		if err != nil {
			t.Fatal(err)
		}
		if err := st.Append(store.SignalLogs, b); err != nil {
			t.Fatal(err)
		}
	}
}

// Label names, values and series cover exactly the streams with a line in
// the range, from the lake and the hot buffer, on a cold and a warm cache.
func TestStreamMetadata(t *testing.T) {
	st := testutil.Store(t, nil)
	ctx := context.Background()
	base := time.Now().Add(-3 * time.Hour).Truncate(time.Minute)
	h := time.Hour
	appendStreams(t, st, base, []metaStream{
		{"t1", `{app="api", env="prod", zone="a"}`, []time.Duration{0, h}},
		{"t1", `{app="web", env="prod"}`, []time.Duration{0}},
		{"t2", `{app="secret", only_t2="x"}`, []time.Duration{0, h}},
	})
	if err := st.Flush(ctx); err != nil {
		t.Fatal(err)
	}
	appendStreams(t, st, base, []metaStream{
		{"t1", `{app="api", env="prod", zone="a"}`, []time.Duration{h + time.Minute}}, // in both parts
		{"t1", `{app="job", env="dev", hot="yes"}`, []time.Duration{h}},
	})
	eng := logql.NewEngine(st, logql.Options{})

	cases := []struct {
		name, selector   string
		from, to         time.Duration
		apps, labelNames []string
	}{
		{"everything", "", 0, 2 * h, []string{"api", "job", "web"}, []string{"app", "env", "hot", "service_name", "zone"}},
		{"range end is inclusive", "", 0, 0, []string{"api", "web"}, []string{"app", "env", "service_name", "zone"}},
		{"later range drops web", "", time.Minute, 2 * h, []string{"api", "job"}, []string{"app", "env", "hot", "service_name", "zone"}},
		{"equal", `{env="prod"}`, 0, 2 * h, []string{"api", "web"}, []string{"app", "env", "service_name", "zone"}},
		{"missing label counts as empty", `{env=~".+", zone=""}`, 0, 2 * h, []string{"job", "web"}, []string{"app", "env", "hot", "service_name"}},
		{"regexp is anchored", `{app=~"a|we"}`, 0, 2 * h, []string{}, []string{}},
		{"negative regexp", `{env=~".+", app!~"a.*"}`, 0, 2 * h, []string{"job", "web"}, []string{"app", "env", "hot", "service_name"}},
		{"empty range", "", 5 * h, 6 * h, []string{}, []string{}},
	}
	for _, pass := range []string{"cold", "warm"} {
		for _, c := range cases {
			from, to := base.Add(c.from), base.Add(c.to)
			apps, err := eng.LabelValues(ctx, "t1", "app", c.selector, from, to)
			if err != nil || apps == nil || !slices.Equal(apps, c.apps) {
				t.Errorf("%s/%s: app values = %#v, %v, want %v", pass, c.name, apps, err, c.apps)
			}
			names, err := eng.LabelNames(ctx, "t1", c.selector, from, to)
			if err != nil || names == nil || !slices.Equal(names, c.labelNames) {
				t.Errorf("%s/%s: names = %#v, %v, want %v", pass, c.name, names, err, c.labelNames)
			}
			series, err := eng.Series(ctx, "t1", []string{c.selector, c.selector}, from, to)
			if err != nil || len(series) != len(c.apps) {
				t.Errorf("%s/%s: series = %v, %v, want %d", pass, c.name, series, err, len(c.apps))
			}
		}
	}

	// More new streams than one IN list looks up.
	var many []metaStream
	for i := range 700 {
		many = append(many, metaStream{"t1", fmt.Sprintf(`{app="many", pod="p%03d"}`, i), []time.Duration{h}})
	}
	appendStreams(t, st, base, many)
	pods, err := eng.LabelValues(ctx, "t1", "pod", `{app="many"}`, base, base.Add(2*h))
	if err != nil || len(pods) != 700 || pods[0] != "p000" || pods[699] != "p699" {
		t.Fatalf("pods = %d, %v", len(pods), err)
	}
	if _, err := eng.LabelNames(ctx, "t1", `{app=`, base, base.Add(h)); err == nil {
		t.Fatal("a broken selector must fail")
	}
}

// BenchmarkLabelNames reads the label names of 2,000 streams over 2M lines.
func BenchmarkLabelNames(b *testing.B) {
	st := testutil.Store(b, nil)
	ctx := context.Background()
	if _, err := st.DB.ExecContext(ctx, `INSERT INTO lake.logs SELECT 't1', make_timestamp_ns(1795000000000000000 + i * 43200000), NULL,
		hash(i % 2000), 'svc' || (i % 50), 'INFO', 9,
		map(['service_name', 'namespace', 'pod', 'env', 'node'], ['svc' || (i % 50), 'ns' || (i % 20), 'pod-' || (i % 2000), 'prod', 'node' || (i % 100)]),
		map([], []), '', '', 'line ' || i FROM range(2000000) r(i) ORDER BY 5, 4, 2`); err != nil {
		b.Fatal(err)
	}
	eng := logql.NewEngine(st, logql.Options{})
	from := time.Unix(0, 1795000000000000000)
	for b.Loop() {
		names, err := eng.LabelNames(ctx, "t1", "", from, from.Add(48*time.Hour))
		if err != nil || len(names) != 5 {
			b.Fatal(names, err)
		}
	}
}
