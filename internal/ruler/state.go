package ruler

import (
	"context"
	"fmt"
	"log/slog"
	"math"
	"strings"
	"time"

	"github.com/prometheus/prometheus/model/labels"
	"github.com/prometheus/prometheus/model/value"
	promqlref "github.com/prometheus/prometheus/promql"
	"github.com/prometheus/prometheus/rules"
	"github.com/prometheus/prometheus/storage"
	"github.com/prometheus/prometheus/util/annotations"
)

// After a restart the rule manager reads the ALERTS_FOR_STATE series, which
// hold the time each alert became active, to go on with a running `for:` wait.
// stateQueryable answers that read with PromQL queries, so the same code works
// on the local engine and on a remote Prometheus API.

const (
	// staleLookback is the PromQL lookback: an instant query later than this
	// after a sample does not see it, stale marker or not.
	staleLookback = 5 * time.Minute
	// restoreRetry limits how long one rule waits for a query API that is not
	// up yet: the manager asks once and otherwise starts the wait again.
	restoreRetry = time.Minute
)

// MatrixFunc evaluates a range selector and returns the raw samples.
type MatrixFunc func(ctx context.Context, q string, t time.Time) (promqlref.Matrix, error)

type stateQueryable struct {
	stop    context.Context // done when the runner stops
	vector  rules.QueryFunc
	matrix  MatrixFunc
	retry   time.Duration
	backoff time.Duration
	log     *slog.Logger
}

func (s *stateQueryable) Querier(mint, maxt int64) (storage.Querier, error) {
	return &stateQuerier{Querier: storage.NoopQuerier(), s: s, mint: mint, maxt: maxt}, nil
}

type stateQuerier struct {
	storage.Querier
	s          *stateQueryable
	mint, maxt int64
}

func (q *stateQuerier) Select(ctx context.Context, _ bool, _ *storage.SelectHints, ms ...*labels.Matcher) storage.SeriesSet {
	ctx, cancel := context.WithTimeout(ctx, q.s.retry)
	defer cancel()
	defer context.AfterFunc(q.s.stop, cancel)()
	for {
		series, err := q.read(ctx, ms)
		if err == nil {
			return &seriesList{series: series}
		}
		q.s.log.Warn("cannot read the alert state, trying again", "err", err)
		select {
		case <-ctx.Done():
			return storage.ErrSeriesSet(err)
		case <-time.After(q.s.backoff):
		}
	}
}

// LabelValues and LabelNames are not used by the rule manager.
func (q *stateQuerier) LabelValues(context.Context, string, *storage.LabelHints, ...*labels.Matcher) ([]string, annotations.Annotations, error) {
	return nil, nil, nil
}

func (q *stateQuerier) LabelNames(context.Context, *storage.LabelHints, ...*labels.Matcher) ([]string, annotations.Annotations, error) {
	return nil, nil, nil
}

// read returns the last sample of every matching series. A range selector
// leaves out stale markers, so a series that ended gets one here: an alert that
// was resolved before the restart must not go on with its old wait.
func (q *stateQuerier) read(ctx context.Context, ms []*labels.Matcher) ([]storage.Series, error) {
	sel := selector(ms)
	rng := max(q.maxt-q.mint, 1)
	m, err := q.s.matrix(ctx, fmt.Sprintf("%s[%dms]", sel, rng), time.UnixMilli(q.maxt))
	if err != nil {
		return nil, err
	}
	live := map[int64]map[string]bool{} // last sample time -> series not ended after it
	out := make([]storage.Series, 0, len(m))
	for _, s := range m {
		if len(s.Floats) == 0 {
			continue
		}
		last := s.Floats[len(s.Floats)-1]
		alive, ok := live[last.T]
		if !ok {
			at := min(last.T+staleLookback.Milliseconds()-1, q.maxt)
			v, err := q.s.vector(ctx, sel, time.UnixMilli(at))
			if err != nil {
				return nil, err
			}
			alive = make(map[string]bool, len(v))
			for _, x := range v {
				alive[x.Metric.String()] = true
			}
			live[last.T] = alive
		}
		fs := []promqlref.FPoint{last}
		if !alive[s.Metric.String()] {
			fs = append(fs, promqlref.FPoint{T: last.T + 1, F: staleNaN})
		}
		out = append(out, promqlref.NewStorageSeries(promqlref.Series{Metric: s.Metric, Floats: fs}))
	}
	return out, nil
}

// seriesList is a storage.SeriesSet over a slice.
type seriesList struct {
	series []storage.Series
	next   int
}

func (l *seriesList) Next() bool {
	l.next++
	return l.next <= len(l.series)
}
func (l *seriesList) At() storage.Series                { return l.series[l.next-1] }
func (l *seriesList) Err() error                        { return nil }
func (l *seriesList) Warnings() annotations.Annotations { return nil }

var staleNaN = math.Float64frombits(value.StaleNaN)

func selector(ms []*labels.Matcher) string {
	parts := make([]string, len(ms))
	for i, m := range ms {
		parts[i] = m.String()
	}
	return "{" + strings.Join(parts, ",") + "}"
}
