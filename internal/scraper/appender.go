package scraper

import (
	"context"
	"strings"
	"unicode/utf8"

	"github.com/prometheus/prometheus/model/histogram"
	"github.com/prometheus/prometheus/model/labels"
	"github.com/prometheus/prometheus/model/value"
	"github.com/prometheus/prometheus/storage"

	"github.com/novirmor/obsd/internal/ingest"
	"github.com/novirmor/obsd/internal/model"
)

// IngestAppendable adapts ingest.Service to Prometheus' storage.AppendableV2
// so scrape.Manager can write scraped samples, native histograms and metadata
// directly into obsd's ingest pipeline.
type IngestAppendable struct {
	svc    *ingest.Service
	tenant string
}

// NewIngestAppendable returns a storage.AppendableV2 writing to svc for tenant.
func NewIngestAppendable(svc *ingest.Service, tenant string) *IngestAppendable {
	return &IngestAppendable{svc: svc, tenant: tenant}
}

func (a *IngestAppendable) AppenderV2(_ context.Context) storage.AppenderV2 {
	return &ingestAppender{
		svc:      a.svc,
		tenant:   a.tenant,
		byID:     map[uint64]int{},
		seenMeta: map[string]struct{}{},
	}
}

type ingestAppender struct {
	svc      *ingest.Service
	tenant   string
	series   []ingest.Series
	byID     map[uint64]int
	meta     []ingest.Metadata
	seenMeta map[string]struct{}
	estBytes int
}

func toModelLabels(ls labels.Labels) model.Labels {
	out := make(model.Labels, 0, ls.Len())
	ls.Range(func(l labels.Label) {
		out = append(out, model.Label{
			Name:  strings.Clone(l.Name),
			Value: strings.Clone(l.Value),
		})
	})
	return out.Normalize()
}

func (a *ingestAppender) Append(_ storage.SeriesRef, ls labels.Labels, _, t int64, v float64, h *histogram.Histogram, fh *histogram.FloatHistogram, opts storage.AppendV2Options) (storage.SeriesRef, error) {
	ml := toModelLabels(ls)
	id := ml.Hash()
	idx, ok := a.byID[id]
	if !ok {
		idx = len(a.series)
		a.byID[id] = idx
		a.series = append(a.series, ingest.Series{Labels: ml})
		a.estBytes += ml.Size()
	}

	switch {
	case fh != nil:
		hs, err := ingest.FloatHistogramSample(t, fh)
		if err != nil {
			return 0, err
		}
		a.series[idx].Histograms = append(a.series[idx].Histograms, hs)
		a.estBytes += 128 + 8*(len(hs.PosBuckets)+len(hs.NegBuckets)+len(hs.CustomValues))
	case h != nil:
		hs, err := ingest.FloatHistogramSample(t, h.ToFloat(nil))
		if err != nil {
			return 0, err
		}
		a.series[idx].Histograms = append(a.series[idx].Histograms, hs)
		a.estBytes += 128 + 8*(len(hs.PosBuckets)+len(hs.NegBuckets)+len(hs.CustomValues))
	default:
		a.series[idx].Samples = append(a.series[idx].Samples, ingest.Sample{
			T:     t,
			V:     v,
			Stale: value.IsStaleNaN(v),
		})
		a.estBytes += 32
	}

	if opts.Metadata.Type != "" || opts.Metadata.Help != "" || opts.Metadata.Unit != "" {
		// Prometheus v0.316.0's addReportSample leaves its internal trailing 0xff
		// cache sentinel byte on MetricFamilyName; strip it so UTF-8 validation
		// passes and metadata matches __name__.
		mName := strings.Clone(strings.TrimSuffix(opts.MetricFamilyName, "\xff"))
		if mName == "" || !utf8.ValidString(mName) {
			mName = ml.Get(model.MetricName)
		}
		if mName != "" {
			if _, seen := a.seenMeta[mName]; !seen {
				a.seenMeta[mName] = struct{}{}
				a.meta = append(a.meta, ingest.Metadata{
					Metric: mName,
					Type:   strings.ToLower(string(opts.Metadata.Type)),
					Unit:   strings.Clone(opts.Metadata.Unit),
					Help:   strings.Clone(opts.Metadata.Help),
				})
			}
		}
	}
	return storage.SeriesRef(id), nil
}

func (a *ingestAppender) Commit() error {
	if len(a.series) == 0 && len(a.meta) == 0 {
		return nil
	}
	_, err := a.svc.WriteSeries(a.tenant, a.series, a.meta, max(a.estBytes, 1))
	return err
}

func (a *ingestAppender) Rollback() error {
	a.series = nil
	a.meta = nil
	clear(a.byID)
	clear(a.seenMeta)
	a.estBytes = 0
	return nil
}
