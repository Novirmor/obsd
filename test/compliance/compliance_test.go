// Package compliance runs the official Prometheus PromQL compliance suite
// (github.com/prometheus/compliance/promql) against obsd, with a real
// Prometheus as the reference.
//
//	cd test/compliance && PROMETHEUS_BINARY=/path/to/prometheus go test -v .
package compliance

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"math"
	"net/http"
	"os"
	"path/filepath"
	"strconv"
	"testing"
	"time"

	dto "github.com/prometheus/client_model/go"
	"github.com/prometheus/common/expfmt"
	"github.com/prometheus/compliance/promql"
	"github.com/prometheus/prometheus/model/histogram"
	"github.com/prometheus/prometheus/prompb"

	"github.com/novirmor/obsd/internal/config"
	"github.com/novirmor/obsd/internal/ingest"
	"github.com/novirmor/obsd/internal/model"
	"github.com/novirmor/obsd/internal/server"
)

type prometheusRef struct{ binary string }

func (prometheusRef) Name() string { return "prometheus" }

func (p prometheusRef) Run(ctx context.Context, opts promql.Options) error {
	dir, err := os.MkdirTemp("", "promql-ref-*")
	if err != nil {
		return err
	}
	defer os.RemoveAll(dir)
	cfg := fmt.Sprintf(`global:
  scrape_interval: %s
scrape_configs:
  - job_name: %q
    scrape_interval: %s
    honor_labels: true
    honor_timestamps: true
    scrape_protocols: [PrometheusProto, OpenMetricsText1.0.0, PrometheusText0.0.4]
    static_configs:
      - targets: [%q]
`, opts.ScrapeInterval, opts.ScrapeTargetJobName, opts.ScrapeInterval, opts.ScrapeTargetHostPort)
	file := filepath.Join(dir, "prometheus.yml")
	if err := os.WriteFile(file, []byte(cfg), 0o600); err != nil {
		return err
	}
	args := []string{"--web.listen-address=" + opts.QueryHostPort, "--storage.tsdb.path=" + dir, "--config.file=" + file}
	if os.Getenv("OBS_COMPLIANCE_NATIVE_HISTOGRAMS") != "" {
		// The target for native-histogram support: the reference then stores
		// the demo's native histograms (docs/native-histograms-plan.md).
		args = append(args, "--enable-feature=native-histograms")
	}
	return promql.RunCommand(ctx, ".", nil, p.binary, args...)
}

// obsdTarget runs obsd in-process plus a minimal scraper that converts the
// replayed exposition into remote-write style series.
type obsdTarget struct{ t *testing.T }

func (obsdTarget) Name() string { return "obsd" }

func (o obsdTarget) Run(ctx context.Context, opts promql.Options) error {
	cfg, err := config.LoadPreset("small")
	if err != nil {
		return err
	}
	dir, err := os.MkdirTemp("", "obsd-compliance-*")
	if err != nil {
		return err
	}
	defer os.RemoveAll(dir)
	cfg.Storage.LocalDataPath = filepath.Join(dir, "data")
	cfg.Storage.Catalog.DSN = filepath.Join(dir, "catalog.ducklake")
	cfg.Server.HTTPListen = opts.QueryHostPort
	cfg.Server.OTLPGRPCListen, cfg.Server.OTLPHTTPListen = "", ""
	cfg.Ingest.FlushInterval = 5 * time.Second
	cfg.Query.MaxConcurrent = 32
	cfg.Query.DuckDB.Threads = 4
	cfg.Query.DuckDB.MemoryLimit = "4GB"
	cfg.Limits.PerTenant.IngestRateBytes = 0
	cfg.Limits.PerTenant.MaxActiveSeries = 0
	log := slog.New(slog.NewTextHandler(io.Discard, nil))
	srv, err := server.New(ctx, cfg, log)
	if err != nil {
		return err
	}
	errCh := make(chan error, 1)
	go func() { errCh <- srv.Run(ctx) }()
	tenant := cfg.Auth.DefaultTenant
	ticker := time.NewTicker(opts.ScrapeInterval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return <-errCh
		case err := <-errCh:
			return err
		case <-ticker.C:
		}
		series, err := scrape(ctx, opts)
		if err != nil {
			if ctx.Err() != nil {
				continue
			}
			return err
		}
		if len(series) > 0 {
			ss := make([]ingest.Series, 0, len(series))
			for _, s := range series {
				var hs []ingest.HistogramSample
				for i := range s.histograms {
					h, err := ingest.RemoteHistogram(&s.histograms[i])
					if err != nil {
						return fmt.Errorf("%s: %w", s.labels.String(), err)
					}
					hs = append(hs, h)
				}
				ss = append(ss, ingest.Series{Labels: s.labels, Samples: s.samples, Histograms: hs})
			}
			if _, err := srv.Ingest.WriteSeries(tenant, ss, nil, 0); err != nil {
				return err
			}
		}
	}
}

// scraped is one label set replayed from the target's exposition, before it
// is converted to either implementation's ingest types.
type scraped struct {
	labels     model.Labels
	samples    []ingest.Sample
	histograms []prompb.Histogram
}

func scrape(ctx context.Context, opts promql.Options) ([]scraped, error) {
	req, _ := http.NewRequestWithContext(ctx, http.MethodGet, "http://"+opts.ScrapeTargetHostPort+"/metrics", nil)
	req.Header.Set("Accept", "application/vnd.google.protobuf;proto=io.prometheus.client.MetricFamily;encoding=delimited")
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	body, err := io.ReadAll(resp.Body)
	if err != nil {
		return nil, err
	}
	dec := expfmt.NewDecoder(bytes.NewReader(body), expfmt.ResponseFormat(resp.Header))
	now := time.Now().UnixMilli()
	native := os.Getenv("OBS_COMPLIANCE_NATIVE_HISTOGRAMS") != ""
	var out []scraped
	for {
		var mf dto.MetricFamily
		if err := dec.Decode(&mf); err != nil {
			if errors.Is(err, io.EOF) {
				break
			}
			return nil, err
		}
		for _, m := range mf.Metric {
			base := model.Labels{}
			for _, lp := range m.Label {
				base = append(base, model.Label{Name: lp.GetName(), Value: lp.GetValue()})
			}
			if base.Normalize().Get("job") == "" {
				base = append(base, model.Label{Name: "job", Value: opts.ScrapeTargetJobName})
			}
			if base.Normalize().Get("instance") == "" {
				base = append(base, model.Label{Name: "instance", Value: opts.ScrapeTargetHostPort})
			}
			ts := now
			if m.TimestampMs != nil {
				ts = m.GetTimestampMs()
			}
			// Prometheus' head rejects samples older than maxt-1h, and the
			// reference's maxt is wall-clock time (its own up/scrape_* series).
			// Drop the same samples so both sides hold identical data.
			if ts < now-time.Hour.Milliseconds() {
				continue
			}
			withName := func(name string, extra ...model.Label) model.Labels {
				ls := append(append(model.Labels{}, base...), extra...)
				return append(ls, model.Label{Name: "__name__", Value: name})
			}
			emit := func(name string, v float64, extra ...model.Label) {
				out = append(out, scraped{labels: withName(name, extra...), samples: []ingest.Sample{{T: ts, V: v}}})
			}
			name := mf.GetName()
			switch mf.GetType() {
			case dto.MetricType_COUNTER:
				emit(name, m.GetCounter().GetValue())
			case dto.MetricType_GAUGE:
				emit(name, m.GetGauge().GetValue())
			case dto.MetricType_UNTYPED:
				emit(name, m.GetUntyped().GetValue())
			case dto.MetricType_SUMMARY:
				s := m.GetSummary()
				for _, q := range s.Quantile {
					emit(name, q.GetValue(), model.Label{Name: "quantile", Value: strconv.FormatFloat(q.GetQuantile(), 'f', -1, 64)})
				}
				emit(name+"_sum", s.GetSampleSum())
				emit(name+"_count", float64(s.GetSampleCount()))
			case dto.MetricType_HISTOGRAM, dto.MetricType_GAUGE_HISTOGRAM:
				h := m.GetHistogram()
				// A native histogram can also carry its classic buckets. Emit
				// those as float series (the reference does), and the native
				// form separately as a histogram sample.
				if len(h.Bucket) > 0 {
					for _, b := range h.Bucket {
						le := b.GetUpperBound()
						if math.IsInf(le, 1) {
							continue
						}
						cnt := float64(b.GetCumulativeCount())
						if b.CumulativeCountFloat != nil {
							cnt = b.GetCumulativeCountFloat()
						}
						emit(name+"_bucket", cnt, model.Label{Name: "le", Value: strconv.FormatFloat(le, 'f', -1, 64)})
					}
					cnt := float64(h.GetSampleCount())
					if h.SampleCountFloat != nil {
						cnt = h.GetSampleCountFloat()
					}
					emit(name+"_bucket", cnt, model.Label{Name: "le", Value: "+Inf"})
					emit(name+"_sum", h.GetSampleSum())
					emit(name+"_count", cnt)
				}
				if native && isNativeHistogram(h) {
					nh, ok := remoteHistogram(h, ts)
					if !ok {
						return nil, fmt.Errorf("%s: cannot convert native histogram", name)
					}
					out = append(out, scraped{labels: withName(name), histograms: []prompb.Histogram{nh}})
				}
			}
		}
	}
	return out, nil
}

// isNativeHistogram mirrors Prometheus' protobuf parser: a histogram without
// spans and with a zero threshold and zero count is a classic histogram.
func isNativeHistogram(h *dto.Histogram) bool {
	return len(h.GetPositiveSpan()) > 0 ||
		len(h.GetNegativeSpan()) > 0 ||
		h.GetZeroThreshold() > 0 ||
		h.GetZeroCount() > 0
}

// isFloatHistogram mirrors Prometheus' protobuf parser.
func isFloatHistogram(h *dto.Histogram) bool {
	return h.GetSampleCountFloat() > 0 ||
		h.GetZeroCountFloat() > 0 ||
		len(h.GetPositiveCount()) > 0 ||
		len(h.GetNegativeCount()) > 0
}

// remoteHistogram converts a scraped protobuf histogram to the remote-write
// representation, in the form Prometheus' parser would store.
func remoteHistogram(h *dto.Histogram, ts int64) (prompb.Histogram, bool) {
	spans := func(in []*dto.BucketSpan) []histogram.Span {
		out := make([]histogram.Span, len(in))
		for i, s := range in {
			out[i] = histogram.Span{Offset: s.GetOffset(), Length: s.GetLength()}
		}
		return out
	}
	if isFloatHistogram(h) {
		fh := histogram.FloatHistogram{
			Count:           h.GetSampleCountFloat(),
			Sum:             h.GetSampleSum(),
			ZeroThreshold:   h.GetZeroThreshold(),
			ZeroCount:       h.GetZeroCountFloat(),
			Schema:          h.GetSchema(),
			PositiveSpans:   spans(h.GetPositiveSpan()),
			PositiveBuckets: append([]float64(nil), h.GetPositiveCount()...),
			NegativeSpans:   spans(h.GetNegativeSpan()),
			NegativeBuckets: append([]float64(nil), h.GetNegativeCount()...),
		}
		fh.Compact(0)
		return prompb.FromFloatHistogram(ts, &fh), true
	}
	sh := histogram.Histogram{
		Count:           h.GetSampleCount(),
		Sum:             h.GetSampleSum(),
		ZeroThreshold:   h.GetZeroThreshold(),
		ZeroCount:       h.GetZeroCount(),
		Schema:          h.GetSchema(),
		PositiveSpans:   spans(h.GetPositiveSpan()),
		PositiveBuckets: append([]int64(nil), h.GetPositiveDelta()...),
		NegativeSpans:   spans(h.GetNegativeSpan()),
		NegativeBuckets: append([]int64(nil), h.GetNegativeDelta()...),
	}
	sh.Compact(0)
	return prompb.FromIntHistogram(ts, &sh), true
}

func TestPromQLCompliance(t *testing.T) {
	bin := os.Getenv("PROMETHEUS_BINARY")
	if bin == "" {
		t.Skip("set PROMETHEUS_BINARY to a prometheus binary")
	}
	cases := promql.ComplianceTests()
	promql.RunTests(t, prometheusRef{binary: bin}, obsdTarget{t: t}, cases)
}
