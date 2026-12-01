package ingest

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"

	"github.com/golang/snappy"

	"go.opentelemetry.io/collector/pdata/plog"
	"go.opentelemetry.io/collector/pdata/pmetric"
	"go.opentelemetry.io/collector/pdata/ptrace"

	"github.com/novirmor/obsd/internal/config"
	"github.com/novirmor/obsd/internal/limits"
	"github.com/novirmor/obsd/internal/store"
)

// Service is the ingest entry point shared by all protocols.
type Service struct {
	Store   *store.Store
	Metrics *MetricsWriter
	MConv   *OTLPMetricsConverter
	LConv   *LogsConverter
	Limits  *limits.Limiter
	Stats   *Stats
	Log     *slog.Logger
	MaxBody int64
}

func NewService(cfg *config.Config, st *store.Store, log *slog.Logger) *Service {
	stats := &Stats{}
	lim := limits.New(cfg.Limits.PerTenant)
	return &Service{
		Store:   st,
		Metrics: NewMetricsWriter(st, lim, cfg.Ingest.SeriesCacheEntries, stats),
		MConv:   NewOTLPMetricsConverter(cfg.OTLP),
		LConv:   NewLogsConverter(cfg.LogQL.StreamLabels),
		Limits:  lim,
		Stats:   stats,
		Log:     log,
		MaxBody: int64(cfg.Ingest.MaxRequestBytes),
	}
}

// Error kinds map to HTTP/gRPC status codes.
var (
	ErrBadRequest = errors.New("bad request")
	ErrLimited    = errors.New("limited")
)

// MaxDecodedFactor bounds a decompressed request body (gzip, snappy) to
// this multiple of ingest.max_request_bytes, so a small compressed body
// cannot expand without limit.
const MaxDecodedFactor = 8

// ErrDecodedTooLarge refuses a body that decompresses past the bound.
var ErrDecodedTooLarge = errors.New("decompressed request body too large")

// capReader reads at most n bytes and fails, instead of truncating
// silently, when the source has more.
type capReader struct {
	r io.Reader
	n int64
}

func (c *capReader) Read(p []byte) (int, error) {
	if c.n <= 0 {
		var one [1]byte
		if k, _ := c.r.Read(one[:]); k > 0 {
			return 0, ErrDecodedTooLarge
		}
		return 0, io.EOF
	}
	if int64(len(p)) > c.n {
		p = p[:c.n]
	}
	k, err := c.r.Read(p)
	c.n -= int64(k)
	return k, err
}

// checkSnappyLen refuses a snappy block whose header declares more than
// MaxDecodedFactor times maxBytes. snappy.Decode allocates the declared
// length up front, so without the check a few bytes can claim 4 GiB.
func checkSnappyLen(raw []byte, maxBytes int64) error {
	n, err := snappy.DecodedLen(raw)
	if err != nil {
		return fmt.Errorf("snappy: %w", err)
	}
	if limit := maxBytes * MaxDecodedFactor; int64(n) > limit {
		return fmt.Errorf("%w: snappy block declares %d bytes, limit %d", ErrDecodedTooLarge, n, limit)
	}
	return nil
}

// BacklogRetryAfter is the Retry-After (seconds) sent with a write refused
// by store.ErrBacklog: long enough for a flush interval to pass.
const BacklogRetryAfter = "5"

func limited(err error) error { return fmt.Errorf("%w: %v", ErrLimited, err) }

// WriteSeries handles already-decoded Prometheus series.
func (s *Service) WriteSeries(tenant string, series []Series, meta []Metadata, size int) (Result, error) {
	s.Stats.Requests.Add(1)
	if err := s.Limits.AllowBytes(tenant, size); err != nil {
		return Result{}, limited(err)
	}
	res, err := s.Metrics.Write(tenant, series, meta)
	if errors.Is(err, ErrSeriesLimit) {
		return res, limited(err)
	}
	return res, err
}

// OTLPMetrics returns the number of rejected data points.
func (s *Service) OTLPMetrics(ctx context.Context, tenant string, md pmetric.Metrics, size int) (int, error) {
	series, meta, st := s.MConv.Convert(md)
	res, err := s.WriteSeries(tenant, series, meta, size)
	return st.Dropped + res.Rejected, err
}

func (s *Service) OTLPLogs(ctx context.Context, tenant string, ld plog.Logs, size int) (int, error) {
	s.Stats.Requests.Add(1)
	if err := s.Limits.AllowBytes(tenant, size); err != nil {
		return 0, limited(err)
	}
	b, n := s.LConv.ConvertOTLP(tenant, ld)
	if n == 0 {
		return 0, nil
	}
	if err := s.Store.Append(store.SignalLogs, b); err != nil {
		return 0, err
	}
	s.Stats.LogLines.Add(int64(n))
	return 0, nil
}

func (s *Service) OTLPTraces(ctx context.Context, tenant string, td ptrace.Traces, size int) (int, error) {
	s.Stats.Requests.Add(1)
	if err := s.Limits.AllowBytes(tenant, size); err != nil {
		return 0, limited(err)
	}
	b, n := ConvertTraces(tenant, td)
	if n == 0 {
		return 0, nil
	}
	if err := s.Store.Append(store.SignalTraces, b); err != nil {
		return 0, err
	}
	s.Stats.Spans.Add(int64(n))
	return 0, nil
}
