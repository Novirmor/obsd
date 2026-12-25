package main

// Delivery: batching generated bodies and posting them to each target.

import (
	"bytes"
	"fmt"
	"io"
	"net/http"
	"time"

	"go.opentelemetry.io/collector/pdata/plog"
	"go.opentelemetry.io/collector/pdata/plog/plogotlp"
	"go.opentelemetry.io/collector/pdata/pmetric"
	"go.opentelemetry.io/collector/pdata/pmetric/pmetricotlp"
	"go.opentelemetry.io/collector/pdata/ptrace"
	"go.opentelemetry.io/collector/pdata/ptrace/ptraceotlp"
)

// batch is one round of telemetry, built once and delivered to every target.
type batch struct {
	now     time.Time
	traces  ptrace.Traces
	logs    plog.Logs
	metrics pmetric.Metrics
	rwBody  []byte // snappy-encoded remote write
	lpBody  []byte // JSON Loki push
}

func (g *gen) build() (batch, error) {
	now := time.Now()
	td, spans := g.traces(now)
	rwBody, err := g.remoteWriteBody(now)
	if err != nil {
		return batch{}, err
	}
	lpBody, err := g.lokiPushBody(now)
	if err != nil {
		return batch{}, err
	}
	return batch{
		now:     now,
		traces:  td,
		logs:    g.logs(spans),
		metrics: g.metrics(now, spans),
		rwBody:  rwBody,
		lpBody:  lpBody,
	}, nil
}

// post sends a prepared body and returns an error on any non-2xx reply.
func (g *gen) post(url, contentType string, body []byte, hdr map[string]string) error {
	req, _ := http.NewRequest(http.MethodPost, url, bytes.NewReader(body))
	req.Header.Set("Content-Type", contentType)
	for k, v := range hdr {
		req.Header.Set(k, v)
	}
	if *tenantID != "" {
		req.Header.Set("X-Scope-OrgID", *tenantID)
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode >= 300 {
		b, _ := io.ReadAll(io.LimitReader(resp.Body, 512))
		return fmt.Errorf("%s: %s %s", url, resp.Status, b)
	}
	_, _ = io.Copy(io.Discard, resp.Body)
	return nil
}

// deliver sends one batch to a single target. Every signal with a configured
// endpoint is attempted; the errors are collected under signal names.
func (g *gen) deliver(t targetSpec, b batch) []error {
	var errs []error
	// OTLP gRPC.
	if addr := first(t.otlpTraces, t.otlp); addr != "" {
		ctx, cancel := g.ctx()
		_, err := ptraceotlp.NewGRPCClient(g.conn(addr)).Export(ctx, ptraceotlp.NewExportRequestFromTraces(b.traces))
		cancel()
		if err != nil {
			errs = append(errs, fmt.Errorf("traces: %w", err))
		}
	}
	if addr := first(t.otlpLogs, t.otlp); addr != "" {
		ctx, cancel := g.ctx()
		_, err := plogotlp.NewGRPCClient(g.conn(addr)).Export(ctx, plogotlp.NewExportRequestFromLogs(b.logs))
		cancel()
		if err != nil {
			errs = append(errs, fmt.Errorf("logs: %w", err))
		}
	}
	if addr := first(t.otlpMetrics, t.otlp); addr != "" {
		ctx, cancel := g.ctx()
		_, err := pmetricotlp.NewGRPCClient(g.conn(addr)).Export(ctx, pmetricotlp.NewExportRequestFromMetrics(b.metrics))
		cancel()
		if err != nil {
			errs = append(errs, fmt.Errorf("metrics: %w", err))
		}
	}
	// OTLP/HTTP (used by the "og" stack: Prometheus and Loki native receivers).
	otlpHTTP := func(url string, marshal func() ([]byte, error), what string) {
		if url == "" {
			return
		}
		body, err := marshal()
		if err != nil {
			errs = append(errs, fmt.Errorf("%s: %w", what, err))
			return
		}
		if err := g.post(url, "application/x-protobuf", body, nil); err != nil {
			errs = append(errs, fmt.Errorf("%s: %w", what, err))
		}
	}
	otlpHTTP(t.otlpHTTPTraces, ptraceotlp.NewExportRequestFromTraces(b.traces).MarshalProto, "otlp-http-traces")
	otlpHTTP(t.otlpHTTPLogs, plogotlp.NewExportRequestFromLogs(b.logs).MarshalProto, "otlp-http-logs")
	otlpHTTP(t.otlpHTTPMetrics, pmetricotlp.NewExportRequestFromMetrics(b.metrics).MarshalProto, "otlp-http-metrics")
	// Prometheus remote write.
	if url := t.writeURL(); url != "" {
		if err := g.post(url, "application/x-protobuf", b.rwBody, map[string]string{
			"Content-Encoding": "snappy", "X-Prometheus-Remote-Write-Version": "0.1.0",
		}); err != nil {
			errs = append(errs, fmt.Errorf("remote-write: %w", err))
		}
	}
	// Loki push.
	if url := t.lokiURL(); url != "" {
		if err := g.post(url, "application/json", b.lpBody, nil); err != nil {
			errs = append(errs, fmt.Errorf("loki-push: %w", err))
		}
	}
	return errs
}
