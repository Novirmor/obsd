package main

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"net/http"
	"time"

	"go.opentelemetry.io/collector/pdata/ptrace/ptraceotlp"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

const maxBackpressureWait = 30 * time.Second

func callWithRetry(method, path, ct string, body []byte) ([]byte, error) {
	deadline := time.Now().Add(maxBackpressureWait)
	backoff := 50 * time.Millisecond
	for {
		req, err := http.NewRequest(method, path, bytes.NewReader(body))
		if err != nil {
			return nil, err
		}
		req.Header.Set("Content-Type", ct)
		if ct == "application/x-protobuf" {
			req.Header.Set("Content-Encoding", "snappy")
			req.Header.Set("X-Prometheus-Remote-Write-Version", "0.1.0")
		}
		r, err := httpc.Do(req)
		if err != nil {
			return nil, err
		}
		out, readErr := io.ReadAll(r.Body)
		r.Body.Close()
		if r.StatusCode >= 200 && r.StatusCode < 300 {
			return out, readErr
		}
		if r.StatusCode == http.StatusServiceUnavailable && time.Now().Before(deadline) {
			time.Sleep(backoff)
			backoff = min(backoff*2, 500*time.Millisecond)
			continue
		}
		return nil, fmt.Errorf("%s: %s %.300s", path, r.Status, out)
	}
}

func exportTracesWithRetry(cl ptraceotlp.GRPCClient, b ptraceotlp.ExportRequest) (ptraceotlp.ExportResponse, error) {
	deadline := time.Now().Add(maxBackpressureWait)
	backoff := 50 * time.Millisecond
	for {
		ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		r, err := cl.Export(ctx, b)
		cancel()
		if err == nil {
			return r, nil
		}
		if status.Code(err) == codes.Unavailable && time.Now().Before(deadline) {
			time.Sleep(backoff)
			backoff = min(backoff*2, 500*time.Millisecond)
			continue
		}
		return ptraceotlp.ExportResponse{}, err
	}
}
