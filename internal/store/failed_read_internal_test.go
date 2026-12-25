package store

import (
	"context"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/novirmor/obsd/internal/model"
)

// After an appender failure acknowledged rows may be missing, so reads of
// that signal must fail instead of returning an incomplete result. Other
// signals keep working.
func TestReadsFailAfterHotBufferLoss(t *testing.T) {
	st := openTestStore(t)
	var batch Batch
	batch.Add(Logs, LogRow(logRec(1, model.Labels{{Name: "app", Value: "a"}}, nil)))
	if err := st.Append(SignalLogs, &batch); err != nil {
		t.Fatal(err)
	}
	sb := st.signals[SignalLogs]
	sb.mu.Lock()
	_ = st.failAppenders(sb, errors.New("disk gone"))
	sb.mu.Unlock()

	if sn, err := st.Acquire(t.Context(), SignalLogs); err == nil {
		sn.Release()
		t.Fatal("a query over a failed hot buffer succeeded")
	} else if !strings.Contains(err.Error(), "disk gone") {
		t.Fatalf("the error does not name the cause: %v", err)
	}
	if _, err := st.ServeHot(t.Context(), io.Discard, Logs.Name, 0, 0, RemoteFilter{}); err == nil {
		t.Fatal("a hot read for a querier over a failed buffer succeeded")
	}
	sn, err := st.Acquire(t.Context(), SignalMetrics)
	if err != nil {
		t.Fatalf("a failure of logs broke metrics: %v", err)
	}
	sn.Release()
}

// A canceled query stops waiting for the ingesters.
func TestFromStopsRemoteReadsWhenCanceled(t *testing.T) {
	started := make(chan struct{}, 8)
	release := make(chan struct{})
	srv := httptest.NewServer(http.HandlerFunc(func(_ http.ResponseWriter, r *http.Request) {
		started <- struct{}{}
		select {
		case <-r.Context().Done():
		case <-release:
		}
	}))
	defer srv.Close()
	defer close(release)
	dir := t.TempDir()
	st := openSharedSQLiteRoleStore(t, dir+"/data", dir+"/cat.sqlite", []string{"query"}, srv.URL, "30s")
	sn, err := st.Acquire(t.Context(), SignalLogs)
	if err != nil {
		t.Fatal(err)
	}
	defer sn.Release()
	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan struct{})
	go func() { sn.From(ctx, Logs); close(done) }()
	select {
	case <-started:
	case <-time.After(10 * time.Second):
		t.Fatal("the ingester was not asked")
	}
	cancel()
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("the read went on after the query was canceled")
	}
}
