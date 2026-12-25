package main

import (
	"context"
	"fmt"
	"strings"
	"sync"
	"time"

	"go.opentelemetry.io/collector/pdata/ptrace/ptraceotlp"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

// Each cell starts empty. Closed-loop readers count the same committed 200k
// lines; independent open-loop clocks offer 10k spans/s and 50 health probes/s
// for 10s, even if prior responses are slow. At most 1,000 exports and 500
// probes in the whole trial. Keep raw samples and failures, not just percentiles.
func asyncBoundary(t target, readers, logSize int) {
	d := data(2000)
	ingest(d, t, "logs")
	flush := func() {
		_, err := call("POST", t.p+"/api/v1/admin/flush", "", nil)
		ck(err)
	}
	flush()
	_, err := query(d, t, "log count")
	ck(err)
	conn, err := grpc.NewClient(t.g, grpc.WithTransportCredentials(insecure.NewCredentials()))
	ck(err)
	defer func() { _ = conn.Close() }()
	cl := ptraceotlp.NewGRPCClient(conn)
	export := func(msg ptraceotlp.ExportRequest) error {
		ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancel()
		r, err := cl.Export(ctx, msg)
		if err == nil && r.PartialSuccess().RejectedSpans() != 0 {
			return fmt.Errorf("rejected spans: %d", r.PartialSuccess().RejectedSpans())
		}
		return err
	}
	write := func(i int) error { return export(d.traces[i%4][i/4]) }
	wantLogs, wantSpans := d.logs, d.spans
	if logSize == 0 {
		ck(export(ptraceotlp.NewExportRequest())) // warm the connection, no rows
	} else {
		// Same open-loop clock, separate stream from the committed count.
		bodies := make([][]byte, 1000)
		padding := strings.Repeat("abcdefgh", (logSize+7)/8)
		for i := range bodies {
			bodies[i] = shapePush(logSize, i%4, (i/4)*20, 20, padding)
		}
		write = func(i int) error {
			_, err := call("POST", t.l+"/loki/api/v1/push", "application/json", bodies[i])
			return err
		}
		wantLogs, wantSpans = d.logs+20*len(bodies), 0
	}

	var wg sync.WaitGroup
	var mu sync.Mutex
	bad := 0
	start := time.Now().Add(100 * time.Millisecond)
	end := start.Add(10 * time.Second)
	record := func(kind string, due, begin time.Time, err error) {
		finish := time.Now()
		mu.Lock()
		defer mu.Unlock()
		if err != nil {
			bad++
		}
		fmt.Printf("ASYNC\t%s\t%.3f\t%.3f\t%.3f\t%v\n", kind,
			float64(begin.Sub(start))/1e6, float64(finish.Sub(begin))/1e6, float64(finish.Sub(due))/1e6, err)
	}
	for range readers {
		wg.Go(func() {
			time.Sleep(time.Until(start))
			for time.Now().Before(end) {
				now := time.Now()
				_, err := query(d, t, "log count")
				record("query", now, now, err)
				if err != nil {
					return
				}
			}
		})
	}
	wg.Go(func() {
		for i := range 500 {
			due := start.Add(time.Duration(i) * 20 * time.Millisecond)
			time.Sleep(time.Until(due))
			wg.Go(func() {
				now := time.Now()
				_, err := call("GET", t.p+"/ready", "", nil)
				record("ready", due, now, err)
			})
		}
	})
	var writes sync.WaitGroup
	for i := range 1000 {
		due := start.Add(time.Duration(i) * 10 * time.Millisecond)
		time.Sleep(time.Until(due))
		writes.Go(func() {
			now := time.Now()
			err := write(i)
			record("ack", due, now, err)
		})
	}
	writes.Wait()
	fmt.Printf("WRITE_SECONDS\t%.6f\n", time.Since(start).Seconds())
	wg.Wait()
	if bad != 0 {
		panic(fmt.Sprintf("%d failed requests; see ASYNC samples", bad))
	}
	flush()
	checkLake(t.p, 0, wantLogs, wantSpans)
	fmt.Printf("VERIFIED\t%d\t%d\n", wantLogs, wantSpans)
}
