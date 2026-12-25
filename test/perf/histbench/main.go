// Command histbench records native-histogram ingest throughput and
// histogram_quantile latency against a running obsd. It is the H6 new-number
// tool; run it from the repo root against a standalone container:
//
//	go run ./test/perf/histbench -url http://127.0.0.1:19090
package main

import (
	"bytes"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"math"
	"net/http"
	"os"
	"sort"
	"sync"
	"time"

	"github.com/klauspost/compress/snappy"
	"github.com/prometheus/prometheus/prompb"
)

func hist(ts int64, n float64) prompb.Histogram {
	return prompb.Histogram{
		Timestamp:      ts,
		Sum:            n * 2,
		Schema:         1,
		ZeroThreshold:  0.001,
		Count:          &prompb.Histogram_CountFloat{CountFloat: n},
		ZeroCount:      &prompb.Histogram_ZeroCountFloat{ZeroCountFloat: n / 10},
		PositiveSpans:  []prompb.BucketSpan{{Offset: 0, Length: 4}},
		PositiveCounts: []float64{n * 0.225, n * 0.225, n * 0.225, n * 0.225},
		ResetHint:      prompb.Histogram_UNKNOWN,
	}
}

func main() {
	base := flag.String("url", "http://127.0.0.1:9090", "obsd HTTP base URL")
	series := flag.Int("series", 500, "histogram series")
	samples := flag.Int("samples", 200, "samples per series")
	conc := flag.Int("concurrency", 4, "concurrent remote-write requests")
	queries := flag.Int("queries", 200, "histogram_quantile queries")
	step := flag.Duration("step", 15*time.Second, "sample interval")
	flag.Parse()

	client := &http.Client{Transport: &http.Transport{MaxIdleConnsPerHost: *conc}}
	end := time.Now().Add(-time.Minute).Truncate(time.Second).UnixMilli()
	total := *series * *samples
	jobs := make(chan int, *series)
	var wg sync.WaitGroup
	var mu sync.Mutex
	var writeErr error
	fail := func(err error) {
		mu.Lock()
		if writeErr == nil {
			writeErr = err
		}
		mu.Unlock()
	}
	start := time.Now()
	for range *conc {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := range jobs {
				wr := prompb.WriteRequest{}
				ts := prompb.TimeSeries{Labels: []prompb.Label{
					{Name: "__name__", Value: "nh_bench_seconds"},
					{Name: "job", Value: "histbench"},
					{Name: "series", Value: fmt.Sprintf("s%d", i)},
				}}
				for s := 0; s < *samples; s++ {
					t := end - int64(*samples-1-s)*step.Milliseconds()
					ts.Histograms = append(ts.Histograms, hist(t, float64(i%17+1)+float64(s)))
				}
				wr.Timeseries = append(wr.Timeseries, ts)
				raw, err := wr.Marshal()
				if err != nil {
					fail(err)
					return
				}
				req, _ := http.NewRequest(http.MethodPost, *base+"/api/v1/write",
					bytes.NewReader(snappy.Encode(nil, raw)))
				req.Header.Set("Content-Type", "application/x-protobuf")
				req.Header.Set("Content-Encoding", "snappy")
				resp, err := client.Do(req)
				if err != nil {
					fail(err)
					return
				}
				_, _ = io.Copy(io.Discard, resp.Body)
				resp.Body.Close()
				if resp.StatusCode != http.StatusNoContent {
					fail(fmt.Errorf("remote write: %s", resp.Status))
					return
				}
			}
		}()
	}
	for i := range *series {
		jobs <- i
	}
	close(jobs)
	wg.Wait()
	if writeErr != nil {
		fmt.Fprintln(os.Stderr, writeErr)
		os.Exit(1)
	}
	elapsed := time.Since(start)
	fmt.Printf("INGEST\thistograms/s\t%.0f\ttotal\t%d\tseconds\t%.2f\n",
		float64(total)/elapsed.Seconds(), total, elapsed.Seconds())

	// Let the hot buffer become visible and a flush commit if due.
	time.Sleep(2 * time.Second)
	query := `histogram_quantile(0.9, rate(nh_bench_seconds[5m]))`
	lat := make([]float64, 0, *queries)
	for i := 0; i < *queries; i++ {
		u := fmt.Sprintf("%s/api/v1/query?query=%s&time=%d", *base,
			urlQueryEscape(query), end/1000)
		start := time.Now()
		resp, err := client.Get(u)
		if err != nil {
			fmt.Fprintln(os.Stderr, err)
			os.Exit(1)
		}
		body, _ := io.ReadAll(resp.Body)
		resp.Body.Close()
		if resp.StatusCode != http.StatusOK {
			fmt.Fprintf(os.Stderr, "query: %s: %.200s\n", resp.Status, body)
			os.Exit(1)
		}
		var env struct {
			Status string `json:"status"`
			Data   struct {
				Result []any `json:"result"`
			} `json:"data"`
		}
		if err := json.Unmarshal(body, &env); err != nil || env.Status != "success" || len(env.Data.Result) == 0 {
			fmt.Fprintf(os.Stderr, "query: bad response: %.200s\n", body)
			os.Exit(1)
		}
		lat = append(lat, float64(time.Since(start).Microseconds())/1000)
	}
	sort.Float64s(lat)
	pick := func(p float64) float64 { return lat[int(math.Ceil(p*float64(len(lat))))-1] }
	fmt.Printf("QUERY\thistogram_quantile p50/p95\t%.2f\t%.2f\tms\t%d\n", pick(.50), pick(.95), len(lat))
}

func urlQueryEscape(s string) string {
	// Only the characters this fixed query needs.
	out := make([]byte, 0, len(s))
	for i := 0; i < len(s); i++ {
		c := s[i]
		switch {
		case c >= 'a' && c <= 'z', c >= 'A' && c <= 'Z', c >= '0' && c <= '9',
			c == '-', c == '_', c == '.', c == '~':
			out = append(out, c)
		case c == ' ':
			out = append(out, '+')
		default:
			out = append(out, fmt.Sprintf("%%%02X", c)...)
		}
	}
	return string(out)
}
