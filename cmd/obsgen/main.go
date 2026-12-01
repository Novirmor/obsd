// Command obsgen generates demo telemetry — OTLP traces, logs and metrics,
// Prometheus remote write and Loki push — and can fan one batch of data out
// to several targets at once, so different backends can be fed identical
// traffic and compared side by side (see `task compare-up`).
//
// A target is a comma-separated list: the name first, then key=value pairs:
//
//	otlp=ADDR              OTLP gRPC address for traces, logs and metrics
//	traces=ADDR            per-signal OTLP gRPC addresses (override otlp=)
//	logs=ADDR
//	metrics=ADDR
//	otlp-http-traces=URL   per-signal OTLP/HTTP endpoints (full URL, used for
//	otlp-http-logs=URL     the "og" stack: Prometheus /api/v1/otlp/v1/metrics,
//	otlp-http-metrics=URL  Loki /otlp/v1/logs)
//	http=URL               obsd HTTP base: remote write + Loki push at it
//	write=URL              Prometheus remote-write base (URL path is appended)
//	loki=URL               Loki push base (URL path is appended)
//
// For example, the compare stack runs:
//
//	obsgen -target go,otlp=obsd-go:4317,http=http://obsd-go:9090 \
//	       -target og,traces=jaeger:4317,otlp-http-metrics=http://prometheus:9090/api/v1/otlp/v1/metrics,otlp-http-logs=http://loki:3100/otlp/v1/logs,write=http://prometheus:9090,loki=http://loki:3100
//
// Without -target, the -otlp/-http flags form a single implicit "local"
// target, so `obsgen` and `task gen` keep working against one obsd.
//
// Logs carry the trace ids of the spans they belong to, so trace↔log links
// can be tried in Grafana and Perses.
package main

import (
	"context"
	"flag"
	"fmt"
	"log"
	"math/rand"
	"os"
	"os/signal"
	"strings"
	"sync"
	"time"

	"google.golang.org/grpc"
)

var (
	otlpAddr = flag.String("otlp", "localhost:4317", "OTLP gRPC endpoint (implicit local target)")
	httpAddr = flag.String("http", "http://localhost:9090", "obsd HTTP base URL, remote write and Loki push (implicit local target)")
	tenantID = flag.String("tenant", "", "tenant id (X-Scope-OrgID); empty uses the server default")
	interval = flag.Duration("interval", 5*time.Second, "time between batches")
	duration = flag.Duration("duration", 0, "stop after this long (0 = run until interrupted)")
	once     = flag.Bool("once", false, "send a single batch and exit")
	traceN   = flag.Int("traces", 10, "traces per batch")
	seed     = flag.Int64("seed", 0, "random seed (0 = derive from the clock)")
	targets  = multiFlag{}
)

// multiFlag collects a repeated string flag.
type multiFlag []string

func (m *multiFlag) String() string { return strings.Join(*m, "; ") }

func (m *multiFlag) Set(v string) error {
	*m = append(*m, v)
	return nil
}

// targetSpec is one fan-out destination. Empty fields mean "no signal".
type targetSpec struct {
	name string
	// OTLP gRPC addresses.
	otlp, otlpTraces, otlpLogs, otlpMetrics string
	// OTLP/HTTP endpoints (full URLs).
	otlpHTTPTraces, otlpHTTPLogs, otlpHTTPMetrics string
	// Bases for remote write and Loki push; http is the obsd shorthand for
	// both and is overridden by explicit write=/loki=.
	write, loki, http string
}

func (t targetSpec) writeURL() string {
	if t.write != "" {
		return strings.TrimSuffix(t.write, "/") + "/api/v1/write"
	}
	if t.http != "" {
		return strings.TrimSuffix(t.http, "/") + "/api/v1/write"
	}
	return ""
}

func (t targetSpec) lokiURL() string {
	if t.loki != "" {
		return strings.TrimSuffix(t.loki, "/") + "/loki/api/v1/push"
	}
	if t.http != "" {
		return strings.TrimSuffix(t.http, "/") + "/loki/api/v1/push"
	}
	return ""
}

func parseTarget(s string) (targetSpec, error) {
	parts := strings.Split(s, ",")
	t := targetSpec{name: parts[0]}
	if t.name == "" {
		return t, fmt.Errorf("empty target name in %q", s)
	}
	for _, kv := range parts[1:] {
		k, v, ok := strings.Cut(kv, "=")
		if !ok || k == "" || v == "" {
			return t, fmt.Errorf("target %s: %q is not key=value", t.name, kv)
		}
		switch k {
		case "otlp":
			t.otlp = v
		case "traces":
			t.otlpTraces = v
		case "logs":
			t.otlpLogs = v
		case "metrics":
			t.otlpMetrics = v
		case "otlp-http-traces":
			t.otlpHTTPTraces = v
		case "otlp-http-logs":
			t.otlpHTTPLogs = v
		case "otlp-http-metrics":
			t.otlpHTTPMetrics = v
		case "http":
			t.http = v
		case "write":
			t.write = v
		case "loki":
			t.loki = v
		default:
			return t, fmt.Errorf("target %s: unknown key %q", t.name, k)
		}
	}
	return t, nil
}

var (
	services = []string{"frontend", "checkout", "payment", "inventory"}
	routes   = []string{"/", "/cart", "/checkout", "/api/products", "/api/pay"}
)

func first(vals ...string) string {
	for _, v := range vals {
		if v != "" {
			return v
		}
	}
	return ""
}

func main() {
	flag.Var(&targets, "target", "fan-out destination NAME[,key=value...] (repeatable; see the package comment)")
	flag.Parse()
	parsed := make([]targetSpec, 0, len(targets))
	for _, s := range targets {
		t, err := parseTarget(s)
		if err != nil {
			log.Fatalf("invalid -target: %v", err)
		}
		parsed = append(parsed, t)
	}
	if len(parsed) == 0 {
		// Legacy single-target mode: -otlp/-http flags form one target.
		parsed = []targetSpec{{name: "local", otlp: *otlpAddr, http: *httpAddr}}
	}
	names := make([]string, len(parsed))
	for i, t := range parsed {
		names[i] = t.name
	}
	log.Printf("obsgen: targets %s, batch every %s", strings.Join(names, " "), *interval)

	seedVal := *seed
	if seedVal == 0 {
		seedVal = time.Now().UnixNano()
	}
	g := &gen{
		rng:      rand.New(rand.NewSource(seedVal)),
		counters: map[string]float64{}, hist: map[string][]uint64{}, histSum: map[string]float64{},
		start: time.Now(), conns: map[string]*grpc.ClientConn{}, stats: map[string]*tstat{},
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt)
	defer stop()
	if *duration > 0 {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, *duration)
		defer cancel()
	}
	n := 0
	for {
		b, err := g.build()
		if err != nil {
			log.Printf("build failed: %v", err)
		} else {
			// One batch, every target, in parallel.
			var wg sync.WaitGroup
			for _, t := range parsed {
				wg.Add(1)
				go func(t targetSpec) {
					defer wg.Done()
					if errs := g.deliver(t, b); len(errs) > 0 {
						for _, e := range errs {
							log.Printf("target %s: %v", t.name, e)
						}
						g.record(t.name, true)
						return
					}
					g.record(t.name, false)
				}(t)
			}
			wg.Wait()
			n++
		}
		if *once {
			log.Printf("sent %d batch: %s", n, g.status())
			return
		}
		if n%30 == 0 && n > 0 {
			log.Printf("batches: %d, %s", n, g.status())
		}
		select {
		case <-ctx.Done():
			log.Printf("sent %d batches: %s", n, g.status())
			return
		case <-time.After(*interval):
		}
	}
}
