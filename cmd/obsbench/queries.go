package main

// The query suite run against each system after ingest.

import (
	"fmt"
	"io"
	"net/url"
	"os"
	"strings"
	"time"
)

type qcase struct {
	name, path string
	vals       url.Values
	jaeger     bool
}

func runQuerySuite(report *strings.Builder, signal string, targets []target, qs []qcase, iters int) {
	if len(targets) == 0 {
		return
	}
	fmt.Fprintf(report, "\nqueries %s (p50 / p95 / max of %d runs, ms):\n\n", signal, iters)
	fmt.Fprintf(report, "| query | %s |\n", strings.Join(mapNames(targets), " | "))
	fmt.Fprintf(report, "|---%s\n", strings.Repeat("|---", len(targets)))
	for _, q := range qs {
		cells := []string{}
		for _, t := range targets {
			u := t.url + q.path
			if len(q.vals) > 0 {
				u += "?" + q.vals.Encode()
			}
			var lats []float64
			reason := ""
			for i := 0; i < iters; i++ {
				t0 := time.Now()
				resp, err := queryClient.Get(u)
				lat := time.Since(t0).Seconds() * 1000
				if err != nil {
					reason = "client:" + err.Error()
					break
				}
				body, _ := io.ReadAll(resp.Body)
				resp.Body.Close()
				if resp.StatusCode != 200 || (!q.jaeger && !strings.Contains(string(body), `"status":"success"`)) {
					reason = fmt.Sprintf("http %d: %.90s", resp.StatusCode, strings.TrimSpace(string(body)))
					fmt.Fprintf(os.Stderr, "query failed on %s %s: %s\n", t.name, q.path, reason)
					break
				}
				lats = append(lats, lat)
			}
			if reason != "" {
				cells = append(cells, "ERR `"+strings.ReplaceAll(reason, "|", "\\|")+"`")
				continue
			}
			cells = append(cells, fmt.Sprintf("%.1f / %.1f / %.1f", pct(lats, .5), pct(lats, .95), max(lats)))
		}
		fmt.Fprintf(report, "| %s | %s |\n", q.name, strings.Join(cells, " | "))
	}
}

func mapNames(ts []target) []string {
	out := make([]string, len(ts))
	for i, t := range ts {
		out[i] = t.name
	}
	return out
}
