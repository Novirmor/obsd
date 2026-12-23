package main

// Fixed-rate diagnostic: every build gets the same ingest load, about a
// third of what 2 CPUs accept, while a dashboard queries without a pause.
// The mixed phase of the replay has about 20 queries and a load that grows
// with ingest speed; this gives hundreds of queries and the CPU a build
// needs for the same work.

import (
	"fmt"
	"math"
	"sync"
	"time"
)

var steadyRates = map[string]float64{"metrics": 200_000, "logs": 10_000, "traces": 5_000}

// steadyLoad scales steadyRates: factor times the rate, over about 20 s of
// data. Zero is no ingest during the measurement: the same data is written
// before it and the dashboard then runs alone for 15 s.
type steadyLoad struct {
	factor float64
	reader bool
}

func steadyReplay(t target, cgroup string, sl steadyLoad) {
	small := data(200)
	loads := make([]*corpus, max(1, int(math.Ceil(sl.factor))))
	for i := range loads {
		loads[i] = dataNamed(2000, fmt.Sprintf("steady%d", i))
	}
	signals := []string{"metrics", "logs", "traces"}
	for _, sig := range signals {
		ingest(small, t, sig)
	}
	writeAll := func(factor float64) {
		var writers sync.WaitGroup
		for _, sig := range signals {
			writers.Go(func() {
				for _, d := range loads {
					total := map[string]int{"metrics": d.n * steps, "logs": d.logs, "traces": d.spans}[sig]
					ingestPaced(d, t, sig, total, factor*steadyRates[sig], "")
				}
			})
		}
		writers.Wait()
	}
	if sl.factor == 0 {
		writeAll(0)
	}
	flush := func() {
		_, err := call("POST", t.p+"/api/v1/admin/flush", "", nil)
		ck(err)
	}
	flush()

	keys := []string{"grouped rate", "log count", "service", "span tag", "event tag"}
	for _, key := range keys { // warm up outside the measurement
		_, err := query(small, t, key)
		ck(err)
	}
	server := peer{Cgroup: cgroup}
	phase("measure")
	cpu, start := server.cpuUS(), time.Now()
	done := make(chan struct{})
	var reader sync.WaitGroup
	if sl.reader {
		reader.Go(func() { steadyDashboard(small, t, keys, done) })
	}
	if sl.factor == 0 {
		time.Sleep(15 * time.Second)
	} else {
		writeAll(sl.factor)
	}
	close(done)
	reader.Wait()
	flush()
	fmt.Printf("STEADY_SECONDS\t%.2f\nSTEADY_CPU_SECONDS\t%.2f\n", time.Since(start).Seconds(), float64(server.cpuUS()-cpu)/1e6)
	phase("measured")
	n := len(loads)
	checkLake(t.p, (small.n+n*2000)*steps, small.logs+n*loads[0].logs, small.spans+n*loads[0].spans)
}

func steadyDashboard(d *corpus, t target, keys []string, done <-chan struct{}) {
	for i := 0; ; i++ {
		select {
		case <-done:
			return
		default:
		}
		key := keys[i%len(keys)]
		ms, err := query(d, t, key)
		ck(err)
		fmt.Printf("STEADY\t%s\t%.3f\n", key, ms)
		time.Sleep(20 * time.Millisecond)
	}
}
