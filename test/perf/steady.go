package main

// Fixed-rate diagnostic: every build gets the same ingest load, about a
// third of what 2 CPUs accept, while a dashboard queries without a pause.
// The mixed phase of the replay has about 20 queries and a load that grows
// with ingest speed; this gives hundreds of queries and the CPU a build
// needs for the same work.

import (
	"fmt"
	"sync"
	"time"
)

var steadyRates = map[string]float64{"metrics": 200_000, "logs": 10_000, "traces": 5_000}

func steadyReplay(t target, cgroup string) {
	small, load := data(200), dataNamed(2000, "steady")
	signals := []string{"metrics", "logs", "traces"}
	totals := map[string]int{"metrics": load.n * steps, "logs": load.logs, "traces": load.spans}
	for _, sig := range signals {
		ingest(small, t, sig)
	}
	_, err := call("POST", t.p+"/api/v1/admin/flush", "", nil)
	ck(err)

	keys := []string{"grouped rate", "log count", "service", "span tag", "event tag"}
	for _, key := range keys { // warm up outside the measurement
		_, err := query(small, t, key)
		ck(err)
	}
	server := peer{Cgroup: cgroup}
	cpu, start := server.cpuUS(), time.Now()
	done := make(chan struct{})
	var reader, writers sync.WaitGroup
	reader.Go(func() {
		for i := 0; ; i++ {
			select {
			case <-done:
				return
			default:
			}
			key := keys[i%len(keys)]
			ms, err := query(small, t, key)
			ck(err)
			fmt.Printf("STEADY\t%s\t%.3f\n", key, ms)
			time.Sleep(20 * time.Millisecond)
		}
	})
	for _, sig := range signals {
		writers.Go(func() { ingestPaced(load, t, sig, totals[sig], steadyRates[sig], "") })
	}
	writers.Wait()
	close(done)
	reader.Wait()
	_, err = call("POST", t.p+"/api/v1/admin/flush", "", nil)
	ck(err)
	fmt.Printf("STEADY_SECONDS\t%.2f\nSTEADY_CPU_SECONDS\t%.2f\n", time.Since(start).Seconds(), float64(server.cpuUS()-cpu)/1e6)
	checkLake(t.p, (small.n+load.n)*steps, small.logs+load.logs, small.spans+load.spans)
}
