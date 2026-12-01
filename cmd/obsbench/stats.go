package main

// Container resource sampling with docker stats.

import (
	"fmt"
	"os/exec"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"
)

type dockerStats struct {
	prefix string
	stopCh chan struct{}
	done   chan struct{}
	mu     sync.Mutex
	rows   map[string][]sample // container -> samples
}

type sample struct {
	cpu float64
	mem float64 // bytes
}

func startStats(prefix string) *dockerStats {
	ds := &dockerStats{prefix: prefix, stopCh: make(chan struct{}), done: make(chan struct{}), rows: map[string][]sample{}}
	if _, err := exec.LookPath("docker"); err != nil {
		close(ds.done)
		return nil
	}
	go func() {
		defer close(ds.done)
		t := time.NewTicker(3 * time.Second)
		defer t.Stop()
		for {
			select {
			case <-ds.stopCh:
				return
			case <-t.C:
			}
			out, err := exec.Command("docker", "stats", "--no-stream",
				"--format", "{{.Name}}\t{{.CPUPerc}}\t{{.MemUsage}}").Output()
			if err != nil {
				continue
			}
			for _, line := range strings.Split(string(out), "\n") {
				parts := strings.Split(strings.TrimSpace(line), "\t")
				if len(parts) != 3 || !strings.HasPrefix(parts[0], ds.prefix) {
					continue
				}
				cpu, _ := strconv.ParseFloat(strings.TrimSuffix(parts[1], "%"), 64)
				memStr := strings.Fields(strings.ReplaceAll(parts[2], ",", ""))[0]
				mem := parseMem(memStr)
				ds.mu.Lock()
				key := strings.TrimPrefix(parts[0], ds.prefix+"-")
				ds.rows[key] = append(ds.rows[key], sample{cpu, mem})
				ds.mu.Unlock()
			}
		}
	}()
	return ds
}

// parseMem converts a docker stats memory figure (e.g. "1.5GiB", "512MiB")
// to GiB. Longer suffixes are checked first: "GiB" also ends in "B".
func parseMem(s string) float64 {
	const gib = 1 << 30
	for _, u := range []struct {
		suffix string
		mul    float64 // GiB per unit
	}{{"GiB", 1}, {"MiB", 1.0 / (1 << 10)}, {"KiB", 1.0 / (1 << 20)}, {"GB", 1e9 / gib}, {"MB", 1e6 / gib}, {"kB", 1e3 / gib}, {"B", 1.0 / gib}} {
		if v, ok := strings.CutSuffix(s, u.suffix); ok {
			f, _ := strconv.ParseFloat(strings.TrimSpace(v), 64)
			return f * u.mul
		}
	}
	f, _ := strconv.ParseFloat(s, 64)
	return f
}

func (ds *dockerStats) stop() {
	close(ds.stopCh)
	<-ds.done
}

func (ds *dockerStats) table() string {
	ds.mu.Lock()
	defer ds.mu.Unlock()
	keys := make([]string, 0, len(ds.rows))
	for k := range ds.rows {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	var b strings.Builder
	b.WriteString("| container | cpu avg % | cpu max % | mem max GiB |\n|---|---|---|---|\n")
	for _, k := range keys {
		var cpuSum, cpuMax, memMax float64
		for _, s := range ds.rows[k] {
			cpuSum += s.cpu
			if s.cpu > cpuMax {
				cpuMax = s.cpu
			}
			if s.mem > memMax {
				memMax = s.mem
			}
		}
		if len(ds.rows[k]) == 0 {
			continue
		}
		fmt.Fprintf(&b, "| %s | %.0f | %.0f | %.2f |\n", k, cpuSum/float64(len(ds.rows[k])), cpuMax, memMax)
	}
	return b.String()
}
