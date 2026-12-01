package main

import (
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"strconv"
	"strings"
)

type peer struct{ Name, HTTP, GRPC, Cgroup string }

func (p peer) cpuUS() int64 {
	b, err := os.ReadFile(filepath.Join(p.Cgroup, "cpu.stat"))
	ck(err)
	for line := range strings.SplitSeq(string(b), "\n") {
		if v, ok := strings.CutPrefix(line, "usage_usec "); ok {
			n, err := strconv.ParseInt(v, 10, 64)
			ck(err)
			return n
		}
	}
	panic("missing cgroup CPU usage")
}

// Rotate targets every burst and every warm query. Paired CPU accounting
// measures total server cgroup CPU, including any coincident background flush.
func pairedReplay(path string) {
	b, err := os.ReadFile(path)
	ck(err)
	var peers []peer
	ck(json.Unmarshal(b, &peers))
	if len(peers) < 2 {
		panic("at least two peers required")
	}
	d := data(2000)
	const rounds = 10
	for index, sig := range []string{"metrics", "logs", "traces"} {
		for round := range rounds {
			part := *d
			total := 0
			for w := range 4 {
				switch sig {
				case "metrics":
					s := d.samples[w]
					part.samples[w] = s[len(s)*round/rounds : len(s)*(round+1)/rounds]
					total += len(part.samples[w]) * d.n / 4
				case "logs":
					s := d.lines[w]
					part.lines[w] = s[len(s)*round/rounds : len(s)*(round+1)/rounds]
					total += len(part.lines[w]) * 200
				case "traces":
					s := d.traces[w]
					part.traces[w] = s[len(s)*round/rounds : len(s)*(round+1)/rounds]
					total += len(part.traces[w]) * 100
				}
			}
			for k := range peers {
				p := peers[(round+index+k)%len(peers)]
				before := p.cpuUS()
				ingestN(&part, target{p.Name, p.HTTP, p.HTTP, p.HTTP, p.GRPC}, sig, total)
				fmt.Printf("CPU_WRITE\t%s\t%s\t%d\t%d\t%d\n", p.Name, sig, round, total, p.cpuUS()-before)
			}
		}
	}
	for _, p := range peers {
		_, err := call("POST", p.HTTP+"/api/v1/admin/flush", "", nil)
		ck(err)
		t := target{p.Name, p.HTTP, p.HTTP, p.HTTP, p.GRPC}
		for _, key := range []string{"grouped rate", "log count", "span tag", "event tag"} {
			_, err := query(d, t, key)
			ck(err)
		}
		checkLake(p.HTTP, d.n*steps, d.logs, d.spans)
	}
	for round := range 24 {
		for k := range peers {
			p := peers[(round+k)%len(peers)]
			before := p.cpuUS()
			ms, err := query(d, target{p.Name, p.HTTP, p.HTTP, p.HTTP, p.GRPC}, "grouped rate")
			ck(err)
			fmt.Printf("PAIRED_RATE\t%s\t%d\t%.3f\t%d\n", p.Name, round, ms, p.cpuUS()-before)
		}
	}
}
