package server

import (
	"fmt"
	"slices"
	"strings"
)

// promText writes metrics in the Prometheus text format (version 0.0.4):
// one HELP and TYPE header per metric, then its samples. Labelled samples
// are written in label order, so the output is stable between scrapes.
type promText struct{ b strings.Builder }

func (p *promText) header(name, help, typ string) {
	fmt.Fprintf(&p.b, "# HELP %s %s\n# TYPE %s %s\n", name, help, name, typ)
}

func (p *promText) counter(name, help string, v int64) { p.one(name, help, "counter", v) }

func (p *promText) gauge(name, help string, v int64) { p.one(name, help, "gauge", v) }

func (p *promText) one(name, help, typ string, v int64) {
	p.header(name, help, typ)
	fmt.Fprintf(&p.b, "%s %d\n", name, v)
}

// labelled writes one sample per entry of vals, labelled label="key".
func (p *promText) labelled(name, help, typ, label string, vals map[string]int64) {
	p.header(name, help, typ)
	keys := make([]string, 0, len(vals))
	for k := range vals {
		keys = append(keys, k)
	}
	slices.Sort(keys)
	for _, k := range keys {
		fmt.Fprintf(&p.b, "%s{%s=%q} %d\n", name, label, k, vals[k])
	}
}

// column picks one position of per-signal counter arrays.
func column[A ~[3]int64](m map[string]A, i int) map[string]int64 {
	out := make(map[string]int64, len(m))
	for k, v := range m {
		out[k] = v[i]
	}
	return out
}

func boolGauge(b bool) int64 {
	if b {
		return 1
	}
	return 0
}

// diskMetrics reports the volumes that hold data of this process.
func (s *Server) diskMetrics(p *promText) {
	spaces, low := s.Store.Disks()
	free, size, least := map[string]int64{}, map[string]int64{}, map[string]int64{}
	for _, d := range spaces {
		free[d.Path], size[d.Path], least[d.Path] = int64(d.Free), int64(d.Size), int64(d.Min)
	}
	p.labelled("obsd_disk_free_bytes", "Free space of a volume with data of obsd.", "gauge", "path", free)
	p.labelled("obsd_disk_size_bytes", "Size of a volume with data of obsd.", "gauge", "path", size)
	p.labelled("obsd_disk_min_free_bytes", "Free space below which writes are refused.", "gauge", "path", least)
	var refusing int64
	if low {
		refusing = 1
	}
	p.gauge("obsd_disk_low", "1 while writes are refused because a disk is almost full.", refusing)
}
