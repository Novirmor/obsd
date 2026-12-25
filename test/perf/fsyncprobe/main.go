// Command fsyncprobe measures fsync latency inside a running container.
//
// It is built by modes.py --slow-disk, copied into the standalone service and
// run against /data, so the numbers see the same blkio throttling as the
// WAL. The probe file is removed before exit.
package main

import (
	"bytes"
	"flag"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"time"
)

func pct(sorted []time.Duration, q float64) time.Duration {
	i := int(q*float64(len(sorted)-1) + 0.5)
	return sorted[i]
}

func main() {
	dir := flag.String("dir", "/data", "directory on the measured volume")
	n := flag.Int("n", 200, "number of fsyncs")
	block := flag.Int("block", 4096, "bytes written before each fsync")
	flag.Parse()
	if *n < 1 {
		fmt.Fprintln(os.Stderr, "-n must be positive")
		os.Exit(2)
	}
	path := filepath.Join(*dir, ".fsyncprobe")
	f, err := os.OpenFile(path, os.O_RDWR|os.O_CREATE|os.O_TRUNC, 0o600)
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
	defer func() { _ = os.Remove(path) }()
	defer func() { _ = f.Close() }()

	blob := bytes.Repeat([]byte{'x'}, *block)
	ds := make([]time.Duration, 0, *n)
	for i := 0; i < *n; i++ {
		if _, err := f.Seek(0, 0); err != nil {
			fmt.Fprintln(os.Stderr, err)
			os.Exit(1)
		}
		if _, err := f.Write(blob); err != nil {
			fmt.Fprintln(os.Stderr, err)
			os.Exit(1)
		}
		start := time.Now()
		if err := f.Sync(); err != nil {
			fmt.Fprintln(os.Stderr, err)
			os.Exit(1)
		}
		ds = append(ds, time.Since(start))
	}
	sort.Slice(ds, func(i, j int) bool { return ds[i] < ds[j] })
	var total time.Duration
	for _, d := range ds {
		total += d
	}
	fmt.Printf("fsync.ms_p50\t%.3f\n", pct(ds, 0.50).Seconds()*1e3)
	fmt.Printf("fsync.ms_p95\t%.3f\n", pct(ds, 0.95).Seconds()*1e3)
	fmt.Printf("fsync.ms_p99\t%.3f\n", pct(ds, 0.99).Seconds()*1e3)
	fmt.Printf("fsync.ms_mean\t%.3f\n", (total/time.Duration(len(ds))).Seconds()*1e3)
	fmt.Printf("fsync.ms_max\t%.3f\n", ds[len(ds)-1].Seconds()*1e3)
}
