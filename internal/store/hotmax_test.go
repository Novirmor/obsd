package store

import (
	"testing"

	"github.com/novirmor/obsd/internal/config"
)

func TestHotMaxFromEnv(t *testing.T) {
	cfg := &config.Config{Ingest: config.IngestConfig{HotMaxBytes: 8 << 20}}
	t.Setenv("OBSD_METRICS_HOT_MAX_BYTES", "")
	t.Setenv("OBSD_TRACES_HOT_MAX_BYTES", "")
	got, err := hotMaxFromEnv(cfg)
	if err != nil || got[SignalMetrics] != 8<<20 || got[SignalLogs] != 8<<20 || got[SignalTraces] != 8<<20 {
		t.Fatalf("default = %v, %v", got, err)
	}
	t.Setenv("OBSD_METRICS_HOT_MAX_BYTES", "64MB")
	t.Setenv("OBSD_TRACES_HOT_MAX_BYTES", "32MB")
	got, err = hotMaxFromEnv(cfg)
	if err != nil || got[SignalMetrics] != 64<<20 || got[SignalLogs] != 8<<20 || got[SignalTraces] != 32<<20 {
		t.Fatalf("override = %v, %v", got, err)
	}
	for _, name := range []string{"OBSD_METRICS_HOT_MAX_BYTES", "OBSD_TRACES_HOT_MAX_BYTES"} {
		t.Setenv(name, "not-a-size")
		if _, err := hotMaxFromEnv(cfg); err == nil {
			t.Fatalf("%s: bad size accepted", name)
		}
		t.Setenv(name, "")
	}
}
