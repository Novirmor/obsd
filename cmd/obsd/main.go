// Command obsd is a small observability backend: Prometheus remote write,
// OTLP and Loki push in; Prometheus, Loki and Jaeger query APIs out; data in
// Parquet on S3 via DuckLake, queried with embedded DuckDB.
package main

import (
	"context"
	"flag"
	"fmt"
	"log/slog"
	"net/http"
	_ "net/http/pprof" // served only on OBSD_PPROF_ADDR, never on the API mux
	"os"
	"os/signal"
	"runtime"
	"runtime/debug"
	"strings"
	"syscall"

	"github.com/novirmor/obsd/internal/agent"
	"github.com/novirmor/obsd/internal/config"
	"github.com/novirmor/obsd/internal/envvar"
	"github.com/novirmor/obsd/internal/server"
)

func main() {
	cfgPath := flag.String("config", "", "path to config file (YAML)")
	preset := flag.String("preset", "", "preset to use: small|medium|large (overrides the file)")
	roles := flag.String("roles", "", "comma separated roles: ingest,query,compact,scrape,agent (overrides the file)")
	scrapeCfg := flag.String("scrape-config", "", "path to Prometheus-compatible scrape/remote_write YAML config (overrides OBSD_SCRAPE_CONFIG)")
	printCfg := flag.Bool("print-config", false, "print the effective configuration and exit")
	version := flag.Bool("version", false, "print version and exit")
	installExt := flag.String("install-extensions", "", "download the DuckDB extensions obsd needs into this directory and exit")
	flag.Parse()
	if *installExt != "" {
		if err := installExtensions(*installExt); err != nil {
			fmt.Fprintln(os.Stderr, "install extensions:", err)
			os.Exit(1)
		}
		return
	}
	if *version {
		fmt.Println("obsd", server.Version)
		return
	}
	cfg, err := config.Load(*cfgPath, *preset)
	if err != nil {
		fmt.Fprintln(os.Stderr, "config:", err)
		os.Exit(2)
	}
	if *roles != "" {
		cfg.Roles = strings.Split(*roles, ",")
		if err := cfg.Validate(); err != nil {
			fmt.Fprintln(os.Stderr, "config:", err)
			os.Exit(2)
		}
	}
	if *printCfg {
		printConfig(os.Stdout, cfg)
		return
	}
	log := newLogger(cfg.Log)
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	log.Info("starting obsd", "version", server.Version, "preset", cfg.Preset, "roles", cfg.Roles)
	// The Go heap is small next to DuckDB's C memory but churns hard during
	// ingest: at the default GOGC=100 a few MiB of live heap meant ~145 GC
	// cycles/s and ~11% of CPU. GOGC=400 measured +32% samples/s and -18% mix
	// p95 at unchanged peak RSS (bench/ab-tuning-20261121). Raise it only when
	// GOMEMLIMIT backstops the heap; an explicit GOGC always wins.
	if os.Getenv("GOGC") == "" && os.Getenv("GOMEMLIMIT") != "" {
		debug.SetGCPercent(400)
		log.Info("gc pacing", "gogc", 400, "gomemlimit", os.Getenv("GOMEMLIMIT"))
	}
	// Profiling is an environment switch, not a config field, so the
	// -print-config output stays unchanged.
	if err := applyProfileRates(log); err != nil {
		fmt.Fprintln(os.Stderr, "profile rates:", err)
		os.Exit(2)
	}
	if addr := os.Getenv("OBSD_PPROF_ADDR"); addr != "" {
		go func() {
			log.Info("pprof listening", "addr", addr)
			if err := http.ListenAndServe(addr, nil); err != nil {
				log.Error("pprof server", "err", err)
			}
		}()
	}
	if *scrapeCfg != "" {
		_ = os.Setenv("OBSD_SCRAPE_CONFIG", *scrapeCfg)
	}
	if cfg.HasRole("agent") && !cfg.HasRole("ingest") && !cfg.HasRole("query") && !cfg.HasRole("compact") {
		ag, err := agent.New(cfg, log)
		if err != nil {
			log.Error("agent startup failed", "err", err)
			os.Exit(1)
		}
		if err := ag.Run(ctx); err != nil {
			log.Error("agent error", "err", err)
			os.Exit(1)
		}
		return
	}
	srv, err := server.New(ctx, cfg, log)
	if err != nil {
		log.Error("startup failed", "err", err)
		os.Exit(1)
	}
	if err := srv.Run(ctx); err != nil {
		log.Error("server error", "err", err)
		os.Exit(1)
	}
}

// applyProfileRates arms the mutex and block profiles. Both are off until a
// non-zero rate is set, so /debug/pprof/mutex and /debug/pprof/block answer
// with an empty profile on a live server unless these are set before the load.
// The rates stay in the environment next to OBSD_PPROF_ADDR, so the
// -print-config output does not change.
// 1 records every event; a larger mutex rate samples one in n.
func applyProfileRates(log *slog.Logger) error {
	mutex, err := envvar.Int("OBSD_MUTEX_PROFILE_RATE", -1, 0)
	if err != nil {
		return err
	}
	block, err := envvar.Int("OBSD_BLOCK_PROFILE_RATE", -1, 0)
	if err != nil {
		return err
	}
	if mutex >= 0 {
		runtime.SetMutexProfileFraction(int(mutex))
		log.Info("mutex profile armed", "rate", mutex)
	}
	if block >= 0 {
		runtime.SetBlockProfileRate(int(block))
		log.Info("block profile armed", "rate_ns", block)
	}
	return nil
}

func newLogger(c config.LogConfig) *slog.Logger {
	var lvl slog.Level
	if err := lvl.UnmarshalText([]byte(c.Level)); err != nil {
		lvl = slog.LevelInfo
	}
	opts := &slog.HandlerOptions{Level: lvl}
	if c.Format == "json" {
		return slog.New(slog.NewJSONHandler(os.Stderr, opts))
	}
	return slog.New(slog.NewTextHandler(os.Stderr, opts))
}
