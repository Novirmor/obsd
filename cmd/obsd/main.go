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
	"os"
	"os/signal"
	"runtime"
	"runtime/debug"
	"strings"
	"syscall"
	"time"

	"github.com/novirmor/obsd/internal/agent"
	"github.com/novirmor/obsd/internal/config"
	"github.com/novirmor/obsd/internal/envvar"
	"github.com/novirmor/obsd/internal/ruler"
	"github.com/novirmor/obsd/internal/server"
	"github.com/novirmor/obsd/internal/store"
)

func main() {
	cfgPath := flag.String("config", "", "path to config file (YAML)")
	preset := flag.String("preset", "", "preset to use: small|medium|large (overrides the file)")
	roles := flag.String("roles", "", "comma separated roles: ingest,query,compact,scrape,agent,rule (overrides the file)")
	scrapeCfg := flag.String("scrape-config", "", "path to Prometheus-compatible scrape/remote_write YAML config (overrides OBSD_SCRAPE_CONFIG)")
	ruleCfg := flag.String("rule-config", "", "path to Prometheus-compatible rule/alerting YAML config (overrides OBSD_RULE_CONFIG)")
	printCfg := flag.Bool("print-config", false, "print the effective configuration and exit")
	version := flag.Bool("version", false, "print version and exit")
	installExt := flag.String("install-extensions", "", "download the DuckDB extensions obsd needs into this directory and exit")
	restore := flag.String("restore", "", "restore this backup directory to the configured catalog and data path, which must not exist yet, and exit")
	flag.Parse()
	if *installExt != "" {
		if err := installExtensions(context.Background(), *installExt); err != nil {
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
		if err := printConfig(os.Stdout, cfg); err != nil {
			fmt.Fprintln(os.Stderr, "print config:", err)
			os.Exit(1)
		}
		return
	}
	log := newLogger(cfg.Log)
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	if *restore != "" {
		info, err := store.Restore(ctx, cfg, *restore)
		if err != nil {
			fmt.Fprintln(os.Stderr, "restore:", err)
			os.Exit(1)
		}
		fmt.Printf("restored %d files (%d bytes), catalog %s\n", info.Files, info.Bytes, info.Path)
		return
	}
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
			// No write timeout: a profile takes as long as its client asked for.
			srv := &http.Server{Addr: addr, Handler: pprofMux(), ReadHeaderTimeout: 10 * time.Second}
			if err := srv.ListenAndServe(); err != nil {
				log.Error("pprof server", "err", err)
			}
		}()
	}
	if *scrapeCfg != "" {
		_ = os.Setenv("OBSD_SCRAPE_CONFIG", *scrapeCfg)
	}
	if *ruleCfg != "" {
		_ = os.Setenv("OBSD_RULE_CONFIG", *ruleCfg)
	}
	if err := runDaemon(ctx, cfg, log); err != nil {
		log.Error("daemon exited with error", "err", err)
		os.Exit(1)
	}
}

func runDaemon(ctx context.Context, cfg *config.Config, log *slog.Logger) error {
	if cfg.HasRole("agent") && !cfg.HasRole("ingest") && !cfg.HasRole("query") && !cfg.HasRole("compact") {
		ag, err := agent.New(cfg, log)
		if err != nil {
			return fmt.Errorf("agent startup: %w", err)
		}
		return ag.Run(ctx)
	}
	if cfg.HasRole("rule") && len(cfg.Roles) == 1 {
		rl, err := ruler.NewStandalone(cfg, log)
		if err != nil {
			return fmt.Errorf("ruler startup: %w", err)
		}
		return rl.Run(ctx)
	}
	srv, err := server.New(ctx, cfg, log)
	if err != nil {
		return fmt.Errorf("startup: %w", err)
	}
	return srv.Run(ctx)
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
