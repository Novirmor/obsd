package scraper

import (
	"context"
	"fmt"
	"log/slog"
	"sort"
	"sync"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	prommodel "github.com/prometheus/common/model"
	promconfig "github.com/prometheus/prometheus/config"
	"github.com/prometheus/prometheus/discovery"
	"github.com/prometheus/prometheus/model/labels"
	"github.com/prometheus/prometheus/scrape"
	"github.com/prometheus/prometheus/storage"
)

// Runner coordinates Prometheus Service Discovery (static, file, DNS, Docker,
// Kubernetes) and scrape.Manager, supporting live config reload.
type Runner struct {
	cfgPath   string
	agentMode bool
	log       *slog.Logger

	discMgr   *discovery.Manager
	scrapeMgr *scrape.Manager

	mu      sync.Mutex
	cfg     *promconfig.Config
	cancel  context.CancelFunc
	started bool
}

// New loads cfgPath and constructs a Runner writing scraped data to app.
func New(cfgPath string, agentMode bool, app storage.AppendableV2, log *slog.Logger) (*Runner, error) {
	return NewWithRegistry(cfgPath, agentMode, app, prometheus.NewRegistry(), log)
}

// NewWithRegistry loads cfgPath and constructs a Runner registered with reg.
func NewWithRegistry(cfgPath string, agentMode bool, app storage.AppendableV2, reg prometheus.Registerer, log *slog.Logger) (*Runner, error) {
	promCfg, err := promconfig.LoadFile(cfgPath, agentMode, log)
	if err != nil {
		return nil, fmt.Errorf("load scrape config %s: %w", cfgPath, err)
	}
	if reg == nil {
		reg = prometheus.NewRegistry()
	}
	sdMetrics, err := discovery.CreateAndRegisterSDMetrics(reg)
	if err != nil {
		return nil, fmt.Errorf("register sd metrics: %w", err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	discMgr := discovery.NewManager(ctx, log, reg, sdMetrics, discovery.Name("scrape"))
	if discMgr == nil {
		cancel()
		return nil, fmt.Errorf("create discovery manager failed")
	}
	scrapeMgr, err := scrape.NewManager(&scrape.Options{
		AppendMetadata:           true,
		DiscoveryReloadOnStartup: true,
		DiscoveryReloadInterval:  prommodel.Duration(250 * time.Millisecond),
	}, log, nil, nil, app, reg)
	if err != nil {
		cancel()
		return nil, fmt.Errorf("create scrape manager: %w", err)
	}
	return &Runner{
		cfgPath:   cfgPath,
		agentMode: agentMode,
		log:       log,
		discMgr:   discMgr,
		scrapeMgr: scrapeMgr,
		cfg:       promCfg,
		cancel:    cancel,
	}, nil
}

// Config returns the currently active Prometheus configuration.
func (r *Runner) Config() *promconfig.Config {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.cfg
}

// ScrapeManager returns the underlying Prometheus scrape.Manager.
func (r *Runner) ScrapeManager() *scrape.Manager {
	return r.scrapeMgr
}

func (r *Runner) applyLocked(cfg *promconfig.Config) error {
	if err := r.scrapeMgr.ApplyConfig(cfg); err != nil {
		return fmt.Errorf("apply scrape config: %w", err)
	}
	sdCfg := make(map[string]discovery.Configs, len(cfg.ScrapeConfigs))
	for _, sc := range cfg.ScrapeConfigs {
		sdCfg[sc.JobName] = sc.ServiceDiscoveryConfigs
	}
	if err := r.discMgr.ApplyConfig(sdCfg); err != nil {
		return fmt.Errorf("apply discovery config: %w", err)
	}
	r.cfg = cfg
	return nil
}

// Start applies the initial configuration and launches discovery + scrape loops.
func (r *Runner) Start() error {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.started {
		return nil
	}
	if err := r.applyLocked(r.cfg); err != nil {
		return err
	}
	r.started = true
	go func() {
		if err := r.discMgr.Run(); err != nil && r.log != nil {
			r.log.Error("discovery manager stopped", "err", err)
		}
	}()
	go func() {
		if err := r.scrapeMgr.Run(r.discMgr.SyncCh()); err != nil && r.log != nil {
			r.log.Error("scrape manager stopped", "err", err)
		}
	}()
	return nil
}

// Reload re-reads the scrape config file and updates discovery and scrape pools.
func (r *Runner) Reload() error {
	cfg, err := promconfig.LoadFile(r.cfgPath, r.agentMode, r.log)
	if err != nil {
		return fmt.Errorf("reload scrape config %s: %w", r.cfgPath, err)
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if err := r.applyLocked(cfg); err != nil {
		return err
	}
	if r.log != nil {
		r.log.Info("reloaded scrape config", "path", r.cfgPath, "jobs", len(cfg.ScrapeConfigs))
	}
	return nil
}

// Stop shuts down discovery and scraping cleanly.
func (r *Runner) Stop() {
	r.mu.Lock()
	cancel := r.cancel
	r.mu.Unlock()
	if cancel != nil {
		cancel()
	}
	r.scrapeMgr.Stop()
}

type targetEntry struct {
	DiscoveredLabels   map[string]string `json:"discoveredLabels"`
	Labels             map[string]string `json:"labels"`
	ScrapePool         string            `json:"scrapePool"`
	ScrapeURL          string            `json:"scrapeUrl"`
	GlobalURL          string            `json:"globalUrl"`
	LastError          string            `json:"lastError"`
	LastScrape         time.Time         `json:"lastScrape"`
	LastScrapeDuration float64           `json:"lastScrapeDuration"`
	Health             string            `json:"health"`
}

type droppedTargetEntry struct {
	DiscoveredLabels map[string]string `json:"discoveredLabels"`
}

func labelsToMap(ls labels.Labels) map[string]string {
	m := make(map[string]string, ls.Len())
	ls.Range(func(l labels.Label) {
		m[l.Name] = l.Value
	})
	return m
}

// TargetsSnapshot returns a Prometheus /api/v1/targets data payload.
func (r *Runner) TargetsSnapshot() map[string]any {
	activeMap := r.scrapeMgr.TargetsActive()
	droppedMap := r.scrapeMgr.TargetsDropped()

	pools := make([]string, 0, len(activeMap))
	for p := range activeMap {
		pools = append(pools, p)
	}
	sort.Strings(pools)

	lb := labels.NewBuilder(labels.EmptyLabels())
	active := make([]targetEntry, 0)
	for _, pool := range pools {
		for _, t := range activeMap[pool] {
			lastErr := ""
			if err := t.LastError(); err != nil {
				lastErr = err.Error()
			}
			u := t.URL().String()
			active = append(active, targetEntry{
				DiscoveredLabels:   labelsToMap(t.DiscoveredLabels(lb)),
				Labels:             labelsToMap(t.Labels(lb)),
				ScrapePool:         pool,
				ScrapeURL:          u,
				GlobalURL:          u,
				LastError:          lastErr,
				LastScrape:         t.LastScrape(),
				LastScrapeDuration: t.LastScrapeDuration().Seconds(),
				Health:             string(t.Health()),
			})
		}
	}

	dropped := make([]droppedTargetEntry, 0)
	for _, targets := range droppedMap {
		for _, t := range targets {
			dropped = append(dropped, droppedTargetEntry{
				DiscoveredLabels: labelsToMap(t.DiscoveredLabels(lb)),
			})
		}
	}
	return map[string]any{
		"activeTargets":  active,
		"droppedTargets": dropped,
	}
}
