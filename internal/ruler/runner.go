package ruler

import (
	"context"
	"fmt"
	"log/slog"
	"net/url"
	"path/filepath"
	"sync"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	prommodel "github.com/prometheus/common/model"
	promconfig "github.com/prometheus/prometheus/config"
	"github.com/prometheus/prometheus/discovery"
	_ "github.com/prometheus/prometheus/discovery/dns"        // register dns_sd_configs
	_ "github.com/prometheus/prometheus/discovery/file"       // register file_sd_configs
	_ "github.com/prometheus/prometheus/discovery/kubernetes" // register kubernetes_sd_configs
	_ "github.com/prometheus/prometheus/discovery/moby"       // register docker_sd_configs
	"github.com/prometheus/prometheus/notifier"
	"github.com/prometheus/prometheus/rules"
	"github.com/prometheus/prometheus/storage"
)

// Runner coordinates Prometheus rule evaluation (recording + alerting),
// Alertmanager Service Discovery, and alert notification dispatching.
type Runner struct {
	cfgPath     string
	externalURL string
	log         *slog.Logger

	discMgr     *discovery.Manager
	notifierMgr *notifier.Manager
	rulesMgr    *rules.Manager

	mu      sync.Mutex
	cfg     *promconfig.Config
	cancel  context.CancelFunc
	started bool
	stopped bool
}

// New loads cfgPath and constructs a Runner evaluating rules with queryFn and writing to app.
func New(cfgPath string, queryFn rules.QueryFunc, app storage.AppendableV2, externalURL string, log *slog.Logger) (*Runner, error) {
	return NewWithRegistry(cfgPath, queryFn, app, externalURL, prometheus.NewRegistry(), log)
}

// NewWithRegistry loads cfgPath and constructs a Runner registered with reg.
func NewWithRegistry(cfgPath string, queryFn rules.QueryFunc, app storage.AppendableV2, externalURL string, reg prometheus.Registerer, log *slog.Logger) (*Runner, error) {
	if externalURL == "" {
		externalURL = "http://localhost:9090"
	}
	extURL, err := url.Parse(externalURL)
	if err != nil {
		return nil, fmt.Errorf("parse external URL %q: %w", externalURL, err)
	}
	promCfg, err := promconfig.LoadFile(cfgPath, false, log)
	if err != nil {
		return nil, fmt.Errorf("load rule config %s: %w", cfgPath, err)
	}
	if reg == nil {
		reg = prometheus.NewRegistry()
	}
	sdMetrics, err := discovery.CreateAndRegisterSDMetrics(reg)
	if err != nil {
		return nil, fmt.Errorf("register notify sd metrics: %w", err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	discMgr := discovery.NewManager(ctx, log, reg, sdMetrics, discovery.Name("notify"), discovery.Updatert(100*time.Millisecond))
	if discMgr == nil {
		cancel()
		return nil, fmt.Errorf("create notify discovery manager failed")
	}
	notifierMgr := notifier.NewManager(&notifier.Options{
		QueueCapacity: 10000,
		Registerer:    reg,
	}, prommodel.UTF8Validation, log)

	rulesMgr := rules.NewManager(&rules.ManagerOptions{
		NameValidationScheme: prommodel.UTF8Validation,
		ExternalURL:          extURL,
		QueryFunc:            queryFn,
		NotifyFunc:           rules.SendAlerts(notifierMgr, externalURL),
		Context:              ctx,
		AppendableV2:         app,
		Queryable:            noopQueryable{},
		Logger:               log,
		Registerer:           reg,
		OutageTolerance:      1 * time.Hour,
		ForGracePeriod:       10 * time.Minute,
		ResendDelay:          1 * time.Minute,
	})

	return &Runner{
		cfgPath:     cfgPath,
		externalURL: externalURL,
		log:         log,
		discMgr:     discMgr,
		notifierMgr: notifierMgr,
		rulesMgr:    rulesMgr,
		cfg:         promCfg,
		cancel:      cancel,
	}, nil
}

// Config returns the currently active Prometheus configuration.
func (r *Runner) Config() *promconfig.Config {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.cfg
}

func expandRuleFiles(patterns []string) ([]string, error) {
	var files []string
	for _, pat := range patterns {
		matches, err := filepath.Glob(pat)
		if err != nil {
			return nil, fmt.Errorf("glob rule_files %q: %w", pat, err)
		}
		files = append(files, matches...)
	}
	return files, nil
}

func (r *Runner) applyLocked(cfg *promconfig.Config) error {
	if err := r.notifierMgr.ApplyConfig(cfg); err != nil {
		return fmt.Errorf("apply notifier config: %w", err)
	}
	amSD := make(map[string]discovery.Configs)
	for k, v := range cfg.AlertingConfig.AlertmanagerConfigs.ToMap() {
		amSD[k] = v.ServiceDiscoveryConfigs
	}
	if err := r.discMgr.ApplyConfig(amSD); err != nil {
		return fmt.Errorf("apply alertmanager discovery config: %w", err)
	}
	files, err := expandRuleFiles(cfg.RuleFiles)
	if err != nil {
		return err
	}
	interval := time.Duration(cfg.GlobalConfig.EvaluationInterval)
	if interval <= 0 {
		interval = time.Minute
	}
	if err := r.rulesMgr.Update(interval, files, cfg.GlobalConfig.ExternalLabels, r.externalURL, nil); err != nil {
		return fmt.Errorf("update rules: %w", err)
	}
	r.cfg = cfg
	return nil
}

// Start applies initial rule and Alertmanager configs and starts evaluation loops.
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
			r.log.Error("notify discovery manager stopped", "err", err)
		}
	}()
	go r.notifierMgr.Run(r.discMgr.SyncCh())
	go r.rulesMgr.Run()
	return nil
}

// Reload re-reads cfgPath and updates rule groups, Alertmanager SD, and notifier.
func (r *Runner) Reload() error {
	promCfg, err := promconfig.LoadFile(r.cfgPath, false, r.log)
	if err != nil {
		return fmt.Errorf("reload rule config %s: %w", r.cfgPath, err)
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.applyLocked(promCfg)
}

// Stop shuts down rule evaluation, alert dispatching, and service discovery.
func (r *Runner) Stop() {
	r.mu.Lock()
	if r.stopped {
		r.mu.Unlock()
		return
	}
	r.stopped = true
	r.mu.Unlock()

	r.rulesMgr.Stop()
	r.notifierMgr.Stop()
	r.cancel()
}

type noopQueryable struct{}

func (noopQueryable) Querier(int64, int64) (storage.Querier, error) {
	return storage.NoopQuerier(), nil
}
