package ruler

import (
	"context"
	"fmt"
	"log/slog"
	"net/url"
	"os"
	"path/filepath"
	"slices"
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

	"github.com/novirmor/obsd/internal/envvar"
)

// Runner coordinates Prometheus rule evaluation (recording + alerting),
// Alertmanager Service Discovery, and alert notification dispatching.
type Runner struct {
	cfgPath     string
	externalURL string
	logFiles    []string // patterns of rule files with LogQL
	log         *slog.Logger

	discMgr     *discovery.Manager
	notifierMgr *notifier.Manager
	rulesMgr    *rules.Manager

	mu      sync.Mutex
	cfg     *promconfig.Config
	cancel  context.CancelFunc
	started bool

	stopState context.CancelFunc // ends a wait for the alert state
	stopped   bool
}

// Options configure a Runner.
type Options struct {
	ConfigPath  string
	Source      Source
	Appendable  storage.AppendableV2          // recording rules and the alert state
	Persistent  func(*promconfig.Config) bool // whether Appendable keeps what it gets
	ExternalURL string
	Registerer  prometheus.Registerer // nil: a private one
	Log         *slog.Logger
}

// New loads the rule configuration and constructs a Runner.
func New(o Options) (*Runner, error) {
	cfgPath, externalURL, reg, log := o.ConfigPath, o.ExternalURL, o.Registerer, o.Log
	if externalURL == "" {
		externalURL = "http://localhost:9090"
	}
	grace, err := envvar.Duration("OBSD_RULE_FOR_GRACE", 10*time.Minute, 0, false)
	if err != nil {
		return nil, err
	}
	outage, err := envvar.Duration("OBSD_RULE_OUTAGE_TOLERANCE", time.Hour, 0, false)
	if err != nil {
		return nil, err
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

	if !o.Persistent(promCfg) {
		log.Warn("the ruler has no place to write to: recording rules are dropped, and alerts that wait (for:) start again after a restart; add the ingest role or remote_write")
	}
	stateCtx, stopState := context.WithCancel(ctx)
	state := &stateQueryable{
		stop: stateCtx, vector: o.Source.Vector, matrix: o.Source.Matrix,
		retry: restoreRetry, backoff: 2 * time.Second, log: log,
	}
	logFiles := logRulePatterns(os.Getenv("OBSD_RULE_LOG_FILES"), cfgPath)
	rulesMgr := rules.NewManager(&rules.ManagerOptions{
		NameValidationScheme: prommodel.UTF8Validation,
		ExternalURL:          extURL,
		QueryFunc:            o.Source.evaluate,
		GroupLoader:          &ruleLoader{isLog: func(f string) bool { return matchesAny(logFiles, f) }, log: log},
		NotifyFunc:           sendAlerts(notifierMgr, externalURL),
		Context:              ctx,
		AppendableV2:         o.Appendable,
		Queryable:            state,
		Logger:               log,
		Registerer:           reg,
		OutageTolerance:      outage,
		ForGracePeriod:       grace,
		ResendDelay:          1 * time.Minute,
	})

	return &Runner{
		cfgPath:     cfgPath,
		externalURL: externalURL,
		logFiles:    logFiles,
		log:         log,
		discMgr:     discMgr,
		notifierMgr: notifierMgr,
		rulesMgr:    rulesMgr,
		cfg:         promCfg,
		cancel:      cancel,
		stopState:   stopState,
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
	files, err := expandRuleFiles(slices.Concat(cfg.RuleFiles, r.logFiles))
	if err != nil {
		return err
	}
	slices.Sort(files)
	files = slices.Compact(files) // rule_files may match a log rule file too
	if len(r.logFiles) > 0 && !slices.ContainsFunc(files, r.isLogFile) {
		r.log.Warn("OBSD_RULE_LOG_FILES matches no file", "patterns", r.logFiles)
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

func (r *Runner) isLogFile(f string) bool { return matchesAny(r.logFiles, f) }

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

	r.stopState() // the manager waits for its groups
	r.rulesMgr.Stop()
	r.notifierMgr.Stop()
	r.cancel()
}
