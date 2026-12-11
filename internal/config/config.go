// Package config loads obsd configuration. A config file selects a preset
// (small, medium, large) and may override any individual key.
package config

import (
	"embed"
	"fmt"
	"os"
	"strconv"
	"strings"
	"time"

	"gopkg.in/yaml.v3"
)

//go:embed presets/*.yaml
var presetFS embed.FS

// Presets lists the available preset names.
var Presets = []string{"small", "medium", "large"}

type Config struct {
	Preset  string        `yaml:"preset"`
	Roles   []string      `yaml:"roles"`
	Server  ServerConfig  `yaml:"server"`
	Auth    AuthConfig    `yaml:"auth"`
	S3      S3Config      `yaml:"s3"`
	Storage StorageConfig `yaml:"storage"`
	Ingest  IngestConfig  `yaml:"ingest"`
	Compact CompactConfig `yaml:"compaction"`
	Retain  Retention     `yaml:"retention"`
	Query   QueryConfig   `yaml:"query"`
	PromQL  PromQLConfig  `yaml:"promql"`
	LogQL   LogQLConfig   `yaml:"logql"`
	Traces  TracesConfig  `yaml:"traces"`
	OTLP    OTLPConfig    `yaml:"otlp"`
	Limits  LimitsConfig  `yaml:"limits"`
	Log     LogConfig     `yaml:"log"`
}

type ServerConfig struct {
	HTTPListen     string `yaml:"http_listen"`      // query APIs + remote_write + loki push
	OTLPGRPCListen string `yaml:"otlp_grpc_listen"` // OTLP gRPC
	OTLPHTTPListen string `yaml:"otlp_http_listen"` // OTLP HTTP
}

type AuthConfig struct {
	RequireTenant bool   `yaml:"require_tenant"`
	DefaultTenant string `yaml:"default_tenant"`
	TenantHeader  string `yaml:"tenant_header"`
}

type S3Config struct {
	Endpoint     string `yaml:"endpoint"`
	Region       string `yaml:"region"`
	Bucket       string `yaml:"bucket"`
	Prefix       string `yaml:"prefix"`
	AccessKey    string `yaml:"access_key"`
	SecretKey    string `yaml:"secret_key"`
	UseSSL       bool   `yaml:"use_ssl"`
	URLStyle     string `yaml:"url_style"` // path | vhost
	CreateBucket bool   `yaml:"create_bucket"`
}

type CatalogConfig struct {
	Type string `yaml:"type"` // duckdb | sqlite | postgres
	// DSN: for duckdb/sqlite a file path, for postgres a libpq connection string.
	DSN string `yaml:"dsn"`
}

type ParquetConfig struct {
	RowGroupSize     int    `yaml:"row_group_size"`
	Compression      string `yaml:"compression"`
	CompressionLevel int    `yaml:"compression_level"`
}

type StorageConfig struct {
	// LocalDataPath, when set, stores Parquet on local disk instead of S3 (tests, dev).
	LocalDataPath  string        `yaml:"local_data_path"`
	Catalog        CatalogConfig `yaml:"catalog"`
	Parquet        ParquetConfig `yaml:"parquet"`
	TargetFileSize ByteSize      `yaml:"target_file_size"`
	ExtensionDir   string        `yaml:"extension_dir"`
	DataInlineRows int           `yaml:"data_inlining_row_limit"`
}

type IngestConfig struct {
	FlushInterval   time.Duration `yaml:"flush_interval"`
	HotMaxBytes     ByteSize      `yaml:"hot_max_bytes"`
	MaxRequestBytes ByteSize      `yaml:"max_request_bytes"`
	// SeriesCacheEntries bounds the per-process cache of series already written today.
	SeriesCacheEntries int `yaml:"series_cache_entries"`
}

type CompactConfig struct {
	Interval        time.Duration `yaml:"interval"`
	SnapshotMaxAge  time.Duration `yaml:"snapshot_max_age"`
	CleanupMinAge   time.Duration `yaml:"cleanup_min_age"`
	RetentionPeriod time.Duration `yaml:"retention_check_interval"`
}

type Retention struct {
	Metrics time.Duration `yaml:"metrics"`
	Logs    time.Duration `yaml:"logs"`
	Traces  time.Duration `yaml:"traces"`
}

type DuckDBConfig struct {
	Threads     int    `yaml:"threads"` // 0 = all cores
	MemoryLimit string `yaml:"memory_limit"`
	TempDir     string `yaml:"temp_directory"`
}

type QueryConfig struct {
	DuckDB        DuckDBConfig  `yaml:"duckdb"`
	MaxConcurrent int           `yaml:"max_concurrent"`
	Timeout       time.Duration `yaml:"timeout"`
	MaxSamples    int64         `yaml:"max_samples"`
	MaxPoints     int           `yaml:"max_points_per_series"`
}

type PromQLConfig struct {
	LookbackDelta time.Duration `yaml:"lookback_delta"`
}

type LogQLConfig struct {
	MaxLines       int           `yaml:"max_lines"`
	MaxMetricLines int           `yaml:"max_metric_lines"` // cap for metric queries evaluated in Go
	MaxLookback    time.Duration `yaml:"max_query_length"`
	// StreamLabels are OTLP resource attributes promoted to Loki stream labels.
	StreamLabels []string `yaml:"otlp_stream_labels"`
}

type TracesConfig struct {
	IDLookupWindow time.Duration `yaml:"id_lookup_window"`
	SearchLimit    int           `yaml:"default_search_limit"`
}

type OTLPConfig struct {
	TranslationStrategy string   `yaml:"translation_strategy"`
	PromoteResourceAttr []string `yaml:"promote_resource_attributes"`
	// DeltaPolicy: "reject" (count as dropped) for delta temporality sums/histograms.
	DeltaPolicy string `yaml:"delta_policy"`
	// MaxExpHistogramBuckets: exponential histograms are converted to classic
	// buckets, downscaled until at most this many buckets remain.
	MaxExpHistogramBuckets int `yaml:"max_exp_histogram_buckets"`
}

type TenantLimits struct {
	MaxActiveSeries int      `yaml:"max_active_series"`
	IngestRateBytes ByteSize `yaml:"ingest_rate_bytes"`
	IngestBurst     ByteSize `yaml:"ingest_burst_bytes"`
}

type LimitsConfig struct {
	PerTenant TenantLimits `yaml:"per_tenant"`
}

type LogConfig struct {
	Level  string `yaml:"level"`
	Format string `yaml:"format"` // text | json
}

// ByteSize parses values like "64MB", "1GiB", "512k" or plain integers.
type ByteSize int64

func (b *ByteSize) UnmarshalYAML(n *yaml.Node) error {
	v, err := ParseByteSize(n.Value)
	if err != nil {
		return err
	}
	*b = ByteSize(v)
	return nil
}

func (b ByteSize) MarshalYAML() (any, error) { return b.String(), nil }

func (b ByteSize) String() string {
	units := []string{"B", "KB", "MB", "GB", "TB"}
	v := float64(b)
	i := 0
	for v >= 1024 && i < len(units)-1 && float64(int64(v/1024))*1024 == v {
		v /= 1024
		i++
	}
	return strconv.FormatFloat(v, 'f', -1, 64) + units[i]
}

// MB returns the size in whole megabytes (min 1).
func (b ByteSize) MB() int64 {
	m := int64(b) / (1 << 20)
	if m < 1 {
		return 1
	}
	return m
}

func ParseByteSize(s string) (int64, error) {
	s = strings.TrimSpace(strings.ToUpper(s))
	mult := int64(1)
	for _, u := range []struct {
		suf string
		m   int64
	}{
		{"TIB", 1 << 40},
		{"GIB", 1 << 30},
		{"MIB", 1 << 20},
		{"KIB", 1 << 10},
		{"TB", 1 << 40},
		{"GB", 1 << 30},
		{"MB", 1 << 20},
		{"KB", 1 << 10},
		{"T", 1 << 40},
		{"G", 1 << 30},
		{"M", 1 << 20},
		{"K", 1 << 10},
		{"B", 1},
	} {
		if strings.HasSuffix(s, u.suf) {
			mult = u.m
			s = strings.TrimSpace(strings.TrimSuffix(s, u.suf))
			break
		}
	}
	f, err := strconv.ParseFloat(s, 64)
	if err != nil {
		return 0, fmt.Errorf("invalid byte size %q", s)
	}
	return int64(f * float64(mult)), nil
}

// Load reads the preset named in the file (or presetOverride when non-empty),
// then applies the file's own keys on top. An empty path means preset only.
func Load(path, presetOverride string) (*Config, error) {
	var raw []byte
	if path != "" {
		b, err := os.ReadFile(path)
		if err != nil {
			return nil, err
		}
		raw = []byte(os.ExpandEnv(string(b)))
	}
	var head struct {
		Preset string `yaml:"preset"`
	}
	if err := yaml.Unmarshal(raw, &head); err != nil {
		return nil, fmt.Errorf("parse %s: %w", path, err)
	}
	preset := head.Preset
	if presetOverride != "" {
		preset = presetOverride
	}
	if preset == "" {
		preset = "small"
	}
	cfg, err := LoadPreset(preset)
	if err != nil {
		return nil, err
	}
	if len(raw) > 0 {
		if err := yaml.Unmarshal(raw, cfg); err != nil {
			return nil, fmt.Errorf("parse %s: %w", path, err)
		}
	}
	cfg.Preset = preset
	applyEnv(cfg)
	return cfg, cfg.Validate()
}

// LoadPreset returns the base config merged with the named preset.
func LoadPreset(name string) (*Config, error) {
	base, err := presetFS.ReadFile("presets/base.yaml")
	if err != nil {
		return nil, err
	}
	p, err := presetFS.ReadFile("presets/" + name + ".yaml")
	if err != nil {
		return nil, fmt.Errorf("unknown preset %q (want one of %v)", name, Presets)
	}
	cfg := &Config{}
	if err := yaml.Unmarshal(base, cfg); err != nil {
		return nil, fmt.Errorf("base preset: %w", err)
	}
	if err := yaml.Unmarshal(p, cfg); err != nil {
		return nil, fmt.Errorf("preset %s: %w", name, err)
	}
	cfg.Preset = name
	return cfg, nil
}

// applyEnv lets secrets and endpoints come from the environment.
func applyEnv(c *Config) {
	set := func(dst *string, key string) {
		if v, ok := os.LookupEnv(key); ok && v != "" {
			*dst = v
		}
	}
	set(&c.S3.Endpoint, "OBS_S3_ENDPOINT")
	set(&c.S3.AccessKey, "OBS_S3_ACCESS_KEY")
	set(&c.S3.SecretKey, "OBS_S3_SECRET_KEY")
	set(&c.S3.Bucket, "OBS_S3_BUCKET")
	set(&c.Storage.Catalog.Type, "OBS_CATALOG_TYPE")
	set(&c.Storage.Catalog.DSN, "OBS_CATALOG_DSN")
}

func (c *Config) Validate() error {
	for _, r := range c.Roles {
		switch r {
		case "ingest", "query", "compact", "scrape", "agent", "rule":
		default:
			return fmt.Errorf("unknown role %q", r)
		}
	}
	if c.HasRole("agent") {
		if len(c.Roles) > 1 {
			return fmt.Errorf("agent role cannot be combined with other roles (%v)", c.Roles)
		}
		return nil
	}
	if c.HasRole("rule") && len(c.Roles) == 1 {
		return nil
	}
	switch c.Storage.Catalog.Type {
	case "duckdb", "sqlite", "postgres":
	default:
		return fmt.Errorf("storage.catalog.type must be duckdb|sqlite|postgres, got %q", c.Storage.Catalog.Type)
	}
	if c.Storage.Catalog.DSN == "" {
		return fmt.Errorf("storage.catalog.dsn is required")
	}
	if c.Storage.LocalDataPath == "" && c.S3.Bucket == "" {
		return fmt.Errorf("s3.bucket or storage.local_data_path is required")
	}
	if c.Ingest.FlushInterval <= 0 {
		return fmt.Errorf("ingest.flush_interval must be > 0")
	}
	if c.PromQL.LookbackDelta <= 0 {
		return fmt.Errorf("promql.lookback_delta must be > 0")
	}
	return nil
}

func (c *Config) HasRole(r string) bool {
	for _, x := range c.Roles {
		if x == r {
			return true
		}
	}
	return false
}
