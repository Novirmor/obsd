package store

// DuckDB and lake set-up at Open: settings, extensions, the S3 secret,
// the catalog attach, lake options and table creation.

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"
	"time"

	"github.com/minio/minio-go/v7"
	"github.com/minio/minio-go/v7/pkg/credentials"

	"github.com/novirmor/obsd/internal/config"
	"github.com/novirmor/obsd/internal/sqlb"
)

func (s *Store) setup(ctx context.Context) error {
	stmts, err := duckdbInitStmts(s.cfg)
	if err != nil {
		return err
	}
	attach, dataPath, err := storageAttachStmts(ctx, s.cfg)
	if err != nil {
		return err
	}
	stmts = append(stmts, attach...)
	for _, q := range stmts {
		if _, err := s.DB.ExecContext(ctx, q.String()); err != nil {
			return fmt.Errorf("%s: %w", redact(q.String()), err)
		}
	}
	if err := s.migrate(ctx); err != nil {
		return err
	}
	s.applyLakeOptions(ctx)
	s.log.Info("lake attached", "catalog", s.cfg.Storage.Catalog.Type, "data_path", dataPath)
	return nil
}

func duckdbInitStmts(c *config.Config) ([]sqlb.SQL, error) {
	var stmts []sqlb.SQL
	if c.Storage.ExtensionDir != "" {
		stmts = append(stmts, sqlb.Fmt("SET extension_directory = %s", sqlb.Str(c.Storage.ExtensionDir)))
	}
	if c.Query.DuckDB.Threads > 0 {
		stmts = append(stmts, sqlb.Fmt("SET threads = %s", sqlb.Int(c.Query.DuckDB.Threads)))
	}
	if c.Query.DuckDB.MemoryLimit != "" {
		stmts = append(stmts, sqlb.Fmt("SET memory_limit = %s", sqlb.Str(c.Query.DuckDB.MemoryLimit)))
	}
	if c.Query.DuckDB.TempDir != "" {
		stmts = append(stmts, sqlb.Fmt("SET temp_directory = %s", sqlb.Str(c.Query.DuckDB.TempDir)))
	}
	// Every stored timestamp is UTC. A global session TimeZone keeps casts
	// and the Arrow import (vectorized hot appends, see arrowbuf.go)
	// independent of the host's zone: a timestamp without a timezone is
	// otherwise read as local wall time and shifted on insert.
	stmts = append(stmts, sqlb.Fmt("SET preserve_insertion_order = false"), sqlb.Fmt("SET GLOBAL TimeZone = 'UTC'"))
	// OBSD_DUCKDB_SETTINGS="name=value;name=value" applies extra DuckDB
	// settings (memory experiments, e.g. allocator_flush_threshold). Names
	// are checked, values quoted.
	for _, kv := range strings.Split(os.Getenv("OBSD_DUCKDB_SETTINGS"), ";") {
		if kv = strings.TrimSpace(kv); kv == "" {
			continue
		}
		name, value, ok := strings.Cut(kv, "=")
		if !ok || !settingName.MatchString(name) {
			return nil, fmt.Errorf("OBSD_DUCKDB_SETTINGS: bad entry %q", kv)
		}
		stmts = append(stmts, sqlb.Fmt("SET %s = %s", sqlb.Ident(name), sqlb.Str(value)))
	}
	exts := []string{"ducklake", "httpfs"}
	switch c.Storage.Catalog.Type {
	case "sqlite":
		exts = append(exts, "sqlite")
	case "postgres":
		exts = append(exts, "postgres")
	}
	for _, e := range exts {
		stmts = append(stmts, sqlb.Fmt("INSTALL %s", sqlb.Ident(e)), sqlb.Fmt("LOAD %s", sqlb.Ident(e)))
	}
	return stmts, nil
}

func storageAttachStmts(ctx context.Context, c *config.Config) ([]sqlb.SQL, string, error) {
	var stmts []sqlb.SQL
	dataPath := c.Storage.LocalDataPath
	if dataPath == "" {
		if c.S3.CreateBucket {
			if err := ensureBucket(ctx, c.S3); err != nil {
				return nil, "", fmt.Errorf("ensure bucket: %w", err)
			}
		}
		stmts = append(stmts, sqlb.Fmt(
			"CREATE OR REPLACE SECRET obs_s3 (TYPE s3, KEY_ID %s, SECRET %s, ENDPOINT %s, REGION %s, URL_STYLE %s, USE_SSL %s)",
			sqlb.Str(c.S3.AccessKey), sqlb.Str(c.S3.SecretKey), sqlb.Str(c.S3.Endpoint), sqlb.Str(c.S3.Region), sqlb.Str(c.S3.URLStyle), sqlb.Bool(c.S3.UseSSL)))
		dataPath = fmt.Sprintf("s3://%s/%s", c.S3.Bucket, strings.Trim(c.S3.Prefix, "/"))
	} else if err := os.MkdirAll(dataPath, 0o750); err != nil {
		return nil, "", err
	}
	dataPath = lakeDataPath(dataPath)
	catalog, err := catalogAttachURI(c.Storage.Catalog)
	if err != nil {
		return nil, "", err
	}
	stmts = append(stmts, sqlb.Fmt("ATTACH IF NOT EXISTS %s AS lake (DATA_PATH %s, DATA_INLINING_ROW_LIMIT %s)",
		sqlb.Str(catalog), sqlb.Str(dataPath), sqlb.Int(c.Storage.DataInlineRows)))
	return stmts, dataPath, nil
}

// lakeDataPath is the form the catalog stores: attaching with any other
// spelling is refused.
func lakeDataPath(p string) string {
	if !strings.HasSuffix(p, "/") {
		p += "/"
	}
	return p
}

func catalogAttachURI(cat config.CatalogConfig) (string, error) {
	switch cat.Type {
	case "duckdb":
		if err := os.MkdirAll(filepath.Dir(cat.DSN), 0o750); err != nil {
			return "", err
		}
		return "ducklake:" + cat.DSN, nil
	case "sqlite":
		if err := os.MkdirAll(filepath.Dir(cat.DSN), 0o750); err != nil {
			return "", err
		}
		return "ducklake:sqlite:" + cat.DSN, nil
	case "postgres":
		return "ducklake:postgres:" + cat.DSN, nil
	}
	return "", nil
}

func (s *Store) applyLakeOptions(ctx context.Context) {
	c := s.cfg
	opts := map[string]string{
		"parquet_compression":    c.Storage.Parquet.Compression,
		"parquet_row_group_size": strconv.Itoa(c.Storage.Parquet.RowGroupSize),
		"target_file_size":       fmt.Sprintf("%dMB", c.Storage.TargetFileSize.MB()),
	}
	if c.Storage.Parquet.CompressionLevel > 0 {
		opts["parquet_compression_level"] = strconv.Itoa(c.Storage.Parquet.CompressionLevel)
	}
	for k, v := range opts {
		if v == "" || v == "0" {
			continue
		}
		if _, err := s.DB.ExecContext(ctx, sqlb.Fmt("CALL lake.set_option(%s, %s)", sqlb.Str(k), sqlb.Str(v)).String()); err != nil {
			s.log.Warn("ducklake option not applied", "option", k, "err", err)
		}
	}
}

func isMigrateConflict(err error) bool {
	if err == nil {
		return false
	}
	msg := strings.ToLower(err.Error())
	return strings.Contains(msg, "transaction conflict") || strings.Contains(msg, "already")
}

func (s *Store) migrate(ctx context.Context) error {
	for _, t := range AllTables {
		if err := s.migrateTable(ctx, t); err != nil {
			return err
		}
	}
	return nil
}

func (s *Store) migrateTable(ctx context.Context, t *Table) error {
	var lastErr error
	for attempt := range 8 {
		var n int
		err := s.DB.QueryRowContext(ctx,
			"SELECT count(*) FROM duckdb_tables() WHERE database_name = 'lake' AND table_name = ?", t.Name).Scan(&n)
		if err != nil {
			return err
		}
		if n > 0 {
			return nil
		}
		if _, err := s.DB.ExecContext(ctx, t.lakeDDL().String()); err != nil {
			if isMigrateConflict(err) && attempt < 7 {
				lastErr = err
				time.Sleep(100 * time.Millisecond)
				continue
			}
			return fmt.Errorf("create %s: %w", t.Name, err)
		}
		if t.PartitionBy != "" {
			if _, err := s.DB.ExecContext(ctx, sqlb.Fmt("ALTER TABLE lake.%s SET PARTITIONED BY (%s)", t.ident(), t.partitionBy()).String()); err != nil {
				if isMigrateConflict(err) {
					return nil
				}
				return fmt.Errorf("partition %s: %w", t.Name, err)
			}
		}
		s.log.Info("created lake table", "table", t.Name)
		return nil
	}
	return fmt.Errorf("create %s: %w", t.Name, lastErr)
}

func ensureBucket(ctx context.Context, c config.S3Config) error {
	mc, err := minio.New(c.Endpoint, &minio.Options{
		Creds: credentials.NewStaticV4(c.AccessKey, c.SecretKey, ""), Secure: c.UseSSL, Region: c.Region,
		BucketLookup: map[bool]minio.BucketLookupType{true: minio.BucketLookupPath, false: minio.BucketLookupDNS}[c.URLStyle != "vhost"],
	})
	if err != nil {
		return err
	}
	var lastErr error
	for i := 0; i < 30; i++ {
		ok, err := mc.BucketExists(ctx, c.Bucket)
		if err == nil {
			if ok {
				return nil
			}
			if err = mc.MakeBucket(ctx, c.Bucket, minio.MakeBucketOptions{Region: c.Region}); err == nil {
				return nil
			}
		}
		lastErr = err
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(time.Second):
		}
	}
	return lastErr
}

var settingName = regexp.MustCompile(`^[a-z_]+$`)

// redact hides credentials in a setup statement before it reaches an
// error or a log: the S3 secret and a catalog DSN password.
func redact(q string) string {
	if strings.Contains(q, "SECRET") {
		return "CREATE SECRET (redacted)"
	}
	return config.RedactDSN(q)
}
