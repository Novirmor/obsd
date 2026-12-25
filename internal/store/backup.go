package store

// Backup and restore of a lake with a file catalog (DuckDB or SQLite) and a
// local data path. A backup is a copy of the catalog plus the Parquet files
// it references; a server catalog or S3 data is backed up with its own tools
// (docs/backup.md).

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/novirmor/obsd/internal/config"
	"github.com/novirmor/obsd/internal/sqlb"
)

const (
	backupDB       = "backup_catalog" // attached name of a backup's catalog
	backupDataDir  = "data"
	backupTimeForm = "20060102T150405.000Z"
)

// ErrBackupRunning is returned while another backup is in progress.
var ErrBackupRunning = errors.New("a backup is already running")

// BackupInfo describes a finished backup.
type BackupInfo struct {
	Path  string `json:"path"`
	Files int    `json:"files"` // Parquet files, delete files included
	Bytes int64  `json:"bytes"` // their size
}

// CheckBackupConfig reports why obsd cannot back up or restore this storage.
func CheckBackupConfig(c *config.Config) error {
	if t := c.Storage.Catalog.Type; t != "duckdb" && t != "sqlite" {
		return fmt.Errorf("backup and restore need a duckdb or sqlite catalog, not %s (see docs/backup.md)", t)
	}
	if c.Storage.LocalDataPath == "" {
		return errors.New("backup and restore need storage.local_data_path; back up S3 data with S3 tools (see docs/backup.md)")
	}
	return nil
}

func backupCatalogName(catalogType string) string { return "catalog." + catalogType }

// Backup flushes the hot buffers and writes a new directory under dir with
// the catalog and every file it references. Ingest and queries go on; lake
// maintenance waits, so no referenced file goes away meanwhile. The
// directory gets its final name only once it is complete.
func (s *Store) Backup(ctx context.Context, dir string, now time.Time) (info BackupInfo, err error) {
	if err := CheckBackupConfig(s.cfg); err != nil {
		return info, err
	}
	if !s.backupMu.TryLock() {
		return info, ErrBackupRunning
	}
	defer s.backupMu.Unlock()
	if err := s.Flush(ctx); err != nil {
		return info, fmt.Errorf("flush before backup: %w", err)
	}
	s.lakeFilesMu.Lock()
	defer s.lakeFilesMu.Unlock()

	final := filepath.Join(dir, backupPrefix+now.UTC().Format(backupTimeForm))
	tmp := final + backupPartial
	if err := os.MkdirAll(dir, 0o750); err != nil {
		return info, err
	}
	if err := os.Mkdir(tmp, 0o700); err != nil {
		return info, err
	}
	defer func() {
		if err != nil {
			_ = os.RemoveAll(tmp)
		}
	}()
	catalog := filepath.Join(tmp, backupCatalogName(s.cfg.Storage.Catalog.Type))
	files, err := s.backupCatalog(ctx, catalog)
	if err != nil {
		return info, err
	}
	if err := syncFile(catalog); err != nil {
		return info, err
	}
	info, err = copyLakeFiles(ctx, files, s.cfg.Storage.LocalDataPath, filepath.Join(tmp, backupDataDir), true)
	if err != nil {
		return info, err
	}
	if err := syncDir(tmp); err != nil {
		return info, err
	}
	if err := os.Rename(tmp, final); err != nil {
		return info, err
	}
	info.Path = final
	s.log.Info("backup done", "path", final, "files", info.Files, "bytes", info.Bytes)
	return info, syncDir(dir)
}

// backupCatalog copies the catalog, as of one transaction, into a new
// database file and returns the files it references.
func (s *Store) backupCatalog(ctx context.Context, path string) (files []lakeFile, err error) {
	if err := attachCatalog(ctx, s.DB, s.cfg.Storage.Catalog.Type, path); err != nil {
		return nil, err
	}
	defer func() { err = errors.Join(err, detachCatalog(ctx, s.DB)) }()
	for _, q := range []sqlb.SQL{
		sqlb.Fmt("COPY FROM DATABASE %s TO %s", sqlb.Ident(metadataDB), sqlb.Ident(backupDB)),
		// Files no snapshot uses any more are not in the backup: the
		// restored lake has nothing to clean up.
		sqlb.Fmt("DELETE FROM %s.ducklake_files_scheduled_for_deletion", sqlb.Ident(backupDB)),
	} {
		if _, err := s.DB.ExecContext(ctx, q.String()); err != nil {
			return nil, fmt.Errorf("copy catalog: %w", err)
		}
	}
	return lakeFiles(ctx, s.DB)
}

// Restore puts a backup written by Backup in place of the configured lake,
// which must not exist yet. The catalog file appears last, so an interrupted
// restore never looks like a complete lake.
func Restore(ctx context.Context, cfg *config.Config, backup string) (info BackupInfo, err error) {
	if err := CheckBackupConfig(cfg); err != nil {
		return info, err
	}
	typ, dsn := cfg.Storage.Catalog.Type, cfg.Storage.Catalog.DSN
	src := filepath.Join(backup, backupCatalogName(typ))
	if _, err := os.Stat(src); err != nil {
		return info, fmt.Errorf("no %s catalog in the backup: %w", typ, err)
	}
	if err := checkRestoreTarget(cfg); err != nil {
		return info, err
	}
	stmts, err := duckdbInitStmts(cfg)
	if err != nil {
		return info, err
	}
	db, err := sql.Open("duckdb", "")
	if err != nil {
		return info, err
	}
	defer func() { _ = db.Close() }()
	for _, q := range stmts {
		if _, err := db.ExecContext(ctx, q.String()); err != nil {
			return info, fmt.Errorf("%s: %w", q, err)
		}
	}
	if err := os.MkdirAll(filepath.Dir(dsn), 0o750); err != nil {
		return info, err
	}
	tmp := dsn + ".restore"
	if err := copyFile(src, tmp); err != nil {
		return info, err
	}
	defer func() {
		if err != nil {
			_ = os.Remove(tmp)
		}
	}()
	files, err := restoreCatalog(ctx, db, typ, tmp, lakeDataPath(cfg.Storage.LocalDataPath))
	if err != nil {
		return info, err
	}
	info, err = copyLakeFiles(ctx, files, filepath.Join(backup, backupDataDir), cfg.Storage.LocalDataPath, false)
	if err != nil {
		return info, fmt.Errorf("%w (delete what was copied to %s before the next try)", err, cfg.Storage.LocalDataPath)
	}
	if err := syncFile(tmp); err != nil {
		return info, err
	}
	if err := os.Rename(tmp, dsn); err != nil {
		return info, err
	}
	info.Path = dsn
	return info, syncDir(filepath.Dir(dsn))
}

func checkRestoreTarget(cfg *config.Config) error {
	if _, err := os.Lstat(cfg.Storage.Catalog.DSN); err == nil {
		return fmt.Errorf("catalog %s already exists; move it away first", cfg.Storage.Catalog.DSN)
	} else if !errors.Is(err, fs.ErrNotExist) {
		return err
	}
	ents, err := os.ReadDir(cfg.Storage.LocalDataPath)
	if err != nil && !errors.Is(err, fs.ErrNotExist) {
		return err
	}
	if len(ents) > 0 {
		return fmt.Errorf("data path %s is not empty; move it away first", cfg.Storage.LocalDataPath)
	}
	return nil
}

// restoreCatalog points the catalog at its new data path and returns the
// files it references.
func restoreCatalog(ctx context.Context, db *sql.DB, typ, path, dataPath string) (files []lakeFile, err error) {
	if err := attachCatalog(ctx, db, typ, path); err != nil {
		return nil, err
	}
	defer func() { err = errors.Join(err, detachCatalog(ctx, db)) }()
	if _, err := db.ExecContext(ctx, sqlb.Fmt("UPDATE %s.ducklake_metadata SET value = %s WHERE key = 'data_path'",
		sqlb.Ident(backupDB), sqlb.Str(dataPath)).String()); err != nil {
		return nil, fmt.Errorf("set data path: %w", err)
	}
	return lakeFiles(ctx, db)
}

func attachCatalog(ctx context.Context, db *sql.DB, typ, path string) error {
	_, err := db.ExecContext(ctx, sqlb.Fmt("ATTACH %s AS %s (TYPE %s)", sqlb.Str(path), sqlb.Ident(backupDB), sqlb.Ident(typ)).String())
	return err
}

// detachCatalog also runs after a cancelled request: the name must be free
// for the next backup.
func detachCatalog(ctx context.Context, db *sql.DB) error {
	_, err := db.ExecContext(context.WithoutCancel(ctx), sqlb.Fmt("DETACH %s", sqlb.Ident(backupDB)).String())
	return err
}

// lakeFile is a file of the lake, its path relative to the data path.
type lakeFile struct {
	path string
	size int64
}

// lakeFiles lists the data and delete files of the attached backup catalog.
func lakeFiles(ctx context.Context, db *sql.DB) ([]lakeFile, error) {
	b := sqlb.Ident(backupDB)
	rows, err := db.QueryContext(ctx, sqlb.Fmt(`SELECT s.path || t.path || f.path, f.file_size_bytes,
		CAST(s.path_is_relative AS BOOLEAN) AND CAST(t.path_is_relative AS BOOLEAN) AND CAST(f.path_is_relative AS BOOLEAN)
		FROM (SELECT table_id, path, path_is_relative, file_size_bytes FROM %s.ducklake_data_file
			UNION ALL SELECT table_id, path, path_is_relative, file_size_bytes FROM %s.ducklake_delete_file) f
		LEFT JOIN (SELECT DISTINCT table_id, schema_id, path, path_is_relative FROM %s.ducklake_table) t ON t.table_id = f.table_id
		LEFT JOIN (SELECT DISTINCT schema_id, path, path_is_relative FROM %s.ducklake_schema) s ON s.schema_id = t.schema_id`, b, b, b, b).String())
	if err != nil {
		return nil, fmt.Errorf("list lake files: %w", err)
	}
	defer rows.Close()
	var out []lakeFile
	for rows.Next() {
		var path sql.NullString
		var size int64
		var relative sql.NullBool
		if err := rows.Scan(&path, &size, &relative); err != nil {
			return nil, err
		}
		if !relative.Bool || !filepath.IsLocal(path.String) {
			return nil, fmt.Errorf("lake file %q is outside the data path", path.String)
		}
		out = append(out, lakeFile{path.String, size})
	}
	return out, rows.Err()
}

// copyLakeFiles copies files between two data directories and checks their
// sizes. With link it hard-links where it can: lake files never change.
func copyLakeFiles(ctx context.Context, files []lakeFile, from, to string, link bool) (BackupInfo, error) {
	var info BackupInfo
	dirs := map[string]bool{}
	if err := os.MkdirAll(to, 0o750); err != nil {
		return info, err
	}
	for _, f := range files {
		if err := ctx.Err(); err != nil {
			return info, err
		}
		src, dst := filepath.Join(from, f.path), filepath.Join(to, f.path)
		st, err := os.Stat(src)
		if err != nil {
			return info, err
		}
		if st.Size() != f.size {
			return info, fmt.Errorf("%s has %d bytes, the catalog says %d", src, st.Size(), f.size)
		}
		if err := os.MkdirAll(filepath.Dir(dst), 0o750); err != nil {
			return info, err
		}
		for d := filepath.Dir(dst); !dirs[d] && strings.HasPrefix(d, filepath.Clean(to)); d = filepath.Dir(d) {
			dirs[d] = true
		}
		if !link || os.Link(src, dst) != nil {
			if err := copyFile(src, dst); err != nil {
				return info, err
			}
		}
		info.Files++
		info.Bytes += f.size
	}
	for d := range dirs {
		if err := syncDir(d); err != nil {
			return info, err
		}
	}
	return info, nil
}
