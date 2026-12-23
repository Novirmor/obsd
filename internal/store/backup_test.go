package store_test

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/novirmor/obsd/internal/config"
	"github.com/novirmor/obsd/internal/model"
	"github.com/novirmor/obsd/internal/store"
	"github.com/novirmor/obsd/internal/testutil"
)

func backupConfig(t *testing.T, typ string) *config.Config {
	cfg := testutil.Config(t)
	cfg.Storage.Catalog.Type = typ
	return cfg
}

func mustExec(t *testing.T, st *store.Store, q string) {
	t.Helper()
	if _, err := st.DB.ExecContext(context.Background(), q); err != nil {
		t.Fatalf("%s: %v", q, err)
	}
}

func testLogs(n int) *store.Batch {
	b := &store.Batch{Bytes: int64(n) * 100}
	ts := time.Date(2026, 12, 10, 0, 0, 0, 0, time.UTC)
	ls := model.Labels{{Name: "a", Value: "b"}}
	for i := range n {
		b.Add(store.Logs, store.LogRow(&store.LogRecord{Tenant: "t", Ts: ts, ObservedTs: ts, StreamID: ls.Hash(), ServiceName: "s", Labels: ls, Body: fmt.Sprintf("hot %d", i)}))
	}
	return b
}

func scan[T any](t *testing.T, st *store.Store, q string) T {
	t.Helper()
	var v T
	if err := st.DB.QueryRowContext(context.Background(), q).Scan(&v); err != nil {
		t.Fatalf("%s: %v", q, err)
	}
	return v
}

const insertLogs = `INSERT INTO lake.logs SELECT 't', TIMESTAMP_NS '2026-12-0%d 00:00:00' + to_microseconds(i), NULL, 7, 's', '', 0, map(['a'],['b']), map([],[]), '', '', 'body ' || i FROM range(%d) r(i)`

// A backup taken from a live lake restores to another place with the same
// rows, deletes and inlined rows included, and the restored lake accepts
// writes and maintenance. Later changes to the source do not reach it.
func TestBackupRestore(t *testing.T) {
	for _, typ := range []string{"duckdb", "sqlite"} {
		t.Run(typ, func(t *testing.T) {
			ctx := context.Background()
			cfg := backupConfig(t, typ)
			cfg.Storage.DataInlineRows = 10
			cfg.Compact.CleanupMinAge = 0 // expired files stay scheduled for deletion
			st := testutil.Store(t, cfg)
			for _, day := range []int{1, 1, 2, 3} { // two files to merge on day 1
				mustExec(t, st, fmt.Sprintf(insertLogs, day, 4000))
			}
			mustExec(t, st, fmt.Sprintf(insertLogs, 4, 3)) // inlined in the catalog
			later := time.Now().Add(1000 * time.Hour)
			if err := st.Compact(ctx, later); err != nil { // before the deletes: files with deletes do not merge
				t.Fatal(err)
			}
			mustExec(t, st, "DELETE FROM lake.logs WHERE body = 'body 5'")
			mustExec(t, st, "DELETE FROM lake.logs WHERE body LIKE 'body 1__'") // 100 a day: a delete file, not inlined
			for _, table := range []string{"ducklake_delete_file", "ducklake_files_scheduled_for_deletion", "ducklake_inlined_data_tables"} {
				if scan[int](t, st, "SELECT count(*) FROM __ducklake_metadata_lake."+table) == 0 {
					t.Fatalf("the source has no %s: the test covers less than it says", table)
				}
			}
			b := testLogs(500)
			if err := st.Append(store.SignalLogs, b); err != nil { // still hot
				t.Fatal(err)
			}
			dir := t.TempDir()
			info, err := st.Backup(ctx, dir, time.Now())
			if err != nil {
				t.Fatal(err)
			}
			const rows = 4*4000 + 3 - 4 - 4*100 + 500
			const fingerprint = "SELECT count(*)::VARCHAR || ' ' || bit_xor(hash(ts, body, labels, stream_id))::VARCHAR FROM lake.logs"
			want := scan[string](t, st, fingerprint)
			if !strings.HasPrefix(want, fmt.Sprint(rows)+" ") {
				t.Fatalf("source rows = %s", want)
			}
			if info.Files == 0 || info.Bytes == 0 {
				t.Fatalf("info = %+v", info)
			}
			ents, _ := os.ReadDir(info.Path)
			if len(ents) != 2 {
				t.Fatalf("backup holds %v, want the catalog and data", ents)
			}

			// The source goes on: its files are rewritten and removed.
			mustExec(t, st, "DELETE FROM lake.logs WHERE ts < TIMESTAMP '2026-12-03'")
			cfg.Compact.CleanupMinAge = time.Hour
			for range 2 {
				if err := st.Compact(ctx, later); err != nil {
					t.Fatal(err)
				}
			}

			cfg2 := backupConfig(t, typ)
			if _, err := store.Restore(ctx, cfg2, info.Path); err != nil {
				t.Fatal(err)
			}
			st2 := testutil.Store(t, cfg2)
			if got := scan[string](t, st2, fingerprint); got != want {
				t.Fatalf("restored %s, want %s", got, want)
			}
			if n := scan[int](t, st2, "SELECT count(*) FROM __ducklake_metadata_lake.ducklake_files_scheduled_for_deletion"); n != 0 {
				t.Fatalf("the restored lake wants to delete %d files it does not have", n)
			}
			const constraints = "SELECT coalesce(string_agg(table_name || constraint_text, ';' ORDER BY table_name, constraint_text), '') FROM duckdb_constraints() WHERE database_name = '__ducklake_metadata_lake' AND constraint_type = 'PRIMARY KEY'"
			if a, b := scan[string](t, st, constraints), scan[string](t, st2, constraints); a != b {
				t.Fatalf("catalog keys: %q, source has %q", b, a)
			}
			mustExec(t, st2, fmt.Sprintf(insertLogs, 5, 100))
			for range 2 {
				if err := st2.Compact(ctx, later); err != nil {
					t.Fatal(err)
				}
			}
			if n := scan[int](t, st2, "SELECT count(*) FROM lake.logs"); n != rows+100 {
				t.Fatalf("rows after writes and maintenance = %d", n)
			}

			if _, err := store.Restore(ctx, cfg2, info.Path); err == nil {
				t.Fatal("restore over an existing lake must fail")
			}
		})
	}
}

// Every write acknowledged before the backup starts is in it, whatever
// ingest and maintenance do meanwhile.
func TestBackupDuringIngest(t *testing.T) {
	for _, typ := range []string{"duckdb", "sqlite"} {
		t.Run(typ, func(t *testing.T) { testBackupDuringIngest(t, typ) })
	}
}

func testBackupDuringIngest(t *testing.T, typ string) {
	ctx := context.Background()
	st := testutil.Store(t, backupConfig(t, typ))
	dir := t.TempDir()
	stop := make(chan struct{})
	var wg sync.WaitGroup
	var mu sync.Mutex
	acked := 0
	wg.Go(func() {
		for {
			select {
			case <-stop:
				return
			default:
			}
			if err := st.Append(store.SignalLogs, testLogs(10)); err != nil {
				t.Error(err)
				return
			}
			mu.Lock()
			acked += 10
			mu.Unlock()
		}
	})
	wg.Go(func() {
		for {
			select {
			case <-stop:
				return
			case <-time.After(20 * time.Millisecond):
			}
			if err := st.Flush(ctx); err != nil {
				t.Error(err)
			}
			if err := st.Compact(ctx, time.Now().Add(1000*time.Hour)); err != nil {
				t.Log("compact:", err) // conflicts with a flush are retried by the server
			}
		}
	})
	type backup struct {
		path     string
		min, max int
	}
	var backups []backup
	for range 4 {
		time.Sleep(100 * time.Millisecond)
		mu.Lock()
		lo := acked
		mu.Unlock()
		info, err := st.Backup(ctx, dir, time.Now())
		if err != nil {
			t.Fatal(err)
		}
		mu.Lock()
		backups = append(backups, backup{info.Path, lo, acked + 10})
		mu.Unlock()
	}
	close(stop)
	wg.Wait()
	for _, b := range backups {
		cfg := backupConfig(t, typ)
		if _, err := store.Restore(ctx, cfg, b.path); err != nil {
			t.Fatal(err)
		}
		st2 := testutil.Store(t, cfg)
		if n := scan[int](t, st2, "SELECT count(body) FROM lake.logs"); n < b.min || n > b.max || n%10 != 0 {
			t.Errorf("%s has %d rows, want %d to %d", b.path, n, b.min, b.max)
		}
	}
}

func TestBackupRefusals(t *testing.T) {
	ctx := context.Background()
	cfg := testutil.Config(t)
	st := testutil.Store(t, cfg)
	mustExec(t, st, fmt.Sprintf(insertLogs, 1, 2000))
	dir := t.TempDir()

	cancelled, cancel := context.WithCancel(ctx)
	cancel()
	if _, err := st.Backup(cancelled, dir, time.Now()); err == nil {
		t.Fatal("a cancelled backup must fail")
	}
	if ents, _ := os.ReadDir(dir); len(ents) != 0 {
		t.Fatalf("a failed backup left %v", ents)
	}
	info, err := st.Backup(ctx, dir, time.Now())
	if err != nil {
		t.Fatal(err)
	}

	// A damaged backup is refused and leaves no catalog behind.
	var parquet string
	filepath.WalkDir(info.Path, func(p string, d os.DirEntry, _ error) error {
		if strings.HasSuffix(p, ".parquet") {
			parquet = p
		}
		return nil
	})
	if err := os.Remove(parquet); err != nil { // hard-linked: do not write to it
		t.Fatal(err)
	}
	if err := os.WriteFile(parquet, []byte("short"), 0o644); err != nil {
		t.Fatal(err)
	}
	cfg2 := testutil.Config(t)
	if _, err := store.Restore(ctx, cfg2, info.Path); err == nil || !strings.Contains(err.Error(), "the catalog says") {
		t.Fatalf("restore of a damaged backup: %v", err)
	}
	if _, err := os.Stat(cfg2.Storage.Catalog.DSN); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("catalog after a failed restore: %v", err)
	}

	pg := testutil.Config(t)
	pg.Storage.Catalog.Type = "postgres"
	s3 := testutil.Config(t)
	s3.Storage.LocalDataPath = ""
	for _, c := range []*config.Config{pg, s3} {
		if err := store.CheckBackupConfig(c); err == nil {
			t.Error("unsupported storage accepted")
		}
	}
}
