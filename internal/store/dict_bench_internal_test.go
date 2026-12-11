package store

import (
	"context"
	"fmt"
	"io"
	"log/slog"
	"path/filepath"
	"testing"

	"github.com/novirmor/obsd/internal/config"
	"github.com/novirmor/obsd/internal/model"
)

// BenchmarkDictUniqueVisible measures one full appender cycle of log rows
// whose attribute sets are all new: 65,536 rows appended (one dictionary
// entry each) and made visible. Each op is that whole cycle, so the cost
// of making the entries visible is inside the timer whichever path pays it.
func BenchmarkDictUniqueVisible(b *testing.B) {
	b.Setenv("OBSD_WAL_DIR", "off")
	b.Setenv("OBSD_APPEND_LAG", "1h")
	cfg, err := config.LoadPreset("small")
	if err != nil {
		b.Fatal(err)
	}
	dir := b.TempDir()
	cfg.Storage.LocalDataPath = filepath.Join(dir, "data")
	cfg.Storage.Catalog.DSN = filepath.Join(dir, "catalog")
	st, err := Open(context.Background(), cfg, slog.New(slog.NewTextHandler(io.Discard, nil)))
	if err != nil {
		b.Fatal(err)
	}
	defer st.Close(context.Background())
	const perBatch, batches = 128, 512 // 65,536 rows
	labels := model.Labels{{Name: "app", Value: "bench"}}
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		b.StopTimer()
		bs := make([]*Batch, batches)
		for j := range bs {
			bs[j] = &Batch{}
			for k := range perBatch {
				n := (i*batches+j)*perBatch + k
				bs[j].Add(Logs, LogRow(logRec(n, labels, model.Labels{{Name: "req", Value: fmt.Sprint(n)}})))
			}
		}
		b.StartTimer()
		for _, batch := range bs {
			if err := st.Append(SignalLogs, batch); err != nil {
				b.Fatal(err)
			}
		}
		st.makeVisible()
	}
}
