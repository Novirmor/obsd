//go:build !duckdb_arrow

package store

import (
	"context"
	"errors"
	"io"

	"github.com/novirmor/obsd/internal/sqlb"
)

// Remote hot reads need the Arrow build (-tags duckdb_arrow).

var ErrHotGone = errors.New("ingester dropped hot data newer than the pinned lake version; retry the query")

type remoteRel struct{}

type remoteKey struct{}

func (s *Store) ServeHot(context.Context, io.Writer, string, int64, int64, RemoteFilter) (int64, error) {
	return 0, errors.New("remote hot reads need a build with -tags duckdb_arrow")
}

func (sn *Snapshot) remoteParts(_ context.Context, _ *Table, _ int64, cols sqlb.SQL, _ RemoteFilter) []sqlb.SQL {
	if len(sn.s.remotes) == 0 {
		return nil
	}
	return []sqlb.SQL{sqlb.Fmt("SELECT %s FROM memory.main.%s", cols, sqlb.QuotedIdent("remote hot reads need a build with -tags duckdb_arrow"))}
}

func (sn *Snapshot) dropRemote() {}
