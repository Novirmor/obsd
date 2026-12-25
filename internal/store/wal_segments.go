package store

// WAL segment files: reading a segment back, listing segments, and the
// lake commit info that names the segments a flush made durable.

import (
	"bufio"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"os"
	"slices"
	"strings"

	"github.com/novirmor/obsd/internal/sqlb"
)

// readSegment calls fn for each batch of the segment at path, in order. It
// stops at the first short or corrupt record (a torn tail) and reports how
// many bytes it skipped there.
func readSegment(path string, tables map[string]*Table, fn func(*Batch) error) (skipped int64, err error) {
	f, err := os.Open(path)
	if err != nil {
		return 0, err
	}
	defer func() { _ = f.Close() }()
	st, err := f.Stat()
	if err != nil {
		return 0, err
	}
	r := bufio.NewReaderSize(f, 1<<20)
	var off int64
	var hdr [8]byte
	var payload []byte
	for off < st.Size() {
		if _, err := io.ReadFull(r, hdr[:]); err != nil {
			return st.Size() - off, nil
		}
		n := binary.LittleEndian.Uint32(hdr[:4])
		if int(n) > walMaxRecord || int64(n) > st.Size()-off-8 {
			return st.Size() - off, nil
		}
		payload = slices.Grow(payload[:0], int(n))[:n]
		if _, err := io.ReadFull(r, payload); err != nil {
			return st.Size() - off, nil
		}
		if crc32.Checksum(payload, castagnoli) != binary.LittleEndian.Uint32(hdr[4:]) {
			return st.Size() - off, nil
		}
		batches, err := decodeBatches(payload, tables)
		if err != nil {
			// The checksum matched, so this is not a torn write: refuse to
			// guess rather than drop acknowledged data silently.
			return 0, fmt.Errorf("wal %s at %d: %w", path, off, err)
		}
		for _, b := range batches {
			if err := fn(b); err != nil {
				return 0, err
			}
		}
		off += 8 + int64(n)
	}
	return 0, nil
}

// copyFile copies src to dst (created or truncated) and syncs it.
func copyFile(src, dst string) error {
	in, err := os.Open(src)
	if err != nil {
		return err
	}
	defer func() { _ = in.Close() }()
	out, err := os.Create(dst)
	if err != nil {
		return err
	}
	if _, err := io.Copy(out, in); err != nil {
		_ = out.Close()
		return err
	}
	if err := out.Sync(); err != nil {
		_ = out.Close()
		return err
	}
	return out.Close()
}

// segments lists a signal directory's segment ids in write order.
func listSegments(dir string) ([]string, error) {
	ents, err := os.ReadDir(dir)
	if errors.Is(err, os.ErrNotExist) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	var out []string
	for _, e := range ents {
		if seg, ok := strings.CutSuffix(e.Name(), ".wal"); ok && !e.IsDir() {
			out = append(out, seg)
		}
	}
	slices.Sort(out) // fixed-width hex ids sort by creation
	return out, nil
}

// walCommitInfo is the commit_extra_info naming a flush's segments.
func walCommitInfo(node string, segs []string) string {
	return "wal:" + node + ":" + strings.Join(segs, ",")
}

// committedSegments returns the node's segments named by any lake commit.
func committedSegments(ctx context.Context, q queryer, node string) (map[string]bool, error) {
	rows, err := q.QueryContext(ctx, sqlb.Fmt(
		"SELECT commit_extra_info FROM %s.ducklake_snapshot_changes WHERE commit_extra_info LIKE %s",
		sqlb.Ident(metadataDB), sqlb.Str("wal:"+node+":%")).String())
	if err != nil {
		return nil, fmt.Errorf("committed wal segments: %w", err)
	}
	defer rows.Close()
	out := map[string]bool{}
	prefix := "wal:" + node + ":"
	for rows.Next() {
		var info string
		if err := rows.Scan(&info); err != nil {
			return nil, err
		}
		for _, seg := range strings.Split(strings.TrimPrefix(info, prefix), ",") {
			if seg != "" {
				out[seg] = true
			}
		}
	}
	return out, rows.Err()
}
