// Package duckstream reads DuckDB query results as a stream of raw column
// vectors. duckdb-go executes every query in materializing mode: the whole
// result is built inside DuckDB's memory limit before the first row reaches
// Go, then converted chunk by chunk to Arrow. For large narrow scans (the
// grouped-rate sample scan: ~4.5M rows) streaming the chunks and reading the
// flat vectors directly was about 2x faster and frees the materialized
// result (~100 MB on that scan).
//
// duckdb-go does not expose its C connection, so Available reports whether
// the pinned duckdb-go version, whose Conn layout this package relies on, is
// the one linked. Callers keep their duckdb-go path as the fallback.
package duckstream

import (
	"context"
	"database/sql/driver"
	"errors"
	"fmt"
	"os"
	"runtime/debug"
	"sync"
	"unsafe"

	mapping "github.com/duckdb/duckdb-go-bindings"
	"github.com/duckdb/duckdb-go/v2"
)

// pinned is the duckdb-go version whose Conn starts with the C connection
// handle (mapping.Connection). Bump it only after checking the struct.
const pinned = "v2.20001.0"

var available = sync.OnceValue(func() bool {
	info, ok := debug.ReadBuildInfo()
	if !ok {
		return false
	}
	for _, m := range info.Deps {
		if m.Path == "github.com/duckdb/duckdb-go/v2" {
			if m.Replace != nil {
				return false
			}
			return m.Version == pinned
		}
	}
	return false
})

// Available reports whether streaming can be used with the linked driver.
// OBSD_DUCKSTREAM=off forces the callers' duckdb-go fallback (an operational
// escape hatch, and how tests cover the fallback).
func Available() bool { return available() && os.Getenv("OBSD_DUCKSTREAM") != "off" }

// ErrUnavailable is returned when the linked duckdb-go is not the pinned one.
var ErrUnavailable = errors.New("duckstream: unsupported duckdb-go version")

func connection(raw driver.Conn) (mapping.Connection, error) {
	c, ok := raw.(*duckdb.Conn)
	if !ok || !available() {
		return mapping.Connection{}, ErrUnavailable
	}
	// duckdb.Conn's first field is the C connection (see pinned).
	return *(*mapping.Connection)(unsafe.Pointer(c)), nil // nosemgrep: use-of-unsafe-block -- checked against the driver version
}

func checkColumns(res *mapping.Result, want []mapping.Type) error {
	if n := mapping.ColumnCount(res); int(n) != len(want) {
		return fmt.Errorf("duckstream: %d columns, want %d", n, len(want))
	}
	for i, typ := range want {
		if got := mapping.ColumnType(res, mapping.IdxT(i)); got != typ {
			return fmt.Errorf("duckstream: column %d has type %d, want %d", i, got, typ)
		}
	}
	return nil
}

func chunkColPtr(chunk mapping.DataChunk, colIdx, n int) (unsafe.Pointer, error) {
	vec := mapping.DataChunkGetVector(chunk, mapping.IdxT(colIdx))
	// A NULL mask means all rows are valid. Otherwise it is a
	// uint64 bitmap; read it here, not with one C call per row.
	if mask := mapping.VectorGetValidity(vec); mask != nil {
		words := unsafe.Slice((*uint64)(mask), (n+63)/64) // nosemgrep: use-of-unsafe-block -- DuckDB's validity mask of n rows
		for r := range n {
			if words[r/64]>>(r%64)&1 == 0 {
				return nil, fmt.Errorf("duckstream: NULL in column %d", colIdx)
			}
		}
	}
	return mapping.VectorGetData(vec), nil
}

func emitChunkU64I64F64(chunk mapping.DataChunk, fn func(a []uint64, b []int64, c []float64) error) error {
	defer mapping.DestroyDataChunk(&chunk)
	n := int(mapping.DataChunkGetSize(chunk))
	if n == 0 {
		return nil
	}
	pa, err := chunkColPtr(chunk, 0, n)
	if err != nil {
		return err
	}
	pb, err := chunkColPtr(chunk, 1, n)
	if err != nil {
		return err
	}
	pc, err := chunkColPtr(chunk, 2, n)
	if err != nil {
		return err
	}
	return fn(unsafe.Slice((*uint64)(pa), n), unsafe.Slice((*int64)(pb), n), unsafe.Slice((*float64)(pc), n)) // nosemgrep: use-of-unsafe-block -- vectors of n rows
}

// ScanU64I64F64 runs query on raw (from sql.Conn.Raw) and calls fn for each
// chunk with the three columns, which must be UBIGINT, BIGINT and DOUBLE
// without NULLs. The slices alias DuckDB memory and are valid only during
// the call.
func ScanU64I64F64(ctx context.Context, raw driver.Conn, query string, fn func(a []uint64, b []int64, c []float64) error) error {
	conn, err := connection(raw)
	if err != nil {
		return err
	}
	var stmt mapping.PreparedStatement
	defer mapping.DestroyPrepare(&stmt)
	if mapping.Prepare(conn, query, &stmt) == mapping.StateError {
		return fmt.Errorf("duckstream prepare: %s", mapping.PrepareError(stmt))
	}
	var pending mapping.PendingResult
	defer mapping.DestroyPending(&pending)
	if mapping.PendingPreparedStreaming(stmt, &pending) == mapping.StateError {
		return fmt.Errorf("duckstream: %s", mapping.PendingError(pending))
	}
	// Interrupt a running stream when the request goes away. If the interrupt
	// has already started, wait for it: the connection must not go back to
	// the pool (or be closed) while duckdb_interrupt still uses it.
	interrupted := make(chan struct{})
	stop := context.AfterFunc(ctx, func() {
		defer close(interrupted)
		mapping.Interrupt(conn)
	})
	defer func() {
		if !stop() {
			<-interrupted
		}
	}()
	var res mapping.Result
	defer mapping.DestroyResult(&res)
	if mapping.ExecutePending(pending, &res) == mapping.StateError {
		return resultErr(ctx, &res)
	}
	if err := checkColumns(&res, []mapping.Type{mapping.TypeUBigInt, mapping.TypeBigInt, mapping.TypeDouble}); err != nil {
		return err
	}
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		chunk := mapping.FetchChunk(res)
		if chunk.Ptr == nil {
			return resultErr(ctx, &res)
		}
		if err := emitChunkU64I64F64(chunk, fn); err != nil {
			return err
		}
	}
}

// resultErr is the stream's error, if any, at the end of the result.
func resultErr(ctx context.Context, res *mapping.Result) error {
	if msg := mapping.ResultError(res); msg != "" {
		if err := ctx.Err(); err != nil {
			return err
		}
		return errors.New("duckstream: " + msg)
	}
	return nil
}
