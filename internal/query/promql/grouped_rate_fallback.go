//go:build !duckdb_arrow

package promql

import (
	"context"

	"github.com/prometheus/prometheus/promql/parser"
)

// Minimal builds retain the general SQL/Go evaluator.
func (*Engine) groupedRate(context.Context, *compiler, parser.Expr, timing) (*Result, error) {
	return nil, nil
}
