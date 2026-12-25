package store

import (
	"context"
	"database/sql"

	"github.com/novirmor/obsd/internal/sqlb"
)

// Rows are the rows of a Query. Close also ends its transaction.
type Rows struct {
	*sql.Rows
	tx *sql.Tx
}

// Close releases the rows and the transaction they were read in.
func (r *Rows) Close() error {
	err := r.Rows.Close()
	r.tx.Rollback() // read-only: nothing to commit
	return err
}

// Query runs a read query in a transaction of its own. The driver prepares
// a statement and then executes it; in autocommit mode those are two
// transactions, and DuckLake loads its catalog state in each. The caller
// must Close the rows.
func (s *Store) Query(ctx context.Context, query sqlb.SQL) (*Rows, error) {
	tx, err := s.DB.BeginTx(ctx, nil)
	if err != nil {
		return nil, err
	}
	rows, err := tx.QueryContext(ctx, query.String()) //nolint:rowserrcheck // the caller reads the rows and checks Err
	if err != nil {
		tx.Rollback()
		return nil, err
	}
	return &Rows{Rows: rows, tx: tx}, nil
}
