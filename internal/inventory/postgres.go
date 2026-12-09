package inventory

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
)

// Conflict metrics of db-optimistic: how hard requests fight over one row.
var (
	optimisticRetries = promauto.NewCounter(prometheus.CounterOpts{
		Name: "inventory_optimistic_retries_total",
		Help: "db-optimistic attempts that lost the version race and were retried.",
	})
	optimisticExhausted = promauto.NewCounter(prometheus.CounterOpts{
		Name: "inventory_optimistic_exhausted_total",
		Help: "db-optimistic requests that gave up after OPTIMISTIC_MAX_RETRIES conflicts (503 TOO_MANY_CONFLICTS).",
	})
)

// writeTimeout bounds an UPDATE or COMMIT that the caller can no longer cancel
// (see writeCtx). Such a write normally takes milliseconds.
const writeTimeout = time.Second

// writeCtx is the context for a write: not canceled with the request, bounded
// by writeTimeout. When a command's context is canceled, pgx stops waiting for
// the reply, closes the connection and sends Postgres a cancel request. That
// usually aborts the command too, but not once Postgres is committing it (a
// commit in progress ignores cancel requests) or has finished it: then the unit
// is gone while Deduct reports a failure (#26). The window is a few
// milliseconds per write; for a read or a lock wait there is none, since
// nothing has changed yet.
func writeCtx(ctx context.Context) (context.Context, context.CancelFunc) {
	return context.WithTimeout(context.WithoutCancel(ctx), writeTimeout)
}

// PostgresStock deducts stock in the Postgres inventory table
// (infra/postgres/init.sql, written by scripts/seed.py), either under a row
// lock or with a version check, depending on the strategy.
type PostgresStock struct {
	pool       *pgxpool.Pool
	optimistic bool
	maxRetries int // db-optimistic: retries after the first attempt
}

// NewPostgresStock returns the StockDB for a db strategy.
func NewPostgresStock(pool *pgxpool.Pool, strategy Strategy, maxRetries int) (*PostgresStock, error) {
	if !strategy.UsesPostgres() {
		return nil, fmt.Errorf("strategy %q does not keep stock in postgres", strategy)
	}
	if maxRetries < 0 {
		return nil, fmt.Errorf("OPTIMISTIC_MAX_RETRIES must be >= 0, got %d", maxRetries)
	}
	return &PostgresStock{pool: pool, optimistic: strategy == StrategyDBOptimistic, maxRetries: maxRetries}, nil
}

func (p *PostgresStock) Deduct(ctx context.Context, skuID string) (string, error) {
	if p.optimistic {
		return p.deductOptimistic(ctx, skuID)
	}
	return p.deductLocked(ctx, skuID)
}

// deductLocked (db-lock): SELECT ... FOR UPDATE locks the sku's row until the
// transaction ends, so concurrent requests for the same sku queue on the lock
// and each sees the stock left by the one before.
func (p *PostgresStock) deductLocked(ctx context.Context, skuID string) (string, error) {
	tx, err := p.pool.Begin(ctx)
	if err != nil {
		return "", fmt.Errorf("%w: begin: %v", ErrDBUnavailable, err)
	}
	// Ends the transaction on every path but a successful Commit (then it is a
	// no-op): sold out, sku not found, errors. Bounded, so a stuck connection
	// cannot hold this request and its pooled connection forever (#26).
	defer func() {
		rctx, cancel := writeCtx(ctx)
		defer cancel()
		tx.Rollback(rctx)
	}()

	var stock int
	err = tx.QueryRow(ctx, `SELECT stock FROM inventory WHERE sku_id = $1 FOR UPDATE`, skuID).Scan(&stock)
	if errors.Is(err, pgx.ErrNoRows) {
		return resultSKUNotFound, nil
	}
	if err != nil {
		return "", fmt.Errorf("%w: select for update: %v", ErrDBUnavailable, err)
	}
	if stock <= 0 {
		return resultSoldOut, nil
	}

	// From here on the caller cannot cancel: the lock is held, the write is
	// a few milliseconds, and its outcome must be known.
	wctx, cancel := writeCtx(ctx)
	defer cancel()
	if _, err := tx.Exec(wctx,
		`UPDATE inventory SET stock = stock - 1, version = version + 1, updated_at = now() WHERE sku_id = $1`,
		skuID); err != nil {
		return "", fmt.Errorf("%w: update: %v", ErrDBUnavailable, err)
	}
	if err := tx.Commit(wctx); err != nil {
		return "", fmt.Errorf("%w: commit: %v", ErrDBUnavailable, err)
	}
	return resultOK, nil
}

// deductOptimistic (db-optimistic): read stock and version without locking,
// then update only if the version is unchanged. If another request updated the
// row in between, no row matches; read again and retry, up to maxRetries times.
func (p *PostgresStock) deductOptimistic(ctx context.Context, skuID string) (string, error) {
	for attempt := 0; ; attempt++ {
		var stock, version int
		err := p.pool.QueryRow(ctx, `SELECT stock, version FROM inventory WHERE sku_id = $1`, skuID).Scan(&stock, &version)
		if errors.Is(err, pgx.ErrNoRows) {
			return resultSKUNotFound, nil
		}
		if err != nil {
			return "", fmt.Errorf("%w: select: %v", ErrDBUnavailable, err)
		}
		if stock <= 0 {
			return resultSoldOut, nil
		}

		// The UPDATE commits on its own (no transaction), so the caller must
		// not be able to cut it off; the SELECT above and the next attempt can.
		wctx, cancel := writeCtx(ctx)
		tag, err := p.pool.Exec(wctx,
			`UPDATE inventory SET stock = stock - 1, version = version + 1, updated_at = now()
			 WHERE sku_id = $1 AND version = $2`,
			skuID, version)
		cancel()
		if err != nil {
			return "", fmt.Errorf("%w: update: %v", ErrDBUnavailable, err)
		}
		if tag.RowsAffected() == 1 {
			return resultOK, nil
		}

		// Lost the race: someone changed the row since we read it.
		if attempt >= p.maxRetries {
			optimisticExhausted.Inc()
			return "", fmt.Errorf("%w: sku %s, %d attempts", ErrTooManyConflicts, skuID, attempt+1)
		}
		optimisticRetries.Inc()
	}
}

// Restore gives one unit back. The update needs no lock or version check:
// stock + 1 is atomic on its own.
func (p *PostgresStock) Restore(ctx context.Context, skuID string) error {
	tag, err := p.pool.Exec(ctx,
		`UPDATE inventory SET stock = stock + 1, version = version + 1, updated_at = now() WHERE sku_id = $1`,
		skuID)
	if err != nil {
		return fmt.Errorf("%w: restore: %v", ErrDBUnavailable, err)
	}
	if tag.RowsAffected() != 1 {
		return fmt.Errorf("restore: sku %s not in inventory", skuID)
	}
	return nil
}
