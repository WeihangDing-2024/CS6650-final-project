package inventory

import (
	"context"
	"errors"
	"log/slog"
	"time"
)

// Errors from the Postgres side of the db strategies. The handler maps them to
// 503 responses; both are safe to retry with the same order_id.
var (
	// ErrDBUnavailable: Postgres could not be reached or the query failed.
	ErrDBUnavailable = errors.New("postgres unavailable")
	// ErrTooManyConflicts: db-optimistic lost the version race on every
	// attempt (OPTIMISTIC_MAX_RETRIES). Nothing was deducted.
	ErrTooManyConflicts = errors.New("too many optimistic-lock conflicts")
)

// StockDB is where the db strategies keep the stock count (Postgres
// inventory.stock, see postgres.go). An interface so handler tests can use a
// fake instead of a real Postgres.
type StockDB interface {
	// Deduct takes one unit of the sku's stock. It returns resultOK,
	// resultSoldOut or resultSKUNotFound; errors wrap ErrDBUnavailable or
	// ErrTooManyConflicts, and then nothing was deducted.
	Deduct(ctx context.Context, skuID string) (string, error)
	// Restore gives one unit back (compensation and rollback).
	Restore(ctx context.Context, skuID string) error
}

// compensateTimeout bounds the undo steps below. Like a rollback, they must run
// even when the caller has already given up, so they ignore its cancellation.
const compensateTimeout = time.Second

// reserveDB is the flow of the db strategies. Only the stock count lives in
// Postgres; the idempotency check, the one-per-user limit and the order hash
// stay in Redis, where the Order API and the Worker read them. So the strategies
// in the experiment differ only in where the count lives and how its update is
// made atomic.
//
// The steps touch two stores, so a failure part-way is undone by hand:
//
//  1. Redis: already deducted for this order? -> ALREADY_RESERVED
//  2. Redis: SADD buyers:{sku} user. Returns 0 if the user is already there ->
//     LIMIT_EXCEEDED. SADD is atomic, so two orders from one user cannot both
//     pass (the naive strategy's separate check can).
//  3. Postgres: deduct one unit (row lock or version check). Sold out, sku not
//     found or an error -> SREM the claim from step 2.
//  4. Redis: HSET order:{id} reserved. On failure -> give the unit back in
//     Postgres and SREM the claim.
func (s *Service) reserveDB(ctx context.Context, req reserveRequest, now int64) (reservation, error) {
	buyers := buyersKey(req.SKUID)

	// 1.
	if res, done, err := s.checkAlreadyReserved(ctx, req.OrderID); err != nil || done {
		return res, err
	}

	// 2.
	added, err := s.rdb.SAdd(ctx, buyers, req.UserID).Result()
	if err != nil {
		return reservation{}, err
	}
	if added == 0 {
		return reservation{Result: resultLimitExceeded}, nil
	}
	// Undo steps log their own failures (the request's answer stays the same)
	// and never oversell: at worst a user stays blocked or a unit stays unsold.
	log := slog.Default().With("order_id", req.OrderID, "sku_id", req.SKUID)
	unclaim := func() {
		cctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), compensateTimeout)
		defer cancel()
		if err := s.rdb.SRem(cctx, buyers, req.UserID).Err(); err != nil {
			log.Error("undo buyers claim failed, user stays blocked for this sku", "user_id", req.UserID, "err", err)
		}
	}

	// 3.
	result, err := s.cfg.DB.Deduct(ctx, req.SKUID)
	if err != nil || result != resultOK {
		unclaim()
		return reservation{Result: result}, err
	}

	// 4.
	if err := s.rdb.HSet(ctx, orderKey(req.OrderID),
		"status", "reserved",
		"sku_id", req.SKUID,
		"user_id", req.UserID,
		"reserved_at", now,
	).Err(); err != nil {
		cctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), compensateTimeout)
		defer cancel()
		if rerr := s.cfg.DB.Restore(cctx, req.SKUID); rerr != nil {
			log.Error("give stock back to postgres failed, one unit stays unsold", "err", rerr)
		}
		unclaim()
		return reservation{}, err
	}
	return reservation{Result: resultOK, Status: "reserved", ReservedAt: now}, nil
}
