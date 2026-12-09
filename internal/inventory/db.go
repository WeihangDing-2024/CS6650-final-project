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
	// ErrTooManyConflicts, and the caller assumes nothing was deducted.
	//
	// Canceling ctx stops a wait (for the row lock, a connection, a read) but
	// not the write itself: once the UPDATE or COMMIT is sent, its reply is
	// awaited even if the caller has gone. Otherwise a cancel arriving while
	// Postgres commits would leave the unit taken and reported as not taken,
	// lost without an order (#26, see writeCtx). Still possible, but only when
	// Postgres is down or slower than writeTimeout: undersold by one, never
	// oversold.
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
//  4. Redis: HSET order:{id} reserved. On failure -> look whether it was
//     written anyway (reply lost); only if it was not, give the unit back in
//     Postgres and SREM the claim.
//
// Steps 1-3 use the caller's context up to the write inside Deduct (see
// StockDB.Deduct), so a request that gave up before taking a unit ends at once.
// Once a unit is taken, the rest of the request (step 4 here, the publish in
// the handler) no longer stops when the caller leaves; it finishes the order
// instead. Stopping would mean giving the unit back with Restore, which needs
// the same row lock as the requests queued for it: under overload it times out
// and the unit is lost (measured on PR #30). Finishing costs at most a write
// timeout and the MQ confirm timeout after the caller left; a retry meanwhile
// finds the order reserved and re-publishes, which the Worker dedupes.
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

	// 4. Not canceled with the request (see above): on a canceled context
	// go-redis would not even send it, and the unit would need giving back.
	wctx, cancel := writeCtx(ctx)
	defer cancel()
	if err := s.rdb.HSet(wctx, orderKey(req.OrderID),
		"status", "reserved",
		"sku_id", req.SKUID,
		"user_id", req.UserID,
		"reserved_at", now,
	).Err(); err != nil {
		// An error does not prove the HSET did not run: on a read timeout or a
		// dropped connection Redis may have applied it and only the reply was
		// lost (#26). Undoing then would oversell: a retry finds the order
		// reserved, publishes it, and the unit is sold again. So look first.
		// "confirmed" counts too, as in step 1: while this request waited for
		// the reply, a retry may have published the order and the Worker
		// confirmed it (#31). It cannot have been written by anyone else: a
		// retry that finds no order stops at step 2 on this request's claim.
		cctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), compensateTimeout)
		defer cancel()
		written, cerr := s.orderIs(cctx, req, "reserved", "confirmed")
		switch {
		case cerr != nil:
			// Cannot tell. Keep the unit and the claim: at worst one unit
			// stays unsold and this user stays blocked; a retry with the same
			// order_id publishes it if the order was written after all.
			log.Error("order write failed and could not be checked, keeping the deduction", "err", err, "check_err", cerr)
			return reservation{}, err
		case written:
			log.Warn("order write reported an error but was applied, continuing", "err", err)
			return reservation{Result: resultOK, Status: "reserved", ReservedAt: now}, nil
		}
		if rerr := s.cfg.DB.Restore(cctx, req.SKUID); rerr != nil {
			log.Error("give stock back to postgres failed, one unit stays unsold", "err", rerr)
		}
		unclaim()
		return reservation{}, err
	}
	return reservation{Result: resultOK, Status: "reserved", ReservedAt: now}, nil
}
