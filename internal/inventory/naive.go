package inventory

import (
	"context"
	"errors"
	"fmt"
	"strconv"
	"time"

	"github.com/redis/go-redis/v9"
)

// reserveNaive is the baseline of the stock-deduction experiment
// (INVENTORY_STRATEGY=naive). It does exactly what reserve.lua does, with the
// same results, but each step is a separate Redis command. Between a check and
// the write that depends on it, other requests can run, so under concurrency:
//
//   - many requests read stock = 1, all pass step 3, and all DECR: stock goes
//     negative (oversell);
//   - two orders from one user both pass step 2: the user buys twice.
//
// Without a delay the window is only a couple of Redis round trips (under 1 ms
// locally), so requests must arrive at the same moment to hit it. Config.NaiveDelay
// (env NAIVE_DELAY) pauses between step 3 and step 4 to widen the window.
//
// Do not "fix" this with MULTI/WATCH or a pipeline; the race is the point.
func (s *Service) reserveNaive(ctx context.Context, req reserveRequest, now int64) (reservation, error) {
	stock, buyers, order := stockKey(req.SKUID), buyersKey(req.SKUID), orderKey(req.OrderID)

	// 1. Already deducted for this order (a retry)? Change nothing.
	vals, err := s.rdb.HMGet(ctx, order, "status", "reserved_at").Result()
	if err != nil {
		return reservation{}, err
	}
	status, _ := vals[0].(string) // nil when the key or field is missing
	if status == "reserved" || status == "confirmed" {
		at, _ := vals[1].(string)
		reservedAt, err := parseReservedAt(at)
		if err != nil {
			return reservation{}, err
		}
		return reservation{Result: resultAlreadyReserved, Status: status, ReservedAt: reservedAt}, nil
	}

	// 2. One per user per sku.
	bought, err := s.rdb.SIsMember(ctx, buyers, req.UserID).Result()
	if err != nil {
		return reservation{}, err
	}
	if bought {
		return reservation{Result: resultLimitExceeded}, nil
	}

	// 3. Stock. A missing key means the sku was never seeded.
	v, err := s.rdb.Get(ctx, stock).Result()
	if errors.Is(err, redis.Nil) {
		return reservation{Result: resultSKUNotFound}, nil
	}
	if err != nil {
		return reservation{}, err
	}
	left, err := strconv.ParseInt(v, 10, 64)
	if err != nil {
		return reservation{}, fmt.Errorf("bad %s %q", stock, v)
	}
	if left <= 0 {
		return reservation{Result: resultSoldOut}, nil
	}

	// Optional pause inside the race window (between the checks and the writes).
	if d := s.cfg.NaiveDelay; d > 0 {
		select {
		case <-time.After(d):
		case <-ctx.Done():
			return reservation{}, ctx.Err()
		}
	}

	// 4. Write the three places, one command at a time.
	if err := s.rdb.Decr(ctx, stock).Err(); err != nil {
		return reservation{}, err
	}
	if err := s.rdb.SAdd(ctx, buyers, req.UserID).Err(); err != nil {
		return reservation{}, err
	}
	if err := s.rdb.HSet(ctx, order,
		"status", "reserved",
		"sku_id", req.SKUID,
		"user_id", req.UserID,
		"reserved_at", now,
	).Err(); err != nil {
		return reservation{}, err
	}
	return reservation{Result: resultOK, Status: "reserved", ReservedAt: now}, nil
}
