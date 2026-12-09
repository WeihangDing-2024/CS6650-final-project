package inventory

import (
	"context"
	_ "embed"
	"fmt"
	"slices"
	"strconv"
	"time"

	"github.com/redis/go-redis/v9"

	"flashsale/internal/rediskeys"
)

// Results of a reservation attempt (returned by reserve.lua, and by naive.go
// with the same meaning).
const (
	resultOK              = "OK"
	resultAlreadyReserved = "ALREADY_RESERVED"
	resultLimitExceeded   = "LIMIT_EXCEEDED"
	resultSKUNotFound     = "SKU_NOT_FOUND"
	resultSoldOut         = "SOLD_OUT"
)

// Key names, see design_docs/redis-keys.md.
func stockKey(skuID string) string   { return rediskeys.Stock(skuID) }
func buyersKey(skuID string) string  { return rediskeys.Buyers(skuID) }
func orderKey(orderID string) string { return rediskeys.Order(orderID) }

//go:embed lua/reserve.lua
var reserveSrc string

// reserveScript is loaded into Redis once and then called by its SHA
// (EVALSHA); go-redis falls back to EVAL if Redis doesn't have it yet.
var reserveScript = redis.NewScript(reserveSrc)

// reservation is the outcome of reserveStock, whichever strategy ran.
type reservation struct {
	Result     string // one of the result* constants
	Status     string // "reserved"/"confirmed" for OK and ALREADY_RESERVED, else ""
	ReservedAt int64  // Unix ms the stock was deducted, for OK and ALREADY_RESERVED, else 0
}

// Strategy selects how stock is deducted (env INVENTORY_STRATEGY). Both give
// the same results; they differ only in whether the steps are atomic.
type Strategy string

const (
	// StrategyLua runs reserve.lua: all checks and writes in one atomic script.
	// Never oversells. The default.
	StrategyLua Strategy = "lua"
	// StrategyNaive runs the same steps as separate Redis commands (naive.go).
	// Oversells under concurrency; it is the baseline of the stock-deduction
	// experiment, not for real use.
	StrategyNaive Strategy = "naive"
	// StrategyDBLock keeps the stock count in Postgres and deducts it under a
	// row lock (SELECT ... FOR UPDATE). See db.go and postgres.go.
	StrategyDBLock Strategy = "db-lock"
	// StrategyDBOptimistic keeps the stock count in Postgres and deducts it with
	// a version check, retrying on conflict.
	StrategyDBOptimistic Strategy = "db-optimistic"
)

// UsesPostgres reports whether the strategy keeps the stock count in Postgres
// (inventory.stock) instead of Redis (stock:{sku_id}).
func (s Strategy) UsesPostgres() bool {
	return s == StrategyDBLock || s == StrategyDBOptimistic
}

// ParseStrategy turns INVENTORY_STRATEGY into a Strategy. An unknown value is
// an error, so a typo cannot silently run a different experiment.
func ParseStrategy(s string) (Strategy, error) {
	switch st := Strategy(s); st {
	case StrategyLua, StrategyNaive, StrategyDBLock, StrategyDBOptimistic:
		return st, nil
	}
	return "", fmt.Errorf("unknown INVENTORY_STRATEGY %q, want one of %q, %q, %q, %q",
		s, StrategyLua, StrategyNaive, StrategyDBLock, StrategyDBOptimistic)
}

// reserveStock deducts stock for one order with the configured strategy.
// A non-nil error means Redis could not be reached or answered something
// unexpected; the caller cannot tell whether stock was deducted.
func (s *Service) reserveStock(ctx context.Context, req reserveRequest) (reservation, error) {
	now := time.Now().UnixMilli()
	switch {
	case s.cfg.Strategy == StrategyNaive:
		return s.reserveNaive(ctx, req, now)
	case s.cfg.Strategy.UsesPostgres():
		return s.reserveDB(ctx, req, now)
	default:
		return s.reserveLua(ctx, req, now)
	}
}

// reserveLua runs reserve.lua.
func (s *Service) reserveLua(ctx context.Context, req reserveRequest, now int64) (reservation, error) {
	keys := []string{stockKey(req.SKUID), buyersKey(req.SKUID), orderKey(req.OrderID)}
	vals, err := reserveScript.Run(ctx, s.rdb, keys, req.SKUID, req.UserID, now).StringSlice()
	if err != nil {
		return reservation{}, err
	}
	if len(vals) != 3 {
		return reservation{}, fmt.Errorf("reserve.lua: unexpected reply %q", vals)
	}
	reservedAt, err := parseReservedAt(vals[2])
	if err != nil {
		return reservation{}, err
	}
	return reservation{Result: vals[0], Status: vals[1], ReservedAt: reservedAt}, nil
}

// checkAlreadyReserved is step 1 of the strategies that do not use reserve.lua:
// was stock already deducted for this order (a retry)? If so, done is true and
// res is the ALREADY_RESERVED answer; nothing is changed either way.
func (s *Service) checkAlreadyReserved(ctx context.Context, orderID string) (res reservation, done bool, err error) {
	vals, err := s.rdb.HMGet(ctx, orderKey(orderID), "status", "reserved_at").Result()
	if err != nil {
		return reservation{}, false, err
	}
	status, _ := vals[0].(string) // nil when the key or field is missing
	if status != "reserved" && status != "confirmed" {
		return reservation{}, false, nil
	}
	at, _ := vals[1].(string)
	reservedAt, err := parseReservedAt(at)
	if err != nil {
		return reservation{}, false, err
	}
	return reservation{Result: resultAlreadyReserved, Status: status, ReservedAt: reservedAt}, true, nil
}

// orderIs reports whether order:{order_id} has one of the given statuses and
// belongs to this request's sku and user. Used after a write whose reply was
// lost (the command may or may not have run) to see what actually happened.
// Pass every status the order can have reached since the write: while this
// request waited for the reply, a retry and the Worker may have moved it on
// (reserved -> confirmed, #31).
func (s *Service) orderIs(ctx context.Context, req reserveRequest, statuses ...string) (bool, error) {
	vals, err := s.rdb.HMGet(ctx, orderKey(req.OrderID), "status", "sku_id", "user_id").Result()
	if err != nil {
		return false, err
	}
	got, _ := vals[0].(string) // nil when the key or field is missing
	sku, _ := vals[1].(string)
	user, _ := vals[2].(string)
	return slices.Contains(statuses, got) && sku == req.SKUID && user == req.UserID, nil
}

// parseReservedAt parses reserved_at as stored in order:{order_id}; "" is 0.
func parseReservedAt(v string) (int64, error) {
	if v == "" {
		return 0, nil
	}
	n, err := strconv.ParseInt(v, 10, 64)
	if err != nil {
		return 0, fmt.Errorf("bad reserved_at %q", v)
	}
	return n, nil
}
