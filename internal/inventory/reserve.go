package inventory

import (
	"context"
	_ "embed"
	"fmt"
	"strconv"
	"time"

	"github.com/redis/go-redis/v9"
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
func stockKey(skuID string) string   { return "stock:" + skuID }
func buyersKey(skuID string) string  { return "buyers:" + skuID }
func orderKey(orderID string) string { return "order:" + orderID }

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
)

// ParseStrategy turns INVENTORY_STRATEGY into a Strategy. An unknown value is
// an error, so a typo cannot silently run a different experiment.
func ParseStrategy(s string) (Strategy, error) {
	switch st := Strategy(s); st {
	case StrategyLua, StrategyNaive:
		return st, nil
	}
	return "", fmt.Errorf("unknown INVENTORY_STRATEGY %q, want %q or %q", s, StrategyLua, StrategyNaive)
}

// reserveStock deducts stock for one order with the configured strategy.
// A non-nil error means Redis could not be reached or answered something
// unexpected; the caller cannot tell whether stock was deducted.
func (s *Service) reserveStock(ctx context.Context, req reserveRequest) (reservation, error) {
	now := time.Now().UnixMilli()
	if s.cfg.Strategy == StrategyNaive {
		return s.reserveNaive(ctx, req, now)
	}
	return s.reserveLua(ctx, req, now)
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
