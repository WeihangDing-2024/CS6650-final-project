package inventory

import (
	"context"
	_ "embed"
	"fmt"
	"strconv"
	"time"

	"github.com/redis/go-redis/v9"
)

// Results returned by reserve.lua.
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

// reservation is what reserve.lua answered.
type reservation struct {
	Result     string // one of the result* constants
	Status     string // "reserved"/"confirmed" for OK and ALREADY_RESERVED, else ""
	ReservedAt int64  // Unix ms the stock was deducted, for OK and ALREADY_RESERVED, else 0
}

// reserveStock runs reserve.lua for one order.
// A non-nil error means Redis could not be reached or answered something
// unexpected; the caller cannot tell whether stock was deducted.
func (s *Service) reserveStock(ctx context.Context, req reserveRequest) (reservation, error) {
	keys := []string{stockKey(req.SKUID), buyersKey(req.SKUID), orderKey(req.OrderID)}
	now := time.Now().UnixMilli()

	vals, err := reserveScript.Run(ctx, s.rdb, keys, req.SKUID, req.UserID, now).StringSlice()
	if err != nil {
		return reservation{}, err
	}
	if len(vals) != 3 {
		return reservation{}, fmt.Errorf("reserve.lua: unexpected reply %q", vals)
	}
	res := reservation{Result: vals[0], Status: vals[1]}
	if vals[2] != "" {
		if res.ReservedAt, err = strconv.ParseInt(vals[2], 10, 64); err != nil {
			return reservation{}, fmt.Errorf("reserve.lua: bad reserved_at %q", vals[2])
		}
	}
	return res, nil
}
