package inventory

import (
	"context"
	_ "embed"
	"fmt"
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

// reserveStock runs reserve.lua for one order.
// It returns the script's result (one of the result* constants) and the
// order's status ("reserved"/"confirmed", or "" when nothing was reserved).
// A non-nil error means Redis could not be reached or answered something
// unexpected; the caller cannot tell whether stock was deducted.
func (s *Service) reserveStock(ctx context.Context, req reserveRequest) (result, status string, err error) {
	keys := []string{stockKey(req.SKUID), buyersKey(req.SKUID), orderKey(req.OrderID)}
	now := time.Now().UnixMilli()

	vals, err := reserveScript.Run(ctx, s.rdb, keys, req.SKUID, req.UserID, now).StringSlice()
	if err != nil {
		return "", "", err
	}
	if len(vals) != 2 {
		return "", "", fmt.Errorf("reserve.lua: unexpected reply %q", vals)
	}
	return vals[0], vals[1], nil
}
