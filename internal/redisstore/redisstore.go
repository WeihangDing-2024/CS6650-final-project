// Package redisstore is the one place that knows Redis key names and runs the
// Lua scripts, so every service agrees on the layout.
//
// Ownership (who defines each key):
//   - B (Inventory): stock:, buyers:, order:   -> design_docs/redis-keys.md
//   - A (Order API): idem:, ratelimit:         -> design_docs/order-api-redis-keys.md
package redisstore

import (
	"context"
	_ "embed"
	"errors"
	"fmt"
	"time"

	"github.com/redis/go-redis/v9"
)

// ---- keys owned by B (design_docs/redis-keys.md) ----------------------------

// StockKey: remaining stock of one sku (STRING, integer). Written by seed.
func StockKey(skuID string) string { return "stock:" + skuID }

// BuyersKey: user_ids that bought this sku (SET), for the one-per-user limit.
func BuyersKey(skuID string) string { return "buyers:" + skuID }

// OrderKey: one order's status (STRING). Missing = never processed.
func OrderKey(orderID string) string { return "order:" + orderID }

// ---- keys owned by A (design_docs/order-api-redis-keys.md) ------------------

// IdemKey: what one Idempotency-Key is bound to (HASH, expires). Scoped by
// user so two users' clients can't collide on the same key.
func IdemKey(userID, idemKey string) string { return "idem:" + userID + ":" + idemKey }

// RateKey: one window of the global (RATE_LIMIT_MODE=redis) rate limiter.
func RateKey(window string) string { return "ratelimit:" + window }

// ---- order status (value of order:<order_id>) ------------------------------

type Status string

const (
	StatusNone      Status = ""          // key missing: never reserved
	StatusReserved  Status = "reserved"  // stock taken; MQ published or being published
	StatusReleased  Status = "released"  // MQ publish failed, stock given back
	StatusConfirmed Status = "confirmed" // Worker wrote the row to Postgres
)

// reserve.lua results.
const (
	ReserveOK              = "OK"
	ReserveAlreadyReserved = "ALREADY_RESERVED"
	ReserveLimitExceeded   = "LIMIT_EXCEEDED"
	ReserveSKUNotFound     = "SKU_NOT_FOUND"
	ReserveSoldOut         = "SOLD_OUT"
)

// ---- scripts ---------------------------------------------------------------

var (
	//go:embed lua/claim.lua
	claimSrc string
	//go:embed lua/reserve.lua
	reserveSrc string
	//go:embed lua/release.lua
	releaseSrc string

	// redis.Script sends EVALSHA and falls back to EVAL on NOSCRIPT.
	claimScript   = redis.NewScript(claimSrc)
	reserveScript = redis.NewScript(reserveSrc)
	releaseScript = redis.NewScript(releaseSrc)
)

type Store struct{ RDB *redis.Client }

func New(rdb *redis.Client) *Store { return &Store{RDB: rdb} }

// Warmup opens a connection and loads the Lua scripts into Redis' script
// cache. Without it the first request pays for a new TCP connection plus an
// EVALSHA -> NOSCRIPT -> EVAL round trip (measured 357 ms locally), which
// blows through a 200 ms request timeout.
func (s *Store) Warmup(ctx context.Context) error {
	if err := s.RDB.Ping(ctx).Err(); err != nil {
		return err
	}
	for _, sc := range []*redis.Script{claimScript, reserveScript, releaseScript} {
		if err := sc.Load(ctx, s.RDB).Err(); err != nil {
			return err
		}
	}
	return nil
}

// ---- Order API (A) ---------------------------------------------------------

// Claim is what an idempotency key is bound to.
type Claim struct {
	OrderID string
	IsNew   bool   // true: this request is the first to use the key
	ReqHash string // fingerprint of the first request's body
	Result  string // remembered rejection error_code, "" if none
}

// ClaimKey binds (userID, idemKey) to candidateID if the key is new;
// otherwise returns what the key was bound to before. One atomic call.
func (s *Store) ClaimKey(ctx context.Context, userID, idemKey, candidateID, reqHash string, ttl time.Duration) (Claim, error) {
	res, err := claimScript.Run(ctx, s.RDB,
		[]string{IdemKey(userID, idemKey)},
		candidateID, reqHash, time.Now().UnixMilli(), int(ttl.Seconds()),
	).Slice()
	if err != nil {
		return Claim{}, err
	}
	if len(res) != 4 {
		return Claim{}, errors.New("claim.lua: unexpected reply")
	}
	isNew, _ := res[0].(int64)
	c := Claim{IsNew: isNew == 1}
	c.OrderID, _ = res[1].(string)
	c.ReqHash, _ = res[2].(string)
	c.Result, _ = res[3].(string)
	return c, nil
}

// RememberResult stores a final rejection on the key so a retry is answered
// without calling Inventory again.
func (s *Store) RememberResult(ctx context.Context, userID, idemKey, errorCode string) error {
	return s.RDB.HSet(ctx, IdemKey(userID, idemKey), "result", errorCode).Err()
}

// OrderStatus reads order:<orderID>. StatusNone if the key does not exist.
func (s *Store) OrderStatus(ctx context.Context, orderID string) (Status, error) {
	v, err := s.RDB.Get(ctx, OrderKey(orderID)).Result()
	if errors.Is(err, redis.Nil) {
		return StatusNone, nil
	}
	return Status(v), err
}

// IncrWindow increments a rate-limit window and sets its TTL, in one round trip.
func (s *Store) IncrWindow(ctx context.Context, key string, ttl time.Duration) (int64, error) {
	var incr *redis.IntCmd
	_, err := s.RDB.Pipelined(ctx, func(p redis.Pipeliner) error {
		incr = p.Incr(ctx, key)
		p.Expire(ctx, key, ttl)
		return nil
	})
	if err != nil {
		return 0, err
	}
	return incr.Val(), nil
}

// ---- Inventory (B) ---------------------------------------------------------

// Reserve runs reserve.lua. Returns one of the Reserve* results and the
// order's status after the call ("reserved"/"confirmed" when it succeeded or
// was already reserved).
func (s *Store) Reserve(ctx context.Context, orderID, skuID, userID string) (string, Status, error) {
	res, err := reserveScript.Run(ctx, s.RDB,
		[]string{StockKey(skuID), BuyersKey(skuID), OrderKey(orderID)}, userID,
	).StringSlice()
	if err != nil {
		return "", "", err
	}
	if len(res) != 2 {
		return "", "", fmt.Errorf("reserve.lua: unexpected reply %v", res)
	}
	return res[0], Status(res[1]), nil
}

// Release runs release.lua. Only after an explicit MQ publish failure.
// Returns "RELEASED" or "NOT_RESERVED".
func (s *Store) Release(ctx context.Context, orderID, skuID, userID string) (string, error) {
	return releaseScript.Run(ctx, s.RDB,
		[]string{StockKey(skuID), BuyersKey(skuID), OrderKey(orderID)}, userID,
	).Text()
}

// SetStatus sets order:<orderID> (the Worker uses it for "confirmed").
func (s *Store) SetStatus(ctx context.Context, orderID string, st Status) error {
	return s.RDB.Set(ctx, OrderKey(orderID), string(st), 0).Err()
}

// Seed sets one sku's stock and clears its buyers. For tests and the stub;
// real experiment runs use `make seed` (scripts/seed.py).
func (s *Store) Seed(ctx context.Context, skuID string, n int) error {
	_, err := s.RDB.TxPipelined(ctx, func(p redis.Pipeliner) error {
		p.Set(ctx, StockKey(skuID), n, 0)
		p.Del(ctx, BuyersKey(skuID))
		return nil
	})
	return err
}

// Invariant is the oversell check. Each successful reserve adds exactly one
// buyer and takes exactly one unit, and release undoes both, so at all times
//
//	stock + buyers == initial stock,   stock >= 0
type Invariant struct {
	Stock  int64 `json:"stock"`
	Buyers int64 `json:"buyers"`
}

func (s *Store) Check(ctx context.Context, skuID string) (Invariant, error) {
	var stock *redis.StringCmd
	var buyers *redis.IntCmd
	_, err := s.RDB.Pipelined(ctx, func(p redis.Pipeliner) error {
		stock = p.Get(ctx, StockKey(skuID))
		buyers = p.SCard(ctx, BuyersKey(skuID))
		return nil
	})
	if err != nil && !errors.Is(err, redis.Nil) {
		return Invariant{}, err
	}
	n, _ := stock.Int64()
	return Invariant{Stock: n, Buyers: buyers.Val()}, nil
}
