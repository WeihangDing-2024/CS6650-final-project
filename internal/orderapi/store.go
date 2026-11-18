// store.go: the Order API's Redis access -- its own keys (idem:, ratelimit:)
// and a read-only view of Inventory's order: key.
//
//   - A's keys:  design_docs/order-api-redis-keys.md
//   - B's keys (stock:, buyers:, order:): design_docs/redis-keys.md
package orderapi

import (
	"context"
	_ "embed"
	"errors"
	"time"

	"github.com/redis/go-redis/v9"
)

// ---- keys ------------------------------------------------------------------

// IdemKey: what one Idempotency-Key is bound to (HASH, expires). Scoped by
// user so two users' clients can't collide on the same key.
func IdemKey(userID, idemKey string) string { return "idem:" + userID + ":" + idemKey }

// RateKey: one window of the global (RATE_LIMIT_MODE=redis) rate limiter.
func RateKey(window string) string { return "ratelimit:" + window }

// OrderKey: Inventory's order record (HASH, owner B). The Order API only
// reads its "status" field.
func OrderKey(orderID string) string { return "order:" + orderID }

// ---- order status (field "status" of order:<order_id>, owner B) -------------

type Status string

const (
	StatusNone      Status = ""          // key missing: Inventory never reserved it
	StatusReserved  Status = "reserved"  // stock taken; MQ published or being published
	StatusReleased  Status = "released"  // MQ publish failed, stock given back
	StatusConfirmed Status = "confirmed" // Worker wrote the row to Postgres
)

// ---- scripts ---------------------------------------------------------------

//go:embed lua/claim.lua
var claimSrc string

// redis.Script sends EVALSHA and falls back to EVAL on NOSCRIPT.
var claimScript = redis.NewScript(claimSrc)

type Store struct{ RDB *redis.Client }

// NewStore wraps a Redis client.
func NewStore(rdb *redis.Client) *Store { return &Store{RDB: rdb} }

// Warmup opens a connection and loads claim.lua into Redis' script cache.
// Without it the first request pays for a new TCP connection plus an
// EVALSHA -> NOSCRIPT -> EVAL round trip (measured 357 ms locally), which
// blows through a 200 ms request timeout.
func (s *Store) Warmup(ctx context.Context) error {
	if err := s.RDB.Ping(ctx).Err(); err != nil {
		return err
	}
	if err := claimScript.Load(ctx, s.RDB).Err(); err != nil {
		return err
	}
	return rememberScript.Load(ctx, s.RDB).Err()
}

// ---- idempotency -----------------------------------------------------------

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

// rememberScript sets the result only if the record still exists. A plain HSET
// on a record that expired in the meantime would recreate it without a TTL.
var rememberScript = redis.NewScript(`
if redis.call('EXISTS', KEYS[1]) == 1 then
  redis.call('HSET', KEYS[1], 'result', ARGV[1])
end
return 0`)

// RememberResult stores a final rejection on the key so a retry is answered
// without calling Inventory again.
func (s *Store) RememberResult(ctx context.Context, userID, idemKey, errorCode string) error {
	return rememberScript.Run(ctx, s.RDB, []string{IdemKey(userID, idemKey)}, errorCode).Err()
}

// ---- Inventory's order record (read only) -----------------------------------

// OrderStatus reads HGET order:<orderID> status. StatusNone if missing.
func (s *Store) OrderStatus(ctx context.Context, orderID string) (Status, error) {
	v, err := s.RDB.HGet(ctx, OrderKey(orderID), "status").Result()
	if errors.Is(err, redis.Nil) {
		return StatusNone, nil
	}
	return Status(v), err
}

// ---- rate limiting -----------------------------------------------------------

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
