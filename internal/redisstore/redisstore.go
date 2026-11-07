// Package redisstore is the single source of truth for the Redis layout.
// Every service goes through these helpers instead of building key strings
// by hand, so a key rename happens in one place.
//
// Full description: docs/contracts/redis-schema.md
package redisstore

import (
	"context"
	_ "embed"
	"errors"
	"strconv"
	"time"

	"github.com/redis/go-redis/v9"
)

// ---- keys ----------------------------------------------------------------

// StockKey holds the remaining stock of one SKU (STRING, integer).
func StockKey(skuID string) string { return "stock:" + skuID }

// ReservedKey holds the order_ids that already took one unit (SET).
func ReservedKey(skuID string) string { return "reserved:" + skuID }

// BuyersKey holds the user_ids that already bought this SKU (SET), for the
// one-per-user purchase limit.
func BuyersKey(skuID string) string { return "buyers:" + skuID }

// OrderKey holds one order's current state (HASH).
func OrderKey(orderID string) string { return "order:" + orderID }

// IdemKey maps a client's Idempotency-Key to the order it created (STRING,
// expires). Scoped by user so two users can't collide on the same key.
func IdemKey(userID, idemKey string) string { return "idem:" + userID + ":" + idemKey }

// RateKey is one window of the global (RATE_LIMIT_MODE=redis) rate limiter
// (STRING counter, expires after 2 windows).
func RateKey(window string) string { return "ratelimit:" + window }

// IncrWindow increments a rate-limit window counter and sets its TTL, in one
// round trip.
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

// ---- order states ----------------------------------------------------------

// Status is the value of the "status" field in order:<order_id>.
type Status string

const (
	StatusPending   Status = "PENDING"   // Order API claimed the idempotency key; stock not touched yet
	StatusReserved  Status = "RESERVED"  // reserve.lua took one unit of stock
	StatusQueued    Status = "QUEUED"    // Inventory published OrderReserved to RabbitMQ  <- fan sees success here
	StatusConfirmed Status = "CONFIRMED" // Worker wrote the row to Postgres
	StatusRejected  Status = "REJECTED"  // sold out / limit / unknown sku (see "reason")
	StatusReleased  Status = "RELEASED"  // release.lua gave the unit back (MQ publish failed)
	StatusFailed    Status = "FAILED"    // Worker gave up (message went to the DLQ)
)

// Reserve results returned by reserve.lua.
const (
	ReserveOK              = "OK"
	ReserveAlreadyReserved = "ALREADY_RESERVED"
	ReserveLimitExceeded   = "LIMIT_EXCEEDED"
	ReserveSKUNotFound     = "SKU_NOT_FOUND"
	ReserveSoldOut         = "SOLD_OUT"
)

// Order is the decoded order:<order_id> hash.
type Order struct {
	OrderID   string `json:"order_id"`
	SKUID     string `json:"sku_id"`
	UserID    string `json:"user_id"`
	Status    Status `json:"status"`
	Reason    string `json:"reason,omitempty"`
	ReqHash   string `json:"-"`
	CreatedAt int64  `json:"created_at"` // unix ms
	UpdatedAt int64  `json:"updated_at"` // unix ms
}

// ---- scripts ---------------------------------------------------------------

var (
	//go:embed lua/claim.lua
	claimSrc string
	//go:embed lua/reserve.lua
	reserveSrc string
	//go:embed lua/release.lua
	releaseSrc string

	// redis.Script sends EVALSHA first and falls back to EVAL, so the script
	// body only crosses the network once per Redis restart.
	claimScript   = redis.NewScript(claimSrc)
	reserveScript = redis.NewScript(reserveSrc)
	releaseScript = redis.NewScript(releaseSrc)
)

// Store wraps a Redis client with the project's operations.
type Store struct{ RDB *redis.Client }

func New(rdb *redis.Client) *Store { return &Store{RDB: rdb} }

func nowMs() int64 { return time.Now().UnixMilli() }

// Claim is the Order API's idempotency check. If (userID, idemKey) is new it
// stores newOrderID and creates order:<newOrderID> as PENDING, returning
// (newOrderID, true). If the key was used before it returns the original
// order_id and false. Both happen in one atomic Lua call.
func (s *Store) Claim(ctx context.Context, userID, idemKey, newOrderID, skuID, reqHash string, ttl time.Duration) (string, bool, error) {
	res, err := claimScript.Run(ctx, s.RDB,
		[]string{IdemKey(userID, idemKey), OrderKey(newOrderID)},
		newOrderID, skuID, userID, reqHash, nowMs(), int(ttl.Seconds()),
	).Slice()
	if err != nil {
		return "", false, err
	}
	if len(res) != 2 {
		return "", false, errors.New("claim.lua: unexpected reply")
	}
	isNew, _ := res[0].(int64)
	orderID, _ := res[1].(string)
	return orderID, isNew == 1, nil
}

// Warmup opens a connection and loads the Lua scripts into Redis' script
// cache. Call it at startup: otherwise the first request pays for a new TCP
// connection plus an EVALSHA -> NOSCRIPT -> EVAL round trip and can blow
// through a tight per-request timeout.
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

// GetOrder reads order:<orderID>. found is false if the key does not exist.
func (s *Store) GetOrder(ctx context.Context, orderID string) (Order, bool, error) {
	m, err := s.RDB.HGetAll(ctx, OrderKey(orderID)).Result()
	if err != nil || len(m) == 0 {
		return Order{}, false, err
	}
	created, _ := strconv.ParseInt(m["created_at"], 10, 64)
	updated, _ := strconv.ParseInt(m["updated_at"], 10, 64)
	return Order{
		OrderID:   m["order_id"],
		SKUID:     m["sku_id"],
		UserID:    m["user_id"],
		Status:    Status(m["status"]),
		Reason:    m["reason"],
		ReqHash:   m["req_hash"],
		CreatedAt: created,
		UpdatedAt: updated,
	}, true, nil
}

// SetStatus updates an order's status (and optional reason).
func (s *Store) SetStatus(ctx context.Context, orderID string, st Status, reason string) error {
	fields := []any{"status", string(st), "updated_at", nowMs()}
	if reason != "" {
		fields = append(fields, "reason", reason)
	}
	return s.RDB.HSet(ctx, OrderKey(orderID), fields...).Err()
}

// Reserve runs reserve.lua (Inventory). Returns one of the Reserve* constants.
func (s *Store) Reserve(ctx context.Context, orderID, skuID, userID string) (string, error) {
	return reserveScript.Run(ctx, s.RDB,
		[]string{StockKey(skuID), ReservedKey(skuID), BuyersKey(skuID), OrderKey(orderID)},
		orderID, userID, nowMs(),
	).Text()
}

// Release runs release.lua (Inventory, after a failed MQ publish).
// Returns "RELEASED" or "NOT_RESERVED".
func (s *Store) Release(ctx context.Context, orderID, skuID, userID string) (string, error) {
	return releaseScript.Run(ctx, s.RDB,
		[]string{StockKey(skuID), ReservedKey(skuID), BuyersKey(skuID), OrderKey(orderID)},
		orderID, userID, nowMs(),
	).Text()
}

// Seed resets one SKU before a sale: stock = n, no reservations, no buyers.
func (s *Store) Seed(ctx context.Context, skuID string, n int) error {
	_, err := s.RDB.TxPipelined(ctx, func(p redis.Pipeliner) error {
		p.Set(ctx, StockKey(skuID), n, 0)
		p.Del(ctx, ReservedKey(skuID), BuyersKey(skuID))
		return nil
	})
	return err
}

// Invariant is the oversell check: for every SKU,
//
//	stock + |reserved| == initial stock   and   |reserved| == |buyers|
//
// An oversell shows up as stock < 0 or reserved > initial.
type Invariant struct {
	Stock    int64 `json:"stock"`
	Reserved int64 `json:"reserved"`
	Buyers   int64 `json:"buyers"`
}

func (s *Store) Check(ctx context.Context, skuID string) (Invariant, error) {
	var stock *redis.StringCmd
	var reserved, buyers *redis.IntCmd
	_, err := s.RDB.Pipelined(ctx, func(p redis.Pipeliner) error {
		stock = p.Get(ctx, StockKey(skuID))
		reserved = p.SCard(ctx, ReservedKey(skuID))
		buyers = p.SCard(ctx, BuyersKey(skuID))
		return nil
	})
	if err != nil && !errors.Is(err, redis.Nil) {
		return Invariant{}, err
	}
	n, _ := stock.Int64()
	return Invariant{Stock: n, Reserved: reserved.Val(), Buyers: buyers.Val()}, nil
}
