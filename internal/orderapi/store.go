// store.go: the Order API's Redis access. In week 1 that is a single read:
// the status field of Inventory's order:{order_id} hash, for GET /orders/{id}.
// Key layout: design_docs/redis-keys.md (B) and design_docs/order-api-redis-keys.md (A).
package orderapi

import (
	"context"
	"errors"

	"github.com/redis/go-redis/v9"
)

// OrderKey: Inventory's order record (HASH, owner B). The Order API only
// reads its "status" field.
func OrderKey(orderID string) string { return "order:" + orderID }

// Status is the status field of order:{order_id} (owner B).
type Status string

const (
	StatusNone      Status = ""          // key missing: Inventory never reserved it
	StatusReserved  Status = "reserved"  // stock taken; MQ published or being published
	StatusReleased  Status = "released"  // MQ publish failed, stock given back
	StatusConfirmed Status = "confirmed" // Worker wrote the row to Postgres
)

type Store struct{ RDB *redis.Client }

// NewStore wraps a Redis client.
func NewStore(rdb *redis.Client) *Store { return &Store{RDB: rdb} }

// OrderStatus reads HGET order:{orderID} status. StatusNone if missing.
func (s *Store) OrderStatus(ctx context.Context, orderID string) (Status, error) {
	v, err := s.RDB.HGet(ctx, OrderKey(orderID), "status").Result()
	if errors.Is(err, redis.Nil) {
		return StatusNone, nil
	}
	return Status(v), err
}
