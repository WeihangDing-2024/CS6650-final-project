// store.go: the Worker's two writes, Postgres first, then Redis.
package worker

import (
	"context"
	"errors"
	"strings"

	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/redis/go-redis/v9"

	"flashsale/internal/messages"
)

// ErrPermanent marks an error that retrying will not fix (e.g. a constraint
// violation): the message goes to the DLQ.
var ErrPermanent = errors.New("permanent error")

// insertOrderSQL: postgres-schema.md, "Worker 怎么写". ON CONFLICT (order_id)
// only skips a duplicate message; violating orders_one_per_user_per_sku still errors.
const insertOrderSQL = `INSERT INTO orders (order_id, user_id, sku_id, reserved_at)
VALUES ($1, $2, $3, to_timestamp($4::bigint / 1000.0))
ON CONFLICT (order_id) DO NOTHING`

// PostgresOrders writes confirmed orders.
type PostgresOrders struct{ Pool *pgxpool.Pool }

// InsertOrder returns inserted=false when the order_id is already there
// (duplicate message). Integrity / bad-data errors are wrapped in ErrPermanent;
// everything else (connection, timeout) is left as is and treated as transient.
func (p *PostgresOrders) InsertOrder(ctx context.Context, m messages.OrderReserved) (bool, error) {
	tag, err := p.Pool.Exec(ctx, insertOrderSQL, m.OrderID, m.UserID, m.SKUID, m.ReservedAt)
	if err != nil {
		var pgErr *pgconn.PgError
		// SQLSTATE class 23 = integrity constraint violation, 22 = data exception.
		if errors.As(err, &pgErr) && (strings.HasPrefix(pgErr.Code, "23") || strings.HasPrefix(pgErr.Code, "22")) {
			return false, errors.Join(ErrPermanent, err)
		}
		return false, err
	}
	return tag.RowsAffected() == 1, nil
}

// confirmScript sets status=confirmed only if order:{order_id} exists, so a
// message without an Inventory record never creates a half-filled hash.
// Only the status field changes (HSET, never SET): design-decisions.md R4.
var confirmScript = redis.NewScript(`
if redis.call('EXISTS', KEYS[1]) == 0 then
  return 0
end
redis.call('HSET', KEYS[1], 'status', 'confirmed')
return 1`)

// RedisStatus updates order:{order_id}.
type RedisStatus struct{ RDB *redis.Client }

// OrderKey: Inventory's order record (design_docs/redis-keys.md).
func OrderKey(orderID string) string { return "order:" + orderID }

// Confirm returns existed=false when the key is missing (nothing written).
func (r *RedisStatus) Confirm(ctx context.Context, orderID string) (bool, error) {
	n, err := confirmScript.Run(ctx, r.RDB, []string{OrderKey(orderID)}).Int()
	return n == 1, err
}
