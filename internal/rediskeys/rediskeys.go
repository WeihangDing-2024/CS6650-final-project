// Package rediskeys holds the Redis key names and the order status values the
// three services share, so each is written once. Conventions only: no logic,
// and nothing here changes who may write which key.
//
// What the keys hold and who writes them:
//   - stock:, buyers:, order: (Inventory's): design_docs/redis-keys.md
//   - idem:, inflight:, ratelimit: (the Order API's): design_docs/order-api-redis-keys.md
//
// Lua scripts cannot use this package. The status strings written inside them
// follow design_docs/redis-keys.md and are kept the same by tests.
package rediskeys

// Inventory's keys. The Worker also sets the status field of order:{order_id};
// the Order API only reads it.
func Stock(skuID string) string   { return "stock:" + skuID }   // String (int): remaining stock
func Buyers(skuID string) string  { return "buyers:" + skuID }  // Set: user_ids that bought this sku
func Order(orderID string) string { return "order:" + orderID } // Hash: status, sku_id, user_id, reserved_at

// The Order API's keys.
func Idem(userID, idemKey string) string     { return "idem:" + userID + ":" + idemKey }     // Hash: what one Idempotency-Key is bound to
func Inflight(userID, idemKey string) string { return "inflight:" + userID + ":" + idemKey } // String: in-flight lock for that key
func Rate(window string) string              { return "ratelimit:" + window }                // String (int): one window of the global rate limiter

// The status field of order:{order_id} and its values.
const (
	FieldStatus     = "status"
	StatusReserved  = "reserved"  // Inventory: stock deducted
	StatusReleased  = "released"  // Inventory: stock given back after a failed publish
	StatusConfirmed = "confirmed" // Worker: order written to Postgres
)
