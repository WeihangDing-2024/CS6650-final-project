// Package messages defines the RabbitMQ messages shared between services, so
// the publisher (Inventory) and the consumer (Worker) use one definition.
package messages

// Where OrderReserved goes. Both are declared in infra/rabbitmq/definitions.json.
const (
	Exchange                = "orders"         // direct exchange
	RoutingKeyOrderReserved = "order.reserved" // bound to queue order.reserved
)

// OrderReserved is published by Inventory after stock is deducted in Redis, and
// consumed by the Worker, which writes the order to Postgres.
//
// Delivery is at-least-once: the same order_id can arrive more than once, so
// the consumer must dedupe on OrderID. The AMQP message_id is set to OrderID.
// Body fields agreed with C on 2026-11-15: order_id, sku_id, user_id, quantity,
// reserved_at. No request id (dropped team-wide).
type OrderReserved struct {
	OrderID    string `json:"order_id"`
	SKUID      string `json:"sku_id"`
	UserID     string `json:"user_id"`
	Quantity   int    `json:"quantity"`    // always 1 for now
	ReservedAt int64  `json:"reserved_at"` // Unix ms, same as reserved_at in Redis order:{order_id}
}
