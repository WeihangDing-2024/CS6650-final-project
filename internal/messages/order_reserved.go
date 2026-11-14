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
// Format still to be confirmed with C (design_docs/to-discuss.md, C1 and C2).
type OrderReserved struct {
	OrderID    string `json:"order_id"`
	SKUID      string `json:"sku_id"`
	UserID     string `json:"user_id"`
	Quantity   int    `json:"quantity"`    // always 1 for now
	RequestID  string `json:"request_id"`  // for tracing, may be empty
	ReservedAt int64  `json:"reserved_at"` // Unix ms, same as reserved_at in Redis order:{order_id}
}
