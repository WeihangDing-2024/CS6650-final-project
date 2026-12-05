// Package worker consumes OrderReserved messages, writes the order to Postgres
// and marks order:{order_id} confirmed in Redis.
// Contract: design_docs/mq-contract.md. Schema: design_docs/postgres-schema.md.
package worker

import (
	"encoding/json"
	"errors"
	"fmt"

	"github.com/google/uuid"

	"flashsale/internal/messages"
)

// ErrMalformed marks a message that can never be processed: it goes to the DLQ.
var ErrMalformed = errors.New("malformed message")

// ParseOrderReserved decodes a message body into the definition shared with
// Inventory (internal/messages) and applies the Worker's own checks. Any
// problem is wrapped in ErrMalformed.
//
// A missing field decodes to "" or 0, which the checks below refuse, so missing
// and empty are treated alike. Decoding into an integer field refuses strings
// ("1") and fractions (1.5).
func ParseOrderReserved(body []byte) (messages.OrderReserved, error) {
	var m messages.OrderReserved
	if err := json.Unmarshal(body, &m); err != nil {
		return messages.OrderReserved{}, fmt.Errorf("%w: bad json: %v", ErrMalformed, err)
	}
	if m.UserID == "" || m.SKUID == "" {
		return messages.OrderReserved{}, fmt.Errorf("%w: missing or empty user_id or sku_id", ErrMalformed)
	}
	if _, err := uuid.Parse(m.OrderID); err != nil {
		return messages.OrderReserved{}, fmt.Errorf("%w: order_id is not a UUID", ErrMalformed)
	}
	if m.ReservedAt <= 0 {
		return messages.OrderReserved{}, fmt.Errorf("%w: reserved_at is not a positive integer", ErrMalformed)
	}
	// One message becomes one row in orders, which stands for one unit of
	// stock. Any other quantity would make the database disagree with the
	// stock count, so it is refused instead of written as one unit.
	if m.Quantity != 1 {
		return messages.OrderReserved{}, fmt.Errorf("%w: quantity is %d, want 1", ErrMalformed, m.Quantity)
	}
	return m, nil
}

// orderIDOf reads order_id out of a body for a log line, whether or not the
// rest of the message is valid: tracing is by order_id, and the lines that
// report a refused or requeued message have no parsed message to take it from.
// "" when the body is not JSON or has no order_id.
func orderIDOf(body []byte) string {
	var m struct {
		OrderID string `json:"order_id"`
	}
	_ = json.Unmarshal(body, &m)
	return m.OrderID
}
