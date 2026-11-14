// Package worker consumes OrderReserved messages, writes the order to Postgres
// and marks order:{order_id} confirmed in Redis.
// Contract: design_docs/mq-contract.md. Schema: design_docs/postgres-schema.md.
package worker

import (
	"encoding/json"
	"errors"
	"fmt"

	"github.com/google/uuid"
)

// OrderReserved is the message body Inventory publishes (mq-contract.md).
type OrderReserved struct {
	OrderID    string
	UserID     string
	SkuID      string
	ReservedAt int64 // Unix ms
}

// ErrMalformed marks a message that can never be processed: it goes to the DLQ.
var ErrMalformed = errors.New("malformed message")

// ParseOrderReserved decodes and validates a message body. Any problem is
// wrapped in ErrMalformed.
func ParseOrderReserved(body []byte) (OrderReserved, error) {
	var raw struct {
		OrderID    *string         `json:"order_id"`
		UserID     *string         `json:"user_id"`
		SkuID      *string         `json:"sku_id"`
		ReservedAt json.RawMessage `json:"reserved_at"`
	}
	if err := json.Unmarshal(body, &raw); err != nil {
		return OrderReserved{}, fmt.Errorf("%w: bad json: %v", ErrMalformed, err)
	}
	switch {
	case raw.OrderID == nil, raw.UserID == nil, raw.SkuID == nil, raw.ReservedAt == nil:
		return OrderReserved{}, fmt.Errorf("%w: missing field", ErrMalformed)
	case *raw.UserID == "", *raw.SkuID == "":
		return OrderReserved{}, fmt.Errorf("%w: empty user_id or sku_id", ErrMalformed)
	}
	if _, err := uuid.Parse(*raw.OrderID); err != nil {
		return OrderReserved{}, fmt.Errorf("%w: order_id is not a UUID", ErrMalformed)
	}
	// Unmarshal into int64 rejects strings ("1") and fractions (1.5).
	var ms int64
	if err := json.Unmarshal(raw.ReservedAt, &ms); err != nil || ms <= 0 {
		return OrderReserved{}, fmt.Errorf("%w: reserved_at is not a positive integer", ErrMalformed)
	}
	return OrderReserved{OrderID: *raw.OrderID, UserID: *raw.UserID, SkuID: *raw.SkuID, ReservedAt: ms}, nil
}
