package orderapi

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"net/http"

	"flashsale/internal/platform"
)

// Inventory error codes (design_docs/inventory-api.md).
const (
	CodeSoldOut          = "SOLD_OUT"          // 409
	CodeLimitExceeded    = "LIMIT_EXCEEDED"    // 409
	CodeSKUNotFound      = "SKU_NOT_FOUND"     // 404
	CodeMQUnavailable    = "MQ_UNAVAILABLE"    // 503, rolled back
	CodeMQTimeout        = "MQ_TIMEOUT"        // 503, NOT rolled back
	CodeRedisUnavailable = "REDIS_UNAVAILABLE" // 503
)

// ReserveRequest is the body of POST /reservations.
type ReserveRequest struct {
	OrderID string `json:"order_id"`
	UserID  string `json:"user_id"`
	SKUID   string `json:"sku_id"`
}

// ReserveReply is Inventory's answer, whatever the HTTP status.
type ReserveReply struct {
	HTTPStatus int
	Status     string // "reserved"/"confirmed" on 200/201
	ErrorCode  string // set on 4xx/5xx
}

// Inventory is what the Order API needs from the Inventory service; an
// interface so tests can use a fake.
type Inventory interface {
	// Reserve returns an error only when there is no usable answer (timeout,
	// connection refused, undecodable body); the reservation may or may not
	// have happened.
	Reserve(ctx context.Context, req ReserveRequest, requestID string) (ReserveReply, error)
}

// HTTPInventory calls the real Inventory service through its ALB.
type HTTPInventory struct {
	BaseURL string
	Client  *http.Client
}

func (h *HTTPInventory) Reserve(ctx context.Context, req ReserveRequest, requestID string) (ReserveReply, error) {
	body, _ := json.Marshal(req)
	httpReq, err := http.NewRequestWithContext(ctx, http.MethodPost, h.BaseURL+"/reservations", bytes.NewReader(body))
	if err != nil {
		return ReserveReply{}, err
	}
	httpReq.Header.Set("Content-Type", "application/json")
	httpReq.Header.Set(platform.RequestIDHeader, requestID)

	resp, err := h.Client.Do(httpReq)
	if err != nil {
		return ReserveReply{}, err
	}
	defer resp.Body.Close()

	var out struct {
		Status    string `json:"status"`
		ErrorCode string `json:"error_code"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&out); err != nil {
		return ReserveReply{}, fmt.Errorf("inventory: status %d, undecodable body: %w", resp.StatusCode, err)
	}
	return ReserveReply{HTTPStatus: resp.StatusCode, Status: out.Status, ErrorCode: out.ErrorCode}, nil
}
