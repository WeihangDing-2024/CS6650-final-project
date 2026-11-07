package orderapi

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"net/http"

	"github.com/gin-gonic/gin"

	"flashsale/internal/platform"
)

// Inventory results (the "result" field of POST /inventory/reserve).
// See docs/contracts/order-api.md, section "Order API -> Inventory".
const (
	ResultQueued        = "QUEUED"         // stock deducted AND OrderReserved published
	ResultSoldOut       = "SOLD_OUT"       // 200
	ResultLimitExceeded = "LIMIT_EXCEEDED" // 200
	ResultSKUNotFound   = "SKU_NOT_FOUND"  // 200
	ResultReleased      = "RELEASED"       // 503: publish failed, stock given back
)

// ReserveRequest is the body Order API sends to Inventory.
type ReserveRequest struct {
	OrderID string `json:"order_id"`
	SKUID   string `json:"sku_id"`
	UserID  string `json:"user_id"`
}

type reserveResponse struct {
	OrderID string `json:"order_id"`
	Result  string `json:"result"`
}

// Inventory is what Order API needs from the Inventory service. An interface
// so tests can swap in a fake.
type Inventory interface {
	Reserve(ctx context.Context, req ReserveRequest, requestID string) (string, error)
}

// HTTPInventory calls the real Inventory service through its ALB.
type HTTPInventory struct {
	BaseURL string
	Client  *http.Client
}

func (h *HTTPInventory) Reserve(ctx context.Context, req ReserveRequest, requestID string) (string, error) {
	body, _ := json.Marshal(req)
	httpReq, err := http.NewRequestWithContext(ctx, http.MethodPost, h.BaseURL+"/inventory/reserve", bytes.NewReader(body))
	if err != nil {
		return "", err
	}
	httpReq.Header.Set("Content-Type", "application/json")
	httpReq.Header.Set(platform.RequestIDHeader, requestID)

	resp, err := h.Client.Do(httpReq)
	if err != nil {
		return "", err // includes context deadline exceeded
	}
	defer resp.Body.Close()

	var out reserveResponse
	if err := json.NewDecoder(resp.Body).Decode(&out); err != nil {
		return "", fmt.Errorf("inventory: status %d, undecodable body: %w", resp.StatusCode, err)
	}
	switch {
	case resp.StatusCode == http.StatusOK:
		return out.Result, nil
	case resp.StatusCode == http.StatusServiceUnavailable && out.Result == ResultReleased:
		return ResultReleased, nil
	default:
		return "", fmt.Errorf("inventory: status %d result %q", resp.StatusCode, out.Result)
	}
}

func slogWarn(c *gin.Context, msg, orderID string, err error) {
	slog.Warn(msg, "request_id", platform.RequestID(c), "order_id", orderID, "err", err)
}
