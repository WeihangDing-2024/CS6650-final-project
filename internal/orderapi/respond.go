// respond.go: every response the Order API writes, in the team's shared
// format, and the orders_total counter they feed.
package orderapi

import (
	"net/http"

	"github.com/gin-gonic/gin"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"

	"flashsale/internal/platform"
)

// ordersTotal counts POST /orders by business outcome. An oversell is an
// HTTP 200, so the RED metrics can't see correctness; this can.
var ordersTotal = promauto.NewCounterVec(prometheus.CounterOpts{
	Name: "orders_total",
	Help: "POST /orders by outcome.",
}, []string{"outcome"})

func (h *Handler) accepted(c *gin.Context, orderID string, req createOrderRequest, st Status, outcome string) {
	if st == StatusNone {
		st = StatusReserved
	}
	ordersTotal.WithLabelValues(outcome).Inc()
	c.JSON(http.StatusAccepted, gin.H{
		"order_id":   orderID,
		"sku_id":     req.SKUID,
		"user_id":    req.UserID,
		"status":     st,
		"request_id": platform.RequestID(c),
	})
}

func (h *Handler) rejected(c *gin.Context, code, orderID string) {
	switch code {
	case CodeSoldOut:
		h.fail(c, http.StatusConflict, code, "this item is sold out", orderID, "sold_out")
	case CodeLimitExceeded:
		h.fail(c, http.StatusConflict, code, "this user already bought this item (limit 1)", orderID, "limit_exceeded")
	default:
		h.fail(c, http.StatusNotFound, CodeSKUNotFound, "no such sku", orderID, "sku_not_found")
	}
}

// fail writes the team's shared error format:
// {"error_code": "...", "message": "...", "order_id": "...", "request_id": "..."}
func (h *Handler) fail(c *gin.Context, status int, code, msg, orderID, outcome string) {
	if outcome != "" {
		ordersTotal.WithLabelValues(outcome).Inc()
	}
	body := gin.H{"error_code": code, "message": msg, "request_id": platform.RequestID(c)}
	if orderID != "" {
		body["order_id"] = orderID
	}
	c.AbortWithStatusJSON(status, body)
}

func (h *Handler) warn(c *gin.Context, msg, orderID string, err error) {
	platform.Logger(c).Warn(msg, "order_id", orderID, "err", err)
}

func (h *Handler) redisUnavailable(c *gin.Context, cause error) {
	h.warn(c, "redis call failed", "", cause)
	c.Header("Retry-After", "1")
	h.fail(c, http.StatusServiceUnavailable, CodeRedisUnavailable, "order store unavailable; retry later with the same Idempotency-Key", "", "redis_unavailable")
}
