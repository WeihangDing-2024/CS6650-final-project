// Package orderapi implements the Order API (owner: A).
// Contract: design_docs/order-api.md.
//
// Week 1 scope (end-to-end path): validate -> create an order_id ->
// POST /reservations on Inventory -> translate Inventory's answer.
// Idempotency and rate limiting are defined in the docs and come later
// (timeline: week of 11/16).
package orderapi

import (
	"context"
	"net/http"
	"regexp"
	"time"

	"github.com/gin-gonic/gin"
	"github.com/google/uuid"

	"flashsale/internal/platform"
)

// Order API's own error codes. Inventory's (SOLD_OUT, LIMIT_EXCEEDED,
// SKU_NOT_FOUND) are passed through unchanged; see inventory.go.
const (
	CodeInvalidRequest       = "INVALID_REQUEST"
	CodeInventoryUnavailable = "INVENTORY_UNAVAILABLE"
	CodeRedisUnavailable     = "REDIS_UNAVAILABLE" // the Order API's own Redis (GET /orders/{id})
	CodeOrderNotFound        = "ORDER_NOT_FOUND"
	CodeInternal             = "INTERNAL_ERROR"
)

type Config struct {
	RedisTimeout     time.Duration // per Redis call; past this we answer 503
	InventoryTimeout time.Duration // per Inventory call
}

type Handler struct {
	cfg   Config
	store *Store
	inv   Inventory
}

func New(cfg Config, store *Store, inv Inventory) *Handler {
	return &Handler{cfg: cfg, store: store, inv: inv}
}

func (h *Handler) Register(r *gin.Engine) {
	r.POST("/orders", h.createOrder)
	r.GET("/orders/:order_id", h.getOrder)
}

// IDs end up inside Redis keys, so no ':' separators and bounded length.
var idPattern = regexp.MustCompile(`^[A-Za-z0-9_-]{1,64}$`)

type createOrderRequest struct {
	SKUID  string `json:"sku_id"`
	UserID string `json:"user_id"`
}

// createOrder handles POST /orders.
func (h *Handler) createOrder(c *gin.Context) {
	// 1. Validate -> 400. Nothing invalid reaches Inventory.
	var req createOrderRequest
	if err := c.ShouldBindJSON(&req); err != nil {
		h.fail(c, http.StatusBadRequest, CodeInvalidRequest, `body must be JSON: {"sku_id": "...", "user_id": "..."}`, "")
		return
	}
	if !idPattern.MatchString(req.SKUID) {
		h.fail(c, http.StatusBadRequest, CodeInvalidRequest, "sku_id is required: 1-64 chars of [A-Za-z0-9_-]", "")
		return
	}
	if !idPattern.MatchString(req.UserID) {
		h.fail(c, http.StatusBadRequest, CodeInvalidRequest, "user_id is required: 1-64 chars of [A-Za-z0-9_-]", "")
		return
	}

	// 2. Create the order_id. UUIDv7 is time-ordered, which suits the
	//    Postgres primary-key index; Inventory checks it is a UUID.
	id, _ := uuid.NewV7()
	orderID := id.String()

	// 3. Ask Inventory to reserve one unit (timeout: INVENTORY_TIMEOUT).
	ctx, cancel := context.WithTimeout(c.Request.Context(), h.cfg.InventoryTimeout)
	defer cancel()
	reply, err := h.inv.Reserve(ctx, ReserveRequest{OrderID: orderID, UserID: req.UserID, SKUID: req.SKUID}, platform.RequestID(c))
	if err != nil {
		// Timeout, connection refused or an unreadable answer.
		platform.Logger(c).Warn("inventory call failed", "order_id", orderID, "err", err)
		h.unavailable(c, "inventory did not answer; retry later", orderID)
		return
	}

	// 4. Translate Inventory's answer (design_docs/inventory-api.md).
	switch {
	case reply.HTTPStatus == http.StatusCreated || reply.HTTPStatus == http.StatusOK:
		c.JSON(http.StatusAccepted, gin.H{
			"order_id":   orderID,
			"sku_id":     req.SKUID,
			"user_id":    req.UserID,
			"status":     reply.Status,
			"request_id": platform.RequestID(c),
		})
	case reply.ErrorCode == CodeSoldOut, reply.ErrorCode == CodeLimitExceeded:
		h.fail(c, http.StatusConflict, reply.ErrorCode, "inventory: "+reply.ErrorCode, orderID)
	case reply.ErrorCode == CodeSKUNotFound:
		h.fail(c, http.StatusNotFound, reply.ErrorCode, "inventory: no such sku", orderID)
	case reply.HTTPStatus == http.StatusBadRequest:
		// The Order API validated the same fields, so the two sides disagree on the contract.
		h.fail(c, http.StatusInternalServerError, CodeInternal, "inventory rejected the request: "+reply.ErrorCode, orderID)
	default: // 503 (MQ_UNAVAILABLE / MQ_TIMEOUT / REDIS_UNAVAILABLE) or anything unexpected
		h.unavailable(c, "inventory could not complete the reservation ("+reply.ErrorCode+"); retry later", orderID)
	}
}

// getOrder handles GET /orders/{order_id}: HGET order:{order_id} status.
func (h *Handler) getOrder(c *gin.Context) {
	id := c.Param("order_id")
	if _, err := uuid.Parse(id); err != nil {
		h.fail(c, http.StatusBadRequest, CodeInvalidRequest, "order_id must be a UUID", "")
		return
	}
	ctx, cancel := context.WithTimeout(c.Request.Context(), h.cfg.RedisTimeout)
	defer cancel()
	st, err := h.store.OrderStatus(ctx, id)
	if err != nil {
		c.Header("Retry-After", "1")
		h.fail(c, http.StatusServiceUnavailable, CodeRedisUnavailable, "order store unavailable", id)
		return
	}
	if st == StatusNone {
		h.fail(c, http.StatusNotFound, CodeOrderNotFound, "no such order", id)
		return
	}
	c.JSON(http.StatusOK, gin.H{"order_id": id, "status": st})
}

// ---- responses ---------------------------------------------------------------

func (h *Handler) unavailable(c *gin.Context, msg, orderID string) {
	c.Header("Retry-After", "1")
	h.fail(c, http.StatusServiceUnavailable, CodeInventoryUnavailable, msg, orderID)
}

// fail writes the team's shared error format:
// {"error_code": "...", "message": "...", "order_id": "...", "request_id": "..."}
func (h *Handler) fail(c *gin.Context, status int, code, msg, orderID string) {
	body := gin.H{"error_code": code, "message": msg, "request_id": platform.RequestID(c)}
	if orderID != "" {
		body["order_id"] = orderID
	}
	c.AbortWithStatusJSON(status, body)
}
