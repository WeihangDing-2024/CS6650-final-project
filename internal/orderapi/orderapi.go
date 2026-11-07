// Package orderapi implements the Order API (owner: A).
// Contract: docs/contracts/order-api.md. Flow: the "Order API" swimlane of the
// Lucidchart -- validate -> rate limit -> idempotency check in Redis ->
// call Inventory -> map the result to an HTTP response.
package orderapi

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"net/http"
	"regexp"
	"time"

	"github.com/gin-gonic/gin"
	"github.com/google/uuid"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"

	"flashsale/internal/platform"
	rs "flashsale/internal/redisstore"
)

// IdempotencyKeyHeader is required on POST /orders.
const IdempotencyKeyHeader = "Idempotency-Key"

// Config holds the tunables; main() fills it from environment variables.
type Config struct {
	RedisTimeout     time.Duration // per Redis call; past this we answer 503
	InventoryTimeout time.Duration // per Inventory call
	IdemTTL          time.Duration // how long an Idempotency-Key is remembered
}

// Handler holds the Order API's dependencies.
type Handler struct {
	cfg     Config
	store   *rs.Store
	inv     Inventory
	limiter Limiter
}

func New(cfg Config, store *rs.Store, inv Inventory, limiter Limiter) *Handler {
	return &Handler{cfg: cfg, store: store, inv: inv, limiter: limiter}
}

// Register mounts the routes on the template's router.
func (h *Handler) Register(r *gin.Engine) {
	r.POST("/orders", h.createOrder)
	r.GET("/orders/:order_id", h.getOrder)
}

// ordersTotal counts every POST /orders by business outcome. Unlike the HTTP
// status, this separates "sold out" from "limit" from "replayed", which is
// what the correctness dashboard needs.
var ordersTotal = promauto.NewCounterVec(prometheus.CounterOpts{
	Name: "orders_total",
	Help: "POST /orders by outcome.",
}, []string{"outcome"})

// IDs must be safe to embed in Redis keys (no ':' separators, bounded length).
var idPattern = regexp.MustCompile(`^[A-Za-z0-9_-]{1,64}$`)
var idemPattern = regexp.MustCompile(`^[A-Za-z0-9_-]{8,64}$`)

type createOrderRequest struct {
	SKUID  string `json:"sku_id"`
	UserID string `json:"user_id"`
}

func (h *Handler) createOrder(c *gin.Context) {
	// 1. Legal params? -> 400
	var req createOrderRequest
	if err := c.ShouldBindJSON(&req); err != nil {
		h.fail(c, http.StatusBadRequest, "INVALID_BODY", "body must be JSON: {\"sku_id\": ..., \"user_id\": ...}", "", "invalid")
		return
	}
	idemKey := c.GetHeader(IdempotencyKeyHeader)
	switch {
	case !idPattern.MatchString(req.SKUID):
		h.fail(c, http.StatusBadRequest, "INVALID_SKU_ID", "sku_id is required: 1-64 chars of [A-Za-z0-9_-]", "", "invalid")
		return
	case !idPattern.MatchString(req.UserID):
		h.fail(c, http.StatusBadRequest, "INVALID_USER_ID", "user_id is required: 1-64 chars of [A-Za-z0-9_-]", "", "invalid")
		return
	case !idemPattern.MatchString(idemKey):
		h.fail(c, http.StatusBadRequest, "INVALID_IDEMPOTENCY_KEY", "Idempotency-Key header is required: 8-64 chars of [A-Za-z0-9_-] (a UUID works)", "", "invalid")
		return
	}

	// 2. Rate limit (RATE_LIMIT_MODE: local / redis / off) -> 429 + Retry-After
	ctx := c.Request.Context()
	lctx, lcancel := context.WithTimeout(ctx, h.cfg.RedisTimeout)
	allowed := h.limiter.Allow(lctx)
	lcancel()
	if !allowed {
		c.Header("Retry-After", "1")
		h.fail(c, http.StatusTooManyRequests, "RATE_LIMITED", "too many requests, retry later with the same Idempotency-Key", "", "rate_limited")
		return
	}

	// 3. Idempotency check in Redis -> 503 + Retry-After if Redis is down/slow
	rctx, cancel := context.WithTimeout(ctx, h.cfg.RedisTimeout)
	defer cancel()
	reqHash := hashRequest(req)
	newID, _ := uuid.NewV7() // time-ordered: friendlier to the Postgres primary key index
	orderID, isNew, err := h.store.Claim(rctx, req.UserID, idemKey, newID.String(), req.SKUID, reqHash, h.cfg.IdemTTL)
	if err != nil {
		h.redisUnavailable(c, err)
		return
	}

	// 3b. Key seen before ("check status in redis"): decide by the order's state.
	if !isNew {
		o, found, err := h.store.GetOrder(rctx, orderID)
		if err != nil {
			h.redisUnavailable(c, err)
			return
		}
		if !found {
			h.fail(c, http.StatusInternalServerError, "ORDER_MISSING", "idempotency record points to a missing order", orderID, "error")
			return
		}
		if o.ReqHash != reqHash {
			h.fail(c, http.StatusUnprocessableEntity, "IDEMPOTENCY_KEY_REUSED", "this Idempotency-Key was used for a different request", orderID, "key_reused")
			return
		}
		switch o.Status {
		case rs.StatusQueued, rs.StatusConfirmed:
			c.Header("Idempotent-Replayed", "true")
			h.accepted(c, o, "replayed")
			return
		case rs.StatusRejected:
			c.Header("Idempotent-Replayed", "true")
			h.rejected(c, orderID, o.Reason)
			return
		case rs.StatusFailed:
			h.fail(c, http.StatusInternalServerError, "ORDER_FAILED", "the order could not be completed; start over with a new Idempotency-Key", orderID, "failed")
			return
		}
		// PENDING / RESERVED / RELEASED: the earlier attempt never finished.
		// Calling Inventory again with the SAME order_id is safe because
		// reserve.lua returns ALREADY_RESERVED instead of deducting twice.
	}

	// 4. Ask Inventory to deduct stock and enqueue the order.
	ictx, icancel := context.WithTimeout(ctx, h.cfg.InventoryTimeout)
	defer icancel()
	result, err := h.inv.Reserve(ictx, ReserveRequest{OrderID: orderID, SKUID: req.SKUID, UserID: req.UserID}, platform.RequestID(c))
	if err != nil {
		h.inventoryUnknown(c, orderID, err)
		return
	}

	// 5. Map Inventory's answer to the client response.
	switch result {
	case ResultQueued:
		h.accepted(c, rs.Order{OrderID: orderID, SKUID: req.SKUID, UserID: req.UserID, Status: rs.StatusQueued}, "queued")
	case ResultSoldOut, ResultLimitExceeded, ResultSKUNotFound:
		// Remember the rejection so a retry gets the same answer without
		// touching Inventory. Best effort: if this write fails, a retry just
		// asks Inventory again and gets the same result.
		_ = h.store.SetStatus(context.WithoutCancel(ctx), orderID, rs.StatusRejected, result)
		h.rejected(c, orderID, result)
	case ResultReleased:
		c.Header("Retry-After", "1")
		h.fail(c, http.StatusServiceUnavailable, "ORDER_NOT_QUEUED", "could not queue the order and the ticket was returned; retry with the same Idempotency-Key", orderID, "released")
	default:
		h.inventoryUnknown(c, orderID, errors.New("unexpected inventory result: "+result))
	}
}

// inventoryUnknown handles a timeout or error from Inventory. The reservation
// may or may not have happened, so look at Redis before answering.
func (h *Handler) inventoryUnknown(c *gin.Context, orderID string, cause error) {
	rctx, cancel := context.WithTimeout(context.WithoutCancel(c.Request.Context()), h.cfg.RedisTimeout)
	defer cancel()
	if o, found, err := h.store.GetOrder(rctx, orderID); err == nil && found &&
		(o.Status == rs.StatusQueued || o.Status == rs.StatusConfirmed) {
		h.accepted(c, o, "queued") // Inventory finished; only its reply was lost
		return
	}
	slogWarn(c, "inventory call failed", orderID, cause)
	c.Header("Retry-After", "1")
	h.fail(c, http.StatusServiceUnavailable, "INVENTORY_UNAVAILABLE", "inventory did not answer; retry with the same Idempotency-Key", orderID, "inventory_unavailable")
}

func (h *Handler) redisUnavailable(c *gin.Context, cause error) {
	slogWarn(c, "redis call failed", "", cause)
	c.Header("Retry-After", "1")
	h.fail(c, http.StatusServiceUnavailable, "REDIS_UNAVAILABLE", "order store unavailable, retry later with the same Idempotency-Key", "", "redis_unavailable")
}

func (h *Handler) getOrder(c *gin.Context) {
	id := c.Param("order_id")
	if _, err := uuid.Parse(id); err != nil {
		h.fail(c, http.StatusBadRequest, "INVALID_ORDER_ID", "order_id must be a UUID", "", "")
		return
	}
	rctx, cancel := context.WithTimeout(c.Request.Context(), h.cfg.RedisTimeout)
	defer cancel()
	o, found, err := h.store.GetOrder(rctx, id)
	if err != nil {
		c.Header("Retry-After", "1")
		h.fail(c, http.StatusServiceUnavailable, "REDIS_UNAVAILABLE", "order store unavailable", id, "")
		return
	}
	if !found {
		h.fail(c, http.StatusNotFound, "ORDER_NOT_FOUND", "no such order", id, "")
		return
	}
	c.JSON(http.StatusOK, o)
}

// ---- responses ---------------------------------------------------------------

func (h *Handler) accepted(c *gin.Context, o rs.Order, outcome string) {
	ordersTotal.WithLabelValues(outcome).Inc()
	c.JSON(http.StatusAccepted, gin.H{
		"order_id":   o.OrderID,
		"sku_id":     o.SKUID,
		"user_id":    o.UserID,
		"status":     o.Status,
		"request_id": platform.RequestID(c),
	})
}

func (h *Handler) rejected(c *gin.Context, orderID, reason string) {
	switch reason {
	case ResultSoldOut:
		h.fail(c, http.StatusConflict, "SOLD_OUT", "this item is sold out", orderID, "sold_out")
	case ResultLimitExceeded:
		h.fail(c, http.StatusConflict, "LIMIT_EXCEEDED", "this user already bought this item (limit 1)", orderID, "limit_exceeded")
	default:
		h.fail(c, http.StatusNotFound, "SKU_NOT_FOUND", "no such sku", orderID, "sku_not_found")
	}
}

func (h *Handler) fail(c *gin.Context, status int, code, msg, orderID, outcome string) {
	if outcome != "" {
		ordersTotal.WithLabelValues(outcome).Inc()
	}
	body := gin.H{"error": gin.H{"code": code, "message": msg}, "request_id": platform.RequestID(c)}
	if orderID != "" {
		body["order_id"] = orderID
	}
	c.AbortWithStatusJSON(status, body)
}

// hashRequest fingerprints the body so a reused Idempotency-Key with a
// different sku is caught (422) instead of silently replaying the old order.
func hashRequest(r createOrderRequest) string {
	sum := sha256.Sum256([]byte(r.SKUID + "\x00" + r.UserID))
	return hex.EncodeToString(sum[:8])
}
