// Package orderapi implements the Order API (owner: A).
// Contract: design_docs/order-api.md. Flow (Lucidchart, "Order API" lane):
// validate -> rate limit -> idempotency check in Redis -> call Inventory ->
// map Inventory's answer to the client response.
package orderapi

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"net/http"
	"regexp"
	"strings"
	"time"

	"github.com/gin-gonic/gin"
	"github.com/google/uuid"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"

	"flashsale/internal/platform"
)

// IdempotencyKeyHeader is required on POST /orders.
const IdempotencyKeyHeader = "Idempotency-Key"

// Order API's own error codes. Inventory's (SOLD_OUT, LIMIT_EXCEEDED,
// SKU_NOT_FOUND, ...) are passed through unchanged; see inventory.go.
const (
	CodeInvalidRequest       = "INVALID_REQUEST"
	CodeRateLimited          = "RATE_LIMITED"
	CodeKeyReused            = "IDEMPOTENCY_KEY_REUSED"
	CodeInProgress           = "REQUEST_IN_PROGRESS"
	CodeInventoryUnavailable = "INVENTORY_UNAVAILABLE"
	CodeRedisUnavailable     = "REDIS_UNAVAILABLE" // the Order API's own Redis calls (idempotency, GET /orders/{id})
	CodeOrderNotFound        = "ORDER_NOT_FOUND"
	CodeInternal             = "INTERNAL_ERROR"
)

type Config struct {
	RedisTimeout     time.Duration // per Redis call; past this we answer 503
	InventoryTimeout time.Duration // per Inventory call
	IdemTTL          time.Duration // how long an Idempotency-Key is remembered
	// LockTTL bounds the in-flight lock if a request dies while holding it.
	// It must outlast one Inventory call plus the Redis status check after a
	// timeout, or a second request could call Inventory while the first still is.
	LockTTL time.Duration
}

type Handler struct {
	cfg     Config
	store   *Store
	inv     Inventory
	limiter Limiter
}

func New(cfg Config, store *Store, inv Inventory, limiter Limiter) *Handler {
	return &Handler{cfg: cfg, store: store, inv: inv, limiter: limiter}
}

func (h *Handler) Register(r *gin.Engine) {
	r.POST("/orders", h.createOrder)
	r.GET("/orders/:order_id", h.getOrder)
}

// ordersTotal counts POST /orders by business outcome. An oversell is an
// HTTP 200, so the RED metrics can't see correctness; this can.
var ordersTotal = promauto.NewCounterVec(prometheus.CounterOpts{
	Name: "orders_total",
	Help: "POST /orders by outcome.",
}, []string{"outcome"})

// IDs end up inside Redis keys, so no ':' separators and bounded length.
var (
	idPattern   = regexp.MustCompile(`^[A-Za-z0-9_-]{1,64}$`)
	idemPattern = regexp.MustCompile(`^[A-Za-z0-9_-]{8,64}$`)
)

type createOrderRequest struct {
	SKUID  string `json:"sku_id"`
	UserID string `json:"user_id"`
}

func (h *Handler) createOrder(c *gin.Context) {
	// 1. Legal params? -> 400
	var req createOrderRequest
	if err := c.ShouldBindJSON(&req); err != nil {
		h.fail(c, http.StatusBadRequest, CodeInvalidRequest, `body must be JSON: {"sku_id": "...", "user_id": "..."}`, "", "invalid")
		return
	}
	idemKey := c.GetHeader(IdempotencyKeyHeader)
	switch {
	case !idPattern.MatchString(req.SKUID):
		h.fail(c, http.StatusBadRequest, CodeInvalidRequest, "sku_id is required: 1-64 chars of [A-Za-z0-9_-]", "", "invalid")
		return
	case !idPattern.MatchString(req.UserID):
		h.fail(c, http.StatusBadRequest, CodeInvalidRequest, "user_id is required: 1-64 chars of [A-Za-z0-9_-]", "", "invalid")
		return
	case !idemPattern.MatchString(idemKey):
		h.fail(c, http.StatusBadRequest, CodeInvalidRequest, "Idempotency-Key header is required: 8-64 chars of [A-Za-z0-9_-] (a UUID works)", "", "invalid")
		return
	}

	// 2. Rate limit (RATE_LIMIT_MODE: local / redis / off) -> 429
	ctx := c.Request.Context()
	lctx, lcancel := context.WithTimeout(ctx, h.cfg.RedisTimeout)
	allowed := h.limiter.Allow(lctx)
	lcancel()
	if !allowed {
		c.Header("Retry-After", "1")
		h.fail(c, http.StatusTooManyRequests, CodeRateLimited, "too many requests; retry later with the same Idempotency-Key", "", "rate_limited")
		return
	}

	// 3. Idempotency check in Redis -> 503 if Redis is down or slow
	rctx, rcancel := context.WithTimeout(ctx, h.cfg.RedisTimeout)
	defer rcancel()
	reqHash := hashRequest(req)
	candidate, _ := uuid.NewV7() // time-ordered: friendlier to the Postgres primary-key index
	token := candidate.String()  // unique per request, so it doubles as the lock token
	claim, err := h.store.ClaimKey(rctx, req.UserID, idemKey, candidate.String(), reqHash, token, h.cfg.IdemTTL, h.cfg.LockTTL)
	if err != nil {
		h.redisUnavailable(c, err)
		return
	}
	orderID := claim.OrderID
	if claim.Lock == LockHeld {
		// Released on every way out of this handler. Its own context: the
		// request's may already be cancelled or past the Redis timeout.
		defer func() {
			uctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), h.cfg.RedisTimeout)
			defer cancel()
			if err := h.store.ReleaseLock(uctx, req.UserID, idemKey, token); err != nil {
				h.warn(c, "in-flight lock release failed; it will expire", orderID, err)
			}
		}()
	}

	// 3b. Key seen before ("check status in redis"): answer from what we know.
	if !claim.IsNew {
		c.Header("Idempotent-Replayed", "true")
		if claim.ReqHash != reqHash {
			h.fail(c, http.StatusUnprocessableEntity, CodeKeyReused, "this Idempotency-Key was already used for a different request", orderID, "key_reused")
			return
		}
		if claim.Result != "" { // rejected before: same answer, Inventory not called
			h.rejected(c, claim.Result, orderID)
			return
		}
		if claim.Lock == LockBusy {
			// Another request with this key is calling Inventory now. Letting
			// this one through too could make Inventory publish for one and
			// roll back for the other at the same time: an oversell.
			c.Header("Retry-After", "1")
			h.fail(c, http.StatusConflict, CodeInProgress, "a request with this Idempotency-Key is still being processed; retry later with the same key", orderID, "in_progress")
			return
		}
		st, err := h.store.OrderStatus(rctx, orderID)
		if err != nil {
			h.redisUnavailable(c, err)
			return
		}
		if st == StatusConfirmed {
			h.accepted(c, orderID, req, st, "replayed")
			return
		}
		// none / reserved / released: the earlier attempt may not have
		// finished. Calling Inventory again with the SAME order_id is safe:
		// reserve.lua answers ALREADY_RESERVED instead of deducting twice,
		// and Inventory re-publishes to the MQ in that case.
	}

	// 4. Ask Inventory to reserve one unit.
	ictx, icancel := context.WithTimeout(ctx, h.cfg.InventoryTimeout)
	defer icancel()
	reply, err := h.inv.Reserve(ictx, ReserveRequest{OrderID: orderID, UserID: req.UserID, SKUID: req.SKUID}, platform.RequestID(c))
	if err != nil {
		h.inventoryUnknown(c, orderID, req, err)
		return
	}

	// 5. Map Inventory's answer to the client response.
	switch {
	case reply.HTTPStatus == http.StatusCreated || reply.HTTPStatus == http.StatusOK:
		outcome := "reserved"
		if !claim.IsNew {
			outcome = "replayed"
		}
		h.accepted(c, orderID, req, Status(reply.Status), outcome)

	case reply.ErrorCode == CodeSoldOut || reply.ErrorCode == CodeLimitExceeded || reply.ErrorCode == CodeSKUNotFound:
		// Final: remember it so a retry is answered without Inventory.
		// Best effort -- if this write is lost, a retry just asks Inventory
		// again and gets the same answer.
		_ = h.store.RememberResult(context.WithoutCancel(ctx), req.UserID, idemKey, reply.ErrorCode)
		h.rejected(c, reply.ErrorCode, orderID)

	case reply.HTTPStatus == http.StatusServiceUnavailable:
		// MQ_UNAVAILABLE (rolled back), MQ_TIMEOUT (not rolled back) or
		// REDIS_UNAVAILABLE. All are safe to retry with the same order_id.
		c.Header("Retry-After", "1")
		h.fail(c, http.StatusServiceUnavailable, CodeInventoryUnavailable,
			"inventory could not complete the reservation ("+reply.ErrorCode+"); retry with the same Idempotency-Key",
			orderID, "inventory_"+strings.ToLower(reply.ErrorCode))

	case reply.HTTPStatus == http.StatusBadRequest:
		// We validated the same fields, so this is a contract mismatch.
		h.fail(c, http.StatusInternalServerError, CodeInternal, "inventory rejected the request: "+reply.ErrorCode, orderID, "error")

	default:
		h.inventoryUnknown(c, orderID, req, nil)
	}
}

// inventoryUnknown: Inventory timed out or gave no usable answer, so the
// reservation may or may not have happened. Look at Redis first.
func (h *Handler) inventoryUnknown(c *gin.Context, orderID string, req createOrderRequest, cause error) {
	rctx, cancel := context.WithTimeout(context.WithoutCancel(c.Request.Context()), h.cfg.RedisTimeout)
	defer cancel()
	if st, err := h.store.OrderStatus(rctx, orderID); err == nil && st == StatusConfirmed {
		h.accepted(c, orderID, req, st, "reserved") // done; only the reply was lost
		return
	}
	// "reserved" is not enough to say yes: the MQ publish may not have
	// happened. A retry with the same key makes Inventory re-publish.
	h.warn(c, "inventory call failed", orderID, cause)
	c.Header("Retry-After", "1")
	h.fail(c, http.StatusServiceUnavailable, CodeInventoryUnavailable, "inventory did not answer; retry with the same Idempotency-Key", orderID, "inventory_unavailable")
}

func (h *Handler) redisUnavailable(c *gin.Context, cause error) {
	h.warn(c, "redis call failed", "", cause)
	c.Header("Retry-After", "1")
	h.fail(c, http.StatusServiceUnavailable, CodeRedisUnavailable, "order store unavailable; retry later with the same Idempotency-Key", "", "redis_unavailable")
}

func (h *Handler) getOrder(c *gin.Context) {
	id := c.Param("order_id")
	if _, err := uuid.Parse(id); err != nil {
		h.fail(c, http.StatusBadRequest, CodeInvalidRequest, "order_id must be a UUID", "", "")
		return
	}
	rctx, cancel := context.WithTimeout(c.Request.Context(), h.cfg.RedisTimeout)
	defer cancel()
	st, err := h.store.OrderStatus(rctx, id)
	if err != nil {
		c.Header("Retry-After", "1")
		h.fail(c, http.StatusServiceUnavailable, CodeRedisUnavailable, "order store unavailable", id, "")
		return
	}
	if st == StatusNone {
		h.fail(c, http.StatusNotFound, CodeOrderNotFound, "no such order", id, "")
		return
	}
	c.JSON(http.StatusOK, gin.H{"order_id": id, "status": st})
}

// ---- responses ---------------------------------------------------------------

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

// hashRequest fingerprints the body so a key reused for a different sku is
// caught (422) instead of silently replaying the old order.
func hashRequest(r createOrderRequest) string {
	sum := sha256.Sum256([]byte(r.SKUID + "\x00" + r.UserID))
	return hex.EncodeToString(sum[:8])
}
