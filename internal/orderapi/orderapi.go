// Package orderapi implements the Order API (owner: A).
// Contract: design_docs/order-api.md. Flow (Lucidchart, "Order API" lane):
// validate -> rate limit -> idempotency check in Redis -> call Inventory ->
// map Inventory's answer to the client response.
//
// Files:
//
//	orderapi.go   error codes, Config, Handler, routes (this file)
//	create.go     POST /orders, in the order of the steps above
//	get.go        GET /orders/{order_id}
//	respond.go    every response the handlers write, and orders_total
//	inventory.go  client for Inventory's POST /reservations
//	store.go      Redis: idempotency record, in-flight lock, order status, rate-limit counter
//	limiter.go    RATE_LIMIT_MODE local / redis / off
package orderapi

import (
	"time"

	"github.com/gin-gonic/gin"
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
