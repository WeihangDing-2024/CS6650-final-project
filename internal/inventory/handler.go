// Package inventory holds the Inventory service's business logic.
// API contract: design_docs/inventory-api.md. Redis keys: design_docs/redis-keys.md.
package inventory

import (
	"context"
	"errors"
	"net/http"
	"time"

	"github.com/gin-gonic/gin"
	"github.com/redis/go-redis/v9"

	"flashsale/internal/messages"
	"flashsale/internal/platform"
)

// Error codes shared with the callers (design_docs/inventory-api.md).
const (
	CodeInvalidRequest   = "INVALID_REQUEST"
	CodeSKUNotFound      = "SKU_NOT_FOUND"
	CodeSoldOut          = "SOLD_OUT"
	CodeLimitExceeded    = "LIMIT_EXCEEDED"
	CodeMQUnavailable    = "MQ_UNAVAILABLE"
	CodeMQTimeout        = "MQ_TIMEOUT"
	CodeRedisUnavailable = "REDIS_UNAVAILABLE"
	CodeDBUnavailable    = "DB_UNAVAILABLE"     // db strategies only
	CodeTooManyConflicts = "TOO_MANY_CONFLICTS" // db-optimistic only
)

// Service holds everything Inventory depends on. It is created once at
// startup and shared by all requests.
type Service struct {
	rdb *redis.Client
	pub Publisher
	cfg Config
}

// Config selects how stock is deducted.
type Config struct {
	Strategy Strategy
	// NaiveDelay is a pause between the stock check and the DECR in the naive
	// strategy, to widen the race window in experiments. Ignored by the others.
	NaiveDelay time.Duration
	// DB holds the stock count for the db strategies (required for them,
	// ignored by lua and naive).
	DB StockDB
}

func New(rdb *redis.Client, pub Publisher, cfg Config) *Service {
	return &Service{rdb: rdb, pub: pub, cfg: cfg}
}

// Routes registers Inventory's endpoints on r.
func (s *Service) Routes(r gin.IRouter) {
	r.POST("/reservations", s.reserve)
}

// reserveRequest is the body of POST /reservations.
// The binding tags are checked by ShouldBindJSON:
//   - required: the field must be present and non-empty
//   - uuid:     order_id must be a UUID (Order API generates it)
type reserveRequest struct {
	OrderID string `json:"order_id" binding:"required,uuid"`
	UserID  string `json:"user_id"  binding:"required"`
	SKUID   string `json:"sku_id"   binding:"required"`
}

// errorBody is the JSON returned with every 4xx/5xx.
type errorBody struct {
	ErrorCode string `json:"error_code"`
	Message   string `json:"message"`
}

func fail(c *gin.Context, status int, code, msg string) {
	c.JSON(status, errorBody{ErrorCode: code, Message: msg})
}

// reserve handles POST /reservations.
func (s *Service) reserve(c *gin.Context) {
	ctx := c.Request.Context()

	// 1. Validate. Fails on malformed JSON, a missing/empty field, or a non-UUID order_id.
	var req reserveRequest
	if err := c.ShouldBindJSON(&req); err != nil {
		fail(c, http.StatusBadRequest, CodeInvalidRequest, err.Error())
		return
	}

	// 2. Deduct stock with the configured strategy (reserve.lua by default).
	res, err := s.reserveStock(ctx, req)
	if err != nil {
		platform.Logger(c).Warn("reserve stock failed", "order_id", req.OrderID, "strategy", s.cfg.Strategy, "err", err)
		switch {
		case errors.Is(err, ErrTooManyConflicts):
			fail(c, http.StatusServiceUnavailable, CodeTooManyConflicts, "too many concurrent updates, retry with the same order_id")
		case errors.Is(err, ErrDBUnavailable):
			fail(c, http.StatusServiceUnavailable, CodeDBUnavailable, "postgres unavailable, retry with the same order_id")
		default:
			fail(c, http.StatusServiceUnavailable, CodeRedisUnavailable, "redis unavailable, retry with the same order_id")
		}
		return
	}

	switch res.Result {
	case resultSKUNotFound:
		fail(c, http.StatusNotFound, CodeSKUNotFound, "sku "+req.SKUID+" does not exist")
		return
	case resultSoldOut:
		fail(c, http.StatusConflict, CodeSoldOut, "sku "+req.SKUID+" is sold out")
		return
	case resultLimitExceeded:
		fail(c, http.StatusConflict, CodeLimitExceeded, "user "+req.UserID+" already bought sku "+req.SKUID)
		return
	case resultOK, resultAlreadyReserved:
		// Continue below.
	default:
		platform.Logger(c).Error("reserve stock returned unknown result", "order_id", req.OrderID, "result", res.Result)
		fail(c, http.StatusServiceUnavailable, CodeRedisUnavailable, "unexpected reply from redis")
		return
	}

	// 3. Publish OrderReserved and wait for RabbitMQ's confirm.
	//    Also on ALREADY_RESERVED: we can't know whether an earlier attempt's
	//    publish worked, so publish again; the Worker dedupes on order_id.
	msg := messages.OrderReserved{
		OrderID:    req.OrderID,
		SKUID:      req.SKUID,
		UserID:     req.UserID,
		Quantity:   1,
		ReservedAt: res.ReservedAt,
	}
	pubCtx := ctx
	if res.Result == resultOK && s.cfg.Strategy.UsesPostgres() {
		// db strategies: this call took a unit in Postgres, so finish the order
		// even if the caller has left (bounded by the publisher's confirm
		// timeout). A failed publish would need the unit given back, which under
		// load often fails and loses it (see reserveDB). lua and naive keep the
		// caller's context: their rollback is one Redis script and does not fail
		// that way.
		pubCtx = context.WithoutCancel(ctx)
	}
	if err := s.pub.PublishOrderReserved(pubCtx, msg); err != nil {
		platform.Logger(c).Warn("publish OrderReserved failed", "order_id", req.OrderID, "result", res.Result, "err", err)
		if errors.Is(err, ErrMQTimeout) {
			// The message may be queued: keep the stock deducted.
			fail(c, http.StatusServiceUnavailable, CodeMQTimeout, "no confirm from mq in time, retry with the same order_id")
			return
		}
		// The message definitely did not reach RabbitMQ. Give the stock back,
		// but only if this call deducted it: on ALREADY_RESERVED an earlier
		// call did, and its message may be queued.
		if res.Result == resultOK {
			s.rollback(c, req)
		}
		fail(c, http.StatusServiceUnavailable, CodeMQUnavailable, "mq unavailable, retry with the same order_id")
		return
	}

	// 4. 201 when this call deducted the stock, 200 when an earlier call did.
	code := http.StatusCreated
	if res.Result == resultAlreadyReserved {
		code = http.StatusOK
	}
	c.JSON(code, gin.H{"order_id": req.OrderID, "status": res.Status})
}

// rollback runs release.lua and logs the outcome. The response is 503
// MQ_UNAVAILABLE whatever happens here; a retry with the same order_id
// deducts again if the stock was released, or re-publishes if it was not.
func (s *Service) rollback(c *gin.Context, req reserveRequest) {
	log := platform.Logger(c).With("order_id", req.OrderID, "sku_id", req.SKUID)
	result, err := s.releaseStock(c.Request.Context(), req)
	switch {
	case err != nil && result == releaseReleased:
		// db strategies: the order is released, but Postgres kept the unit.
		log.Error("rollback incomplete, one unit stays unsold", "err", err)
	case err != nil:
		// Not released, or it could not be checked whether it was. Stock stays
		// deducted: no oversell, one item left unsold until a retry.
		log.Error("rollback failed or could not be confirmed, stock stays deducted", "err", err)
	case result == releaseReleased:
		log.Warn("rolled back after mq failure")
	default:
		// Someone changed the order in between (e.g. a concurrent request for
		// the same order_id). Leave it alone.
		log.Warn("rollback skipped, order no longer reserved", "result", result)
	}
}
