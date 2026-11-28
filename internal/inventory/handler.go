// Package inventory holds the Inventory service's business logic.
// API contract: design_docs/inventory-api.md. Redis keys: design_docs/redis-keys.md.
package inventory

import (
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
	// strategy, to widen the race window in experiments. Ignored by lua.
	NaiveDelay time.Duration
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

	// 2. Deduct stock in Redis (reserve.lua, or the naive baseline).
	res, err := s.reserveStock(ctx, req)
	if err != nil {
		platform.Logger(c).Warn("reserve.lua failed", "order_id", req.OrderID, "err", err)
		fail(c, http.StatusServiceUnavailable, CodeRedisUnavailable, "redis unavailable, retry with the same order_id")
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
		platform.Logger(c).Error("reserve.lua returned unknown result", "order_id", req.OrderID, "result", res.Result)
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
	if err := s.pub.PublishOrderReserved(ctx, msg); err != nil {
		platform.Logger(c).Warn("publish OrderReserved failed", "order_id", req.OrderID, "result", res.Result, "err", err)
		if errors.Is(err, ErrMQTimeout) {
			// The message may be queued: keep the stock deducted.
			fail(c, http.StatusServiceUnavailable, CodeMQTimeout, "no confirm from mq in time, retry with the same order_id")
			return
		}
		// TODO step 5: when res.Result == OK, roll back the deduction here
		// (conditional, see docs/weihang-notes.md #1). Until then the stock
		// stays deducted, and a retry with the same order_id re-publishes.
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
