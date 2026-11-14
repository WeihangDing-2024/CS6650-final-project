// Package inventory holds the Inventory service's business logic.
// API contract: design_docs/inventory-api.md. Redis keys: design_docs/redis-keys.md.
package inventory

import (
	"net/http"

	"github.com/gin-gonic/gin"
)

// Error codes shared with the callers (design_docs/inventory-api.md).
const (
	CodeInvalidRequest = "INVALID_REQUEST"
)

// Service holds everything Inventory depends on.
// Empty for now; step 3 adds the Redis client, step 4 the RabbitMQ publisher.
type Service struct{}

func New() *Service {
	return &Service{}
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
// Step 2: validates the body. Deducting stock (step 3) and publishing to
// RabbitMQ (step 4) are not done yet, so a valid request still gets a fake 201.
func (s *Service) reserve(c *gin.Context) {
	var req reserveRequest
	// Fails on malformed JSON, a missing/empty field, or a non-UUID order_id.
	if err := c.ShouldBindJSON(&req); err != nil {
		fail(c, http.StatusBadRequest, CodeInvalidRequest, err.Error())
		return
	}

	// TODO step 3: run reserve.lua. TODO step 4: publish OrderReserved.
	c.JSON(http.StatusCreated, gin.H{
		"order_id": req.OrderID,
		"status":   "reserved",
	})
}
