// get.go: GET /orders/{order_id}, a read of Inventory's order:{order_id} status.
package orderapi

import (
	"context"
	"net/http"

	"github.com/gin-gonic/gin"
	"github.com/google/uuid"
)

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
