// inventory-stub is a TEMPORARY stand-in for B's Inventory service so the
// Order API can be run and curl-tested end to end before the real one lands.
// It follows the contract in docs/contracts/order-api.md but publishes to a
// log line instead of RabbitMQ. Delete this directory once cmd/inventory exists.
//
//	SEED_SKU=concert-1 SEED_STOCK=100 go run ./cmd/inventory-stub
//	MQ_FAIL_RATE=0.2 ...   simulate RabbitMQ publish failures (-> RELEASED)
//	DELAY=2s ...           simulate a slow Inventory (-> Order API timeout path)
package main

import (
	"context"
	"math/rand/v2"
	"net/http"
	"strconv"
	"time"

	"github.com/gin-gonic/gin"
	"github.com/redis/go-redis/v9"

	"flashsale/internal/platform"
	rs "flashsale/internal/redisstore"
)

func main() {
	srv := platform.New("inventory-stub")
	if srv.Port == "8080" {
		srv.Port = "8082"
	}
	store := rs.New(redis.NewClient(&redis.Options{Addr: platform.Env("REDIS_ADDR", "localhost:6379")}))
	failRate, _ := strconv.ParseFloat(platform.Env("MQ_FAIL_RATE", "0"), 64)
	delay := platform.EnvDuration("DELAY", 0)

	if err := store.Warmup(context.Background()); err != nil {
		srv.Log.Warn("redis warmup failed", "err", err)
	}
	if sku := platform.Env("SEED_SKU", ""); sku != "" {
		n := platform.EnvInt("SEED_STOCK", 1000)
		if err := store.Seed(context.Background(), sku, n); err != nil {
			srv.Log.Error("seed failed", "err", err)
		} else {
			srv.Log.Info("seeded", "sku_id", sku, "stock", n)
		}
	}

	srv.Router.POST("/inventory/reserve", func(c *gin.Context) {
		var req struct {
			OrderID string `json:"order_id"`
			SKUID   string `json:"sku_id"`
			UserID  string `json:"user_id"`
		}
		if err := c.ShouldBindJSON(&req); err != nil {
			c.JSON(http.StatusBadRequest, gin.H{"result": "BAD_REQUEST"})
			return
		}
		time.Sleep(delay)
		ctx := c.Request.Context()

		res, err := store.Reserve(ctx, req.OrderID, req.SKUID, req.UserID)
		if err != nil {
			c.JSON(http.StatusInternalServerError, gin.H{"order_id": req.OrderID, "result": "ERROR"})
			return
		}
		switch res {
		case rs.ReserveOK, rs.ReserveAlreadyReserved:
			// ALREADY_RESERVED means an earlier attempt deducted stock but we
			// can't know if it published, so publish (again). The Worker
			// dedupes on order_id.
			if rand.Float64() < failRate {
				_, _ = store.Release(ctx, req.OrderID, req.SKUID, req.UserID)
				c.JSON(http.StatusServiceUnavailable, gin.H{"order_id": req.OrderID, "result": "RELEASED"})
				return
			}
			srv.Log.Info("published OrderReserved (stub)", "order_id", req.OrderID, "request_id", platform.RequestID(c))
			_ = store.SetStatus(ctx, req.OrderID, rs.StatusQueued, "")
			c.JSON(http.StatusOK, gin.H{"order_id": req.OrderID, "result": "QUEUED"})
		default: // SOLD_OUT, LIMIT_EXCEEDED, SKU_NOT_FOUND
			c.JSON(http.StatusOK, gin.H{"order_id": req.OrderID, "result": res})
		}
	})

	srv.Router.GET("/inventory/:sku_id/check", func(c *gin.Context) {
		inv, err := store.Check(c.Request.Context(), c.Param("sku_id"))
		if err != nil {
			c.JSON(http.StatusServiceUnavailable, gin.H{"error": err.Error()})
			return
		}
		c.JSON(http.StatusOK, inv)
	})
	srv.Run()
}
