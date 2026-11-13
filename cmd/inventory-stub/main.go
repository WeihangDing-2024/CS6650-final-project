// inventory-stub is a TEMPORARY stand-in for B's Inventory service, so the
// Order API can be run and curl-tested end to end before cmd/inventory exists.
// It follows design_docs/inventory-api.md, but "publishes" to a log line
// instead of RabbitMQ. Delete this directory once cmd/inventory lands.
//
//	SEED_SKU=sku-1 SEED_STOCK=100 go run ./cmd/inventory-stub   # Redis only, no `make seed` needed
//	MQ_FAIL_RATE=0.2     simulate explicit publish failures  -> rollback, 503 MQ_UNAVAILABLE
//	MQ_TIMEOUT_RATE=0.2  simulate confirm timeouts           -> NO rollback, 503 MQ_TIMEOUT
//	DELAY=2s             simulate a slow Inventory           -> Order API timeout path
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
	timeoutRate, _ := strconv.ParseFloat(platform.Env("MQ_TIMEOUT_RATE", "0"), 64)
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

	fail := func(c *gin.Context, status int, code string) {
		c.JSON(status, gin.H{"error_code": code, "message": code})
	}

	srv.Router.POST("/reservations", func(c *gin.Context) {
		var req struct {
			OrderID string `json:"order_id"`
			UserID  string `json:"user_id"`
			SKUID   string `json:"sku_id"`
		}
		if err := c.ShouldBindJSON(&req); err != nil || req.OrderID == "" || req.UserID == "" || req.SKUID == "" {
			fail(c, http.StatusBadRequest, "INVALID_REQUEST")
			return
		}
		time.Sleep(delay)
		ctx := c.Request.Context()

		result, status, err := store.Reserve(ctx, req.OrderID, req.SKUID, req.UserID)
		if err != nil {
			fail(c, http.StatusServiceUnavailable, "REDIS_UNAVAILABLE")
			return
		}
		switch result {
		case rs.ReserveSoldOut, rs.ReserveLimitExceeded:
			fail(c, http.StatusConflict, result)
			return
		case rs.ReserveSKUNotFound:
			fail(c, http.StatusNotFound, result)
			return
		}

		// OK or ALREADY_RESERVED: publish (again). On ALREADY_RESERVED we can't
		// know whether the earlier publish happened; the Worker dedupes on order_id.
		switch r := rand.Float64(); {
		case r < failRate:
			if result == rs.ReserveOK { // only roll back what this call took
				_, _ = store.Release(ctx, req.OrderID, req.SKUID, req.UserID)
			}
			fail(c, http.StatusServiceUnavailable, "MQ_UNAVAILABLE")
			return
		case r < failRate+timeoutRate:
			fail(c, http.StatusServiceUnavailable, "MQ_TIMEOUT") // message may be queued: no rollback
			return
		}
		platform.Logger(c).Info("published OrderReserved (stub)", "order_id", req.OrderID)

		code := http.StatusCreated
		if result == rs.ReserveAlreadyReserved {
			code = http.StatusOK
		}
		c.JSON(code, gin.H{"order_id": req.OrderID, "status": status})
	})

	// Not part of B's API: oversell check for manual testing.
	srv.Router.GET("/stub/check/:sku_id", func(c *gin.Context) {
		inv, err := store.Check(c.Request.Context(), c.Param("sku_id"))
		if err != nil {
			fail(c, http.StatusServiceUnavailable, "REDIS_UNAVAILABLE")
			return
		}
		c.JSON(http.StatusOK, inv)
	})
	srv.Run()
}
