// Order API (owner: A). Entry point: wires config, Redis and the Inventory
// client into the shared service template.
package main

import (
	"context"
	"net/http"
	"os"
	"time"

	"github.com/redis/go-redis/v9"

	"flashsale/internal/orderapi"
	"flashsale/internal/platform"
	"flashsale/internal/redisstore"
)

func main() {
	srv := platform.New("order-api")
	if srv.Port == "8080" {
		srv.Port = "8081" // project convention: order-api 8081, inventory 8082, worker 8083
	}

	rdb := redis.NewClient(&redis.Options{
		Addr:     platform.Env("REDIS_ADDR", "localhost:6379"),
		PoolSize: platform.EnvInt("REDIS_POOL_SIZE", 100),
	})

	inv := &orderapi.HTTPInventory{
		BaseURL: platform.Env("INVENTORY_URL", "http://localhost:8082"),
		Client: &http.Client{Transport: &http.Transport{
			MaxIdleConns:        1000,
			MaxIdleConnsPerHost: 1000, // default is 2, which would open a new TCP conn per request under load
			IdleConnTimeout:     90 * time.Second,
		}},
	}

	cfg := orderapi.Config{
		RedisTimeout:     platform.EnvDuration("REDIS_TIMEOUT", 200*time.Millisecond),
		InventoryTimeout: platform.EnvDuration("INVENTORY_TIMEOUT", time.Second),
		IdemTTL:          platform.EnvDuration("IDEM_TTL", 24*time.Hour),
	}
	store := redisstore.New(rdb)
	wctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	if err := store.Warmup(wctx); err != nil {
		// Keep running: requests will get 503 + Retry-After until Redis is back.
		srv.Log.Warn("redis warmup failed", "err", err)
	}
	cancel()
	rps, burst := platform.EnvInt("RATE_LIMIT_RPS", 1000), platform.EnvInt("RATE_LIMIT_BURST", 2000)
	limiter, err := orderapi.NewLimiter(platform.Env("RATE_LIMIT_MODE", "local"), float64(rps), burst, store)
	if err != nil {
		srv.Log.Error("bad config", "err", err)
		os.Exit(1)
	}
	orderapi.New(cfg, store, inv, limiter).Register(srv.Router)

	srv.Log.Info("config", "redis", rdb.Options().Addr, "inventory", inv.BaseURL,
		"rate_limit_mode", limiter.Mode(), "rate_limit_rps", rps, "rate_limit_burst", burst)
	srv.Run()
}
