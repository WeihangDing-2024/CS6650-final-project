// Order API (owner: A) -- entry point.
//
// main() only assembles the service; the request handling lives in
// internal/orderapi. Steps, in order:
//
//  1. Service      -- the shared template (healthz, metrics, request id, logs)
//  2. Redis        -- connection pool (used by GET /orders/{id})
//  3. Inventory    -- HTTP client that calls POST /reservations
//  4. Order config -- timeouts
//  5. Wire and run
//
// Every setting is an environment variable with a default, so the same binary
// runs on a laptop, in docker compose and on AWS (design-decisions.md, R1).
// The full list is in design_docs/order-api.md, "Configuration".
package main

import (
	"net/http"
	"os"
	"time"

	"github.com/redis/go-redis/v9"

	"flashsale/internal/orderapi"
	"flashsale/internal/platform"
)

func main() {
	// ---- 1. Service ----------------------------------------------------------
	// Name = the "service" label on every log line and metric.
	// Port 8081 unless PORT is set (inventory 8082, worker 8083).
	srv := platform.New("order-api", "8081")

	// ---- 2. Redis --------------------------------------------------------------
	// REDIS_URL uses the same name and format as scripts/seed.py.
	// A bad value is a config mistake that will never fix itself, so stop.
	redisOpts, err := redis.ParseURL(platform.Env("REDIS_URL", "redis://localhost:6379/0"))
	if err != nil {
		srv.Log.Error("bad REDIS_URL", "err", err)
		os.Exit(1)
	}
	// Connections kept open and reused; too few and requests queue under load.
	redisOpts.PoolSize = platform.EnvInt("REDIS_POOL_SIZE", 100)
	store := orderapi.NewStore(redis.NewClient(redisOpts))

	// ---- 3. Inventory client -------------------------------------------------
	// Go keeps only 2 idle connections per host by default; under load every
	// other call would open a new TCP connection. Keep up to 1000 for reuse.
	// No overall client timeout: each call gets its own (INVENTORY_TIMEOUT).
	inv := &orderapi.HTTPInventory{
		BaseURL: platform.Env("INVENTORY_URL", "http://localhost:8082"),
		Client: &http.Client{Transport: &http.Transport{
			MaxIdleConns:        1000,
			MaxIdleConnsPerHost: 1000,
			IdleConnTimeout:     90 * time.Second,
		}},
	}

	// ---- 4. Order API config ---------------------------------------------------
	cfg := orderapi.Config{
		RedisTimeout:     platform.EnvDuration("REDIS_TIMEOUT", 200*time.Millisecond), // Redis normally answers in ~1 ms
		InventoryTimeout: platform.EnvDuration("INVENTORY_TIMEOUT", time.Second),      // Lua + waiting for the MQ confirm
	}

	// ---- 5. Wire and run -------------------------------------------------------
	// Register POST /orders and GET /orders/{id}, log the settings actually in
	// effect, then serve until SIGTERM.
	orderapi.New(cfg, store, inv).Register(srv.Router)
	srv.Log.Info("config", "redis", redisOpts.Addr, "inventory", inv.BaseURL)
	srv.Run()
}
