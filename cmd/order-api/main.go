// Order API (owner: A) -- entry point.
//
// main() only assembles the service; the request handling lives in
// internal/orderapi. Steps, in order:
//
//  1. Service      -- the shared template (healthz, metrics, request id, logs)
//  2. Redis        -- connection pool, then warm-up
//  3. Inventory    -- HTTP client that calls POST /reservations
//  4. Order config -- timeouts, the idempotency TTL and the in-flight lock TTL
//  5. Rate limiter -- local / redis / off
//  6. Wire and run
//
// Every setting is an environment variable with a default, so the same binary
// runs on a laptop, in docker compose and on AWS (design-decisions.md, R1).
// The full list is in design_docs/order-api.md, "Configuration".
package main

import (
	"context"
	"fmt"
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
	redisOpts, err := redis.ParseURL(platform.Env("REDIS_URL", "redis://localhost:6379/0"))
	if err != nil {
		fail(srv, "bad REDIS_URL", err)
	}
	// Connections kept open and reused; too few and requests queue under load.
	redisOpts.PoolSize = platform.EnvInt("REDIS_POOL_SIZE", 100)
	rdb := redis.NewClient(redisOpts)
	store := orderapi.NewStore(rdb)

	// Warm-up: connect and load claim.lua before the first request. A cold
	// first request took 357 ms locally, over the 200 ms Redis timeout.
	// A failure here is temporary (Redis may still be starting), so keep
	// running: requests get 503 + Retry-After until Redis is back.
	warmCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	if err := store.Warmup(warmCtx); err != nil {
		srv.Log.Warn("redis warmup failed", "err", err)
	}
	cancel()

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
		InventoryTimeout: platform.EnvDuration("INVENTORY_TIMEOUT", 2*time.Second),    // > Inventory's MQ_CONFIRM_TIMEOUT (1s) + Lua
		IdemTTL:          platform.EnvDuration("IDEM_TTL", 24*time.Hour),              // how long a retry is recognised
	}
	// In-flight lock per Idempotency-Key: one Inventory call plus a margin for
	// the status check after a timeout. Shorter than that lets two requests
	// with one key call Inventory at once, which the lock exists to prevent.
	cfg.LockTTL = platform.EnvDuration("IDEM_LOCK_TTL", cfg.InventoryTimeout+time.Second)
	if cfg.LockTTL <= cfg.InventoryTimeout+cfg.RedisTimeout {
		fail(srv, "bad IDEM_LOCK_TTL", fmt.Errorf("%s must be longer than INVENTORY_TIMEOUT + REDIS_TIMEOUT (%s)", cfg.LockTTL, cfg.InventoryTimeout+cfg.RedisTimeout))
	}

	// ---- 5. Rate limiter -------------------------------------------------------
	// RATE_LIMIT_MODE: local (bucket per instance) / redis (one shared counter)
	// / off. The switch for the local-vs-distributed experiment.
	// A bad value is a config mistake that will never fix itself, so stop
	// here instead of silently running a different experiment.
	mode := platform.Env("RATE_LIMIT_MODE", "local")
	rps := platform.EnvInt("RATE_LIMIT_RPS", 1000)
	burst := platform.EnvInt("RATE_LIMIT_BURST", 2000)
	limiter, err := orderapi.NewLimiter(mode, float64(rps), burst, store)
	if err != nil {
		fail(srv, "bad rate limit config", err)
	}

	// ---- 6. Wire and run -------------------------------------------------------
	// Register POST /orders and GET /orders/{id}, log the settings actually in
	// effect (so each experiment run records its own config), then serve
	// until SIGTERM.
	orderapi.New(cfg, store, inv, limiter).Register(srv.Router)
	srv.Log.Info("config",
		"redis", redisOpts.Addr, "inventory", inv.BaseURL,
		"rate_limit_mode", limiter.Mode(), "rate_limit_rps", rps, "rate_limit_burst", burst,
		"idem_lock_ttl", cfg.LockTTL.String())
	srv.Run()
}

// fail stops at startup on a configuration error.
func fail(srv *platform.Server, msg string, err error) {
	srv.Log.Error(msg, "err", err)
	os.Exit(1)
}
