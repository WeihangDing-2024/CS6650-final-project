// Command inventory is the Inventory service entry point. It only reads config,
// opens connections and starts the HTTP server; the logic lives in internal/inventory.
//
// Run: go run ./cmd/inventory
//
// Env vars:
//
//	PORT                HTTP port, default 8082
//	REDIS_URL           default redis://localhost:6379/0 (same variable as scripts/seed.py)
//	RABBITMQ_URL        default amqp://guest:guest@localhost:5672/
//	MQ_CONFIRM_TIMEOUT  how long to wait for RabbitMQ's confirm, default 1s
//
// TODO: once A's service template (internal/platform) is on main, replace the
// gin setup below with platform.New("inventory") to get /healthz, /metrics,
// request id and shared logging. inventory.Routes already takes a gin router,
// so only this file changes.
package main

import (
	"context"
	"log"
	"os"
	"time"

	"github.com/gin-gonic/gin"
	"github.com/redis/go-redis/v9"

	"flashsale/internal/inventory"
)

func main() {
	port := env("PORT", "8082")
	redisURL := env("REDIS_URL", "redis://localhost:6379/0")
	rabbitURL := env("RABBITMQ_URL", "amqp://guest:guest@localhost:5672/")
	confirmTimeout, err := time.ParseDuration(env("MQ_CONFIRM_TIMEOUT", "1s"))
	if err != nil {
		log.Fatalf("bad MQ_CONFIRM_TIMEOUT: %v", err)
	}

	// Redis client. It holds a connection pool shared by all requests and
	// reconnects on its own if Redis restarts.
	opts, err := redis.ParseURL(redisURL)
	if err != nil {
		log.Fatalf("bad REDIS_URL %q: %v", redisURL, err)
	}
	rdb := redis.NewClient(opts)

	// Check Redis once at startup. If it is down we still start: requests get
	// 503 REDIS_UNAVAILABLE until it comes back.
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	if err := rdb.Ping(ctx).Err(); err != nil {
		log.Printf("WARNING: redis %s not reachable at startup: %v", opts.Addr, err)
	}
	cancel()

	// RabbitMQ publisher. Unlike the Redis client it does not reconnect yet,
	// so without a connection the service is useless: exit and let the
	// operator (or Docker) restart it.
	pub, err := inventory.NewRabbitPublisher(rabbitURL, confirmTimeout)
	if err != nil {
		log.Fatalf("rabbitmq: %v", err)
	}
	defer pub.Close()

	r := gin.New()
	r.Use(gin.Logger(), gin.Recovery()) // request log line + turn panics into 500s
	inventory.New(rdb, pub).Routes(r)

	log.Printf("inventory listening on :%s (redis %s, mq confirm timeout %s)", port, opts.Addr, confirmTimeout)
	log.Fatal(r.Run(":" + port))
}

func env(key, def string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return def
}
