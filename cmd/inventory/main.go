// Command inventory is the Inventory service entry point. It only reads config,
// opens connections and starts the HTTP server; the logic lives in internal/inventory.
//
// The shared service template (internal/platform) provides /healthz, /metrics,
// JSON logs and graceful shutdown on SIGTERM.
//
// Run: go run ./cmd/inventory
//
// Env vars:
//
//	PORT                HTTP port, default 8082
//	REDIS_URL           default redis://localhost:6379/0 (same variable as scripts/seed.py)
//	AMQP_URL            default amqp://guest:guest@localhost:5672/
//	MQ_CONFIRM_TIMEOUT  how long to wait for RabbitMQ's confirm, default 1s.
//	                    Must stay below the Order API's INVENTORY_TIMEOUT.
package main

import (
	"context"
	"os"
	"time"

	"github.com/redis/go-redis/v9"

	"flashsale/internal/inventory"
	"flashsale/internal/platform"
)

func main() {
	srv := platform.New("inventory", "8082")
	log := srv.Log
	fail := func(msg string, err error) { log.Error(msg, "err", err); os.Exit(1) }

	confirmTimeout := platform.EnvDuration("MQ_CONFIRM_TIMEOUT", time.Second)

	// Redis client. It holds a connection pool shared by all requests and
	// reconnects on its own if Redis restarts.
	opts, err := redis.ParseURL(platform.Env("REDIS_URL", "redis://localhost:6379/0"))
	if err != nil {
		fail("bad REDIS_URL", err)
	}
	rdb := redis.NewClient(opts)

	// Check Redis once at startup. If it is down we still start: requests get
	// 503 REDIS_UNAVAILABLE until it comes back.
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	if err := rdb.Ping(ctx).Err(); err != nil {
		log.Warn("redis not reachable at startup", "redis", opts.Addr, "err", err)
	}
	cancel()

	// RabbitMQ publisher. Unlike the Redis client it does not reconnect yet,
	// so without a connection the service is useless: exit and let the
	// operator (or Docker) restart it.
	pub, err := inventory.NewRabbitPublisher(platform.Env("AMQP_URL", "amqp://guest:guest@localhost:5672/"), confirmTimeout)
	if err != nil {
		fail("rabbitmq", err)
	}

	inventory.New(rdb, pub).Routes(srv.Router)
	log.Info("config", "redis", opts.Addr, "mq_confirm_timeout", confirmTimeout.String())

	// Run blocks until SIGTERM and drains in-flight requests first, so their
	// publishes finish before the RabbitMQ connection is closed.
	srv.Run()
	pub.Close()
	rdb.Close()
}
