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
//	INVENTORY_STRATEGY  where and how stock is deducted (design_docs/inventory-api.md):
//	                    lua (default, atomic Redis script), naive (non-atomic
//	                    baseline that oversells), db-lock (Postgres row lock),
//	                    db-optimistic (Postgres version check)
//	NAIVE_DELAY         naive only: pause between the stock check and the DECR,
//	                    to widen the race window, default 0 (e.g. "5ms")
//	POSTGRES_DSN        db strategies only, default postgres://postgres:postgres@localhost:5432/orders
//	                    (same variable as the worker)
//	POSTGRES_MAX_CONNS  db strategies only: connection pool size, default 20
//	OPTIMISTIC_MAX_RETRIES  db-optimistic only: retries after a lost version race, default 10
package main

import (
	"context"
	"os"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/redis/go-redis/v9"

	"flashsale/internal/inventory"
	"flashsale/internal/platform"
)

func main() {
	srv := platform.New("inventory", "8082")
	log := srv.Log
	fail := func(msg string, err error) { log.Error(msg, "err", err); os.Exit(1) }

	confirmTimeout := platform.EnvDuration("MQ_CONFIRM_TIMEOUT", time.Second)

	// A wrong value would silently run a different experiment, so stop here.
	strategy, err := inventory.ParseStrategy(platform.Env("INVENTORY_STRATEGY", string(inventory.StrategyLua)))
	if err != nil {
		fail("bad INVENTORY_STRATEGY", err)
	}
	cfg := inventory.Config{Strategy: strategy, NaiveDelay: platform.EnvDuration("NAIVE_DELAY", 0)}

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

	// Postgres, only for the db strategies (the stock count lives there). The
	// pool connects lazily: if Postgres is down at startup, requests get 503
	// DB_UNAVAILABLE until it comes back.
	var pool *pgxpool.Pool
	if strategy.UsesPostgres() {
		pgCfg, err := pgxpool.ParseConfig(platform.Env("POSTGRES_DSN", "postgres://postgres:postgres@localhost:5432/orders"))
		if err != nil {
			fail("bad POSTGRES_DSN", err)
		}
		// Under db-lock, requests for one sku hold their connection while they
		// wait for the row lock, so the pool size caps concurrency.
		pgCfg.MaxConns = int32(platform.EnvInt("POSTGRES_MAX_CONNS", 20))
		if pool, err = pgxpool.NewWithConfig(context.Background(), pgCfg); err != nil {
			fail("postgres pool", err)
		}
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		if err := pool.Ping(ctx); err != nil {
			log.Warn("postgres not reachable at startup", "postgres", pgCfg.ConnConfig.Host, "err", err)
		}
		cancel()
		if cfg.DB, err = inventory.NewPostgresStock(pool, strategy, platform.EnvInt("OPTIMISTIC_MAX_RETRIES", 10)); err != nil {
			fail("bad db strategy config", err)
		}
		log.Info("postgres", "host", pgCfg.ConnConfig.Host, "max_conns", pgCfg.MaxConns)
	}

	inventory.New(rdb, pub, cfg).Routes(srv.Router)
	log.Info("config", "redis", opts.Addr, "strategy", cfg.Strategy, "naive_delay", cfg.NaiveDelay.String(),
		"mq_confirm_timeout", confirmTimeout.String())

	// Run blocks until SIGTERM and drains in-flight requests first, so their
	// publishes finish before the RabbitMQ connection is closed.
	srv.Run()
	pub.Close()
	rdb.Close()
	if pool != nil {
		pool.Close()
	}
}
