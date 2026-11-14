// Worker (owner: C) -- entry point.
//
// Consumes OrderReserved from RabbitMQ, writes the order to Postgres, then sets
// order:{order_id} status=confirmed in Redis. The logic lives in internal/worker;
// the message contract is design_docs/mq-contract.md.
//
// HTTP on 8083 serves only /healthz and /metrics (shared template).
//
// If the RabbitMQ connection drops, the process exits with status 1 and docker
// compose restarts it (restart: on-failure). Unacked messages are redelivered,
// and the Worker already handles duplicates.
package main

import (
	"context"
	"os"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	amqp "github.com/rabbitmq/amqp091-go"
	"github.com/redis/go-redis/v9"

	"flashsale/internal/platform"
	"flashsale/internal/worker"
)

func main() {
	srv := platform.New("worker", "8083")
	log := srv.Log
	fail := func(msg string, err error) { log.Error(msg, "err", err); os.Exit(1) }

	// Messages processed at the same time (= goroutines = RabbitMQ prefetch).
	concurrency := platform.EnvInt("WORKER_CONCURRENCY", 10)
	opTimeout := platform.EnvDuration("WORKER_OP_TIMEOUT", 5*time.Second)

	// ---- Postgres ----
	pgCfg, err := pgxpool.ParseConfig(platform.Env("POSTGRES_DSN", "postgres://postgres:postgres@localhost:5432/orders"))
	if err != nil {
		fail("bad POSTGRES_DSN", err)
	}
	pgCfg.MaxConns = int32(concurrency) // one connection per goroutine
	pool, err := pgxpool.NewWithConfig(context.Background(), pgCfg)
	if err != nil {
		fail("postgres pool", err)
	}

	// ---- Redis ----
	redisOpts, err := redis.ParseURL(platform.Env("REDIS_URL", "redis://localhost:6379/0"))
	if err != nil {
		fail("bad REDIS_URL", err)
	}
	rdb := redis.NewClient(redisOpts)

	// ---- RabbitMQ ----
	conn, err := amqp.Dial(platform.Env("AMQP_URL", "amqp://guest:guest@localhost:5672/"))
	if err != nil {
		fail("rabbitmq connect", err)
	}

	c := &worker.Consumer{
		Conn:        conn,
		Handler:     &worker.Handler{Orders: &worker.PostgresOrders{Pool: pool}, Status: &worker.RedisStatus{RDB: rdb}, Log: log},
		Concurrency: concurrency,
		OpTimeout:   opTimeout,
		Log:         log,
	}
	go func() { fail("consumer stopped", c.Run()) }()

	log.Info("config", "postgres", pgCfg.ConnConfig.Host, "redis", redisOpts.Addr, "concurrency", concurrency, "op_timeout", opTimeout.String())
	srv.Run()
}
