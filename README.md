# CS6650 Final Project: Flash-Sale Order System

Three Go services (Order API -> Inventory -> RabbitMQ -> Worker) with stock in Redis
and orders in Postgres. The point of the project is the experiments: scaling and
failure behaviour of a distributed system under load.

## Quick start

```bash
make up        # start Redis, RabbitMQ, Postgres, Prometheus, Grafana (+ exporters)
make ps        # check health
make down      # stop, keep data
make reset     # stop and wipe volumes (re-runs schema + queue definitions)
```

## Ports and credentials (local dev only)

| Component | URL / address | Credentials |
|-----------|---------------|-------------|
| Redis | `localhost:6379` | none |
| RabbitMQ AMQP | `amqp://guest:guest@localhost:5672/` | guest / guest |
| RabbitMQ UI | http://localhost:15672 | guest / guest |
| Postgres | `postgres://postgres:postgres@localhost:5432/orders` (port is `POSTGRES_PORT` if set, e.g. `POSTGRES_PORT=5433 make up`) | postgres / postgres |
| Prometheus | http://localhost:9090 | none |
| Grafana | http://localhost:3000 | anonymous admin (admin / admin) |
| Order API | `localhost:8081` | none |
| Inventory | `localhost:8082` | none |
| Worker | `localhost:8083` (healthz + metrics only) | none |

## Layout

```
docker-compose.yml        infrastructure
Makefile                  up / down / reset / psql / redis-cli
infra/
  redis/redis.conf        persistence knobs for the Redis-crash experiment
  rabbitmq/               definitions.json = exchanges, queues (main / retry / DLQ)
  postgres/init.sql       schema (tables and reasons: design_docs/postgres-schema.md)
  prometheus/             scrape config
  grafana/provisioning    datasource + dashboard provider
cmd/<service>/            Go services (order-api, inventory, worker)
internal/platform/        shared service template (owner A) -- see its README
internal/orderapi/        Order API (owner A): create.go (POST /orders), get.go (GET /orders/{id}),
                          respond.go (responses + orders_total), inventory.go (client),
                          store.go + lua/claim.lua (idempotency record and in-flight lock in Redis),
                          limiter.go (RATE_LIMIT_MODE local / redis / off); file map in orderapi.go
internal/worker/          Worker (owner C): message parsing, Postgres + Redis writes, RabbitMQ consumer
scripts/publish_test.py   pretends to be Inventory: publishes OrderReserved and checks the Worker confirmed it
design_docs/              design docs, by owner: inventory-api / redis-keys (B), order-api / order-api-redis-keys (A)
```

## Ownership

| Who | Service | Shared pieces |
|-----|---------|---------------|
| A | Order API | Go service template (healthz, metrics, request id, logging) |
| B | Inventory | seed script |
| C | Worker | docker compose infra, schema, queues, Locust load test, reconciliation script |
