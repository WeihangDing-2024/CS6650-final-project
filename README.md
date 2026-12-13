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

## Smoke test

One order through the whole path (Order API → Inventory → RabbitMQ → Worker → Postgres), checked at
every step. It seeds its own sku and leaves existing data alone, so it can run any time, e.g. right
after a deploy or before an experiment. Standard-library Python only.

```bash
python scripts/smoke.py          # local compose (make up first); or: make smoke
python scripts/smoke.py --aws    # the AWS deployment, see deploy/aws/README.md
```

## Running on AWS

Order API and Inventory behind ALBs, all three services on ECS Fargate with a replica count each,
storage on one EC2 host: [deploy/aws/README.md](deploy/aws/README.md).
Experiments run there with the same configs, from a load generator inside the VPC:
`python deploy/aws/experiment.py experiments/<name>.toml` ([deploy/aws/README.md](deploy/aws/README.md#run-an-experiment)).

## End-to-end check

Before merging a PR, run the whole order path on compose (Order API → Inventory → RabbitMQ →
Worker → Postgres). It wipes the stack's data, needs `curl` and `jq`, and takes about a minute.
Inventory must run the default `lua` strategy.

```bash
make e2e                               # all sections; exits non-zero if any check fails
make e2e SECTIONS="basic rollback"     # some of: basic oversell samekey ratelimit outage rollback metrics
```

## Running an experiment

Every experiment uses the same harness, so variants are measured with the same workload,
metrics and run protocol. One configuration = one TOML file in `experiments/`.

```bash
pip install -r scripts/requirements.txt              # once (locust, redis, psycopg)
make up                                              # stack running and healthy
make experiment CONFIG=experiments/smoke.toml        # about a minute; checks everything works
python harness/run_experiment.py experiments/e1-spike.toml --repeats 1   # a quick single run
```

Buyers arrive on the configured schedule whether or not earlier buyers are done, and
each retries on its own, so a slow system gets more load, not less. One machine can only
keep so many requests in flight (`max_in_flight`, about 4,000 connections at most here);
when the client is the limit, the run log says so and `rate.csv` shows when.

Each run: reset and seed (`scripts/seed.py`), Locust load, wait until the main and retry
queues are empty, export Prometheus metrics for the run window, reconciliation; repeated
`repeats` times (default 3). Output goes to `results/<name>/<UTC time>/` (git-ignored):

| File | What |
|------|------|
| `summary.csv` | one row per run (buyers by outcome, requests, retries, client p50/p99, new buyers sent per second, requests in flight, late requests, drain time, DLQ, peak queue depth, reconciliation), then median / min / max |
| `run-<i>/requests.csv` | every HTTP attempt the client made, with the `order_id` it got back |
| `run-<i>/rate.csv` | per second: buyers planned vs actually sent, retries, requests in flight, client wait |
| `run-<i>/metrics.csv` | Prometheus series for the run window; queries in `harness/export_metrics.py` |
| `run-<i>/run.json` | timestamps, fault events, drain time, reconciliation with per-sku numbers |
| `config.toml`, `meta.json` | the config as run; git commit, versions, container state |

To write your own configuration, copy `experiments/smoke.toml` (every field is explained
there). Service settings for one configuration go under `[services]`, e.g.
`order-api = { RATE_LIMIT_MODE = "off" }`; a mid-run failure goes under `[fault]`.
Extra PromQL for your experiment goes under `[metrics.extra]`.

Reconciliation (`harness/reconcile.py`) runs at the end of every run and compares the
stock sold, the orders in Postgres and the `order_id`s the clients got 202 for:

| Column in `summary.csv` | Meaning (0 = nothing wrong) |
|------|------|
| `oversold` | units sold beyond a sku's starting stock: orders beyond it, or remaining stock below zero |
| `lost_orders` | a client got 202, Postgres has no such order |
| `sold_without_order` | stock sold minus orders: stock was deducted and no order exists. `MQ_TIMEOUT` and messages in the DLQ cause it, so read it next to `dlq_end`. Negative = more orders than stock deducted |

A run whose clients sent no requests is reported as `no_data`, not as ok.

It reads the remaining stock from the store the Inventory strategy uses, so the strategy
must be in the config: `inventory = { INVENTORY_STRATEGY = "db-lock" }` under `[services]`
(default `lua`). If the running Inventory uses a different one, e.g. one set from the
shell, the experiment stops before it changes a service setting or starts a run.
To reconcile again by hand, before the next run resets the state:
`python harness/reconcile.py results/<name>/<UTC time>/run-1`.

### E4: Worker and Postgres under failure and backlog

These ran on local docker compose. The Worker failures, the compose add-ons and `redis_loss.py`
are local only: on AWS `[fault]` reaches the data host services, not a Worker replica
([deploy/aws/README.md](deploy/aws/README.md)). Each config's header says what it asks, why
these values and what to expect.

```bash
# one Worker: failures, backlog under a step load, bursts; two first looks (one run each)
for c in e4-postgres-stop e4-worker-kill e4-worker-stop e4-postgres-stop-db-lock \
         e4-step-conc10 e4-step-conc40 e4-spike-lua e4-spike-db-lock \
         e4-probe-rabbitmq-stop e4-probe-redis-kill; do
  python harness/run_experiment.py experiments/$c.toml
done

# more Workers: experiments/compose/<name>.yml adds the Worker containers;
# with_compose.sh starts the stack with it and puts the default stack back afterwards.
# Run without it, these three stop: they would measure the default stack (one Worker)
for c in e4-2workers-kill-one e4-step-2workers e4-step-4workers; do
  harness/with_compose.sh experiments/compose/$c.yml python harness/run_experiment.py experiments/$c.toml
done

# Redis loses all its data mid-sale and is rebuilt from Postgres (scripts/rebuild_redis.py),
# after the queue is empty and, for comparison, too early
harness/with_compose.sh experiments/compose/e4-redis-loss.yml \
    python harness/redis_loss.py drain-first too-early --repeats 3

# tables and figures from the latest results of each -> results/e4-report/
pip install -r analysis/requirements.txt
python analysis/e4_worker.py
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
  prometheus/             scrape config; prometheus.workers-<n>.yml for the experiments with n Workers
  grafana/provisioning    datasource + dashboard provider
cmd/<service>/            Go services (order-api, inventory, worker)
internal/platform/        shared service template (owner A) -- see its README
internal/orderapi/        Order API (owner A): create.go (POST /orders), get.go (GET /orders/{id}),
                          respond.go (responses + orders_total), inventory.go (client),
                          store.go + lua/claim.lua (idempotency record and in-flight lock in Redis),
                          limiter.go (RATE_LIMIT_MODE local / redis / off); file map in orderapi.go
internal/worker/          Worker (owner C): message parsing, Postgres + Redis writes, RabbitMQ consumer
scripts/publish_test.py   pretends to be Inventory: publishes OrderReserved and checks the Worker confirmed it
scripts/smoke.py          smoke test: one order through the whole path, local or on AWS
scripts/rebuild_redis.py  rebuilds Inventory's Redis keys from Postgres after Redis lost its data
deploy/aws/               Terraform for AWS Learner Lab (ALB, ECS Fargate, data host, load generator);
                          experiment.py runs an experiment there
harness/                  test harness (owner C): run_experiment.py (run protocol), locustfile.py
                          (workload), export_metrics.py (Prometheus -> CSV), expconfig.py (config fields),
                          aws.py (the same harness against the AWS deployment),
                          with_compose.sh (a run with one more compose file), redis_loss.py
                          (the Redis-loss experiment)
experiments/*.toml        one file per experiment configuration; smoke.toml documents every field
experiments/compose/      compose add-ons for the experiments that need more containers (more Workers)
analysis/                 tables and figures from results/: e2_inventory.py, e4_worker.py
design_docs/              design docs, by owner: inventory-api / redis-keys (B), order-api / order-api-redis-keys (A)
```

## Ownership

| Who | Service | Shared pieces |
|-----|---------|---------------|
| A | Order API | Go service template (healthz, metrics, request id, logging) |
| B | Inventory | seed script |
| C | Worker | docker compose infra, schema, queues, Locust load test, reconciliation script |
