# CS6650 Final Project: Flash-Sale Order System

A flash sale puts a few thousand units on sale at a set time, and tens of thousands of buyers
arrive in the same second. It goes wrong in three ways:

1. **Oversell**: the same unit is sold twice.
2. **Crash**: the spike takes the service down.
3. **Lost order**: the buyer is told yes, and no order is kept.

We built a small order system for this case (three Go services, Redis, RabbitMQ, Postgres)
to measure, not just claim, how a distributed design avoids those failures and what each choice
costs. The service exists for the experiments: five questions, each a trade-off, each answered
with load tests that end in a reconciliation of stock, orders and client answers.

| # | Question |
|---|----------|
| 1 | **Rate limiting**: does a rate limit still work once the Order API has several copies? |
| 2 | **Retries**: when responses time out and clients retry, do buyers get duplicate orders or wrong answers? |
| 3 | **Inventory**: Redis Lua, Postgres row lock or optimistic lock: which is fastest without overselling? |
| 4 | **Failure**: what happens to orders when Postgres, RabbitMQ or Redis fails mid-sale? |
| 5 | **Scaling**: how far does adding replicas raise capacity, and what becomes the bottleneck? |

## Submission: graded components

| Component | Where |
|-----------|-------|
| **Code** | This repository: services, experiment harness, experiment configs and analysis scripts. Progress over time: [commit history](https://github.com/WeihangDing-2024/CS6650-final-project/commits/main), [pull requests](https://github.com/WeihangDing-2024/CS6650-final-project/pulls?q=is%3Apr), [issues](https://github.com/WeihangDing-2024/CS6650-final-project/issues?q=is%3Aissue), [design decision log](design_docs/design-decisions.md) |
| **Project Management** | [submission/project-management.pdf](submission/project-management.pdf) |
| **Experiments report** | [submission/experiments-report.pdf](submission/experiments-report.pdf); how to rerun each experiment: [Experiments](#experiments) below |
| **Final presentation** | [submission/presentation-slides.pdf](submission/presentation-slides.pdf) |

## Team

| Member | Role | Owns | GitHub | Name in commits |
|--------|------|------|--------|-----------------|
| Yue (Jade) Huang | A | Order API: validation, idempotency, rate limiting; Go service template (healthz, metrics, request id, logging) | [YueHuang22](https://github.com/YueHuang22) | Yue Huang |
| Weihang (May) Ding | B | Inventory: stock strategies (Redis Lua, Postgres row lock / optimistic lock), RabbitMQ publish; seed script; AWS deployment | [WeihangDing-2024](https://github.com/WeihangDing-2024) | Weihang, Weihang Ding |
| Yifei (Jeff) Ma | C | Worker; infrastructure: docker compose, schema, queues, Locust load test, reconciliation | [VanK33](https://github.com/VanK33) | Jeff Ma, VanK33 |

The design docs and code comments refer to owners as A, B and C.

## Architecture

```
Buyers (Locust) -> ALB -> Order API x N -> Inventory x M -> RabbitMQ -> Worker x K -> Postgres
                              |               |
                              +---> Redis <---+   stock, idempotency records, rate limit
                Prometheus + Grafana: RED metrics, queue depth, business outcomes
```

- **Sync path** Buyer → Order API → Inventory: the buyer gets `202 Accepted` with an `order_id` once
  the unit is reserved in Redis and the `OrderReserved` message is confirmed by RabbitMQ.
- **Async path** RabbitMQ → Worker → Postgres: the order is written later, which keeps the database
  off the hot path.
- **When something fails**: if the publish fails, Inventory gives the stock back and the client gets a
  503 and retries with the same `Idempotency-Key`. If the Worker's write fails, the message goes to a
  retry queue, then to the DLQ. The same key twice gives the same `order_id`, and the stock is taken once.

Locally everything runs in docker compose. On AWS the three services run on ECS Fargate behind
ALBs, the data stores on one EC2 host ([deploy/aws/README.md](deploy/aws/README.md)). API contracts
and data layouts are in [design_docs/](design_docs/).

## Prerequisites

| For | Needs |
|-----|-------|
| Local stack | Docker with Compose v2 (`docker compose up --wait`), `make` (or run the `docker compose` lines in the [Makefile](Makefile) by hand) |
| Experiments and scripts | Python 3.11 or newer (`tomllib`), `pip install -r scripts/requirements.txt`; analysis also `pip install -r analysis/requirements.txt`. A virtualenv is easiest; `make` calls `python3`, set `make ... PYTHON=python` if that is the one with the packages |
| Go unit tests | Go 1.27+ as in `go.mod` (`go test ./...`); not needed to run the stack, the images build inside Docker |
| `make e2e` | bash, `curl`, `jq` |
| AWS runs | AWS Learner Lab, AWS CLI, Terraform 1.6+, an EC2 key pair ([deploy/aws/README.md](deploy/aws/README.md)) |

## Quick start

```bash
make up        # build and start the three services (Order API, Inventory, Worker) and
               # Redis, RabbitMQ, Postgres, Prometheus, Grafana (+ exporters); the first build takes a few minutes
make ps        # check health
make down      # stop, keep data
make reset     # stop and wipe volumes (re-runs schema + queue definitions)
go test ./...  # unit tests
```

## Smoke test

One order through the whole path (Order API → Inventory → RabbitMQ → Worker → Postgres), checked at
every step. It seeds its own sku and leaves existing data alone, so it can run any time, e.g. right
after a deploy or before an experiment. Standard-library Python only.

```bash
python scripts/smoke.py          # local compose (make up first); or: make smoke
python scripts/smoke.py --aws    # the AWS deployment, see deploy/aws/README.md
```

## End-to-end check

Before merging a PR, run the whole order path on compose (Order API → Inventory → RabbitMQ →
Worker → Postgres). It wipes the stack's data, needs `curl` and `jq`, and takes about a minute.
Inventory must run the default `lua` strategy.

```bash
make e2e                               # all sections; exits non-zero if any check fails
make e2e SECTIONS="basic rollback"     # some of: basic oversell samekey ratelimit outage rollback metrics
```

## Experiments

The numbering follows the [experiments report](submission/experiments-report.pdf). Config files
and analysis scripts carry a file prefix (`e1-` … `e5-`), which matches the report except for two:
report E2 uses the `e3-` files and report E3 the `e2-` files, named before the report was ordered.

| Report | Question / trade-off | Configs (`experiments/`) | Where | Tables and figures |
|--------|----------------------|--------------------------|-------|--------------------|
| E1 Rate limit across replicas | per-instance token bucket (free, but N instances admit N × L) vs shared Redis counter (holds L, one Redis call per request) | `e1-rl-aws-{local,localdiv,redis}-n{1,2,4}.toml` (8 configs) | AWS | [analysis/e1_ratelimit.py](analysis/e1_ratelimit.py) |
| E2 Retries and idempotency | retry with the same `Idempotency-Key`, a new key, or no retry, when 30% of replies are lost | `e3-idem-none.toml`, `e3-idem-same-key.toml`, `e3-idem-new-key.toml` | local + [scripts/slow_response_proxy.py](scripts/slow_response_proxy.py) | [analysis/e3_idempotency.py](analysis/e3_idempotency.py) |
| E3 Inventory strategy | Redis Lua vs Postgres row lock vs optimistic lock (naive GET-then-DECR as the unsafe control): speed under contention vs one source of truth | `e2-pilot2-*.toml` (one hot sku), `e2-spread-*.toml` (100 skus), `e2-spike-*.toml` (sell-out) | AWS | [analysis/e2_inventory.py](analysis/e2_inventory.py) |
| E4 Failure and backlog | accept an order before it is in Postgres: survives outages and bursts, at the cost of late writes and an ordered recovery | `e4-*.toml`, `experiments/compose/e4-*.yml`, [harness/redis_loss.py](harness/redis_loss.py) | local | [analysis/e4_worker.py](analysis/e4_worker.py) |
| E5 Horizontal scaling | where the bottleneck moves as replicas are added | `e5-scale-n{1,2,4}.toml`, `e5-scale-orderapi-n4.toml` | AWS | [analysis/e5_scaling.py](analysis/e5_scaling.py) |

Earlier runs, not in the report: `e1-spike*.toml` (first local correctness spike, not part of report E1),
`ratelimit-{off,local,redis}.toml` (local overload with one Order API), `e2-pilot-{lua,db-lock}.toml`
(first Inventory pilot, 0.5 vCPU tasks: it measured the task size, not Redis, so pilot 2 doubled the CPU).

Each config's header says what it asks, why these values and what to expect.
Results go to `results/` (git-ignored); the report's numbers come from those runs.

### Run them

```bash
pip install -r scripts/requirements.txt -r analysis/requirements.txt

# E1, E3, E5 run on AWS (deployment up: deploy/aws/README.md). experiment.py applies each
# config's services and replica counts with Terraform, then runs it from the load generator.
python deploy/aws/experiment.py experiments/e1-rl-aws-*.toml                    # E1
python analysis/e1_ratelimit.py                                                  #    -> results/e1-report/
python deploy/aws/experiment.py experiments/e2-pilot2-*.toml \
    experiments/e2-spread-*.toml experiments/e2-spike-*.toml                     # E3, with task_cpu = 1024
python analysis/e2_inventory.py                                                  #    -> results/e2-report/
python deploy/aws/experiment.py experiments/e5-scale-*.toml                      # E5
python analysis/e5_scaling.py                                                    #    -> results/e5-report/

# E2 runs locally, with a proxy in front of the Order API that holds back 30% of the answers
make up
python scripts/slow_response_proxy.py --listen 8090 --target localhost:8081 --delay-s 1.5 --fraction 0.3 &
for c in e3-idem-none e3-idem-same-key e3-idem-new-key; do
  python harness/run_experiment.py experiments/$c.toml
done
python analysis/e3_idempotency.py                                                #    -> results/e3-report/
```

E3 ran with 1 vCPU per Fargate task: set `task_cpu = 1024` (and a matching `task_memory`) in
`deploy/aws/terraform.tfvars` first. E1 and E5 use the default 0.5 vCPU (`task_cpu = 512`).

**E4** ran on local docker compose. The Worker failures, the compose add-ons and `redis_loss.py`
are local only: on AWS `[fault]` reaches the data host services, not a Worker replica.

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
python analysis/e4_worker.py
```

### The harness

Every experiment uses the same harness, so variants are measured with the same workload,
metrics and run protocol. One configuration = one TOML file in `experiments/`.

```bash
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

### Running on AWS

Order API and Inventory behind ALBs, all three services on ECS Fargate with a replica count each,
storage on one EC2 host: [deploy/aws/README.md](deploy/aws/README.md).
Experiments run there with the same configs, from a load generator inside the VPC:
`python deploy/aws/experiment.py experiments/<name>.toml` ([deploy/aws/README.md](deploy/aws/README.md#run-an-experiment)).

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
submission/               graded PDFs: project management, experiments report, presentation slides
docker-compose.yml        local stack: data stores, monitoring and the three services
Makefile                  up / down / reset / ps / psql / redis-cli / seed / experiment / smoke / e2e
cmd/<service>/            main.go + Dockerfile of each service (order-api, inventory, worker)
internal/
  platform/               shared service template (A): healthz, metrics, request id, logging; see its README
  orderapi/               Order API (A): create.go (POST /orders), get.go (GET /orders/{id}),
                          respond.go (responses + orders_total), inventory.go (client),
                          store.go + lua/claim.lua (idempotency record and in-flight lock in Redis),
                          limiter.go (RATE_LIMIT_MODE local / redis / off); file map in orderapi.go
  inventory/              Inventory (B): handler.go (HTTP), reserve.go + lua/reserve.lua (Redis Lua),
                          postgres.go + db.go (row lock / optimistic lock), naive.go (unsafe control),
                          publisher.go (RabbitMQ publish with confirms), release.go + lua/release.lua
                          (gives the stock back when the publish fails)
  worker/                 Worker (C): message parsing, Postgres + Redis writes, RabbitMQ consumer
  messages/               OrderReserved, the message Inventory publishes and the Worker consumes
  rediskeys/              Redis key names shared by the services
infra/
  redis/redis.conf        persistence knobs for the Redis-crash experiment
  rabbitmq/               definitions.json = exchanges, queues (main / retry / DLQ)
  postgres/init.sql       schema (tables and reasons: design_docs/postgres-schema.md)
  prometheus/             scrape config; prometheus.workers-<n>.yml for the experiments with n Workers,
                          prometheus.aws.yml for AWS
  grafana/provisioning    datasource + dashboard
scripts/
  smoke.py                smoke test: one order through the whole path, local or on AWS
  e2e.sh                  end-to-end checks on compose (make e2e)
  seed.py                 resets Redis / Postgres / RabbitMQ to a fresh experiment start
  rebuild_redis.py        rebuilds Inventory's Redis keys from Postgres after Redis lost its data
  slow_response_proxy.py  TCP proxy that delays a share of the answers (E2)
  publish_test.py         pretends to be Inventory: publishes OrderReserved and checks the Worker confirmed it
harness/                  experiment harness (C): run_experiment.py (run protocol), locustfile.py
                          (workload), export_metrics.py (Prometheus -> CSV), expconfig.py (config fields),
                          reconcile.py (stock vs orders vs client answers), aws.py (the same harness
                          against the AWS deployment), with_compose.sh (a run with one more compose
                          file), redis_loss.py (the Redis-loss experiment)
experiments/*.toml        one file per experiment configuration; smoke.toml documents every field
experiments/compose/      compose add-ons for the experiments that need more containers (more Workers)
analysis/                 tables and figures from results/, one script per report experiment:
                          e1_ratelimit.py, e2_inventory.py, e3_idempotency.py, e4_worker.py, e5_scaling.py
                          (common.py: shared helpers for e1, e3 and e5)
deploy/aws/               Terraform for AWS Learner Lab (ALB, ECS Fargate, data host, load generator);
                          experiment.py runs an experiment there
design_docs/              design-decisions.md (decision log), mq-contract.md (OrderReserved and queues),
                          postgres-schema.md, inventory-api.md + redis-keys.md (B),
                          order-api.md + order-api.openapi.yaml + order-api-redis-keys.md (A)
```
