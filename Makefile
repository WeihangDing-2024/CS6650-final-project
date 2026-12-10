.PHONY: up down reset ps logs psql redis-cli seed experiment smoke

PYTHON ?= python3
SKUS   ?= 1
STOCK  ?= 1000
CONFIG ?= experiments/smoke.toml

## start all infrastructure (detached) and wait for health checks
up:
	docker compose up -d --wait

## stop containers, keep data volumes
down:
	docker compose down

## stop containers AND wipe data volumes (re-runs init.sql / definitions.json next up)
reset:
	docker compose down -v

ps:
	docker compose ps

logs:
	docker compose logs -f --tail=100

psql:
	docker compose exec postgres psql -U postgres -d orders

redis-cli:
	docker compose exec redis redis-cli

## reset Redis / Postgres / RabbitMQ to a fresh experiment start (make seed SKUS=1 STOCK=1000)
seed:
	$(PYTHON) scripts/seed.py --skus $(SKUS) --stock $(STOCK)

## run one experiment configuration end to end (make experiment CONFIG=experiments/e1-spike.toml)
experiment:
	$(PYTHON) harness/run_experiment.py $(CONFIG)

## one order through the whole path; leaves existing data alone (python scripts/smoke.py --aws for AWS)
smoke:
	$(PYTHON) scripts/smoke.py
## end-to-end checks on the compose stack; wipes its data (make e2e, or make e2e SECTIONS="basic rollback")
e2e: up
	scripts/e2e.sh $(SECTIONS)
