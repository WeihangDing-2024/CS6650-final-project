.PHONY: up down reset ps logs psql redis-cli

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
