SHELL := /bin/bash
.DEFAULT_GOAL := help

.PHONY: up down seed smoke help

# Load .env so make can see POSTGRES_* / DATABASE_URL
ifneq (,$(wildcard ./.env))
include .env
export
endif

up: ## Start local Postgres
	docker compose up -d --wait

down: ## Stop Postgres (data volume persists)
	docker compose down

# seed: ## Generate synthetic audit events into Postgres
# 	uv run python src/ingest/generate.py --rows 1000000

# smoke: ## Show event counts by action
# 	docker compose exec -T postgres \
# 		sh -c 'psql -U "$$POSTGRES_USER" -d "$$POSTGRES_DB" \
# 		-c "SELECT action, count(*) AS n FROM audit_events GROUP BY 1 ORDER BY 2 DESC;"'

help: ## Show this help
	@grep -E '^[a-zA-Z_-]+:.*?## .*$$' $(MAKEFILE_LIST) | \
		awk 'BEGIN {FS = ":.*?## "}; {printf "  %-8s %s\n", $$1, $$2}'
