COMPOSE = docker compose -f docker/docker-compose.yml --env-file .env

.PHONY: up down reset register migrate seed indexes reindex indexer canary api ui dlt-list dlt-replay reliability topics logs lint test smoke search-check leakage llm-check answer-check observe-up alerts-check alerts-drill recall dashboard eval freshness
up:        ## start infra and register the Debezium connector
	cp -n .env.example .env || true
	$(COMPOSE) up -d --build
	./scripts/ensure-topics.sh
	@echo "waiting for Kafka Connect (up to 180s)..."; \
	for i in $$(seq 1 60); do \
	  curl -sf http://localhost:8083/connectors >/dev/null && break; \
	  if [ $$i -eq 60 ]; then echo "Kafka Connect not ready; check: $(COMPOSE) ps -a"; exit 1; fi; \
	  sleep 3; \
	done
	./scripts/register-connector.sh
down:
	$(COMPOSE) down
reset:     ## wipe all volumes
	$(COMPOSE) down -v
register:
	./scripts/register-connector.sh
migrate:   ## apply db/schema.sql to the running database (idempotent)
	$(COMPOSE) exec -T postgres sh -c 'psql -q -v ON_ERROR_STOP=1 -U "$$POSTGRES_USER" -d "$$POSTGRES_DB"' < db/schema.sql
seed: migrate   ## load the HERB dataset (downloads it on first run; safe to re-run)
	python scripts/load_herb.py
indexes:   ## create the OpenSearch indexes and Qdrant collection (idempotent)
	python -m services.indexer.indexes
reindex:   ## DESTRUCTIVE: drop the indexes + indexer offsets; next `make indexer` replays the topic
	python -m services.indexer.indexes --drop
indexer:   ## run the indexer: Kafka CDC events -> OpenSearch + Qdrant (Ctrl-C to stop)
	python -m services.indexer
canary:    ## update the canary row every 10s; the query API serves only while it is fresh
	python -m services.canary
api:       ## query API on 127.0.0.1:8000 with dev tokens (scripts/mint_token.py); needs indexer + canary
	AUTH_DEV_MODE=1 python -m services.query_api
ui:        ## demo console on http://127.0.0.1:8090 (needs make api); Live change writes demo rows, deleted on exit
	python -m services.demo_ui
dlt-list:  ## show events parked in the dead-letter topic
	python -m services.dlt_replayer list
dlt-replay: ## re-send pending parked events to the CDC topic (ARGS='--doc-id 7 --dry-run')
	python -m services.dlt_replayer replay $(ARGS)
topics:
	$(COMPOSE) exec kafka kafka-topics --bootstrap-server kafka:29092 --list
logs:
	$(COMPOSE) logs -f --tail=100
lint:
	ruff check .
test:
	pytest
smoke:     ## insert/update/delete a row and verify the CDC events in Kafka
	python scripts/smoke.py
reliability: ## Phase 2 check on throwaway topics/indexes; briefly STOPS Qdrant; needs `make indexer` for the schema-change step
	python scripts/reliability_check.py $(ARGS)
search-check: ## Phase 3 done-when check against the running API: exact ids, paraphrases, hybrid
	python scripts/search_check.py
llm-check: ## real calls to every configured LLM provider (opt-in: spends free-tier quota; load keys first: set -a; source .env; set +a)
	RUN_LIVE_LLM=1 pytest tests/test_llm_live.py -v -rs
answer-check: ## Phase 4 check of the running API's /answer with real models (needs indexer, canary, api and a key)
	python scripts/answer_check.py $(ARGS)
leakage:   ## Phase 3 leakage suite (needs indexer, canary, api). Writes test rows and STOPS Qdrant/OpenSearch; ARGS=--read-only for sections 1-2
	python -m eval.leakage $(ARGS)
observe-up: ## start Prometheus, Pushgateway and Grafana (dashboard at http://localhost:3000, admin/admin)
	$(COMPOSE) up -d prometheus pushgateway grafana
alerts-check: ## promtool: validate the alert rules and run their unit tests (needs Docker; no stack)
	docker run --rm --entrypoint promtool -v "$(CURDIR)/docker/prometheus:/rules:ro" prom/prometheus:v2.54.1 check rules /rules/alerts.yml
	docker run --rm --entrypoint promtool -v "$(CURDIR)/docker/prometheus:/rules:ro" prom/prometheus:v2.54.1 test rules /rules/alerts_test.yml
dashboard: ## regenerate docker/grafana/dashboards/pipeline.json from scripts/build_dashboard.py
	python scripts/build_dashboard.py
recall:    ## recall of the running API on all HERB answerable questions (needs indexer, canary, api); ARGS='--push --limit 5'
	python -m eval.recall $(ARGS)
eval:      ## Phase 6: freshness, recall, isolation and DLQ recovery in one table (needs indexer, canary, api). ARGS='--quick' / '--full' (full STOPS Qdrant/OpenSearch: ask first)
	python -m eval.run $(ARGS)
freshness: ## Phase 6 freshness benchmark alone: rows at a steady rate, commit -> searchable p50/p95/p99 (ARGS='--rows 200 --rate 10')
	python -m eval.freshness $(ARGS)
alerts-drill: ## fire the parked/paused alerts with the real indexer loop on a throwaway DLT topic (needs the stack + Prometheus scraping :8002, see the script)
	python scripts/alerts_drill.py
