COMPOSE = docker compose -f docker/docker-compose.yml --env-file .env

.PHONY: up down reset register seed topics logs lint test smoke
up:        ## start infra and register the Debezium connector
	cp -n .env.example .env || true
	$(COMPOSE) up -d --build
	@until curl -sf http://localhost:8083/connectors >/dev/null; do sleep 3; done
	./scripts/register-connector.sh
down:
	$(COMPOSE) down
reset:     ## wipe all volumes
	$(COMPOSE) down -v
register:
	./scripts/register-connector.sh
seed:
	./scripts/seed.sh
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
