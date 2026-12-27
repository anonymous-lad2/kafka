SHELL := /usr/bin/env bash
COMPOSE := docker compose
TOPIC ?= orders
GROUP ?= orders-lab
ENDPOINT ?= health

.PHONY: help up down reset ps logs init topics describe produce consume groups group offsets smoke actuator test

help:
	@echo "Kafka lab"
	@echo ""
	@echo "  make up        start Kafka + UI and wait for health"
	@echo "  make down      stop the stack (keeps data)"
	@echo "  make reset     stop, delete volumes, start, create topics"
	@echo "  make init      create orders and orders.DLT"
	@echo "  make topics    list topics"
	@echo "  make describe  describe TOPIC (default: orders)"
	@echo "  make produce   key:value console producer on TOPIC"
	@echo "  make consume   console consumer on TOPIC in GROUP"
	@echo "  make groups    list consumer groups"
	@echo "  make group     describe GROUP offsets/lag"
	@echo "  make offsets   show log-end offsets for TOPIC"
	@echo "  make smoke     end-to-end CLI smoke test"
	@echo "  make actuator  curl /actuator/<endpoint> (default: health)"
	@echo "  make test      run Maven tests"
	@echo "  make logs      follow Kafka logs"
	@echo "  make ps        show container status"
	@echo ""
	@echo "Kafka: localhost:19092   UI: http://localhost:18090   App: http://localhost:8081"

up:
	$(COMPOSE) up -d --wait
	@echo "Kafka UI: http://localhost:$${KAFKA_UI_PORT:-18090}"

down:
	$(COMPOSE) down

reset:
	./scripts/reset.sh

ps:
	$(COMPOSE) ps

logs:
	$(COMPOSE) logs -f kafka

init:
	./scripts/init-topics.sh

topics:
	./scripts/kafka.sh topics

describe:
	./scripts/kafka.sh describe $(TOPIC)

produce:
	./scripts/kafka.sh produce $(TOPIC)

consume:
	./scripts/kafka.sh consume $(TOPIC) $(GROUP)

groups:
	./scripts/kafka.sh groups

group:
	./scripts/kafka.sh group $(GROUP)

offsets:
	./scripts/kafka.sh offsets $(TOPIC)

smoke:
	./scripts/smoke.sh

actuator:
	./scripts/actuator.sh $(ENDPOINT)

test:
	./mvnw test
