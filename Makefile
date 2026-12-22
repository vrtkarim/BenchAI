COMPOSE ?= docker compose
export EVENT_ID

.PHONY: help setup check build up test topics raw ps logs down ingestion ingest-once replay-ingestion test-ingestion

help:
	@printf '%s\n' \
		'make setup   enable the local document guard for this clone' \
		'make check   validate compose.yaml' \
		'make build   pull Kafka and build the Python admin image' \
		'make up      start Kafka and create missing topics' \
		'make test    verify partitions and round-trip one message' \
		'make ingestion     start the scheduled collectors' \
		'make ingest-once   fetch and publish one batch' \
		'make test-ingestion  test the collector code' \
		'make replay-ingestion EVENT_ID=...  resend a saved event' \
		'make topics  show partition counts and leaders' \
		'make raw     watch incoming raw events' \
		'make ps      show service status' \
		'make logs    follow Kafka logs' \
		'make down    stop the stack and keep the data volume'

setup:
	git config --local core.hooksPath .githooks

check:
	$(COMPOSE) --profile ingestion config --quiet

build: check
	$(COMPOSE) pull kafka
	$(COMPOSE) build kafka-init ingestion

up: check
	$(COMPOSE) up -d --wait kafka
	$(COMPOSE) run --rm --build --no-deps kafka-init

test:
	$(COMPOSE) run --rm --no-deps kafka-init test

ingestion: up
	$(COMPOSE) up -d --build --no-deps ingestion

ingest-once: up
	$(COMPOSE) run --rm --build --no-deps ingestion --once

test-ingestion:
	$(COMPOSE) run --rm --build --no-deps --entrypoint python ingestion -m unittest ingestion.test_ingestion

replay-ingestion: up
	@test -n "$$EVENT_ID" || { printf '%s\n' 'set EVENT_ID to a saved event ID' >&2; exit 1; }
	$(COMPOSE) run --rm --build --no-deps ingestion --replay "$$EVENT_ID"

topics:
	$(COMPOSE) exec -T kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:19092 --describe --exclude-internal

raw:
	$(COMPOSE) exec -T kafka /opt/kafka/bin/kafka-console-consumer.sh \
		--bootstrap-server kafka:19092 --topic data.raw --property print.key=true

ps:
	$(COMPOSE) ps -a

logs:
	$(COMPOSE) --profile ingestion logs --tail=100 --follow kafka ingestion

down:
	$(COMPOSE) --profile ingestion down
