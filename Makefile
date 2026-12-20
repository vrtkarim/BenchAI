COMPOSE ?= docker compose

.PHONY: help setup check build up test topics raw ps logs down

help:
	@printf '%s\n' \
		'make setup   enable the local document guard for this clone' \
		'make check   validate compose.yaml' \
		'make build   pull Kafka and build the Python admin image' \
		'make up      start Kafka and create missing topics' \
		'make test    verify partitions and round-trip one message' \
		'make topics  show partition counts and leaders' \
		'make raw     watch incoming raw events' \
		'make ps      show service status' \
		'make logs    follow Kafka logs' \
		'make down    stop the stack and keep the data volume'

setup:
	git config --local core.hooksPath .githooks

check:
	$(COMPOSE) config --quiet

build: check
	$(COMPOSE) pull kafka
	$(COMPOSE) build kafka-init

up: check
	$(COMPOSE) up -d --wait kafka
	$(COMPOSE) run --rm --build --no-deps kafka-init

test:
	$(COMPOSE) run --rm --no-deps kafka-init test

topics:
	$(COMPOSE) exec -T kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:19092 --describe --exclude-internal

raw:
	$(COMPOSE) exec -T kafka /opt/kafka/bin/kafka-console-consumer.sh \
		--bootstrap-server kafka:19092 --topic data.raw --property print.key=true

ps:
	$(COMPOSE) ps -a

logs:
	$(COMPOSE) logs --tail=100 --follow kafka

down:
	$(COMPOSE) down
