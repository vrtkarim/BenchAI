# BenchAI

BenchAI tracks interest in AI models across Hugging Face, GitHub, arXiv and Hacker News. The goal is to detect unusual download growth and forecast downloads over the next 24 hours.

Kafka and the Hugging Face, GitHub and arXiv collectors run locally in Docker Compose. The PySpark job, agents and dashboards are upcoming.

## Run locally

Use an Ubuntu WSL terminal with GNU Make, Git, Docker Engine and Docker Compose v2 or newer. Run these commands from the repository root. If Docker runs inside WSL, keep the terminal open while working.

```sh
make setup
make build
make up
make test
```

`make setup` enables the pre-commit hook for this clone. Git ignores PDFs, files starting with `overview` and local environment files. The hook also blocks forced additions of the documents.

`make up` starts one KRaft broker and creates missing topics. Each topic has three partitions and one replica. `make test` checks the partitions and sends one message through a temporary topic, then removes that topic.

| Client | Kafka bootstrap address |
| --- | --- |
| Python running in WSL | `127.0.0.1:9092` |
| Services in Compose | `kafka:19092` |

Use `make topics` to inspect partition leaders, `make logs` to follow Kafka and `make down` to stop the stack. The data volume survives shutdown.

## Collect real data

```sh
make ingest-once
make ingestion
```

Run the first command to try one batch. Run the second when you are ready to collect on a schedule. The scheduled service polls immediately, then every 30 minutes for Hugging Face, every hour for GitHub, and every six hours for arXiv. Avoid running both collectors at the same time.

The default watchlist links three public sources for one OLMo 2 model. Edit `ingestion/watchlist.json` to add matched models, repositories and papers. All three default requests work without credentials. An optional Hugging Face token can be set as `HF_TOKEN` in a local `.env` file. The polling intervals can also be overridden there. See `.env.example`.

Run `make raw` in another terminal before a poll to watch new messages on `data.raw`. Run `make test-ingestion` to check schema validation, rate-limit recovery and delivery retries with mocked responses.

## Team interfaces

| Owner | Reads | Writes |
| --- | --- | --- |
| 1. Infrastructure and collection | Live APIs | `data.raw` |
| 2. PySpark streaming and storage | `data.raw` | `data.cleaned`, `data.features`, `events.detected` |
| 3. Forecasting and agents | `events.detected` | `agents.requests`, `agents.results`, `decisions` |

Use the [sample event](examples/raw-event.json) for integration. Key model events by `entity_id` and use UTC for timestamps. Keep `event_id` stable when retrying or replaying an observation.

[Infrastructure and ingestion checklist](docs/infrastructure.md)
