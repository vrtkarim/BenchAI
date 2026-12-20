# BenchAI

BenchAI tracks interest in AI models across Hugging Face, GitHub, arXiv and Hacker News. The goal is to detect unusual download growth and forecast downloads over the next 24 hours.

This repository currently runs the messaging layer. The collectors, streaming job, storage, agents and dashboards are still to build.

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

## Team interfaces

| Owner | Reads | Writes |
| --- | --- | --- |
| 1. Infrastructure and collection | Live APIs | `data.raw` |
| 2. PySpark streaming and storage | `data.raw` | `data.cleaned`, `data.features`, `events.detected` |
| 3. Forecasting and agents | `events.detected` | `agents.requests`, `agents.results`, `decisions` |

Use the [sample event](examples/raw-event.json) for integration. Key model events by `entity_id` and use UTC for timestamps. Keep `event_id` stable when retrying or replaying an observation.

[Infrastructure and ingestion checklist](docs/infrastructure.md)
