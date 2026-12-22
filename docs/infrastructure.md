# Person 1 · Infrastructure and data collection

## 1. Check the broker

From the project root in Ubuntu WSL, run `make up`, `make test` and `make topics`. Expect seven project topics, three partitions each and an assigned leader for every partition. A second `make up` should create zero topics.

If the broker fails, run `make ps` and `make logs`. If Docker reports permission denied, check `docker info` in the same WSL distribution. Use the distribution where your Docker engine is running.

## 2. Collect the first batch

Run `make up` and start `make raw` in a separate terminal. Run `make ingest-once` from the project root. Check that the three sources share the Hub model ID as both the Kafka key and `entity_id`. Each source has its own payload and event ID.

| Source | Payload | Event time |
| --- | --- | --- |
| Hugging Face | Cumulative downloads, likes and model metadata | Time the API response was observed |
| GitHub | Stars, forks, repository activity and latest release if present | Time the repository was observed |
| arXiv | Paper ID, title, abstract, authors and links | Paper publication time |

Hugging Face `downloadsAllTime` is the cumulative field. Collect regular snapshots so Person 3 can calculate 24-hour growth. The arXiv collector stores the version and update time in the event ID, so polling an unchanged paper does not create a new event. Person 2 can join the paper by model ID even when it predates the activity window.

Run `make ingestion` to collect on the configured schedule. Unauthenticated GitHub requests share an IP quota. Start with the default watchlist and increase `GITHUB_POLL_SECONDS` as it grows. The arXiv collector batches IDs into a single request and waits at least three seconds between retry attempts. Add Hacker News when you need community reactions.

## 4. Handle failures and replay

The collectors validate API responses and make up to three attempts on transient failures. They honor `Retry-After` and the public GitHub rate reset when provided. Run `make test-ingestion` for the mocked 429 and Kafka delivery failure exercises.

The `ingestion-data` volume keeps the SQLite archive, including pending events. Each event is saved before it is sent. When Kafka acknowledges delivery, the collector marks the observation delivered. Delivery resumes with the same event ID after a failure. Person 2 should deduplicate by that ID because a crash after Kafka acknowledges a write can cause replay.

Copy an event ID from the collector logs to replay that event.

```sh
make replay-ingestion EVENT_ID='paste-the-full-event-id-here'
```

The replay produces another Kafka record with the original ID. Check that PySpark keeps one observation after deduplication. `make down` retains the Kafka and ingestion volumes.

## 5. Monitor the pipeline

Add Prometheus and Grafana services to Compose. Track request failures, last successful poll, accepted and rejected records, Kafka delivery errors and consumer lag. Ask Person 2 for stream latency and Person 3 for agent latency, tool calls and failures.

For the demo, save the replay command, the expected event IDs and a dashboard screenshot showing the rate limit and recovery. Document the observed results in your report section.
