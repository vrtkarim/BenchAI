# Person 1 · Infrastructure and data collection

## 1. Check the broker

From the project root in Ubuntu WSL, run `make up`, `make test` and `make topics`. Expect seven project topics, three partitions each and an assigned leader for every partition. A second `make up` should create zero topics.

If the broker fails, run `make ps` and `make logs`. If Docker reports permission denied, check `docker info` in the same WSL distribution. Use the distribution where your Docker engine is running.

## 2. Publish the first real observation

- Create a branch with `git switch -c feat/hugging-face-collector`.
- Create a Python collector under `ingestion/`. Use HTTPX for requests, Pydantic for validation and confluent-kafka for publishing.
- Pick one model with a verified repository and paper. Record its Hub ID, GitHub repository and arXiv ID in a small watchlist.
- Request the [Hugging Face model fields](https://huggingface.co/docs/huggingface_hub/en/package_reference/hf_api#huggingface_hub.HfApi.model_info) `downloadsAllTime` and `likes`. Record the observation time in UTC. The ordinary `downloads` field covers a rolling 30 days.
- Match [the example](../examples/raw-event.json). Use the Hub ID as the Kafka key. Construct the event ID once from source, model ID and observation time. Preserve it across retries.
- Enable producer idempotence, check delivery callbacks and flush on shutdown. Write to `data.raw`. Save the original snapshots under the ignored `data/` folder for replay.

Start `make raw` in a separate terminal a few seconds before publishing. Check that the key matches the model ID and the JSON contains both counters. Press Ctrl+C to leave the consumer.

The first milestone is one real record that Person 2 can read in PySpark. Collect regularly from day one so Person 3 can compute 24-hour labels.

## 3. Add the other sources

Add GitHub stars and releases, then arXiv paper metadata. Link each observation to the same model ID. Add Hacker News reactions once the first three sources work. Keep the source-specific fields in `payload`.

Give Person 2 a matching pair of model and repository observations. Give Person 3 a Python lookup function that returns the paper title, identifier and source link. Keep API tokens in an ignored local `.env` file.

## 4. Handle failures and replay

Set request timeouts and per-source rate limits. Honor `Retry-After` on HTTP 429. Use bounded exponential backoff with jitter for transient failures. Reject malformed payloads and count failures by source.

Simulate a 429 followed by a successful response. Verify that other collectors continue, the failed source recovers and the observation is published once. Replay a saved batch with the same IDs so Person 2 can verify deduplication.

## 5. Monitor the pipeline

Add Prometheus and Grafana services to Compose. Track request failures, last successful poll, accepted and rejected records, Kafka delivery errors and consumer lag. Ask Person 2 for stream latency and Person 3 for agent latency, tool calls and failures.

For the demo, save the replay command, the expected event IDs and a dashboard screenshot showing the rate limit and recovery. Document the observed results in your report section.
