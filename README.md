# Kafka Grid Pulse UK

A Linux-containerised streaming system for Great Britain’s [live Carbon Intensity API](https://carbonintensity.org.uk/). The producer, consumer and read-only HTTP service run independently. Apache Kafka combines them with an explicit topic and a durable, replayable event stream.

```text
Live API → producer → Apache Kafka (KRaft) → consumer → SQLite → HTTP analytics
                                                    ↳ durable quarantine
```

## Run on Linux or Docker Desktop

```sh
docker compose up -d --build
docker compose logs -f producer consumer
curl -fsS http://127.0.0.1:18765/readyz
curl -fsS http://127.0.0.1:18765/diagnostics
curl -fsS 'http://127.0.0.1:18765/window?slots=4&mode=actual'
docker compose down
```

Kafka and the API are exposed to localhost. Startup waits for Kafka health and topic initialisation before starting the ingestion services. The API serves immediately and returns 503 until data is ready. Docker volumes preserve broker data and SQLite across restarts. For a Python-only client, install `requirements.txt` and run `python pulse.py --help`. The host Kafka endpoint is `localhost:19092`.

## Algorithms and evaluation

The window endpoint finds the earliest lowest-intensity contiguous block of half-hours in the stored history. A deque holds the current window, with a running sum. This takes **O(n) time** and **O(k) auxiliary space** for a k-slot window. Missing intervals and unavailable actual readings interrupt a window. A deterministic test compares the implementation with exhaustive search across 400 generated cases. Forecast mode examines stored forecasts and remains retrospective.

Diagnostics distinguish absent intervals from present intervals whose actuals are unknown. Forecast errors use only paired readings and expose MAE, signed bias and the largest absolute miss. The values compare the latest stored forecasts with actuals. A forecast benchmark with fixed prediction lead time would need immutable forecast vintages. The project does not claim savings or live operational decisions.

## Failure handling

| Failure | Behaviour |
| --- | --- |
| HTTP timeout, upstream error or invalid response | Producer logs the failed cycle and retries after 60 seconds. Existing data remain usable and the API reports ingestion age. |
| Kafka delivery failure | Producer waits for acknowledgements and reports delivery failures. Polling lookback picks up recent intervals on recovery. |
| Replayed or out-of-order record | SQLite upsert by interval start prevents duplicate rows. Older events cannot overwrite newer values. A newer null actual cannot erase a known value. |
| Malformed Kafka record | Persist topic, partition, offset, error type and payload checksum in quarantine before committing its offset. Subsequent records can still be processed. |
| SQLite write failure | Propagate the error before recording the Kafka offset. The restarted consumer can replay the record. |
| Missing or stale database | Liveness stays available. Readiness returns 503 when the database is unavailable, empty or more than five minutes out of date. |
| Invalid query | The API responds with HTTP 400 and valid options. |

This is a single-broker, single-writer development deployment. Consumers for different sinks need distinct groups. Kafka offsets are committed after SQLite writes, providing at-least-once delivery and idempotent storage.

## Tests and evidence

```sh
python -m pip install -r requirements.txt
python -m unittest -v
```

The initial live run delivered 49 records, 47 with observed values, and replay produced the same database summary. [Initial smoke test](evidence/live-smoke-2026-12-01.json)

### Resilience and forecast-error audit

On 8 December 2026 UTC, the live integration check delivered 49 half-hour intervals, with zero gaps and two missing actual values. Across 47 forecast–actual pairs, mean absolute error was 4.36 gCO₂/kWh, and signed bias was +1.55 gCO₂/kWh. The largest miss was an 18 gCO₂/kWh underprediction at 04:00 UTC on 7 December. The lowest measured two-hour window averaged 213 gCO₂/kWh, starting at 11:30 UTC.

The test injected one malformed event into an isolated Kafka topic before ingesting live data. The event was quarantined, and replay with a new consumer group left both the valid interval count and quarantine count unchanged. The test also checked invalid input and missing or stale readiness. A separate unit test forces a SQLite write failure and verifies that no Kafka offset is committed.

Run `python verify_live.py` against a local Kafka broker to reproduce the integration checks with the current feed. It creates an isolated test topic. [Recorded results](evidence/live-resilience-2026-12-08.json)

## Java consumer

The repository also includes a Java 17+ consumer using the Apache Kafka Java client, Jackson, and SQLite JDBC. It accepts the same records as the Python consumer and uses the same SQLite schema. For side-by-side testing, give the Java consumer its own database and Kafka group.

With the existing local Kafka broker running, initialise the topic and send live readings with the Python producer. Then run the Java tests and consume the records:

```sh
python pulse.py init
python pulse.py produce --once --lookback-hours 24
mvn -f java-consumer/pom.xml test
mvn -f java-consumer/pom.xml compile exec:java -Dexec.args=--once
python pulse.py --db grid-pulse-java.sqlite summary
```

Omit `-Dexec.args=--once` for continuous mode. `KAFKA_BOOTSTRAP_SERVERS`, `GRID_PULSE_TOPIC`, `GRID_PULSE_GROUP`, and `GRID_PULSE_DB` configure the broker, topic, consumer group, and sink. A fresh group replays retained events. The existing group resumes from its committed offsets.

Each record is written to SQLite or quarantined before the Java consumer synchronously commits the next offset for that partition. A database failure aborts processing before acknowledgement. If SQLite commits and Kafka acknowledgement fails, replay is safe because intervals and quarantine records have stable keys.
