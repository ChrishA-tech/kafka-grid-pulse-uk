# Kafka Grid Pulse UK

An event pipeline for Great Britain’s electricity carbon intensity using the [Carbon Intensity API](https://carbonintensity.org.uk/). A Python producer polls the live endpoint, validates half-hour observations and sends them to a real Apache Kafka KRaft broker. A consumer checks each event and updates SQLite before committing its Kafka offset. A CLI reports coverage, the latest observation and the difference between the API’s forecast and actual values where both are available.

```
Live Carbon Intensity API → Python producer → Kafka topic → consumer → SQLite → summary
```

## Run locally

Use Python 3.10+ and Docker Compose. Install the Python client in a virtual environment.

```sh
python -m pip install -r requirements.txt
docker compose up -d
python pulse.py init
python pulse.py produce --once --lookback-hours 24
python pulse.py consume --once
python pulse.py summary
python -m unittest -v
```

If topic creation races broker startup, retry `init` once the broker is ready. The one-shot consumer exits after ten idle seconds. For continuous operation, run `python pulse.py produce` and `python pulse.py consume` in separate terminals. The producer polls every minute, with a two-hour rolling lookback by default to catch late observations and upstream revisions. Use `--lookback-hours 0` to poll the current interval, or 24 for broader catch-up.

## Delivery and data quality

- Kafka topic `gb.carbon.intensity.v1` uses three partitions and UTC interval start keys. The broker is single-node and binds only to localhost.
- The producer uses Kafka idempotence and waits for delivery acknowledgements. Live HTTP or publish errors surface in one-shot mode and are logged before retrying in continuous mode.
- SQLite upserts by interval start. Replays do not add duplicate rows, older events cannot overwrite newer values, and a later missing actual cannot erase a recorded one. Kafka offsets commit after the database transaction. This provides at-least-once consumption with idempotent storage.
- A malformed event stops consumption with its partition and offset recorded. The offset is left uncommitted for operator review. Use one consumer group per independent sink. When rebuilding an empty database, use a new group to replay retained events.
- The API returns point-in-time forecasts and observations separately. The summary’s MAE uses the latest stored forecast for each interval. It is an operational comparison, not a fixed-lead-time historical forecast backtest.

## Verified live run

On 1 December 2026, a 24-hour feed request returned 49 intervals, 47 with actual values. All 49 were delivered through Apache Kafka and committed after SQLite writes. A fresh consumer group replayed all 49 events and produced an identical summary, confirming that replay did not duplicate intervals. See [the aggregate smoke-test output](evidence/live-smoke-2026-12-01.json).
