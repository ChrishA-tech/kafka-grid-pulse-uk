"""Run a live integration check against an already-running local Kafka broker."""
import json
import os
import sys
from contextlib import closing, redirect_stdout
from http.server import ThreadingHTTPServer
from pathlib import Path
from tempfile import TemporaryDirectory
from threading import Thread
from urllib.error import HTTPError
from urllib.request import urlopen
from uuid import uuid4

from confluent_kafka import Producer

from api import handler

# Use an isolated test topic and sink, including for the deliberate malformed event.
os.environ['GRID_PULSE_TOPIC'] = 'grid-pulse-smoke-' + uuid4().hex
import pulse


def get(base, path, expected=200):
    try:
        with urlopen(base + path, timeout=5) as response:
            assert response.status == expected
            return json.load(response)
    except HTTPError as error:
        assert error.code == expected
        return json.load(error)


def main():
    broker = os.getenv('KAFKA_BOOTSTRAP_SERVERS', '127.0.0.1:19092')
    with redirect_stdout(sys.stderr):
        pulse.init(broker)
    with TemporaryDirectory() as directory:
        path = Path(directory) / 'smoke.sqlite'
        with ThreadingHTTPServer(('127.0.0.1', 0), handler(path)) as server:
            worker = Thread(target=server.serve_forever, daemon=True)
            worker.start()
            base = f'http://127.0.0.1:{server.server_port}'
            try:
                assert get(base, '/healthz')['status'] == 'alive'
                get(base, '/readyz', 503)
                bad = Producer({'bootstrap.servers': broker, 'message.timeout.ms': 10000})
                bad.produce(pulse.TOPIC, partition=0, value=b'not-json')
                assert bad.flush(15) == 0
                pulse.produce(broker, once=True, lookback=24)
                with closing(pulse.connect(path)) as db:
                    pulse.consume(broker, db, pulse.TOPIC + '-first', once=True)
                    initial = get(base, '/diagnostics')
                    assert initial['intervals'] >= 48 and initial['paired_intervals'] > 0
                    assert initial['quarantined_events'] == 1
                    pulse.consume(broker, db, pulse.TOPIC + '-replay', once=True)
                    replay = get(base, '/diagnostics')
                    assert {k: v for k, v in initial.items() if k != 'seconds_since_ingestion'} == {
                        k: v for k, v in replay.items() if k != 'seconds_since_ingestion'}
                    window = get(base, '/window?slots=4')['window']
                    assert window and window['slots'] == 4
                    get(base, '/window?slots=0', 400)
                    assert get(base, '/readyz')['status'] == 'ready'
                    with db:
                        db.execute("UPDATE intervals SET fetched_at = '2020-01-01T00:00:00+00:00'")
                    assert get(base, '/readyz', 503)['status'] == 'stale'
                print(json.dumps({'diagnostics': initial, 'lowest_observed_two_hour_window': window,
                                  'verified': ['readiness before ingest', 'live ingestion', 'quarantine',
                                               'duplicate-free replay', 'invalid query', 'stale readiness']}, indent=2))
            finally:
                server.shutdown()


if __name__ == '__main__':
    main()
