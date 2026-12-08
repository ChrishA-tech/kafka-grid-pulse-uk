"""Route live GB carbon-intensity observations through Apache Kafka to SQLite."""
import argparse
import hashlib
import json
import logging
import os
import sqlite3
import time
from contextlib import closing
from datetime import datetime, timedelta, timezone
from urllib.request import Request, urlopen

from confluent_kafka import Consumer, KafkaError, KafkaException, Producer
from confluent_kafka.admin import AdminClient, NewTopic

API = 'https://api.carbonintensity.org.uk/intensity'
TOPIC = os.getenv('GRID_PULSE_TOPIC', 'gb.carbon.intensity.v1')
UTC = timezone.utc


def timestamp(value):
    if not isinstance(value, str):
        raise ValueError('Expected a timestamp string')
    parsed = datetime.fromisoformat(value.replace('Z', '+00:00'))
    if parsed.utcoffset() is None:
        raise ValueError('Expected a timezone-aware timestamp')
    return parsed.astimezone(UTC)


def iso(value):
    return value.astimezone(UTC).isoformat(timespec='seconds')


def validate(row, fetched_at):
    start, end = timestamp(row['from']), timestamp(row['to'])
    if end - start != timedelta(minutes=30) or start.minute not in (0, 30) or start.second or start.microsecond:
        raise ValueError('Expected a half-hour grid interval')
    intensity = row['intensity']
    if type(intensity['forecast']) is not int or intensity['forecast'] < 0:
        raise ValueError('Invalid carbon forecast')
    actual = intensity['actual']
    if actual is not None and (type(actual) is not int or actual < 0):
        raise ValueError('Invalid carbon observation')
    return {'version': 1, 'source': API, 'from': iso(start), 'to': iso(end),
            'fetched_at': iso(fetched_at), 'forecast': intensity['forecast'], 'actual': actual}


def fetch(lookback_hours):
    now = datetime.now(UTC)
    url = API
    if lookback_hours:
        end = now.replace(minute=now.minute // 30 * 30, second=0, microsecond=0) + timedelta(minutes=30)
        start = end - timedelta(hours=lookback_hours)
        url += '/' + start.strftime('%Y-%m-%dT%H:%MZ') + '/' + end.strftime('%Y-%m-%dT%H:%MZ')
    request = Request(url, headers={'Accept': 'application/json', 'User-Agent': 'KafkaGridPulseUK/1.0'})
    with urlopen(request, timeout=15) as response:
        payload = json.load(response)
    rows = payload['data']
    if not isinstance(rows, list) or not rows:
        raise ValueError('Upstream returned no carbon-intensity observations')
    return [validate(row, now) for row in rows]


def init(broker):
    admin = AdminClient({'bootstrap.servers': broker})
    result = admin.create_topics([NewTopic(TOPIC, num_partitions=3, replication_factor=1)],
                                 request_timeout=15)[TOPIC]
    try:
        result.result()
    except KafkaException as error:
        if error.args[0].code() != KafkaError.TOPIC_ALREADY_EXISTS:
            raise
    print(TOPIC)


def produce(broker, once, lookback):
    producer = Producer({'bootstrap.servers': broker, 'enable.idempotence': True,
                         'message.timeout.ms': 15000, 'allow.auto.create.topics': False})
    while True:
        try:
            rows = fetch(lookback)
            errors = []

            def delivered(error, _):
                if error:
                    errors.append(str(error))

            for event in rows:
                producer.produce(TOPIC, key=event['from'], value=json.dumps(event), on_delivery=delivered)
            if producer.flush(20) or errors:
                raise RuntimeError(f'Kafka delivery failed: {errors or "flush timeout"}')
            logging.info('Published %d records from the Carbon Intensity API', len(rows))
        except (OSError, ValueError, TypeError, KeyError, RuntimeError, BufferError, KafkaException):
            if once:
                raise
            logging.exception('Polling cycle failed; retrying in 60 seconds')
        if once:
            return
        time.sleep(60)


def connect(path):
    db = sqlite3.connect(path)
    db.execute('''CREATE TABLE IF NOT EXISTS intervals(
        starts TEXT PRIMARY KEY, ends TEXT NOT NULL, fetched_at TEXT NOT NULL,
        forecast INTEGER NOT NULL, actual INTEGER)''')
    db.execute('''CREATE TABLE IF NOT EXISTS quarantine(
        topic TEXT NOT NULL, partition_id INTEGER NOT NULL, offset_id INTEGER NOT NULL,
        reason TEXT NOT NULL, payload_hash TEXT NOT NULL,
        PRIMARY KEY(topic, partition_id, offset_id))''')
    db.commit()
    return db


def store(db, event, key):
    if event['version'] != 1 or event['source'] != API:
        raise ValueError('Unsupported event version or source')
    row = validate({'from': event['from'], 'to': event['to'],
                    'intensity': {'forecast': event['forecast'], 'actual': event['actual']}},
                   timestamp(event['fetched_at']))
    if row['from'] != key:
        raise ValueError('Kafka key does not match the carbon interval')
    with db:
        db.execute('''INSERT INTO intervals VALUES (?, ?, ?, ?, ?)
            ON CONFLICT(starts) DO UPDATE SET fetched_at=excluded.fetched_at,
              forecast=excluded.forecast, actual=coalesce(excluded.actual, intervals.actual)
            WHERE excluded.fetched_at >= intervals.fetched_at''',
                   tuple(row[k] for k in ('from', 'to', 'fetched_at', 'forecast', 'actual')))


def consume(broker, db, group, once):
    consumer = Consumer({'bootstrap.servers': broker, 'group.id': group,
                         'auto.offset.reset': 'earliest', 'enable.auto.commit': False,
                         'allow.auto.create.topics': False})
    consumer.subscribe([TOPIC])
    count, last_message = 0, time.monotonic()
    try:
        while True:
            message = consumer.poll(1)
            if message is None:
                if once and time.monotonic() - last_message >= 10:
                    break
                continue
            if message.error():
                raise KafkaException(message.error())
            try:
                store(db, json.loads(message.value()), message.key().decode())
            except (TypeError, ValueError, KeyError, AttributeError) as exc:
                with db:
                    db.execute('INSERT OR IGNORE INTO quarantine VALUES (?, ?, ?, ?, ?)',
                               (message.topic(), message.partition(), message.offset(),
                                type(exc).__name__, hashlib.sha256(message.value() or b'').hexdigest()))
                logging.warning('Quarantined invalid event at %s:%s', message.partition(), message.offset())
            for offset in consumer.commit(message=message, asynchronous=False):
                if offset.error:
                    raise KafkaException(offset.error)
            last_message = time.monotonic()
            count += 1
    finally:
        consumer.close()
        logging.info('Committed %d Kafka records', count)


def summary(db):
    count, actuals, mae = db.execute('SELECT count(*), count(actual), avg(abs(actual - forecast)) FROM intervals').fetchone()
    latest = db.execute('SELECT starts, forecast, actual FROM intervals ORDER BY starts DESC LIMIT 1').fetchone()
    print(json.dumps({'unique_intervals': count, 'intervals_with_actual': actuals, 'forecast_mae_gco2_kwh': mae,
                      'latest': dict(zip(('from', 'forecast', 'actual'), latest)) if latest else None}, indent=2))


def main():
    logging.basicConfig(level=logging.INFO, format='%(levelname)s %(message)s')
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--broker', default=os.getenv('KAFKA_BOOTSTRAP_SERVERS', '127.0.0.1:19092'))
    parser.add_argument('--db', default='grid-pulse.sqlite')
    modes = parser.add_subparsers(dest='command', required=True)
    modes.add_parser('init')
    producer = modes.add_parser('produce')
    producer.add_argument('--once', action='store_true')
    producer.add_argument('--lookback-hours', type=int, choices=range(25), default=2, metavar='0–24')
    consumer = modes.add_parser('consume')
    consumer.add_argument('--once', action='store_true')
    consumer.add_argument('--group', default='grid-pulse-sqlite')
    modes.add_parser('summary')
    args = parser.parse_args()
    if args.command == 'init':
        init(args.broker)
    elif args.command == 'produce':
        produce(args.broker, args.once, args.lookback_hours)
    else:
        with closing(connect(args.db)) as db:
            if args.command == 'consume':
                consume(args.broker, db, args.group, args.once)
            else:
                summary(db)


if __name__ == '__main__':
    main()
