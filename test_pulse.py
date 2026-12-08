import json
import sqlite3
import unittest
from unittest.mock import Mock, patch
from contextlib import closing
from datetime import datetime, timedelta

import pulse


class PipelineTests(unittest.TestCase):
    def setUp(self):
        self.now = datetime(2026, 12, 1, 10, tzinfo=pulse.UTC)
        self.observation = {'from': '2026-12-01T09:30Z', 'to': '2026-12-01T10:00Z',
                            'intensity': {'forecast': 140, 'actual': 150}}

    def test_valid_observation(self):
        row = pulse.validate(self.observation, self.now)
        self.assertEqual(row['from'], '2026-12-01T09:30:00+00:00')
        self.assertEqual(row['actual'], 150)

    def test_malformed_observation(self):
        with self.assertRaises(ValueError):
            pulse.validate({**self.observation, 'to': self.observation['from']}, self.now)

    def test_replay_and_upstream_revisions(self):
        row = pulse.validate(self.observation, self.now)
        with closing(pulse.connect(':memory:')) as db:
            pulse.store(db, row, row['from'])
            pulse.store(db, row, row['from'])
            pulse.store(db, {**row, 'actual': 99, 'fetched_at': pulse.iso(self.now - timedelta(minutes=1))}, row['from'])
            pulse.store(db, {**row, 'actual': None, 'forecast': 151,
                            'fetched_at': pulse.iso(self.now + timedelta(minutes=1))}, row['from'])
            self.assertEqual(db.execute('SELECT forecast, actual FROM intervals').fetchall(), [(151, 150)])
            with self.assertRaises(ValueError):
                pulse.store(db, row, 'wrong-key')


    def test_database_failure_does_not_commit_offset(self):
        row = pulse.validate(self.observation, self.now)
        message = Mock()
        message.error.return_value = None
        message.key.return_value = row['from'].encode()
        message.value.return_value = json.dumps(row).encode()
        db = pulse.connect(':memory:')
        db.close()
        with patch('pulse.Consumer') as constructor:
            consumer = constructor.return_value
            consumer.poll.return_value = message
            with self.assertRaises(sqlite3.ProgrammingError):
                pulse.consume('unused', db, 'test', once=True)
            consumer.commit.assert_not_called()
            consumer.close.assert_called_once()
