import unittest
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
