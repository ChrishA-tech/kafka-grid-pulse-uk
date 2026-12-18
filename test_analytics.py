import random
import unittest
from contextlib import closing
from datetime import datetime, timedelta, timezone

from analytics import best_window, diagnostics
from pulse import connect, iso


def row(index, actual):
    start = datetime(2026, 12, 7, tzinfo=timezone.utc) + timedelta(minutes=30 * index)
    return iso(start), iso(start + timedelta(minutes=30)), index + 10, actual


class AnalyticsTests(unittest.TestCase):
    def test_gap_null_and_tie(self):
        rows = [row(0, 2), row(1, None), row(2, 2), row(4, 4),
                row(5, 6), row(6, 4)]
        self.assertEqual(best_window(rows, 2)['from'], rows[3][0])
        self.assertIsNone(best_window(rows, 4))
        self.assertEqual(best_window(rows, 2, 'forecast')['from'], rows[0][0])

    def test_matches_exhaustive_search(self):
        randomizer = random.Random(42)
        for _ in range(100):
            rows = [row(i, randomizer.choice([None, 0, 50, 100]))
                    for i in range(40) if randomizer.random() >= .1]
            for length in (1, 2, 4, 7):
                candidates = [rows[i:i + length] for i in range(len(rows) - length + 1)]
                eligible = [c for c in candidates if all(r[3] is not None for r in c)
                            and all(a[1] == b[0] for a, b in zip(c, c[1:]))]
                expected = min(eligible, key=lambda c: sum(r[3] for r in c), default=None)
                found = best_window(rows, length)
                self.assertEqual(found['from'] if found else None, expected[0][0] if expected else None)

    def test_diagnostic_denominators(self):
        with closing(connect(':memory:')) as db:
            for start, end, forecast, actual in (row(0, 20), row(2, None)):
                db.execute('INSERT INTO intervals VALUES (?,?,?,?,?)', (start, end, start, forecast, actual))
            data = diagnostics(db)
            self.assertEqual(data['missing_slots_between_first_and_last'], 1)
            self.assertEqual(data['unknown_actuals'], 1)
            self.assertEqual(data['mae_gco2_kwh'], 10)
            self.assertEqual(data['bias_gco2_kwh'], -10)

    def test_invalid_window_inputs_raise(self):
        rows = [row(0, 100), row(1, 120)]
        with self.assertRaises(ValueError):
            best_window(rows, 0)
        with self.assertRaises(ValueError):
            best_window(rows, 2, "median")
        with self.assertRaises(ValueError):
            best_window([rows[1], rows[0]], 1)
        with self.assertRaises(ValueError):
            best_window([rows[0], rows[0]], 1)
