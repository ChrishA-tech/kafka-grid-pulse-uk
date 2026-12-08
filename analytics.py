"""Evaluate observed carbon intensity and find minimum-intensity windows."""
from collections import deque
from datetime import datetime, timedelta, timezone

SLOT = timedelta(minutes=30)


def best_window(rows, slots, mode='actual'):
    """Return the lowest-mean contiguous window in O(n) time and O(slots) space.

    Input must be ordered by unique interval start. Ties prefer the earliest
    start. Missing slots and unknown values break the current window.
    """
    if slots < 1 or mode not in ('forecast', 'actual'):
        raise ValueError('Invalid window size or data mode')
    window = deque()
    total = 0
    best = None
    previous = None
    for start, end, forecast, actual in rows:
        stamp = datetime.fromisoformat(start)
        if previous is not None and stamp <= previous:
            raise ValueError('Intervals must be strictly ordered')
        value = actual if mode == 'actual' else forecast
        if value is None or (previous is not None and stamp - previous != SLOT):
            window.clear()
            total = 0
        previous = stamp
        if value is None:
            continue
        window.append((start, value))
        total += value
        if len(window) > slots:
            total -= window.popleft()[1]
        if len(window) == slots and (best is None or total < best['sum']):
            best = {'from': window[0][0], 'to': end, 'sum': total}
    if best is None:
        return None
    return {'from': best['from'], 'to': best['to'], 'slots': slots,
            'mean_gco2_kwh': best['sum'] / slots, 'mode': mode}


def diagnostics(db):
    rows = db.execute('SELECT starts, ends, forecast, actual FROM intervals ORDER BY starts').fetchall()
    timestamps = [datetime.fromisoformat(row[0]) for row in rows]
    gaps = sum(int((b - a) / SLOT) - 1 for a, b in zip(timestamps, timestamps[1:]))
    errors = [(start, forecast - actual) for start, _, forecast, actual in rows if actual is not None]
    n = len(errors)
    worst = max(errors, key=lambda row: abs(row[1]), default=None)
    fetched = db.execute('SELECT max(fetched_at) FROM intervals').fetchone()[0]
    return {'intervals': len(rows), 'missing_slots_between_first_and_last': gaps,
            'unknown_actuals': len(rows) - n, 'paired_intervals': n,
            'mae_gco2_kwh': sum(abs(error) for _, error in errors) / n if n else None,
            'bias_gco2_kwh': sum(error for _, error in errors) / n if n else None,
            'worst': {'from': worst[0], 'forecast_minus_actual': worst[1]} if worst else None,
            'quarantined_events': db.execute('SELECT count(*) FROM quarantine').fetchone()[0],
            'seconds_since_ingestion': max(0, int((datetime.now(timezone.utc) -
                datetime.fromisoformat(fetched)).total_seconds())) if fetched else None}
