"""Pennsylvania's list fills in for weeks after a visit (2026-12-10: 72
inspections when the 2026-12-14 run read it, 184 on 2026-12-27), and a
weekly window that started at the last shipped day never read those again:
source QA of 2026-12-26 found Equis Pica Pollo, The Boat House, Foxburg Pizza
and Randalls on the department's list and not on the site. A weekly window
now never starts later than PA_REREAD_DAYS ago; a history chunk reads its
window exactly; a margin day that cannot be read is skipped, not raised, and
holds nothing."""
import os
import unittest
from datetime import datetime, timedelta
from unittest import mock

import dinescores_pipeline as dp


def _days_ago(n):
    return (datetime.now() - timedelta(days=n)).strftime('%Y-%m-%d')


def _row(day, name="JOE'S DINER"):
    return {'name': name, 'address': '10 MAIN ST  YORK, PA 17401', 'phone': '',
            'date': day, 'type': 'Regular', 'compliance': 'In', 'jurisdiction': 'York',
            'link': None, 'count': 0, 'violations': []}


def run_fetch(since, read_day=None, env=None):
    seen = []

    def default(day, site=None):
        seen.append(day)
        return [_row(day)], []
    holds = []
    env = dict(env or {})
    with mock.patch.dict(os.environ, env), \
            mock.patch.object(dp, '_pa_read_day', side_effect=read_day or default), \
            mock.patch.object(dp, '_hold_freshness', side_effect=lambda *a, **k: holds.append(a)):
        for k in ('BACKFILL_UNTIL_DATE', 'PA_UNTIL_DATE'):
            if k not in env:
                os.environ.pop(k, None)
        records = dp.fetch_pennsylvania(since_date=since)
    return records, sorted(seen), holds


class PennsylvaniaLatePostingTest(unittest.TestCase):
    def test_a_weekly_window_reaches_back_the_reread_margin(self):
        _, seen, _ = run_fetch(_days_ago(8))
        self.assertEqual(seen[0], _days_ago(dp.PA_REREAD_DAYS))
        self.assertEqual(seen[-1], _days_ago(0))
        self.assertGreaterEqual(dp.PA_REREAD_DAYS, 21)

    def test_an_older_start_is_kept(self):
        start = _days_ago(dp.PA_REREAD_DAYS + 10)
        _, seen, _ = run_fetch(start)
        self.assertEqual(seen[0], start)

    def test_a_history_chunk_reads_its_window_exactly(self):
        _, seen, _ = run_fetch('2025-03-01', env={'BACKFILL_UNTIL_DATE': '2025-03-05'})
        self.assertEqual(seen, ['2025-03-01', '2025-03-02', '2025-03-03', '2025-03-04', '2025-03-05'])

    def test_the_late_posted_inspection_ships(self):
        late = _days_ago(12)            # before the requested start, inside the margin

        def read_day(day, site=None):
            return ([_row(day, 'EQUIS PICA POLLO')] if day == late else []), []
        records, _, _ = run_fetch(_days_ago(6), read_day=read_day)
        self.assertEqual([(r['name'], r['inspection_date']) for r in records], [('Equis Pica Pollo', late)])

    def test_a_margin_day_that_cannot_be_read_is_skipped(self):
        bad = _days_ago(15)

        def read_day(day, site=None):
            if day == bad:
                raise RuntimeError(f'Pennsylvania {day}: the day\'s list could not be read completely')
            return [_row(day)], []
        records, _, _ = run_fetch(_days_ago(6), read_day=read_day)
        days = {r['inspection_date'] for r in records}
        self.assertNotIn(bad, days)
        self.assertIn(_days_ago(6), days)

    def test_a_requested_day_that_cannot_be_read_still_raises(self):
        bad = _days_ago(3)

        def read_day(day, site=None):
            if day == bad:
                raise RuntimeError('unreadable')
            return [], []
        with self.assertRaises(RuntimeError):
            run_fetch(_days_ago(6), read_day=read_day)

    def test_an_unread_margin_inspection_holds_nothing(self):
        margin, window = _days_ago(15), _days_ago(4)

        def read_day(day, site=None):
            if day in (margin, window):
                return [], [(_row(day, 'UNREAD PLACE'), 'violations did not load')]
            return [], []
        _, _, holds = run_fetch(_days_ago(6), read_day=read_day)
        self.assertEqual([h[1] for h in holds], [window])


if __name__ == '__main__':
    unittest.main()
