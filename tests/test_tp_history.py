"""The Tyler publicportals history backfill (TP_HISTORY, the refresh
workflow's `tp_history` input): a chunk lists the facilities last inspected
in its window and ships only their visits from FROM up to the day before
BEFORE. No network: the listing and the histories are stubbed."""
import os
import sys
import unittest
from unittest import mock

sys.path.insert(0, os.path.join(os.path.dirname(__file__), '..'))
import dinescores_pipeline as dp  # noqa: E402


def _cfg(seen):
    """A minimal portal: one record per history entry dated on or after
    ship_from (what the Georgia and Louisiana builders do)."""
    def build(row, hist, ship_from, day):
        seen.append(ship_from)
        recs = []
        for h in hist:
            if ship_from and h['date'] < ship_from:
                continue
            recs.append({'source_id': f"tp_{row['id']}_{h['date']}", 'inspection_date': h['date'],
                         'risk_score': 95, 'total_violations': 0, 'source': 'Test Portal'})
        return recs, []
    return {'api': 'https://example.test/api/', 'portal': 'https://example.test/',
            'group': 'Test Portal', 'source': 'Test Portal', 'history_start': '2023-01-01',
            'build': build}


# Facility A was last inspected on 2025-06-03, B on 2025-06-10; both have
# visits going back to 2023.
HISTORIES = {
    'A': [{'date': '2025-06-03'}, {'date': '2024-12-01'}, {'date': '2024-03-05'}, {'date': '2023-02-01'}],
    'B': [{'date': '2025-06-10'}, {'date': '2025-05-20'}, {'date': '2024-11-30'}],
}
LISTED = {'2025-06-03': [{'id': 'A', 'name': 'Place A'}], '2025-06-10': [{'id': 'B', 'name': 'Place B'}]}


class TpHistoryTest(unittest.TestCase):
    def run_fetch(self, env, since='2025-06-01'):
        seen, days = [], []

        def day_rows(session, cfg, day, skipped_pages=None):
            days.append(day)
            return LISTED.get(day, [])

        def get_json(session, url, group, referer):
            return HISTORIES[url.rsplit('/', 1)[1]]

        with mock.patch.dict(os.environ, env, clear=False), \
                mock.patch.object(dp, 'TP_UNTIL_DATE', ''), \
                mock.patch.object(dp, 'TP_DELAY', 0), \
                mock.patch.object(dp, 'TP_REREAD_PAUSE', 0), \
                mock.patch.object(dp, 'TP_LISTING_MARGIN_DAYS', 0), \
                mock.patch.object(dp, '_tp_day_rows', side_effect=day_rows), \
                mock.patch.object(dp, '_tp_get_json', side_effect=get_json), \
                mock.patch.object(dp, '_tp_newest_listed', return_value=''), \
                mock.patch.object(dp, '_hold_freshness'), \
                mock.patch.object(dp, '_set_group_status'), \
                mock.patch.object(dp, '_note_source_lag'), \
                mock.patch.object(dp, '_past_deadline', return_value=False):
            recs = dp._tp_fetch(_cfg(seen), since, None)
        return recs, seen, days

    def clean_env(self):
        return {k: '' for k in ('TP_HISTORY', 'BACKFILL_UNTIL_DATE', 'TP_UNTIL_DATE')}

    def test_history_ships_only_older_visits(self):
        env = self.clean_env()
        env.update(BACKFILL_UNTIL_DATE='2025-06-30', TP_HISTORY='2023-11-01..2025-05-01')
        recs, seen, days = self.run_fetch(env)
        self.assertEqual(sorted(r['inspection_date'] for r in recs),
                         ['2024-03-05', '2024-11-30', '2024-12-01'])
        self.assertEqual(set(seen), {'2023-11-01'})
        # The listing ends at the chunk's until date, not today.
        self.assertEqual(days[-1], '2025-06-30')

    def test_until_alone_ends_listing_and_keeps_margin(self):
        env = self.clean_env()
        env.update(BACKFILL_UNTIL_DATE='2025-06-05')
        recs, seen, days = self.run_fetch(env)
        self.assertEqual(days[-1], '2025-06-05')
        self.assertNotIn('2025-06-10', days)
        # Facility A only, shipping back to the 14-day re-read margin.
        self.assertEqual(sorted(r['inspection_date'] for r in recs), ['2025-06-03'])
        self.assertEqual(set(seen), {'2025-05-18'})

    def test_history_needs_an_until_date(self):
        env = self.clean_env()
        env.update(TP_HISTORY='2023-11-01..2025-05-01')
        with mock.patch.dict(os.environ, env, clear=False), mock.patch.object(dp, 'TP_UNTIL_DATE', ''):
            self.assertIsNone(dp._tp_history_window())

    def test_history_window_parses_and_rejects(self):
        env = self.clean_env()
        env.update(BACKFILL_UNTIL_DATE='2025-06-30', TP_HISTORY='2023-11-01..2025-05-01')
        with mock.patch.dict(os.environ, env, clear=False), mock.patch.object(dp, 'TP_UNTIL_DATE', ''):
            self.assertEqual(dp._tp_history_window(), ('2023-11-01', '2025-05-01'))
        for bad in ('2023-11-01', '2025-05-01..2023-11-01', '2023-11-01..2023-11-01', '23-11-01..25-05-01'):
            env['TP_HISTORY'] = bad
            with mock.patch.dict(os.environ, env, clear=False), mock.patch.object(dp, 'TP_UNTIL_DATE', ''):
                with self.assertRaises(ValueError):
                    dp._tp_history_window()

    def test_weekly_run_unchanged(self):
        recs, seen, days = self.run_fetch(self.clean_env(), since='2025-06-08')
        # Only B is listed; it ships back to the 14-day margin (2025-05-25).
        self.assertEqual(sorted(r['inspection_date'] for r in recs), ['2025-06-10'])
        self.assertEqual(set(seen), {'2025-05-25'})


if __name__ == '__main__':
    unittest.main()
