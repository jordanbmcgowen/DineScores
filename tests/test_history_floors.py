"""History chunks (refresh-data.yml `until_date`) may read before a source's
first-load floor; weekly runs keep the floor. Offline: each fetcher is
stopped right after it states its window."""
import os
import unittest
from unittest import mock

import dinescores_pipeline as dp


class _Stop(Exception):
    pass


def _env(until=None):
    env = {k: v for k, v in os.environ.items() if not k.endswith('_UNTIL_DATE')}
    if until:
        env['BACKFILL_UNTIL_DATE'] = until
    return mock.patch.dict(os.environ, env, clear=True)


class HistoryFloorTests(unittest.TestCase):
    def _maine_ranges(self, until=None):
        ranges = []

        def search(a, b):
            ranges.append((a, b))
            return []
        with _env(until), mock.patch.object(dp, '_me_search', search), \
                mock.patch.object(dp.time, 'sleep'), mock.patch.object(dp, '_past_deadline', return_value=False):
            dp.fetch_maine(since_date='2023-01-01')
        return ranges

    def test_maine_history_chunk_reads_its_own_window(self):
        ranges = self._maine_ranges('2023-03-31')
        self.assertEqual(ranges[0][0], '2023-01-01')
        self.assertLessEqual(max(b for _, b in ranges), '2023-03-31')

    def test_maine_weekly_keeps_the_floor(self):
        ranges = self._maine_ranges()
        self.assertEqual(ranges[0][0], dp.ME_HISTORY_START)

    def _vermont_since(self, until=None):
        with _env(until), mock.patch.object(dp, '_vt_post', side_effect=_Stop), \
                self.assertLogs(dp.log, 'INFO') as logs, self.assertRaises(_Stop):
            dp.fetch_vermont(since_date='2024-01-01')
        return ' '.join(logs.output)

    def test_vermont_history_chunk_reads_before_the_floor(self):
        out = self._vermont_since('2025-11-30')
        self.assertIn('since=2024-01-01', out)
        self.assertIn('visits until 2025-11-30', out)

    def test_vermont_weekly_keeps_the_floor(self):
        self.assertIn(f'since={dp.VT_HISTORY_START}', self._vermont_since())

    def _miag_window(self, until=None):
        with _env(until), mock.patch.object(dp, '_wda_vocab', side_effect=_Stop), \
                self.assertLogs(dp.log, 'INFO') as logs, self.assertRaises(_Stop):
            dp.fetch_michigan_ag(since_date='2022-05-01')
        return ' '.join(logs.output)

    def test_michigan_ag_history_chunk_reads_before_the_floor(self):
        self.assertIn('visits 2022-05-01..2024-12-31', self._miag_window('2024-12-31'))

    def test_michigan_ag_weekly_keeps_the_floor(self):
        self.assertIn(f'visits {dp.MIAG_HISTORY_START}..', self._miag_window())

    def _philadelphia(self, env):
        listed = []

        def day_rows(session, d):
            listed.append(d)
            if d != '2026-03-02':
                return []
            return [{'id': 'F1', 'name': 'SYNTHETIC CAFE', 'street': '1 MAIN ST',
                     'cityline': 'PHILADELPHIA, PA 19103', 'date': '2026-03-02'}]
        blocks = [{'date': day, 'items': {10: ['Hands not washed']}, 'template': 'RetailFood',
                   'report': '', 'inspection_id': day.replace('-', ''), 'lines': True}
                  for day in ('2024-06-10', '2025-04-01', '2025-11-03', '2026-03-02')]
        with _env(env.get('BACKFILL_UNTIL_DATE')), mock.patch.dict(os.environ, {k: v for k, v in env.items() if k == 'TP_HISTORY'}), \
                mock.patch.object(dp, '_phl_session'), mock.patch.object(dp, '_phl_day_rows', day_rows), \
                mock.patch.object(dp, '_tyler_request', return_value=mock.Mock(text='')), \
                mock.patch.object(dp, '_phl_parse_facility', return_value=blocks), \
                mock.patch.object(dp, '_past_deadline', return_value=False), mock.patch.object(dp.time, 'sleep'):
            rows = dp.fetch_philadelphia(since_date='2026-03-01')
        return listed, sorted(r['inspection_date'] for r in rows)

    def test_philadelphia_history_ships_older_visits_of_recently_listed_places(self):
        listed, dates = self._philadelphia({'BACKFILL_UNTIL_DATE': '2026-03-03',
                                            'TP_HISTORY': '2025-01-01..2025-10-06'})
        self.assertEqual(listed[-1], '2026-03-03')        # listing stops at the until date
        self.assertEqual(dates, ['2025-04-01'])           # only the visits in the history window

    def test_philadelphia_without_history_ships_the_window(self):
        listed, dates = self._philadelphia({'BACKFILL_UNTIL_DATE': '2026-03-03'})
        self.assertEqual(dates, ['2026-03-02'])


class OklahomaUntilTests(unittest.TestCase):
    def _run(self, until=None):
        def county(c, part, parts, since, state):
            if c != 1:
                return
            with state['lock']:
                for day in ('2022-03-01', '2023-10-31', '2023-11-01', '2026-12-01'):
                    if day >= since:
                        state['results'].append({'inspection_date': day, 'violations': []})
                state['listed'] = state['read'] = dp.OK_MIN_ESTABLISHMENTS
        with _env(until), mock.patch.dict(os.environ, {'OK_COUNTIES': '1'}), \
                mock.patch.object(dp, '_ok_county', county):
            return [r['inspection_date'] for r in dp.fetch_oklahoma(since_date='2021-11-01')]

    def test_history_chunk_ships_only_up_to_its_last_day(self):
        self.assertEqual(self._run('2023-10-31'), ['2022-03-01', '2023-10-31'])

    def test_weekly_ships_to_today(self):
        self.assertEqual(self._run(), ['2022-03-01', '2023-10-31', '2023-11-01', '2026-12-01'])


if __name__ == '__main__':
    unittest.main()
