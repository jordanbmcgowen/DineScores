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


if __name__ == '__main__':
    unittest.main()
