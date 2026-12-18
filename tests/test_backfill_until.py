"""A history chunk's until_date (BACKFILL_UNTIL_DATE) ends the read of the
sources that list by inspection date: Pennsylvania, Mississippi, Arkansas.
Before 2026-12-18 they read only their own <PREFIX>_UNTIL_DATE, which the
refresh workflow never sets, so a chunk read on to today."""
import os
import unittest
from unittest import mock

import dinescores_pipeline as dp


class BackfillUntilTest(unittest.TestCase):
    def test_the_workflow_input_reaches_the_sources_that_list_by_inspection_date(self):
        with mock.patch.dict(os.environ, {'BACKFILL_UNTIL_DATE': '2025-10-31'}, clear=False):
            os.environ.pop('PA_UNTIL_DATE', None)
            self.assertEqual(dp._backfill_until('PA'), '2025-10-31')
            self.assertEqual(dp._backfill_until('MS'), '2025-10-31')
            self.assertEqual(dp._backfill_until('AR'), '2025-10-31')
        with mock.patch.dict(os.environ, {'BACKFILL_UNTIL_DATE': '2025-10-31', 'PA_UNTIL_DATE': '2025-01-31'}):
            self.assertEqual(dp._backfill_until('PA'), '2025-01-31', "a source's own date wins")

    def test_pennsylvania_reads_no_day_past_the_chunk(self):
        seen = []

        def read_day(day, site=None):
            seen.append(day)
            return [], []
        with mock.patch.dict(os.environ, {'BACKFILL_UNTIL_DATE': '2024-11-03'}), \
                mock.patch.object(dp, '_pa_read_day', side_effect=read_day):
            try:
                dp.fetch_pennsylvania(since_date='2024-11-01')
            except Exception:
                pass
        self.assertTrue(seen, 'days were read')
        self.assertLessEqual(max(seen), '2024-11-03')

    def test_a_weekly_run_sets_no_end(self):
        with mock.patch.dict(os.environ, {}, clear=False):
            for k in ('BACKFILL_UNTIL_DATE', 'PA_UNTIL_DATE', 'MS_UNTIL_DATE', 'AR_UNTIL_DATE'):
                os.environ.pop(k, None)
            self.assertEqual(dp._backfill_until('PA'), '')


if __name__ == '__main__':
    unittest.main()
