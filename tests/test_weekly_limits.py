"""Weekly mode must not hand the Socrata record cap to fetchers that read
`limit` as a test run (two counties, two list pages, 40 facilities)."""
import inspect
import re
import unittest

import dinescores_pipeline as dp


class WeeklyLimitTests(unittest.TestCase):
    def test_expansion_jobs_get_no_limit_outside_test_mode(self):
        src = inspect.getsource(dp.main)
        self.assertRegex(src, r"expansion_limit = record_limit if args\.mode == 'test' else None")
        job = src[src.index('def _expansion_job'):]
        job = job[:job.index('return run')]
        self.assertIn('limit=expansion_limit', job)
        self.assertNotIn('limit=record_limit', job)

    def test_test_subsets_still_follow_limit(self):
        # the subsets exist (test mode keeps them); weekly simply never sets limit
        self.assertTrue(re.search(r'MI_TEST_COUNTIES\) if limit', inspect.getsource(dp.fetch_michigan)))
        self.assertTrue(re.search(r'OK_TEST_COUNTIES\) if limit', inspect.getsource(dp.fetch_oklahoma)))

    def test_history_runs_of_capped_open_data_read_the_whole_window(self):
        # A manual run with since_date (a history load) must not keep only the
        # newest 50,000: King County's 2023-24 load kept 2024 and cut 2023.
        src = inspect.getsource(dp.main)
        for name in ('fetch_boston', 'fetch_seattle', 'fetch_florida', 'fetch_la'):
            call = src[src.index(f'data = {name}('):]
            call = call[:call.index(')\n')]
            self.assertIn("None if args.since_date and args.mode != 'test' else record_limit", call, name)
        # pool jobs: San Diego stopped at 9,000 of 16,099 facilities, Chicago
        # reads newest first and would have cut a 2021-22 load
        call = src[src.index('lambda: fetch_san_diego('):]
        self.assertIn("None if args.since_date and args.mode != 'test' else record_limit",
                      call[:call.index(')\n')])
        call = src[src.index('lambda: fetch_chicago('):]
        self.assertIn("1_000_000 if args.since_date and args.mode != 'test'", call[:call.index('))\n')])


if __name__ == '__main__':
    unittest.main()
