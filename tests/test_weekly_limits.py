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


if __name__ == '__main__':
    unittest.main()
