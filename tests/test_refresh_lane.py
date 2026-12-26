"""The parallel backfill lanes of refresh-data.yml (scripts/refresh_lane.py)."""
import os
import re
import sys
import unittest

ROOT = os.path.join(os.path.dirname(os.path.abspath(__file__)), '..')
sys.path.insert(0, os.path.join(ROOT, 'scripts'))
sys.path.insert(0, ROOT)

import dinescores_pipeline as pipeline  # noqa: E402
import refresh_lane  # noqa: E402


class LaneCheckTest(unittest.TestCase):
    def check(self, lane, until, *cities):
        return refresh_lane.check(lane, until, list(cities), pipeline)

    def test_shared_lane_always_passes(self):
        self.assertEqual(self.check('', '', ''), [])
        self.assertEqual(self.check('', '', 'dallas', 'ohio'), [])

    def test_backfill_of_a_plain_source_takes_a_lane(self):
        for lane in ('a', 'b', 'c', 'd', 'e'):
            self.assertEqual(self.check(lane, '2025-08-31', 'houston'), [])
        self.assertEqual(self.check('b', '2025-06-30', 'georgia'), [])
        self.assertEqual(self.check('c', '2026-12-21', 'sanbernardino', 'mississippi'), [])

    def test_unknown_lane(self):
        self.assertTrue(self.check('f', '2025-08-31', 'houston'))
        self.assertTrue(self.check('shared', '2025-08-31', 'houston'))

    def test_lane_needs_until_date(self):
        problems = self.check('a', '', 'houston')
        self.assertEqual(len(problems), 1)
        self.assertIn('until_date', problems[0])

    def test_lane_never_runs_the_scheduled_lists(self):
        self.assertTrue(self.check('a', '2025-08-31'))
        self.assertTrue(self.check('a', '2025-08-31', 'midweek'))
        self.assertTrue(self.check('a', '2025-08-31', 'thursday'))

    def test_shared_portals_stay_in_the_shared_lane(self):
        for city in ('dfw', 'dallas', 'plano', 'ohio', 'westvirginia', 'tennessee',
                     'tennesseerest', 'nashville', 'hawaii', 'gwinnett', 'portland',
                     'vegas', 'lasvegas', 'orangecounty'):
            with self.subTest(city=city):
                problems = self.check('a', '2025-08-31', city)
                self.assertTrue(problems, city)
                self.assertIn(city, problems[0])

    def test_one_shared_source_in_a_list_refuses_the_lane(self):
        problems = self.check('a', '2025-08-31', 'houston', 'virginia')
        self.assertEqual(len(problems), 1)
        self.assertIn('virginia', problems[0])

    def test_main_without_a_lane_does_not_import_the_pipeline(self):
        self.assertEqual(refresh_lane.main(['refresh_lane.py', '', '', 'dallas']), 0)


class WorkflowTest(unittest.TestCase):
    def setUp(self):
        with open(os.path.join(ROOT, '.github', 'workflows', 'refresh-data.yml'), encoding='utf-8') as f:
            self.text = f.read()

    def test_lane_input_and_group(self):
        self.assertIn('      lane:\n', self.text)
        group = re.search(r'^concurrency:\n  group: (.+)$', self.text, re.M).group(1)
        self.assertIn("'data-refresh'", group)
        self.assertIn('data-refresh-lane-', group)
        # Only a manual run with a known lane leaves the shared lane.
        self.assertIn("github.event_name == 'workflow_dispatch'", group)
        for lane in refresh_lane.LANES:
            self.assertIn(f'"{lane}"', group)

    def test_lane_is_checked_before_the_pipeline_runs(self):
        check = self.text.index('python3 scripts/refresh_lane.py')
        self.assertLess(check, self.text.index('- name: Run data pipeline'))
        self.assertGreater(check, self.text.index('- name: Pick the sources for this run'))


if __name__ == '__main__':
    unittest.main()
