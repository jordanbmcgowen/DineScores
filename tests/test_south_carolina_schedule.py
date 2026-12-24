"""South Carolina runs on Thursdays: its report site does not answer on
Sundays (2026-12-13 and 2026-12-20 shipped nothing)."""
import os
import re
import unittest

WORKFLOW = os.path.join(os.path.dirname(__file__), '..', '.github',
                        'workflows', 'refresh-data.yml')


class SouthCarolinaScheduleTest(unittest.TestCase):

    def test_on_the_thursday_list_only(self):
        with open(WORKFLOW) as fh:
            text = fh.read()
        lists = {day: slugs.split() for day, slugs in
                 re.findall(r'^\s*(SUNDAY|MIDWEEK|THURSDAY)="([^"]*)"', text, re.M)}
        self.assertEqual(set(lists), {'SUNDAY', 'MIDWEEK', 'THURSDAY'})
        self.assertIn('southcarolina', lists['THURSDAY'])
        self.assertNotIn('southcarolina', lists['SUNDAY'])
        self.assertNotIn('southcarolina', lists['MIDWEEK'])


if __name__ == '__main__':
    unittest.main()
