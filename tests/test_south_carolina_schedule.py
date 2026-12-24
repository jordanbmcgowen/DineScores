"""South Carolina runs with the Sunday sources. It was moved to Thursdays for a
few hours on 2026-12-24 on a wrong reading (its report site was thought not
to answer on Sundays; the site drops a client that asks too fast, see
tests/test_sc_findings.py)."""
import os
import re
import unittest

WORKFLOW = os.path.join(os.path.dirname(__file__), '..', '.github',
                        'workflows', 'refresh-data.yml')


class SouthCarolinaScheduleTest(unittest.TestCase):

    def test_on_the_sunday_list_only(self):
        with open(WORKFLOW) as fh:
            text = fh.read()
        lists = {day: slugs.split() for day, slugs in
                 re.findall(r'^\s*(SUNDAY|MIDWEEK|THURSDAY)="([^"]*)"', text, re.M)}
        self.assertEqual(set(lists), {'SUNDAY', 'MIDWEEK', 'THURSDAY'})
        self.assertIn('southcarolina', lists['SUNDAY'])
        self.assertNotIn('southcarolina', lists['THURSDAY'])
        self.assertNotIn('southcarolina', lists['MIDWEEK'])


if __name__ == '__main__':
    unittest.main()
