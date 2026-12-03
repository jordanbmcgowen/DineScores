"""The Oregon counties outside Portland on the MyHealthDepartment portal."""
import os
import re
import sys
import unittest

sys.path.insert(0, os.path.join(os.path.dirname(__file__), '..'))
import dinescores_pipeline as p  # noqa: E402


class OregonCountiesTest(unittest.TestCase):
    def test_entries(self):
        keys = p.MHD_METRO_SLUG_GROUPS['oregoncounties']
        self.assertIn('or-lane-county', keys)
        self.assertIn('or-marion-county', keys)
        for k in keys:
            c = p.MHD_METRO_JURISDICTIONS[k]
            self.assertEqual(c['state'], 'OR')
            self.assertEqual(c['programs'], ['Food'])
            self.assertTrue(c['display_name'].endswith(' OR'), k)
            self.assertGreaterEqual(c['lag_days'], 21)
        # Portland's counties stay in their own group and metro
        self.assertNotIn('multco-eh', keys)

    def test_permit_filter(self):
        rx = p.MHD_OR_PERMIT_EXCLUDE_RE
        for t in ('Class 4 (Mobile-Self-Contained)', 'Warehouse (Warehouse)', 'Commissary',
                  'Restaurant (Fee Exempt Food Service)', 'Year-round Spa (First, Limited Use)'):
            self.assertTrue(re.search(rx, t), t)
        for t in ('Restaurant (16-50 seats)', 'Restaurant (151+ seats)', 'Restaurant (Limited Service)'):
            self.assertFalse(re.search(rx, t), t)

    def test_wednesday_list(self):
        with open(os.path.join(os.path.dirname(__file__), '..', '.github', 'workflows',
                               'refresh-data.yml')) as f:
            wf = f.read()
        midweek = re.search(r'MIDWEEK="([^"]+)"', wf).group(1).split()
        self.assertIn('oregoncounties', midweek)


if __name__ == '__main__':
    unittest.main()
