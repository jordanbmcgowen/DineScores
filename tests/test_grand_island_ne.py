"""Central District Health Department NE (Grand Island) on Paragon."""
import os
import sys
import unittest
from unittest import mock

sys.path.insert(0, os.path.join(os.path.dirname(__file__), '..'))
import dinescores_pipeline as dp  # noqa: E402
import jev_reader  # noqa: E402


class GrandIslandTest(unittest.TestCase):

    def test_config_and_policy(self):
        cfg = dp.IO_PORTALS['grandisland']
        self.assertEqual(cfg['db'], 'ne/hallgrandisland/inspect.nsf')
        self.assertEqual((cfg['state'], cfg['default_city'], cfg['metro']), ('NE', 'Grand Island', ''))
        self.assertFalse(cfg['grade'])
        self.assertEqual(cfg['city_map']['Grand Islan D'], 'Grand Island')
        self.assertIs(cfg['pf_titles'], dp.IO_NE_PF_TITLES)
        self.assertIn(cfg['source'], jev_reader.SOURCE_TIER_SOURCES)
        self.assertIn(cfg['source'], jev_reader.SOURCE_TIER_SCORE_SOURCES)
        prefixes = [c['prefix'] for c in dp.IO_PORTALS.values()]
        self.assertEqual(len(prefixes), len(set(prefixes)))

    def test_risk_factor_rows_with_pf_titles_are_retiered(self):
        cfg = dp.IO_PORTALS['grandisland']
        rows = [['food_handling', 'priority', 'Demonstration: PIC working on course.'],
                ['temperature_control', 'priority', 'Hot Holding: food at 64F.'],
                ['equipment_utensils', 'core', 'Floors: dirty.']]
        out = dp._io_shipped_rows(cfg, rows)
        self.assertEqual([r[1] for r in out], ['priority_foundation', 'priority', 'core'])
        # other states keep their own rule: Kansas City's Critical never moves
        self.assertEqual(dp._io_shipped_rows(dp.IO_PORTALS['clay'], rows[:1])[0][1], 'priority')

    def test_dispatch_and_weekly_run(self):
        with mock.patch.object(dp, '_fetch_paragon', return_value=[]) as f:
            dp.fetch_grand_island(since_date='2026-11-01')
        f.assert_called_once_with('grandisland', '2026-11-01', None)
        with open(os.path.join(os.path.dirname(__file__), '..', '.github', 'workflows',
                               'refresh-data.yml')) as f:
            sunday = next(l for l in f.read().splitlines() if l.strip().startswith('SUNDAY='))
        self.assertIn(' grandisland', sunday)


if __name__ == '__main__':
    unittest.main()
