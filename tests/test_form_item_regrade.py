"""scripts/form_item_regrade.py: stored Virginia, Utah, Montana, Wyoming and
Hawaii inspections re-read on their FDA form's items. No network, no
export: rows shaped like D1's."""
import json
import os
import sys
import unittest

sys.path.insert(0, os.path.join(os.path.dirname(__file__), '..'))
sys.path.insert(0, os.path.join(os.path.dirname(__file__), '..', 'scripts'))

import dinescores_pipeline as dp  # noqa: E402
import form_item_regrade as fg  # noqa: E402

SINK_1 = '10: 12VAC5-421-3020 Observed no soap at the handsink. Corrective Actions: Provide soap.'
SINK_2 = '10: 12VAC5-421-2310 Handsink obstructed by boxes. Corrective Actions: Keep accessible.'
COLD = '22: 12VAC5-421-820.A.2 Milk at 48F in the reach-in. Corrective Actions: Discarded.'
LABEL = '37: 12VAC5-421-480 Bulk salt and sugar bins not labeled. Corrective Actions: Label them.'
WY_DATE = '21: 3.60 Mango smoothies not date marked. Corrective Actions: Date mark food held over 24 hours.'


def _insp(lines, risk=None, results='', iid='I1'):
    if risk is None:
        risk = max(0, 100 - sum(fg.POINTS[t] for _, t, _ in lines))
    return {'id': iid, 'inspection_date': '2026-10-01', 'risk_score': risk,
            'violations': json.dumps(lines), 'results': results}


class ConfigTest(unittest.TestCase):
    def test_the_sources_it_reads(self):
        for label in ('VDH Loudoun Health Dept', 'Utah County Health Dept', 'Montana Health Dept',
                      'Casper-Natrona County Health Dept', 'Hawaii Health Dept'):
            self.assertEqual(fg.CONFIGS[label]['tiers'], 'wv-form', label)
        for label in ('Cheyenne-Laramie County Health Dept', 'Teton County WY Health Dept'):
            self.assertEqual(fg.CONFIGS[label]['tiers'], 'fda13-items', label)
        self.assertNotIn('Yolo County Health Dept', fg.CONFIGS)


class RegradeInspectionTest(unittest.TestCase):
    def test_keyword_tiers_move_to_the_items_and_each_item_counts_once(self):
        stored = [['x', 'priority', SINK_1], ['x', 'priority', SINK_2], ['x', 'priority', COLD],
                  ['x', 'priority', LABEL]]
        r = fg.regrade_inspection(_insp(stored), dp._wv_form_tier)
        self.assertEqual(r['old_risk'], 80)
        self.assertEqual(r['new_risk'], 100 - 2 - 5 - 1)        # items 10 (once), 22, 37
        self.assertEqual([v[1] for v in r['lines']], ['priority_foundation', 'priority_foundation',
                                                      'priority', 'core'])
        self.assertEqual(r['new_risk'], dp._wv_form_score([v[2] for v in stored]))

    def test_the_2013_form(self):
        r = fg.regrade_inspection(_insp([['x', 'priority', WY_DATE]]), dp._fda13_item_tier)
        self.assertEqual((r['new_risk'], r['lines'][0][1]), (98, 'priority_foundation'))

    def test_a_placard_cap_stays(self):
        stored = [['x', 'priority', COLD]] * 3 + [['x', 'priority', LABEL]] * 2
        r = fg.regrade_inspection(_insp(stored, risk=75, results='Yellow placard'), dp._wv_form_tier)
        self.assertEqual(r['new_risk'], 79)       # 94 on the items, under the yellow cap
        r = fg.regrade_inspection(_insp([['x', 'core', LABEL]], risk=65, results='Red placard'),
                                  dp._wv_form_tier)
        self.assertEqual((r['new_risk'], r['changed']), (65, False))

    def test_a_score_the_stored_tiers_do_not_give_is_left_alone(self):
        r = fg.regrade_inspection(_insp([['x', 'priority', LABEL]], risk=88), dp._wv_form_tier)
        self.assertEqual((r['new_risk'], r['note'], r['changed']), (88, 'score_not_from_stored_tiers', False))

    def test_at_the_old_line_cap_only_the_stored_lines_move(self):
        # twenty stored lines of a longer report scored 60: the unseen lines keep their points
        stored = [['x', 'priority', COLD]] + [['x', 'core', LABEL]] * 19
        r = fg.regrade_inspection(_insp(stored, risk=60), dp._wv_form_tier)
        self.assertEqual(r['note'], 'at_line_cap')
        self.assertEqual(r['new_risk'], 60 + (5 + 19) - (5 + 1))

    def test_more_lines_than_the_old_cap_are_all_stored(self):
        stored = [['x', 'priority', COLD]] + [['x', 'priority', LABEL]] * 21
        r = fg.regrade_inspection(_insp(stored), dp._wv_form_tier)
        self.assertEqual((r['old_risk'], r['new_risk'], r['note']), (0, 94, None))


if __name__ == '__main__':
    unittest.main()
