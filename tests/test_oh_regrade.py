"""scripts/oh_regrade.py: a stored Ohio inspection re-read on the state
form's items. No network, no export: rows shaped like D1's."""
import json
import os
import sys
import unittest

sys.path.insert(0, os.path.join(os.path.dirname(__file__), '..'))
sys.path.insert(0, os.path.join(os.path.dirname(__file__), '..', 'scripts'))

import dinescores_pipeline as dp  # noqa: E402
import oh_regrade as og  # noqa: E402

HANDS_1 = '08: 3717-1-02.2 (C) Food employee(s) did not wash hands when required. **Observed a cook.'
HANDS_2 = '08: 3717-1-02.2 (B) Improper handwashing procedure. **Observed a five second rinse.'
FLOOR_1 = '62: 3717-1-06.4(B) Facility not maintained clean. **Observed build up under the fryer.'
FLOOR_2 = '62: 3717-1-06.4(A) Physical facilities not maintained in good repair. **Cracked floor tile.'
CERT = '02: 3717-1-02.4(A)(3) Facility does not have an employee with manager certification.'


def _insp(lines, risk=None, iid='I1', date='2026-10-01'):
    """A stored inspection: [category, tier, text] lines, scored a line each."""
    if risk is None:
        risk = max(0, 100 - sum(og.POINTS[t] for _, t, _ in lines))
    return {'id': iid, 'inspection_date': date, 'risk_score': risk,
            'violations': json.dumps(lines), 'results': ''}


class ItemOncePointsTest(unittest.TestCase):
    def test_an_item_counts_once_at_its_most_severe_line(self):
        lines = [['x', 'priority', HANDS_1], ['x', 'core', HANDS_2], ['x', 'core', FLOOR_1],
                 ['x', 'core', FLOOR_2]]
        self.assertEqual(og.item_once_points(lines), 5 + 1)

    def test_a_line_with_no_item_counts_alone(self):
        lines = [['x', 'priority_foundation', 'Observed general disrepair.'],
                 ['x', 'priority_foundation', 'Observed general disrepair again.']]
        self.assertEqual(og.item_once_points(lines), 4)
        self.assertEqual(og.item_once_points([]), 0)


class RegradeInspectionTest(unittest.TestCase):
    def test_keyword_tiers_move_to_the_form_and_items_count_once(self):
        # as stored: keywords called the certification line priority and each line counted
        stored = [['x', 'priority', CERT], ['x', 'priority', HANDS_1], ['x', 'priority', HANDS_2],
                  ['x', 'priority_foundation', FLOOR_1], ['x', 'core', FLOOR_2]]
        r = og.regrade_inspection(_insp(stored))
        self.assertEqual(r['old_risk'], 100 - 5 - 5 - 5 - 2 - 1)
        self.assertEqual(r['new_risk'], 100 - 1 - 5 - 1)       # items 02 (core), 08, 62
        self.assertEqual([v[1] for v in r['lines']], ['core', 'priority', 'priority', 'core', 'core'])
        self.assertEqual((r['retiered'], r['item'], r['changed']), (2, 5, True))
        # the fetcher's own score for the same lines
        self.assertEqual(r['new_risk'], dp._oh_form_score([v[2] for v in stored]))

    def test_a_clean_inspection_and_one_already_right_do_not_move(self):
        r = og.regrade_inspection(_insp([]))
        self.assertEqual((r['new_risk'], r['changed']), (100, False))
        r = og.regrade_inspection(_insp([['x', 'priority', HANDS_1]]))
        self.assertEqual((r['new_risk'], r['changed'], r['lines']), (95, False, None))

    def test_a_score_the_stored_tiers_do_not_give_is_left_alone(self):
        r = og.regrade_inspection(_insp([['x', 'priority', CERT]], risk=88))
        self.assertEqual((r['new_risk'], r['note'], r['changed']), (88, 'score_not_from_stored_tiers', False))

    def test_at_the_line_cap_only_the_stored_lines_move(self):
        # twenty stored lines of a longer report scored 40: the unseen lines keep their points
        stored = [['x', 'priority', CERT]] + [['x', 'core', FLOOR_1]] * 19
        r = og.regrade_inspection(_insp(stored, risk=40))
        old_points, new_points = 5 + 19, 1 + 1
        self.assertEqual(r['note'], 'at_line_cap')
        self.assertEqual(r['new_risk'], 40 + old_points - new_points)

    def test_unreadable_rows_are_reported(self):
        bad = {'id': 'I9', 'inspection_date': '2026-10-01', 'risk_score': 90, 'violations': '{'}
        self.assertEqual(og.regrade_inspection(bad)['note'], 'unreadable')


if __name__ == '__main__':
    unittest.main()
