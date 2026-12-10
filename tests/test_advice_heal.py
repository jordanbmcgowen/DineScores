"""scripts/advice_heal.py: a stored row changes only when the readers as they
were reproduce what D1 stores, and a line D1 stored cut is read whole from
the Jev cache only when the cache says which line it was."""
import copy
import json
import os
import sys
import unittest

HERE = os.path.dirname(__file__)
sys.path.insert(0, os.path.join(HERE, '..'))
sys.path.insert(0, os.path.join(HERE, '..', 'scripts'))
import advice_heal as ah          # noqa: E402
import dinescores_pipeline as dp  # noqa: E402

MILLS_49 = json.load(open(os.path.join(HERE, 'fixtures', 'advice_lines.json'), encoding='utf-8'))['cases'][0]['text']
VIO = [['general_cleanliness', 'core', MILLS_49],
       ['equipment', 'core', '55: The floor is damaged in front of the fryers. Corrective Actions: Please replace the tile.']]


def stored_row(vio, **over):
    with ah.old_readers():
        cap, inf, sums = ah.reading(vio, 'Casper-Natrona County Health Dept', {})
    row = {'id': 'r1', 'source': 'Casper-Natrona County Health Dept', 'inspection_date': '2026-10-14',
           'updated_at': '2026-11-23T00:00:00+00:00', 'weighted_score': 88, 'risk_score': 88,
           'vetted_grade': ah.grade_for(88, 88, cap), 'infractions': json.dumps(inf),
           'summaries': json.dumps(sums)}
    row.update(over)
    return row


class AdviceHealTests(unittest.TestCase):
    def test_old_reading_had_the_false_pests_chip(self):
        with ah.old_readers():
            self.assertIn('pests', ah.reading(VIO, '', {})[1])
        self.assertNotIn('pests', ah.reading(VIO, '', {})[1])
        # the patch is undone after the block
        self.assertEqual(dp.finding_text(MILLS_49), dp.finding_text(MILLS_49))
        self.assertNotEqual(dp.finding_text(MILLS_49), MILLS_49)

    def test_row_heals(self):
        r = ah.heal_row(stored_row(VIO), copy.deepcopy(VIO), {})
        self.assertTrue(r['changed'])
        self.assertIn('pests', r['old_inf'])
        self.assertNotIn('pests', r['new_inf'])
        self.assertEqual(r['new_vg'], 'B')

    def test_row_not_reproduced_is_left_alone(self):
        r = ah.heal_row(stored_row(VIO, infractions='["pests"]'), copy.deepcopy(VIO), {})
        self.assertEqual(r['skip'], 'stored_chips_not_reproduced')
        self.assertFalse(r['changed'])

    def test_restore_cut_line(self):
        whole = MILLS_49 + ' ' + 'x' * 400
        cut = whole[:ah.OLD_CUT]
        nt = cut
        fulls = {nt[:ah.PREFIX]: {whole[:500], whole}}
        self.assertEqual(ah.restore([['a', 'core', cut]], fulls)[0][2], whole)
        fulls[nt[:ah.PREFIX]].add(cut + ' something else entirely')
        self.assertIsNone(ah.restore([['a', 'core', cut]], fulls))
        self.assertIsNone(ah.restore([['a', 'core', cut]], {}))


if __name__ == '__main__':
    unittest.main()
