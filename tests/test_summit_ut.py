"""Tests for Summit County UT's inspection map layer. No network: rows are
written here in the layer's shape, with made-up places."""
import os
import sys
import unittest

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, ROOT)
import dinescores_pipeline as dp  # noqa: E402

NAMES = {'PF900': 'Fable Grill', 'PF901': 'Fable Holdings LLC (DBA Fable Cafe)'}
TS = 1795028400000            # 2026-11-18 19:00 UTC, noon in Utah


def row(**kw):
    a = {'objectid': 7, 'INSP_START': TS, 'ESTABLISHMENT': 'PF900', 'ESTABLISHMENTID': 'PF900',
         'ADDRESS': '100 Main Street', 'CTYZIP': 'park city', 'RISKCAT': 'Risk Category 2', 'TOTAL_SCORE': 100}
    a.update(kw)
    return a


class SummitTests(unittest.TestCase):
    def test_score_and_cited_items(self):
        a = row(TOTAL_SCORE=92, ITEM10='OUT', ITEM10_Pf_VIOLATIONS='6-301.12,6-301.11', ITEM10_SCORE='-4',
                ITEM22='OUT', ITEM22_P_VIOLATIONS='3-501.16(A)(2)', ITEM22_SCORE='-3',
                ITEM47='OUT', ITEM47_C_VIOLATIONS='4-602.13', ITEM47_SCORE='-1',
                ITEM8_9_10_NOTES='No paper towels at the hand sink by the dish area.')
        rec, why = dp._sumut_record(a, NAMES, '2026-11-01', '2026-11-30')
        self.assertEqual(why, '')
        self.assertEqual(rec['risk_score'], 92)
        self.assertEqual(rec['original_score'], 92)
        self.assertEqual((rec['priority_violations'], rec['priority_foundation_violations'], rec['core_violations']),
                         (1, 1, 1))
        self.assertTrue(rec['violations'][0][2].startswith('10: '))
        self.assertIn('No paper towels', rec['violations'][0][2])
        self.assertEqual((rec['name'], rec['city'], rec['inspection_date']), ('Fable Grill', 'Park City', '2026-11-18'))

    def test_scores_that_do_not_add_up_ship_nothing(self):
        rec, why = dp._sumut_record(row(TOTAL_SCORE=90, ITEM47='OUT', ITEM47_C_VIOLATIONS='4-602.13',
                                        ITEM47_SCORE='-1'), NAMES, '2026-11-01', '2026-11-30')
        self.assertIsNone(rec)

    def test_dba_name_and_exempt_permits(self):
        rec, _w = dp._sumut_record(row(ESTABLISHMENT='PF901'), NAMES, '2026-11-01', '2026-11-30')
        self.assertEqual(rec['name'], 'Fable Cafe')
        self.assertIsNone(dp._sumut_record(row(RISKCAT='Exempt'), NAMES, '2026-11-01', '2026-11-30')[0])

    def test_an_unlisted_code_takes_the_id_name_only_at_a_known_house(self):
        a = row(ESTABLISHMENT='9999', ESTABLISHMENTID='PF900')
        self.assertIsNone(dp._sumut_record(a, NAMES, '2026-11-01', '2026-11-30', {})[0])
        rec, _w = dp._sumut_record(a, NAMES, '2026-11-01', '2026-11-30', {'Fable Grill': {'100'}})
        self.assertEqual(rec['name'], 'Fable Grill')

    def test_pest_item_ships_the_registered_title(self):
        rec, _w = dp._sumut_record(row(TOTAL_SCORE=97, ITEM38='OUT', ITEM38_P_VIOLATIONS='6-501.111',
                                       ITEM38_SCORE='-3'), NAMES, '2026-11-01', '2026-11-30')
        self.assertTrue(rec['violations'][0][2].startswith('38: Insects, rodents, and animals not present'))


if __name__ == '__main__':
    unittest.main()
