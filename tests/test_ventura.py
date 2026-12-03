"""Ventura County CA (EnvisionConnect, substring search, degree 3/4 lines)."""
import os
import sys
import unittest

sys.path.insert(0, os.path.join(os.path.dirname(__file__), '..'))
import dinescores_pipeline as p  # noqa: E402

FAC = {'FacilityId': 'FA1', 'FacilityName': "MARIA'S TACOS", 'Address': '436 E COLONIA RD ',
       'CityStateZip': 'OXNARD CA 93030 '}


def line(code, degree, title, memo=''):
    return {'violation_code': code, 'violation_degree': degree, 'violation_description': title,
            'violation_text': title, 'v_memo': memo}


def insp(lines, service='INSPECTION, ROUTINE', date='2026-11-20T00:00:00'):
    return {'activity_date': date, 'service': service, 'Oid': 'abc-1', 'score': 100.0,
            'violations': lines}


class VenturaTest(unittest.TestCase):
    cfg = p.EC_SITES['ventura']

    def test_split_narrows_zip_then_name(self):
        kids = p._ec_split_contains({'Zip': '930'}, 50)
        self.assertEqual([k['Zip'] for k in kids], [f'930{d}' for d in range(10)])
        kids = p._ec_split_contains({'Zip': '93030', 'FacilityName': 'TA'}, 50)
        self.assertIn({'Zip': '93030', 'FacilityName': 'TAC'}, kids)
        self.assertEqual(len(kids), len(p.EC_CONTAINS_CHARS))

    def test_routine_scored_on_degrees(self):
        rec, why = p._ec_record(self.cfg, FAC, insp([
            line('2264', '4', 'FOOD TEMPERATURE- COLD HOLDING', 'Chicken at 50F.'),
            line('2200', '3', 'FOOD STORAGE- FOOD ON FLOOR', 'Boxes on floor.'),
            line('9996', '3', 'REPEATED VIOLATIONS', '2 of 3 repeated'),
            line('9991', None, 'IMPOUND RELEASE - EQUIPMENT/UTENSILS'),
        ]))
        self.assertIsNone(why)
        self.assertEqual(rec['total_violations'], 2)
        self.assertEqual(rec['priority_violations'], 1)
        self.assertEqual(rec['risk_score'], 100 - 5 - rec['priority_foundation_violations'] * 2
                         - rec['core_violations'])
        self.assertEqual((rec['city'], rec['zip'], rec['state']), ('Oxnard', '93030', 'CA'))
        self.assertIsNone(rec['original_score'])
        self.assertTrue(rec['violations'][0][2].startswith('Food temperature- cold holding: Chicken'))

    def test_minor_never_priority(self):
        rec, _ = p._ec_record(self.cfg, FAC, insp([line('2349', '3', 'WATER SUPPLY- NO HOT WATER')]))
        self.assertIn(rec['violations'][0][1], ('priority_foundation', 'core'))

    def test_suspension_caps(self):
        rec, _ = p._ec_record(self.cfg, FAC, insp([
            line('9998', '3', 'PERMIT SUSPENDED'),
            line('2510', '4', 'PEST CONTROL- ACTIVE COCKROACH INFESTATION', 'Live roaches under the sink.')]))
        self.assertLessEqual(rec['risk_score'], p.VERDICT_FAIL_RISK_CAP)
        self.assertEqual(rec['results'], 'Permit suspended')

    def test_followups_do_not_ship(self):
        rec, why = p._ec_record(self.cfg, FAC, insp([], service='INSPECTION, FOLLOW-UP'))
        self.assertIsNone(rec)
        self.assertTrue(why.startswith('service'))

    def test_clean_visit(self):
        rec, _ = p._ec_record(self.cfg, FAC, insp([line('9995', '3', 'NO VIOLATIONS OBSERVED')]))
        self.assertEqual((rec['risk_score'], rec['total_violations']), (100, 0))

    def test_program_filter(self):
        ok = {'ProgramCategory': 'FOOD PROGRAM', 'FinDescription': 'RESTAURANT 1-49 SEATS'}
        self.assertTrue(p._ec_program_ships(ok, self.cfg))
        for d in ('MOBILE FOOD FACILITY - TYPE 4', 'COMMISSARY 1-2 UNITS', 'TFF-1 VENDOR ANNUAL',
                  'REMOTE STORAGE FACILITY', 'MARKET 1000-1999 SQ FT'):
            self.assertFalse(p._ec_program_ships(dict(ok, FinDescription=d), self.cfg), d)

    def test_registered(self):
        import jev_reader
        self.assertIn('Ventura County Environmental Health Division', jev_reader.SOURCE_TIER_SCORE_SOURCES)


if __name__ == '__main__':
    unittest.main()
