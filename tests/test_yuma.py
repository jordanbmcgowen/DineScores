"""Tests for Yuma County AZ's restaurant ratings layer. No network: the
layer's rows are written here in its shape, with made-up places."""
import os
import sys
import unittest

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, ROOT)
import dinescores_pipeline as dp  # noqa: E402

NOON = 1795028400000                    # 2026-11-18 19:00 UTC, noon in Arizona


def row(code, name, address, city, rating, ts=NOON):
    return {'attributes': {'CODE': code, 'ESTABLISHMENT': name, 'ADDRESS': address, 'CITY': city,
                           'INSPECTION_DATE': ts, 'RATING': rating, 'ESRI_OID': 1}}


class YumaTests(unittest.TestCase):
    def test_ratings_grade_at_their_band_middle_and_classes_choose_what_ships(self):
        feats = [row('E1001', 'FABLE TACOS', '100 E 41ST ST', 'YUMA', 'N'),
                 row('E1002-III', 'FABLE GRILL', '604 OAK  AVENUE  SOM', 'SOMERTON', 'E=EXCELLENT'),
                 row('G1003', 'FABLE ELEMENTARY SCHOOL', '1 SCHOOL RD', 'SAN LUIS', 'S'),
                 row('R1004', 'FABLE MART', '2 PINE RD', 'YUMA', 'E'),
                 row('E1005', 'FABLE CLOSED CAFE', '3 ELM RD', 'YUMA', 'NIO'),
                 row('E1006', 'FABLE FOOTHILLS DINER', '4 HILL RD', 'FOOTHILLS', 'U')]
        recs, skipped = dp._yum_records(feats, '2026-11-01', '2026-11-30')
        by = {r['name']: r for r in recs}
        self.assertEqual(by['Fable Tacos']['risk_score'], 75)
        self.assertEqual(by['Fable Tacos']['inspection_date'], '2026-11-18')
        self.assertEqual(by['Fable Tacos']['address'], '100 E 41st St')
        self.assertEqual(by['Fable Grill']['risk_score'], 95)
        self.assertEqual(by['Fable Grill']['address'], '604 Oak Avenue')
        self.assertEqual(by['Fable Elementary School']['facility_kind'], 'school')
        self.assertEqual(by['Fable Foothills Diner']['city'], 'Yuma')
        self.assertEqual(by['Fable Foothills Diner']['risk_score'], 65)
        self.assertNotIn('Fable Mart', by)
        self.assertNotIn('Fable Closed Cafe', by)
        self.assertEqual(skipped['rating NIO'], 1)
        self.assertEqual(by['Fable Tacos']['source_id'], 'yum_E1001_20261118')

    def test_rows_outside_the_window_ship_nothing(self):
        recs, _s = dp._yum_records([row('E1', 'FABLE', '1 A ST', 'YUMA', 'E')], '2026-12-01', '2026-12-31')
        self.assertEqual(recs, [])


if __name__ == '__main__':
    unittest.main()
