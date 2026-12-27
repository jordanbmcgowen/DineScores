"""Tests for Mohave County AZ's monthly inspection lists. No network and no
saved file: the lists' text lines are written here in the shape the PDF
reader gives them ([(x, text)] per line), with made-up places."""
import os
import sys
import unittest

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, ROOT)
import dinescores_pipeline as dp  # noqa: E402

HEAD = [[(180, 'MOHAVE COUNTY DEPARTMENT OF PUBLIC HEALTH')], [(237, 'FOOD SAFETY INSPECTIONS')],
        [(261, 'SEPTEMBER 2026')], [(226, 'KINGMAN & NORTH STRIP AREA')],
        [(25, 'Inspection'), (82, 'Rating'), (171, 'Establishment'), (337, 'Address'), (468, 'Description')],
        [(38, 'Date')]]
LINES = HEAD + [
    [(28, '09/28/26'), (84, 'NEEDS'), (171, 'FABLE DONUTS'), (331, '100 OAK HILL RD,'), (468, 'FOOD SERVICE TYPE II -')],
    [(82, 'IMPROVEMENT'), (337, 'KINGMAN AZ 86401'), (468, 'MODERATE')],
    [(28, '09/12/26'), (84, 'EXCELLENT'), (173, 'FABLE TRUCK'), (339, '1 WILLOW ST'), (468, 'MOBILE FOOD: OPEN')],
    [(337, 'COLORADO CITY AZ 86021'), (468, 'FOOD, MULTIPLE ITEMS')],
    [(28, '09/03/26'), (84, 'N/A'), (172, 'FABLE MART'), (337, '2 PINE RD,'), (468, 'RETAIL/PACKAGED FOOD')],
    [(337, 'KINGMAN AZ 86401'), (468, '51 - 2000 SQFT')],
    [(28, '09/09/26'), (84, 'SATISFACTORY'), (173, 'FABLE GRILL'), (337, '3 ELM RD'), (468, 'Type III - Complex')],
    [(28, '09/10/26'), (84, 'EXCELLENT'), (173, 'FABLE GRILL'), (337, '3 ELM RD, GOLDEN'), (468, '1003- Type III - Complex')],
    [(337, 'VALLEY, AZ 86413')],
    [(226, 'LAKE HAVASU CITY AREA')],
    [(25, 'Inspection'), (82, 'Status'), (171, 'Establishment'), (337, 'Address'), (468, 'Description')],
    [(28, '09/15/26'), (84, 'SATISFACTORY'), (173, 'FABLE CAFE'), (337, '4 MAPLE AVE LHC AZ 86403'),
     (468, 'FOOD SERVICE TYPE I - LIMITED')],
    [(28, '09/16/26'), (84, 'Closed'), (173, 'FABLE BAR'), (337, '5 LAKE DR'), (468, 'BAR LOUNGE WITH FOOD PERMIT')],
    [(28, '09/17/26'), (84, 'EXCELLENT'), (173, 'FABLE SCHOOL'), (337, '6 SCHOOL RD, HAVASU CITY, AZ 86406'),
     (468, 'PUBLIC SCHOOLS (MAIN KITCHEN)')],
]


class MohaveTests(unittest.TestCase):
    def setUp(self):
        self.rows = dp._moh_rows(LINES)

    def test_rows_join_their_wrapped_lines(self):
        self.assertEqual(len(self.rows), 8)
        self.assertEqual(self.rows[0]['rating'], 'NEEDS IMPROVEMENT')
        self.assertEqual(self.rows[0]['address'], '100 OAK HILL RD, KINGMAN AZ 86401')
        self.assertEqual(self.rows[0]['permit'], 'FOOD SERVICE TYPE II - MODERATE')
        self.assertEqual(self.rows[-1]['area'], 'LAKE HAVASU CITY AREA')

    def test_addresses_read_the_typed_town_and_the_zip(self):
        self.assertEqual(dp._moh_address('100 OAK HILL RD, KINGMAN AZ 86401'), ('100 OAK HILL RD', 'Kingman', '86401'))
        self.assertEqual(dp._moh_address('4 MAPLE AVE LHC AZ 86403'), ('4 MAPLE AVE', 'Lake Havasu City', '86403'))
        self.assertEqual(dp._moh_address('3 ELM RD, GOLDEN VALLEY, AZ 86413'), ('3 ELM RD', 'Golden Valley', '86413'))
        self.assertEqual(dp._moh_address('7 DAM RD, BEAVER DAM, AZ 86432'), ('7 DAM RD', 'Beaver Dam', '86432'))
        self.assertEqual(dp._moh_address('5 LAKE DR')[1], '')

    def test_records_grade_the_rating_at_its_band_middle(self):
        recs, skipped = dp._moh_records(self.rows, '2026-09-01', '2026-09-30', 'u')
        by = {(r['name'], r['inspection_date']): r for r in recs}
        self.assertEqual(by[('Fable Donuts', '2026-09-28')]['risk_score'], 75)
        self.assertEqual(by[('Fable Cafe', '2026-09-15')]['risk_score'], 85)
        self.assertEqual(by[('Fable Bar', '2026-09-16')]['risk_score'], 65)
        self.assertEqual(by[('Fable Bar', '2026-09-16')]['city'], 'Lake Havasu City')   # the area's one town
        self.assertEqual(by[('Fable School', '2026-09-17')]['facility_kind'], 'school')
        # the row with no town takes the town of the same place's other row
        self.assertEqual(by[('Fable Grill', '2026-09-09')]['city'], 'Golden Valley')
        self.assertNotIn(('Fable Truck', '2026-09-12'), by)
        self.assertNotIn(('Fable Mart', '2026-09-03'), by)
        self.assertEqual(skipped['rating N/A'], 1)
        self.assertEqual(by[('Fable Donuts', '2026-09-28')]['results'], 'Rating Needs Improvement')

    def test_a_four_digit_year_reads_like_two(self):
        # the November 2026 list prints 11/10/2026 where October's printed 10/15/26
        self.assertEqual(dp._moh_day('09/28/26'), '2026-09-28')
        self.assertEqual(dp._moh_day('11/10/2026'), '2026-11-10')
        self.assertEqual(dp._moh_day('1/5/2026'), '2026-01-05')
        self.assertEqual(dp._moh_day('FABLE'), '')
        lines = HEAD + [[(28, '11/10/2026'), (84, 'EXCELLENT'), (173, 'FABLE DINER'), (337, '9 ASH RD'),
                         (468, 'FOOD SERVICE TYPE I - LIMITED')], [(337, 'KINGMAN AZ 86401')]]
        rows = dp._moh_rows(lines)
        self.assertEqual([(r['date'], r['name']) for r in rows], [('11/10/2026', 'FABLE DINER')])
        recs, _ = dp._moh_records(rows, '2026-11-01', '2026-11-30', 'u')
        self.assertEqual([(r['inspection_date'], r['risk_score']) for r in recs], [('2026-11-10', 95)])

    def test_permit_words_wrapped_mid_word_join(self):
        self.assertEqual(dp._moh_permit('BAKERY/CONFECTIONAR Y'), 'BAKERY/CONFECTIONARY')
        self.assertEqual(dp._moh_permit('1001- TYPE I - LIMITED'), 'TYPE I - LIMITED')

    def test_links_name_each_month(self):
        page = ('<a href="/media/ab/food-safety-inspections_2026-09-sep.pdf">Sep</a>'
                '<a href="/media/cd/food-safety-inspections_2025-01-jan.pdf">Jan</a>')
        self.assertEqual(dp._moh_links(page)[(2026, 9)], 'https://www.mohave.gov/media/ab/food-safety-inspections_2026-09-sep.pdf')


if __name__ == '__main__':
    unittest.main()
