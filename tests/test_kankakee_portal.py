"""Kankakee County IL on the MyHealthDepartment portal (since December
2026): a portal row ships under the name, address and city its place was
stored with by the county's old Tyler reader, so no place is filed twice.
Places are made up."""
import json
import os
import sys
import tempfile
import unittest
from unittest import mock

sys.path.insert(0, os.path.join(os.path.dirname(__file__), '..'))
import dinescores_pipeline as dp  # noqa: E402
import jev_reader  # noqa: E402


def _row(name, address, city, **kw):
    row = {'inspectionID': 'A1B2C3D4-0000-0000-0000-000000000001', 'establishmentName': name,
           'addressLine1': address, 'city': city, 'state': 'IL', 'zip': '60901',
           'inspectionDate': '2026-12-10T00:00:00.000Z', 'purpose': 'Original Inspection',
           'programName': 'RETAIL FOOD', 'permitType': 'Retail Food License (Category I/High Risk)',
           'score': None}
    row.update(kw)
    return row


STORED = {
    'samplelegionhall|739|kankakee': ['Sample Legion Hall', '739 S Sandbar Rd', 'Kankakee'],
    'samplenoodles|2024|bourbonnais': ['Sample Noodles', '2024 Rt. 50 Unit 21 A-9', 'Bourbonnais'],
    'samplestop|604|kankakee': ['Sample Stop', '604 W Brookmont Blvd', 'Kankakee'],
    'sampletacos|12|stanne': ['Sample Tacos', '12 W Station St', 'Saint Anne'],
}


class PlaceTests(unittest.TestCase):

    def setUp(self):
        p = mock.patch.object(dp, '_kkm_places', return_value=STORED)
        p.start()
        self.addCleanup(p.stop)

    def place(self, name, address, city, **kw):
        row = _row(name, address, city, **kw)
        parsed = dp._parse_mhd_record(row, 'il_kankakee', 'Kankakee County IL', 'Kankakee', 'IL', 'none', '')
        out = dp._kkm_place(parsed, row)
        return out and (out['name'], out['address'], out['city'])

    def test_the_key_reads_past_dots_case_and_a_suite(self):
        self.assertEqual(dp._kkm_key('SAMPLE LEGION HALL', '739 S. SANDBAR RD.', 'KANKAKEE'),
                         dp._kkm_key('Sample Legion Hall', '739 S Sandbar Rd', 'Kankakee'))
        self.assertEqual(dp._kkm_key('X', '12 A St', 'Saint Anne'), dp._kkm_key('X', '12 A St', 'St. Anne'))
        self.assertNotEqual(dp._kkm_key('X', '12 A St', 'Bradley'), dp._kkm_key('X', '14 A St', 'Bradley'))

    def test_a_row_typed_another_way_ships_under_the_stored_spelling(self):
        self.assertEqual(self.place('SAMPLE LEGION HALL', '739 S. SANDBAR RD.', 'KANKAKEE'),
                         ('Sample Legion Hall', '739 S Sandbar Rd', 'Kankakee'))
        self.assertEqual(self.place('SAMPLE NOODLES', '2024 RT. 50', 'BOURBONNAIS'),
                         ('Sample Noodles', '2024 Rt. 50 Unit 21 A-9', 'Bourbonnais'))
        self.assertEqual(self.place('SAMPLE TACOS', '12 W STATION  ST', 'ST. ANNE'),
                         ('Sample Tacos', '12 W Station St', 'Saint Anne'))

    def test_the_trade_name_after_dba_is_the_place(self):
        self.assertEqual(self.place('BROOKMONT SAMPLE C STORE LLC DBA SAMPLE STOP', '604 W BROOKMONT  BLVD', 'KANKAKEE'),
                         ('Sample Stop', '604 W Brookmont Blvd', 'Kankakee'))

    def test_a_new_place_ships_as_the_old_reader_would_have_typed_it(self):
        self.assertEqual(self.place("BABA'S SAMPLE STEAK & LEMONADE", '150 E STATION', 'KANKAKEE'),
                         ("Baba's Sample Steak & Lemonade", '150 E Station', 'Kankakee'))

    def test_places_the_old_reader_left_out_and_test_rows_ship_nothing(self):
        self.assertIsNone(self.place('DOLLAR GENERAL STORE #16804', '301 IL ROUTE 115', 'HERSCHER'))
        self.assertIsNone(self.place('TEST ESTABLISHMENT', 'TEST', 'TEST'))


class TableTests(unittest.TestCase):

    def test_the_committed_table_loads_and_reproduces_ids(self):
        places = dp._kkm_places(dp.KKM_PLACES_PATH)
        self.assertGreaterEqual(len(places), dp.KKM_PLACES_MIN)
        for key, (name, address, city) in list(places.items())[:50]:
            self.assertEqual(dp._kkm_key(name, address, city), key)

    def test_a_missing_or_short_table_stops_the_tenant(self):
        with self.assertRaises(OSError):
            dp._kkm_places(os.path.join(tempfile.gettempdir(), 'no-such-kankakee-table.json'))
        with tempfile.NamedTemporaryFile('w', suffix='.json', delete=False) as f:
            json.dump({'places': STORED}, f)
        try:
            with self.assertRaises(RuntimeError):
                dp._kkm_places(f.name)
        finally:
            os.unlink(f.name)


class ConfigTests(unittest.TestCase):

    def test_the_tenant_reads_routine_visits_of_the_food_program(self):
        cfg = dp.MHD_METRO_JURISDICTIONS['il_kankakee']
        self.assertEqual(cfg['place_rewrite'], 'kankakee')
        self.assertIs(dp.MHD_PLACE_REWRITERS['kankakee'], dp._kkm_place)
        self.assertEqual(cfg['group'], dp.MHD_THURSDAY_GROUP)
        self.assertEqual(dp._mhd_metro_keys(['kankakeeportal']), ['il_kankakee'])
        keep = dict(programs={'retail food'}, purpose_allow={'original inspection', 'routine'},
                    exclude=dp._mhd_exclude_patterns(cfg))
        self.assertEqual(dp._mhd_row_rejection(_row('A', '1 B St', 'Kankakee'), **keep), '')
        self.assertEqual(dp._mhd_row_rejection(_row('A', '1 B St', 'Kankakee', purpose='Follow-Up'), **keep),
                         'purpose')
        self.assertEqual(jev_reader.tier_policy('Kankakee County IL Health Dept'), 'fixed')

    def test_the_fetch_applies_the_place_table(self):
        rows = [_row('SAMPLE LEGION HALL', '739 S. SANDBAR RD.', 'KANKAKEE'),
                _row('DOLLAR GENERAL STORE #1', '5 MAIN ST', 'KANKAKEE',
                     inspectionID='A1B2C3D4-0000-0000-0000-000000000002')]
        with mock.patch.object(dp, '_kkm_places', return_value=STORED), \
                mock.patch.object(dp, '_mhd_fetch_window', return_value=rows), \
                mock.patch.object(dp.time, 'sleep'), \
                mock.patch.object(dp, 'SKIP_KNOWN_INSPECTIONS', False):
            out = dp._fetch_mhd_jurisdiction_api(object(), 'il_kankakee', dp.MHD_METRO_JURISDICTIONS['il_kankakee'],
                                                 since_date='2026-12-10', until_date='2026-12-10',
                                                 fetch_violations=False)
        self.assertEqual([(r['name'], r['address'], r['city']) for r in out],
                         [('Sample Legion Hall', '739 S Sandbar Rd', 'Kankakee')])
        self.assertEqual(out[0]['source'], 'Kankakee County IL Health Dept')


if __name__ == '__main__':
    unittest.main()
