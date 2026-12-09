"""South Dakota and North Dakota statewide (the Pennsylvania search page)."""
import os
import sys
import unittest
from unittest import mock

sys.path.insert(0, os.path.join(os.path.dirname(__file__), '..'))
import dinescores_pipeline as dp  # noqa: E402
import jev_reader  # noqa: E402

FX = os.path.join(os.path.dirname(__file__), 'fixtures', 'dakotas')


def _read(name):
    with open(os.path.join(FX, name), encoding='utf-8') as f:
        return f.read()


def _row(**kw):
    row = {'name': 'TEST CAFE', 'address': '1 MAIN ST  Pierre, SD 57501 ', 'phone': '',
           'date': '2026-12-01', 'type': 'Routine', 'compliance': '95',
           'jurisdiction': 'SD Department of Health', 'link': None, 'count': 0, 'violations': []}
    row.update(kw)
    return row


class SouthDakotaTest(unittest.TestCase):
    site = dp.SFI_SITES['southdakota']

    def test_list_and_lines_parse(self):
        rows = dp._pa_rows(_read('sd_list.html'))
        self.assertEqual(len(rows), 15)
        self.assertEqual((rows[0]['name'], rows[0]['compliance'], rows[0]['count']),
                         ('AMERICAN LEGION', '95', 4))
        date, fac, items = dp._pa_parse_violations(_read('sd_viol.html'))
        self.assertEqual(date, '2026-12-01')
        self.assertIn('AMERICAN LEGION', fac)
        self.assertEqual(len(items), 4)
        self.assertTrue(all(i[0].startswith('44:02:07') for i in items))

    def test_score_ships_and_lodging_does_not(self):
        items = dp._pa_parse_violations(_read('sd_viol.html'))[2]
        rec, why = dp._sfi_build(self.site, _row(name='AMERICAN LEGION', violations=items,
                                                 address='405 1st AVE  Lemmon, SD 57638 '))
        self.assertIsNone(why)
        self.assertEqual((rec['risk_score'], rec['original_score'], rec['city'], rec['zip']),
                         (95, 95, 'Lemmon', '57638'))
        self.assertEqual(len(rec['violations']), 4)
        self.assertTrue(rec['source_id'].startswith('sd_'))
        # a lodging row has no score
        self.assertEqual(dp._sfi_build(self.site, _row(name='KELLEN VACATION HOME:', compliance=''))[1],
                         'no score (lodging or campground)')
        self.assertEqual(dp._sfi_build(self.site, _row(type='Follow-up'))[1], 'not a routine inspection')
        self.assertEqual(dp._sfi_build(self.site, _row(address='1 Main ST  Sioux Falls, SD 57104'))[1],
                         'city inspects its own restaurants')
        self.assertEqual(dp._sfi_build(self.site, _row(name='DAVISON COUNTY JAIL', compliance='100'))[1],
                         'institution by name')
        self.assertEqual(dp._sfi_name('BASHFUL BISON LLC ^'), 'Bashful Bison Llc')
        # one space before the town after a suite number
        self.assertEqual(dp._sfi_parse_address('1129 W OMAHA ST STE 104 Rapid City, SD 57701', 'SD'),
                         ('1129 W Omaha St Ste 104', 'Rapid City', '57701'))
        self.assertIsNone(dp._sfi_parse_address('1 MAIN ST  Fargo, ND 58103', 'SD'))


class NorthDakotaTest(unittest.TestCase):
    site = dp.SFI_SITES['northdakota']

    def test_list_without_score_column(self):
        rows = dp._pa_rows(_read('nd_list.html'), self.site['row_re'])
        self.assertEqual(len(rows), 15)
        self.assertNotIn(None, rows)
        r = rows[0]
        self.assertEqual((r['name'], r['jurisdiction'], r['count'], r['compliance']),
                         ('BFG LLC', 'ND Health & Human Services', 3, ''))

    def test_food_code_tiers_and_lodging_lines(self):
        items = dp._pa_parse_violations(_read('nd_viol.html'))[2]
        rec, why = dp._sfi_build(self.site, _row(
            name="CASEY'S GENERAL STORE #3364", compliance='', violations=items,
            address='309 N HIGHWAY 281  CARRINGTON, ND 58421 ', jurisdiction='ND Health & Human Services'))
        self.assertIsNone(why)
        self.assertEqual([v[1] for v in rec['violations']], ['priority', 'core'])
        self.assertEqual((rec['risk_score'], rec['original_score'], rec['city']), (94, None, 'Carrington'))
        self.assertNotIn('Observation:', rec['violations'][0][2])
        lodging = [('N.D.A.C § 33-39-01-11(2)', 'Smoke detection and alarm systems', '--Observation: x')]
        self.assertEqual(dp._sfi_build(self.site, _row(name='BOWMAN LODGE', compliance='', violations=lodging,
                                                       address='207 HIGHWAY 12  BOWMAN, ND 58623'))[1],
                         'lodging inspection (no food code cited)')
        self.assertEqual(dp._sfi_build(self.site, _row(name='GOLDEN ACRES ESTATES', compliance='',
                                                       address='1 MAIN ST  CARRINGTON, ND 58421'))[1],
                         'lodging or institution by name')
        rec, why = dp._sfi_build(self.site, _row(name='TOT LOT CHILDCARE', compliance='',
                                                 address='1 MAIN ST  Bowman, ND 58623'))
        self.assertEqual((why, dp.record_facility_kind(rec)), (None, 'childcare'))   # since 2026-12-09

    def test_registration(self):
        self.assertIn(dp.SFI_SITES['northdakota']['source'], jev_reader.SOURCE_TIER_SCORE_SOURCES)
        self.assertIn(dp.SFI_SITES['northdakota']['source'], jev_reader.SOURCE_TIER_SOURCES)
        self.assertIn(dp.SFI_SITES['southdakota']['source'], jev_reader.SOURCE_TIER_SOURCES)
        self.assertNotIn(dp.SFI_SITES['southdakota']['source'], jev_reader.SOURCE_TIER_SCORE_SOURCES)
        with mock.patch.object(dp, '_fetch_sfi', return_value=[]) as f:
            dp.fetch_north_dakota(since_date='2026-11-01')
        f.assert_called_once_with('northdakota', '2026-11-01', None)
        with open(os.path.join(os.path.dirname(__file__), '..', '.github', 'workflows',
                               'refresh-data.yml')) as f:
            sunday = next(l for l in f.read().splitlines() if l.strip().startswith('SUNDAY='))
        self.assertIn(' southdakota northdakota', sunday)


if __name__ == '__main__':
    unittest.main()


class LincolnTest(unittest.TestCase):
    """Lincoln-Lancaster County NE (Hedgehog on the city's host)."""

    def test_config(self):
        cfg = dp.HH_PORTALS['lincoln']
        self.assertEqual((cfg['state'], cfg['default_city']), ('NE', 'Lincoln'))
        self.assertIn('Food Full Service', cfg['ship_types'])
        self.assertNotIn('Convenience Store', cfg['ship_types'])
        self.assertTrue(cfg['ship_reason_re'].search('Routine Regular'))
        self.assertFalse(cfg['ship_reason_re'].search('Routine AMC'))
        self.assertFalse(cfg['ship_reason_re'].search('Follow-up Regular'))
        self.assertEqual(dp._lnk_name('AMIGOS #251 - 2631 E ST LINCOLN'), 'AMIGOS #251')
        self.assertEqual(dp._lnk_name('COUNTRY CLUB OF LINCOLN - 2'), 'COUNTRY CLUB OF LINCOLN')
        self.assertIn(cfg['source'], jev_reader.SOURCE_TIER_SCORE_SOURCES)
        self.assertIn(cfg['source'], jev_reader.SOURCE_TIER_SOURCES)
        prefixes = [c['prefix'] for c in dp.HH_PORTALS.values()]
        self.assertEqual(len(prefixes), len(set(prefixes)))
        # an item with no observation ships its title, never the code text
        items = [{'description': 'Food separated & protected', 'result': 'Out of Compliance',
                  'cannedComments': [{'description': '3-302.11(A)(4) FOOD shall be protected ...',
                                      'severity': 'Priority', 'observationComment': None}]}]
        self.assertEqual(dp._hh_violations(items, cfg), [['cross_contamination', 'priority',
                                                         'Food separated & protected']])
