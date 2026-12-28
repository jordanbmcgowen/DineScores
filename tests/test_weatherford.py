"""Tests for the Weatherford, TX fetcher (the city's GovBuilt permit site).
No network: the site's two JSON answers are mocked.

tests/fixtures/weatherford/permits.json holds 16 live licenses (2026-12-27)
and their 46 inspections verbatim, applicant fields left out: Papa John's
on two licenses spelled two ways, one visit closed for no hot water;
LongHorn Steakhouse on three ('325 E INTERSTATE 20', '325 E I-20', 'na'),
one visit filed under two of them and the 'Health Review' and 'Certificate
of Occupancy' permit visits before opening; Funky Munky Shaved Ice on an
expired license still inspected; Nacho Bravo's pre-opening 69; words in the
score box ('Final CO Health', 'Unscored courtesy inspection', 'Pass',
'Follow-up inspection from facility closure' after a gas leak); a
complaint visit labelled in its notes; the attachment pointer; a school; the
county jail and a Dollar Tree; Rule The Roost typed with a Wills Point
address. The first license also carries made-up applicant fields, which the
reader must drop."""
import json
import os
import sys
import unittest
from unittest import mock

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
import dinescores_pipeline as dp  # noqa: E402

HERE = os.path.dirname(os.path.abspath(__file__))
FIXTURE = os.path.join(HERE, 'fixtures', 'weatherford', 'permits.json')

with open(FIXTURE, encoding='utf-8') as fh:
    DATA = json.load(fh)

# (name, street, day, official score, risk, type, results)
EXPECTED = [
    ('Funky Munky Shaved Ice', '134 College Park Dr', '2022-01-26', 92, 92, 'Inspection', 'Score 92'),
    ('Papa Johns', '1314 S Main St', '2022-04-01', 85, 85, 'Inspection', 'Score 85'),
    ('Funky Munky Shaved Ice', '134 College Park Dr', '2023-02-03', 97, 97, 'Inspection', 'Score 97'),
    ('Papa Johns', '1314 S Main St', '2023-04-14', 87, 87, 'Inspection', 'Score 87'),
    ('LongHorn Steakhouse #5667', '325 E Interstate 20', '2024-02-19', 91, 91, 'Inspection', 'Score 91'),
    ('Funky Munky Shaved Ice', '134 College Park Dr', '2024-02-19', 100, 100, 'Inspection', 'Score 100'),
    ('Papa Johns', '1314 S Main St', '2024-05-20', 92, 92, 'Inspection', 'Score 92'),
    ('LongHorn Steakhouse #5667', '325 E Interstate 20', '2025-01-17', 93, 93, 'Inspection', 'Score 93'),
    ('Funky Munky Shaved Ice', '134 College Park Dr', '2025-01-29', 100, 100, 'Inspection', 'Score 100'),
    ('Papa Johns', '1314 S Main St', '2025-03-10', 83, 65, 'Inspection', 'Closed'),
    ('Papa Johns', '1314 S Main St', '2025-06-08', 97, 97, 'Inspection', 'Score 97'),
    ('LongHorn Steakhouse #5667', '325 E Interstate 20', '2026-01-14', 99, 99, 'Inspection', 'Score 99'),
    ('Nacho Bravo', '816 S Main St', '2026-02-03', 90, 90, 'Inspection', 'Score 90'),
    ('Club Demonstration Services', '310 Center Point Rd', '2026-02-06', 100, 100, 'Inspection', 'Score 100'),
    ('Weatherford ISD - Ninth Grade Center', '1007 S Main St', '2026-02-09', 96, 96, 'Inspection', 'Score 96'),
    ('The Pizza Place', '1218 S Main St', '2026-02-19', 90, 90, 'Complaint', 'Score 90'),
    ('Papa Johns', '1314 S Main St', '2026-03-05', 95, 95, 'Inspection', 'Score 95'),
    ('Town Talk Of North Texas', '106 College Park Dr', '2026-03-24', 98, 98, 'Inspection', 'Score 98'),
    ('Funky Munky Shaved Ice', '134 College Park Dr', '2026-04-27', 97, 97, 'Inspection', 'Score 97'),
    ('Funky Munky Shaved Ice', '134 College Park Dr', '2026-05-27', 97, 97, 'Inspection', 'Score 97'),
    ('Club Demonstration Services', '310 Center Point Rd', '2026-07-23', 100, 100, 'Inspection', 'Score 100'),
    ('Nacho Bravo', '816 S Main St', '2026-07-31', 89, 89, 'Inspection', 'Score 89'),
    ('Papa Johns', '1314 S Main St', '2026-08-12', 92, 92, 'Inspection', 'Score 92'),
    ('The Pizza Place', '1218 S Main St', '2026-09-09', 93, 93, 'Inspection', 'Score 93'),
    ('Weatherford ISD - Ninth Grade Center', '1007 S Main St', '2026-09-11', 98, 98, 'Inspection', 'Score 98'),
    ('Town Talk Of North Texas', '106 College Park Dr', '2026-09-25', 97, 97, 'Inspection', 'Score 97'),
    ('Teddy Wongs', '102 Houston Ave', '2026-12-07', 85, 85, 'Inspection', 'Score 85'),
    ('LongHorn Steakhouse #5667', '325 E Interstate 20', '2026-12-16', 91, 91, 'Inspection', 'Score 91'),
    ('Funky Munky Shaved Ice', '134 College Park Dr', '2026-12-16', 98, 98, 'Inspection', 'Score 98'),
]


def _fake_get(asked):
    def fake(url, params, label):
        asked.append((url, dict(params)))
        if url == dp.WFD_LIST:
            page, size = params['Start'], params['Length']
            return {'recordsTotal': len(DATA['licenses']),
                    'data': DATA['licenses'][(page - 1) * size: page * size]}
        if url == dp.WFD_INSP:
            return DATA['inspections'][params['licenseId']]
        raise AssertionError(f'unexpected request {url}')
    return fake


def _run(since='2022-01-01', limit=None, page=None):
    asked = []
    patches = {'WFD_MIN_LICENSES': 1}
    if page:
        patches['WFD_LIST_PAGE'] = page
    with mock.patch.object(dp, '_wfd_get', side_effect=_fake_get(asked)), \
            mock.patch.object(dp.time, 'sleep'), mock.patch.multiple(dp, **patches):
        return dp.fetch_weatherford(since_date=since, limit=limit), asked


class FetchTest(unittest.TestCase):
    def test_every_visit_of_the_fixture(self):
        recs, _ = _run()
        got = [(r['name'], r['address'], r['inspection_date'], r['original_score'], r['risk_score'],
                r['inspection_type'], r['results']) for r in recs]
        self.assertEqual(got, EXPECTED)
        for r in recs:
            self.assertEqual((r['city'], r['state'], r['metro'], r['source']),
                             ('Weatherford', 'TX', 'DFW', 'City of Weatherford Health Inspections'))
            self.assertTrue(r['source_url'].startswith('https://permits.weatherfordtx.gov/ActivitySearchTool?'))
            self.assertTrue(r['source_id'].startswith('wfd_'))

    def test_one_place_across_its_licenses(self):
        recs, _ = _run()
        ids = {}
        for r in recs:
            ids.setdefault(r['name'], set()).add(dp.make_restaurant_id(r['name'], r['address'], 'Weatherford'))
        self.assertEqual({n: len(v) for n, v in ids.items() if len(v) != 1}, {})
        # the visit LongHorn's two licenses both hold ships once
        days = [r['inspection_date'] for r in recs if r['name'].startswith('LongHorn')]
        self.assertEqual(days.count('2026-01-14'), 1)

    def test_closure_note_is_an_f_and_kept_in_full(self):
        recs, _ = _run()
        rec = next(r for r in recs if r['results'] == 'Closed')
        self.assertEqual(rec['risk_score'], dp.VERDICT_FAIL_RISK_CAP)
        self.assertEqual([v[2] for v in rec['violations']], [
            'Closed due to having no hot water',
            '3/11/25 Papa Johns has restored hot water and has been allowed to reopen'])
        self.assertTrue(all(v[0] == dp.NOTE_CATEGORY for v in rec['violations']))

    def test_permit_visits_and_unscored_visits_ship_nothing(self):
        recs, _ = _run()
        got = {(r['name'], r['inspection_date']) for r in recs}
        for gone in [('LongHorn Steakhouse #5667', '2022-11-18'),     # Health Review
                     ('LongHorn Steakhouse #5667', '2023-09-06'),     # Certificate of Occupancy
                     ('Nacho Bravo', '2025-12-08'),                   # pre-opening 69
                     ('Teddy Wongs', '2026-05-19'),                   # 'Final CO Health'
                     ('Teddy Wongs', '2026-06-30'),                   # 'Unscored courtesy inspection'
                     ('LongHorn Steakhouse #5667', '2026-06-10'),     # 'Pass'
                     ('Town Talk Of North Texas', '2026-03-05'),      # gas leak follow-up
                     # 'Soccer Association Concession Stand': a stand under the school's license
                     ('Weatherford ISD - Ninth Grade Center', '2026-09-16')]:
            self.assertNotIn(gone, got)
        self.assertEqual(dp._wfd_notes('<p>Baseball and Softball Concession</p>'), ([], 'concession'))
        self.assertEqual(dp._wfd_notes('<p>Concession stand cooler at 45F, moved food</p>')[1], 'Inspection')

    def test_left_out(self):
        recs, _ = _run()
        names = {r['name'] for r in recs}
        self.assertFalse(names & {'Parker County Jail', 'Dollar Tree #02511', 'Rule The Roost'})

    def test_labels_and_pointer_are_not_notes(self):
        recs, _ = _run()
        pizza = next(r for r in recs if r['name'] == 'The Pizza Place' and r['inspection_date'] == '2026-02-19')
        self.assertEqual(pizza['violations'], [])
        club = next(r for r in recs if r['name'] == 'Club Demonstration Services' and r['inspection_date'] == '2026-02-06')
        self.assertEqual(club['violations'], [])

    def test_school_kind_and_pins(self):
        recs, _ = _run()
        school = [r for r in recs if r['name'].startswith('Weatherford ISD')]
        self.assertTrue(school and all(r.get('facility_kind') == 'school' for r in school))
        for r in recs:
            self.assertIsNotNone(r['latitude'])
            self.assertTrue(32.62 <= r['latitude'] <= 32.90 and -97.95 <= r['longitude'] <= -97.62)

    def test_list_paging_and_no_applicant_fields(self):
        _, asked = _run(page=5)
        pages = [p['Start'] for u, p in asked if u == dp.WFD_LIST]
        self.assertEqual(pages, [1, 2, 3, 4])
        self.assertTrue(all(p['Length'] == 5 for u, p in asked if u == dp.WFD_LIST))
        with mock.patch.object(dp, '_wfd_get', side_effect=_fake_get([])), mock.patch.object(dp.time, 'sleep'), \
                mock.patch.object(dp, 'WFD_MIN_LICENSES', 1):
            lics = dp._wfd_licenses()
        self.assertEqual(len(lics), 16)
        for lic in lics:
            self.assertFalse({'name', 'phoneNumber'} & set(lic))

    def test_short_list_raises(self):
        with mock.patch.object(dp, '_wfd_get', side_effect=_fake_get([])), mock.patch.object(dp.time, 'sleep'):
            with self.assertRaises(RuntimeError):
                dp.fetch_weatherford(since_date='2022-01-01')

    def test_a_block_stops_the_run(self):
        class R:
            status_code = 403
            headers = {'content-type': 'text/html'}
        with mock.patch.object(dp.requests, 'get', return_value=R()), mock.patch.object(dp.time, 'sleep'):
            with self.assertRaises(RuntimeError) as ctx:
                dp._wfd_get(dp.WFD_LIST, {}, 'license page 1')
        self.assertIn('403', str(ctx.exception))


class WeeklySelectionTest(unittest.TestCase):
    def test_weekly_reads_open_and_recently_changed(self):
        lics = DATA['licenses']
        since = '2026-09-01'
        chosen = dp._wfd_selected(lics, since, full=False)
        nums = {lic['number'] for lic in chosen}
        self.assertIn('FES-00291', nums)                     # Active
        self.assertNotIn('FES2023-0691-01', nums)            # Expired, untouched since 2024
        self.assertEqual(len(dp._wfd_selected(lics, since, full=True)), len(lics))

    def test_backfill_reads_every_license(self):
        asked_all = _run(since='2022-01-01')[1]
        n = sum(1 for u, _ in asked_all if u == dp.WFD_INSP)
        self.assertEqual(n, 16)


class HelpersTest(unittest.TestCase):
    def test_addresses(self):
        cases = {
            '2005 S Main St\n Weatherford': ('2005 S Main St', ''),
            '134 College Park Dr\n Weatherford Tx 76086': ('134 College Park Dr', '76086'),
            '2082 MINERAL WELLS HWY, WEATHERFORD, TX 76088': ('2082 Mineral Wells Hwy', '76088'),
            '1205 S Main St, Weatherford, TX, USA': ('1205 S Main St', ''),
            '1314 S Main St 104 104 Weatherford Tx': ('1314 S Main St 104', ''),
            '102 I 20 E Weatherford Tx 76086': ('102 I 20 E', '76086'),
            '325 E I-20 Weatherford Tx 76086': ('325 E I-20', '76086'),
            '321 E Oak\n  Tx': ('321 E Oak', ''),
        }
        for raw, want in cases.items():
            self.assertEqual(dp._wfd_address(raw), want, raw)
        for raw in ('', 'na', '235 E Interstate Hwy 20, Wills Point, TX, USA',
                    '106 East Interstate 20, Arlington, TX, USA'):
            self.assertIsNone(dp._wfd_address(raw), raw)

    def test_names(self):
        self.assertEqual(dp._wfd_name('Yasir And Sons INC DBA: El Bueno'), 'El Bueno')
        self.assertEqual(dp._wfd_name("Whit's Weatherford, LLC"), "Whit's Weatherford")
        self.assertEqual(dp._wfd_name('craving king crab llc'), 'Craving King Crab')
        self.assertEqual(dp._wfd_name('KENTUCKY FRIED CHICKEN'), 'Kentucky Fried Chicken')

    def test_points(self):
        self.assertEqual(dp._wfd_point('{"Latitude": "32.760302230138", "Longitude": "-97.797938286233"}'),
                         (32.760302230138, -97.797938286233))
        self.assertEqual(dp._wfd_point('{"Latitude": "32.76", "Longitude": "-97.79"}'), (None, None))
        self.assertEqual(dp._wfd_point('{"Latitude": "32.7357", "Longitude": "-97.1081"}'), (None, None))  # Arlington
        self.assertEqual(dp._wfd_point(None), (None, None))

    def test_closures(self):
        self.assertTrue(dp._wfd_closed(['Closed due to having no hot water']))
        self.assertFalse(dp._wfd_closed(['Follow-up inspection after closure of facility due to gas leak']))
        self.assertFalse(dp._wfd_closed(['Plumbing was fixed, ok to open 9/26/2025']))
        self.assertFalse(dp._wfd_closed(['Keep the walk-in door closed']))

    def test_weekly_list(self):
        wf = os.path.join(os.path.dirname(HERE), '.github', 'workflows', 'refresh-data.yml')
        with open(wf, encoding='utf-8') as fh:
            self.assertIn(' weatherford ', fh.read())


if __name__ == '__main__':
    unittest.main()
