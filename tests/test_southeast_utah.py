"""Tests for the Southeast Utah fetcher (the health department's grade map
layer: each place's letter, date and report link, and the service's table
of every inspection by permit). No network: requests.get is mocked with
rows shaped like the live layers' of 2026-12-28 (field names, instants in
epoch milliseconds, the department's spacing and capitals). Every name is
made up."""
import json
import logging
import os
import sys
import unittest
from datetime import datetime, timezone
from unittest import mock

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
import dinescores_pipeline as dp  # noqa: E402

DRIVE = 'https://drive.google.com/file/d/'


def _ms(day, hour_utc=17, minute=15):
    y, m, d = (int(x) for x in day.split('-'))
    return int(datetime(y, m, d, hour_utc, minute, tzinfo=timezone.utc).timestamp() * 1000)


def _place(oid, permit, name, street, town, letter, day, report='', state='UT', zip_code='84532',
           x=-109.55, y=38.573, hour_utc=17, **extra):
    a = {
        'OBJECTID': oid, 'Permit_Number': permit, 'Doing_Business_As': name,
        'Billing_Address_Street': street, 'Billing_Address_City': town,
        'Billing_Address_State': state, 'Billing_Address_Zip': zip_code,
        'Letter_Grade': letter,
        # hour 0 is a date typed with no time: stored at exactly midnight UTC
        'Last_Inspection_Date': _ms(day, hour_utc, 0 if hour_utc == 0 else 15) if day else None,
        'Last_Inspection_Report': (DRIVE + report) if report else None,
    }
    a.update(extra)
    return {'attributes': a, 'geometry': {'x': x, 'y': y}}


def _visit(oid, permit, day, letter, report, hour_utc=17, minute=15):
    return {'attributes': {
        'OBJECTID': oid, 'permit_number': permit,
        'inspection_date': _ms(day, hour_utc, minute) if day else None,
        'letter_grade': letter, 'inspection_report': (DRIVE + report) if report else None,
    }}


PLACES = [
    _place(1, 10001, 'Sample Desert Diner', '12 N Main St', 'Moab', 'A', '2026-12-10', 'AAAAAAAAAAAA1'),
    _place(2, 10002, 'EXAMPLE TACOS', '1010 E MAIN  ST', 'WELLINGTON', 'C', '2026-03-23', 'AAAAAAAAAAAA2',
           zip_code='84542', x=-110.731, y=39.542),
    _place(3, 10003, 'Sample Red Rock Inn', '400 N Main St', 'Moab', 'D', '2026-09-09', 'AAAAAAAAAAAA3'),
    _place(4, 10004, 'Example River Expeditions', '50 W 400 N', 'Moab', 'A', '2026-06-01', 'AAAAAAAAAAAA4'),
    _place(5, 10005, 'Sample Elementary School', '451 Sample Ave', 'Price', 'A', '2026-02-10', 'AAAAAAAAAAAA5',
           zip_code='84501', x=-110.395, y=39.551),          # the district's town; the school is 35 km away
    _place(6, 10006, 'Example Pizza', '77 E Main St', 'Price ', 'B', '2026-11-03', 'AAAAAAAAAAAA6',
           zip_code='84501', x=-110.81, y=39.6),
    _place(7, 10007, 'Sample Burger Barn', '5 W Main St', 'price', 'A', '2025-08-07', '',
           zip_code='84501', x=-110.812, y=39.601, hour_utc=0),
    _place(8, 10008, 'Example Coffee', 'PO Box 12', 'Moab', 'A', '2026-05-05', 'AAAAAAAAAAAA8'),
    _place(9, 10009, 'Sample Smokehouse', '9 Sample Rd', 'Lyman', 'A', '2026-05-06', 'AAAAAAAAAAAA9',
           state='WY', zip_code='82937'),
    _place(10, 10010, 'Example Senior Citizens Center', '30 E 200 N', 'Greenriver', 'A', '2026-10-01',
           'AAAAAAAAAAA10', zip_code='84525', x=-110.159, y=38.995),
    _place(11, 10011, 'Sample Noodle House', '88 S Main St', 'Moab', 'A', '2026-07-01',
           x=0, y=0, Last_Inspection_Report='http://files.example.com/report.pdf'),
    _place(12, 10012, 'Example Sushi', '100 Mile Marker Hwy 128', 'Moab', 'A', '2026-08-20', 'AAAAAAAAAAA12',
           x=-109.40, y=38.68),                               # a rural Moab address, 17 km out
]
VISITS = [
    _visit(1, 10001, '2026-12-10', 'A', 'AAAAAAAAAAAA1'),
    _visit(2, 10001, '2026-03-02', 'B', 'BBBBBBBBBBBB1'),
    _visit(3, 10006, '2026-11-03', 'A', 'BBBBBBBBBBBB2'),       # the same day, two letters: the lower ships
    _visit(4, 10006, '2026-11-03', 'B', 'BBBBBBBBBBBB3'),
    _visit(5, 0, '2026-04-09', 'B', 'BBBBBBBBBBBB4'),           # no permit: whose visit is unknown
    _visit(6, 99999, '2026-04-10', 'A', 'BBBBBBBBBBBB5'),       # a permit the map does not show
    _visit(7, 10007, '2026-02-19', 'A', 'BBBBBBBBBBBB6'),       # newer than the place row's latest
    _visit(8, 10002, '2026-03-03', 'C', 'BBBBBBBBBBBB7'),
    _visit(9, 10001, '2026-06-30', 'A', 'BBBBBBBBBBBB8', hour_utc=3, minute=30),   # 9:30 pm Mountain, June 29
]


class _Resp:
    def __init__(self, payload, status=200):
        self._payload = payload
        self.status_code = status
        self.headers = {'content-type': 'application/json'}
        self.text = json.dumps(payload)
        self.content = self.text.encode()

    def json(self):
        return self._payload

    def raise_for_status(self):
        if self.status_code >= 400:
            raise dp.requests.HTTPError(f'HTTP {self.status_code}')


def run_fetch(places=PLACES, visits=VISITS, since=None, limit=None, count=None, min_rows=5,
              today='2026-12-28', calls=None):
    def fake_get(url, params=None, headers=None, timeout=None, **kw):
        params = dict(params or {})
        if calls is not None:
            calls.append((url, params))
        rows = places if url.startswith(dp.SEU_LAYER + '/') or url == dp.SEU_LAYER else visits
        if params.get('returnCountOnly'):
            return _Resp({'count': len(rows) if count is None or rows is visits else count})
        if int(params.get('resultOffset', 0)):
            return _Resp({'features': []})
        return _Resp({'features': rows, 'exceededTransferLimit': False})

    class _Now(datetime):
        @classmethod
        def now(cls, tz=None):
            return datetime.fromisoformat(today + 'T12:00:00')

    with mock.patch.object(dp.requests, 'get', side_effect=fake_get), \
            mock.patch.object(dp, 'SEU_MIN_ROWS', min_rows), \
            mock.patch.object(dp, 'datetime', _Now), \
            mock.patch.object(dp, '_note_source_lag', lambda *a, **k: None):
        return dp.fetch_southeast_utah(since_date=since, limit=limit)


class HelperTest(unittest.TestCase):
    def test_day(self):
        # a date typed with no time is stored at midnight UTC and is that date
        self.assertEqual(dp._seu_day(_ms('2025-12-10', 0, 0)), '2025-12-10')
        # an instant is its Mountain-time day: 03:30 UTC is the evening before
        self.assertEqual(dp._seu_day(_ms('2026-06-30', 3, 30)), '2026-06-29')
        self.assertEqual(dp._seu_day(_ms('2026-01-15', 6, 30)), '2026-01-14')
        self.assertEqual(dp._seu_day(_ms('2026-01-15', 17, 15)), '2026-01-15')
        for bad in (None, '', 0, -5, 'x', True):
            self.assertEqual(dp._seu_day(bad), '')

    def test_letter(self):
        self.assertEqual(dp._seu_letter(' a '), 'A')
        self.assertEqual(dp._seu_letter(None), '')
        with self.assertRaises(RuntimeError):
            dp._seu_letter('E')
        # the department's scale: D is 60 to 69 and F under 60, both an F here
        self.assertLess(dp.SEU_LETTER_SCORE['D'], 70)
        self.assertLess(dp.SEU_LETTER_SCORE['F'], dp.SEU_LETTER_SCORE['D'])
        self.assertEqual((dp.SEU_LETTER_SCORE['A'], dp.SEU_LETTER_SCORE['B'], dp.SEU_LETTER_SCORE['C']),
                         (95, 85, 75))

    def test_report_link(self):
        self.assertEqual(dp._seu_report(DRIVE + '1hcoKxskE9mWrrHfjDXZOCkvnu6JLGLJu'),
                         DRIVE + '1hcoKxskE9mWrrHfjDXZOCkvnu6JLGLJu')
        self.assertEqual(dp._seu_report(DRIVE + '1hcoKxskE9mWrrHfjDXZOCkvnu6JLGLJu/view'),
                         DRIVE + '1hcoKxskE9mWrrHfjDXZOCkvnu6JLGLJu/view')
        for bad in (None, '', 'javascript:alert(1)', 'http://drive.google.com/file/d/abcdefghijkl',
                    'https://example.com/file/d/abcdefghijkl', DRIVE + 'short'):
            self.assertEqual(dp._seu_report(bad), '')

    def test_town(self):
        self.assertEqual(dp._seu_town(' GREEN  RIVER '), 'Green River')
        self.assertEqual(dp._seu_town('Greenriver'), 'Green River')
        self.assertEqual(dp._seu_town('moab'), 'Moab')
        self.assertEqual(dp._seu_town('Castledale'), 'Castle Dale')

    def test_ships(self):
        self.assertFalse(dp._seu_ships('Example River Expeditions')[0])
        self.assertFalse(dp._seu_ships('Sample Rafting')[0])
        self.assertFalse(dp._seu_ships('Sample Red Rock Inn')[0])
        self.assertFalse(dp._seu_ships('Example County Jail')[0])
        self.assertEqual(dp._seu_ships('Cafe Sample at Example Inn'), (True, '', ''))
        self.assertEqual(dp._seu_ships('Sample Elementary School'), (True, '', 'school'))
        self.assertEqual(dp._seu_ships('Sample Desert Diner'), (True, '', ''))


class FetchTest(unittest.TestCase):
    def setUp(self):
        logging.disable(logging.CRITICAL)

    def tearDown(self):
        logging.disable(logging.NOTSET)

    def test_full_read(self):
        recs = run_fetch()
        by = {}
        for r in recs:
            by.setdefault(r['name'], []).append(r)
        self.assertEqual(sorted(by), sorted([
            'Sample Desert Diner', 'Example Tacos', 'Example Pizza', 'Sample Burger Barn',
            'Example Senior Citizens Center', 'Sample Noodle House', 'Example Sushi']))
        # the place row's latest visit and the table's rows, one visit a day
        diner = sorted(by['Sample Desert Diner'], key=lambda r: r['inspection_date'])
        self.assertEqual([(r['inspection_date'], r['results'], r['risk_score']) for r in diner],
                         [('2026-03-02', 'Grade B', 85), ('2026-06-29', 'Grade A', 95), ('2026-12-10', 'Grade A', 95)])
        a = diner[-1]
        self.assertEqual((a['address'], a['city'], a['state'], a['zip']), ('12 N Main St', 'Moab', 'UT', '84532'))
        self.assertEqual((a['original_score'], a['violations'], a['total_violations']), (None, [], 0))
        self.assertEqual(a['source'], dp.SEU_SOURCE)
        self.assertEqual(a['source_url'], DRIVE + 'AAAAAAAAAAAA1')
        self.assertEqual(a['source_id'], 'seu_10001_20261210')
        self.assertAlmostEqual(a['latitude'], 38.573)
        self.assertEqual(diner[0]['source_url'], DRIVE + 'BBBBBBBBBBBB1')
        # two letters on one day: the lower, with its own report
        pizza = by['Example Pizza']
        self.assertEqual(len(pizza), 1)
        self.assertEqual((pizza[0]['results'], pizza[0]['source_url'], pizza[0]['city']),
                         ('Grade B', DRIVE + 'BBBBBBBBBBBB3', 'Price'))
        # the table can be newer than the place row; a row with no report links the map
        barn = sorted(by['Sample Burger Barn'], key=lambda r: r['inspection_date'])
        self.assertEqual([r['inspection_date'] for r in barn], ['2025-08-07', '2026-02-19'])
        self.assertEqual(barn[0]['source_url'], dp.SEU_PAGE)
        self.assertEqual(barn[0]['city'], 'Price')
        # capitals, a town typed as one word, a kind
        tacos = sorted(by['Example Tacos'], key=lambda r: r['inspection_date'])
        self.assertEqual([(r['inspection_date'], r['risk_score']) for r in tacos],
                         [('2026-03-03', 75), ('2026-03-23', 75)])
        self.assertEqual((tacos[0]['address'], tacos[0]['city']), ('1010 E Main St', 'Wellington'))
        senior = by['Example Senior Citizens Center'][0]
        self.assertEqual((senior['city'], senior['facility_kind']), ('Green River', 'senior'))
        # a point at null island is no point; a link that is not a Drive file is the map page
        noodle = by['Sample Noodle House'][0]
        self.assertIsNone(noodle['latitude'])
        self.assertEqual(noodle['source_url'], dp.SEU_PAGE)
        # a rural address 17 km from town still ships
        self.assertEqual(by['Example Sushi'][0]['inspection_date'], '2026-08-20')
        # oldest first, unique ids
        self.assertEqual(recs[0]['inspection_date'], '2025-08-07')
        self.assertEqual(len({r['source_id'] for r in recs}), len(recs))

    def test_what_never_ships(self):
        names = {r['name'] for r in run_fetch()}
        for gone in ('Sample Red Rock Inn',            # a hotel, even with a D
                     'Example River Expeditions',      # an outfitter
                     'Sample Elementary School',       # its point is 35 km from the listed town
                     'Example Coffee',                 # a PO box
                     'Sample Smokehouse'):             # a billing address outside Utah
            self.assertNotIn(gone, names)
        # permit 0 and a permit the map does not show add no visit anywhere
        days = {r['inspection_date'] for r in run_fetch()}
        self.assertNotIn('2026-04-09', days)
        self.assertNotIn('2026-04-10', days)

    def test_only_the_maps_fields_are_asked_for(self):
        calls = []
        run_fetch(calls=calls)
        asked = ' '.join(str(p.get('outFields', '')) for _, p in calls)
        for field in ('Entity_Name', 'entity_name', 'Contact_Phone', 'Contact_Email', 'Creator', 'Editor'):
            self.assertNotIn(field, asked)
        self.assertNotIn('*', asked)
        wheres = {p.get('where') for url, p in calls if url.startswith(dp.SEU_LAYER)}
        self.assertEqual(wheres, {dp.SEU_WHERE})       # the map's own filter

    def test_weekly_window(self):
        days = sorted(r['inspection_date'] for r in run_fetch(since='2026-12-20'))
        # the window reaches SEU_REREAD_DAYS back, never only the last week
        self.assertEqual(days[0], '2026-10-01')
        self.assertIn('2026-12-10', days)
        self.assertNotIn('2026-03-02', days)

    def test_limit_keeps_the_newest(self):
        recs = run_fetch(limit=2)
        self.assertEqual([r['inspection_date'] for r in recs], ['2026-11-03', '2026-12-10'])

    def test_unknown_letter_raises(self):
        with self.assertRaises(RuntimeError):
            run_fetch(visits=VISITS + [_visit(20, 10001, '2026-12-01', 'E', 'CCCCCCCCCCCC1')])
        with self.assertRaises(RuntimeError):
            run_fetch(places=PLACES + [_place(20, 10020, 'Sample Deli', '1 Main St', 'Moab', 'Pass', '2026-12-01')])

    def test_short_layer_raises(self):
        with self.assertRaises(RuntimeError):
            run_fetch(min_rows=100)

    def test_partial_read_raises(self):
        with self.assertRaises(RuntimeError):
            run_fetch(count=len(PLACES) + 5)

    def test_changed_layer_raises(self):
        rows = list(PLACES)
        rows[0] = {'attributes': {'OBJECTID': 1, 'Name': 'x'}, 'geometry': {}}
        with self.assertRaises(RuntimeError):
            run_fetch(places=rows)


class WiringTest(unittest.TestCase):
    def test_dispatch_schedule_and_links(self):
        import inspect
        root = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
        self.assertIn("(('southeastutah', 'seutah', 'moab'), SEU_GROUP, fetch_southeast_utah)",
                      inspect.getsource(dp.main))
        with open(os.path.join(root, '.github', 'workflows', 'refresh-data.yml')) as fh:
            self.assertRegex(fh.read(), r'SUNDAY="[^"\n]*\bsoutheastutah\b')
        with open(os.path.join(root, 'src', 'detailsRequest.js')) as fh:
            self.assertIn(f"'{dp.SEU_SOURCE}'", fh.read())
        with open(os.path.join(root, 'src', 'officialLink.js')) as fh:
            self.assertIn(f"'{dp.SEU_PAGE.rstrip('/')}'", fh.read())

    def test_letter_only_source_is_never_rescored(self):
        import jev_reader
        self.assertEqual(jev_reader.score_policy(dp.SEU_SOURCE), 'official')


if __name__ == '__main__':
    unittest.main()
