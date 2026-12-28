"""Tests for the Dover, NH fetcher (the city's inspection map layer: each
place's latest letter grade). No network: requests.get is mocked with rows
shaped like the live layer's of 2026-12-28 (field names, a midnight-Eastern
date in epoch milliseconds, the city's spacing and capitals). Every name is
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


def _ms(day, hour_utc=5):
    """Midnight Eastern of `day` (05:00 UTC in winter, 04:00 in summer)."""
    y, m, d = (int(x) for x in day.split('-'))
    return int(datetime(y, m, d, hour_utc, tzinfo=timezone.utc).timestamp() * 1000)


def _row(oid, name, address, letter, day, x=-70.87, y=43.19, hour_utc=5):
    return {'attributes': {
        'OBJECTID': oid,
        dp.DVR_ADDRESS_FIELD: address,
        dp.DVR_NAME_FIELD: name,
        dp.DVR_SCORE_FIELD: letter,
        dp.DVR_DATE_FIELD: _ms(day, hour_utc) if day else None,
    }, 'geometry': {'x': x, 'y': y}}


ROWS = [
    _row(1, "Sample Publick House", '1 WASHINGTON ST', 'A', '2026-12-11'),
    _row(2, 'Example Japanese Steakhouse', '879 CENTRAL AV', 'D', '2026-11-25'),
    _row(3, ' Example Franchising Inc • Snowmouse', '833 CENTR', 'A', '2026-11-23'),
    _row(4, 'Sample Travel Stop, Q&R Holdings, L.L.C.', '52 CENTRAL AV', 'A', '2026-11-30'),
    _row(5, 'Otis Brothers LLC, dba Sample Discount Beverages', '79 DOVER POINT RD', 'A', '2026-09-01'),
    _row(6, 'EXAMPLE MARKET', '77 MAIN ST', 'C', '2026-10-20'),
    _row(7, 'Sample Rooftop Bar', '421 CENTRAL AV UNIT 201', 'B', '2026-07-01', hour_utc=4),
    _row(8, 'Example Hardware', '125 WASHINGTON ST ', 'A', '2026-08-01'),
    _row(9, 'Sample Inn & Suites', '31 WEBB PL', 'A', '2026-08-02'),
    _row(10, 'Example Elementary School', '50 GARRISON RD', 'A', '2026-10-21'),
    _row(11, 'Sample Rehab and Living Center', '307 PLAZA DR', 'A', '2026-11-23'),
    _row(12, 'First Example Church', '218 CENTRAL AV ', 'A', '2026-06-01'),
    _row(13, 'Strafford Example House of Correction', '266 COUNTY FARM RD', 'A', '2026-06-02'),
    _row(14, 'Example Youth Softball league', '2 TOWNE DR', None, None),
    _row(15, 'Sample Cafe', '20 THIRD ST ', 'A', '2021-10-14'),
    _row(16, "Mabel's Mobile Cocktail", '42 DOVER POINT RD UNIT I', 'A', '2026-09-03'),
    _row(17, 'Example Thai Restaurant LLC', '92 NEW ROCHESTER RD', 'A', '2026-09-03', x=0, y=0),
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


def run_fetch(rows=ROWS, since=None, limit=None, count=None, min_rows=5, today='2026-12-28'):
    def fake_get(url, params=None, headers=None, timeout=None, **kw):
        params = dict(params or {})
        if params.get('returnCountOnly'):
            return _Resp({'count': len(rows) if count is None else count})
        if int(params.get('resultOffset', 0)):
            return _Resp({'features': []})
        return _Resp({'features': rows, 'exceededTransferLimit': False})

    class _Now(datetime):
        @classmethod
        def now(cls, tz=None):
            return datetime.fromisoformat(today + 'T12:00:00')

    with mock.patch.object(dp.requests, 'get', side_effect=fake_get), \
            mock.patch.object(dp, 'DVR_MIN_ROWS', min_rows), \
            mock.patch.object(dp, 'datetime', _Now), \
            mock.patch.object(dp, '_note_source_lag', lambda *a, **k: None):
        return dp.fetch_dover_nh(since_date=since, limit=limit)


class DoverNameTest(unittest.TestCase):
    def test_names(self):
        self.assertEqual(dp._dvr_name(' Example Franchising Inc • Snowmouse'), 'Snowmouse')
        self.assertEqual(dp._dvr_name('Sample Travel Stop, Q&R Holdings, L.L.C.'), 'Sample Travel Stop')
        self.assertEqual(dp._dvr_name('Otis Brothers LLC, dba Sample Discount Beverages'),
                         'Sample Discount Beverages')
        self.assertEqual(dp._dvr_name('Example Thai Restaurant LLC'), 'Example Thai Restaurant')
        self.assertEqual(dp._dvr_name('Sample Bar and Grill, LLC'), 'Sample Bar and Grill')
        self.assertEqual(dp._dvr_name('EXAMPLE MARKET'), 'Example Market')
        self.assertEqual(dp._dvr_name('Sample Pizza  '), 'Sample Pizza')
        # a '•' after a name that is not a company keeps the whole name
        self.assertEqual(dp._dvr_name('Sample Tavern • Upstairs'), 'Sample Tavern • Upstairs')

    def test_ships(self):
        self.assertEqual(dp._dvr_ships('Example Hardware')[0], False)
        self.assertEqual(dp._dvr_ships('Strafford Example House of Correction')[0], False)
        self.assertEqual(dp._dvr_ships('Sample Discount Beverages')[0], False)
        self.assertEqual(dp._dvr_ships('First Example Church')[0], False)
        self.assertEqual(dp._dvr_ships('Sample Inn & Suites')[0], False)
        self.assertEqual(dp._dvr_ships('Example Elementary School'), (True, '', 'school'))
        self.assertEqual(dp._dvr_ships('Sample Rehab and Living Center'), (True, '', 'care'))
        self.assertEqual(dp._dvr_ships('Sample Rooftop Bar'), (True, '', ''))

    def test_unknown_grade_raises(self):
        with self.assertRaises(RuntimeError):
            dp._dvr_score('E')
        self.assertIsNone(dp._dvr_score(None))
        self.assertEqual(dp._dvr_score('d'), (65, None, 'Grade D'))


class DoverFetchTest(unittest.TestCase):
    def setUp(self):
        logging.disable(logging.CRITICAL)

    def tearDown(self):
        logging.disable(logging.NOTSET)

    def test_full_read(self):
        recs = run_fetch()
        by_name = {r['name']: r for r in recs}
        self.assertEqual(sorted(by_name), sorted([
            'Sample Publick House', 'Example Japanese Steakhouse', 'Snowmouse', 'Sample Travel Stop',
            'Example Market', 'Sample Rooftop Bar', 'Example Elementary School',
            'Sample Rehab and Living Center', 'Sample Cafe', 'Example Thai Restaurant']))
        d = by_name['Example Japanese Steakhouse']
        self.assertEqual((d['risk_score'], d['original_score'], d['results']), (65, None, 'Grade D'))
        self.assertLess(d['risk_score'], 70)              # an F
        a = by_name['Sample Publick House']
        self.assertEqual((a['risk_score'], a['results'], a['inspection_date']), (95, 'Grade A', '2026-12-11'))
        self.assertEqual((a['city'], a['state'], a['zip'], a['address']),
                         ('Dover', 'NH', '03820', '1 Washington St'))
        self.assertEqual(a['source'], dp.DVR_SOURCE)
        self.assertEqual(a['source_url'], dp.DVR_PAGE)
        self.assertTrue(a['source_id'].startswith('dvr_') and a['source_id'].endswith('_20261211'))
        self.assertAlmostEqual(a['latitude'], 43.19)
        # a summer midnight (04:00 UTC) is still that day in Dover
        self.assertEqual(by_name['Sample Rooftop Bar']['inspection_date'], '2026-07-01')
        self.assertEqual(by_name['Example Market']['risk_score'], 75)
        self.assertEqual(by_name['Example Elementary School']['facility_kind'], 'school')
        self.assertEqual(by_name['Sample Rehab and Living Center']['facility_kind'], 'care')
        self.assertNotIn('facility_kind', a)
        # a point at null island is no point
        self.assertIsNone(by_name['Example Thai Restaurant']['latitude'])
        # oldest first
        self.assertEqual(recs[0]['name'], 'Sample Cafe')

    def test_weekly_window(self):
        recs = run_fetch(since='2026-12-20')
        days = sorted(r['inspection_date'] for r in recs)
        # the window reaches DVR_REREAD_DAYS back, never only the last week
        self.assertEqual(days[0], '2026-09-03')
        self.assertNotIn('2021-10-14', days)

    def test_short_layer_raises(self):
        with self.assertRaises(RuntimeError):
            run_fetch(min_rows=100)

    def test_partial_read_raises(self):
        with self.assertRaises(RuntimeError):
            run_fetch(count=len(ROWS) + 5)

    def test_changed_layer_raises(self):
        rows = [dict(r) for r in ROWS]
        rows[0] = {'attributes': {'OBJECTID': 1, 'Name': 'x'}, 'geometry': {}}
        with self.assertRaises(RuntimeError):
            run_fetch(rows=rows)

    def test_dispatch(self):
        import inspect
        src = inspect.getsource(dp.main)
        self.assertIn("(('dovernh',), DVR_GROUP, fetch_dover_nh)", src)


if __name__ == '__main__':
    unittest.main()
