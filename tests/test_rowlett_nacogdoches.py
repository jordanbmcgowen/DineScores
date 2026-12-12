"""Tests for the Rowlett and Nacogdoches, TX fetchers (each city's Google
Sheet of scores). No network: requests.get is mocked.

Rowlett: tests/fixtures/rowlett/scores.xlsx holds rows of the city's live
workbook (2026-12-11), cell texts verbatim: a tab per year (2026-2023 and
the empty 2027 tab), the staff's totals under the 2025 and 2024 lists, a
visit typed as text ('12/10/25'), two visits in one cell ('8/6/24  9/9/24'
over '92   82'), a '<company> DBA <trade name>' row, schools, a pharmacy, a
vape shop and concession stands, plus a 'Notes' tab that is not a year.
page.html is the city page's link to the sheet.

Nacogdoches: tests/fixtures/nacogdoches/sheet.csv holds the published
sheet's hand-typed header and 51 of its rows verbatim (2026-12-11): food
trucks, roadside and mobile vendors, a row with no demerits, an 'INVALID
PERMIT' name, zero-padded dates, stragglers from 2020-2024, a blank row.
page.html is the city page's embed."""
import csv
import io
import logging
import os
import sys
import unittest
from datetime import datetime, timedelta
from unittest import mock

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
import dinescores_pipeline as dp  # noqa: E402

HERE = os.path.dirname(os.path.abspath(__file__))
RWL_DIR = os.path.join(HERE, 'fixtures', 'rowlett')
NAC_DIR = os.path.join(HERE, 'fixtures', 'nacogdoches')


def _read(path):
    with open(path, 'rb') as fh:
        return fh.read()


class _Resp:
    def __init__(self, content, status=200):
        self.content = content
        self.status_code = status
        self.headers = {}


def _run(fn, routes, since=None, limit=None, **patches):
    """routes: list of (url prefix, bytes or status int). Returns (records,
    urls asked)."""
    asked = []

    def fake_get(url, params=None, headers=None, timeout=None, **kw):
        asked.append(url)
        for prefix, answer in routes:
            if url.startswith(prefix):
                return _Resp(b'', answer) if isinstance(answer, int) else _Resp(answer)
        raise AssertionError(f'unexpected GET {url}')

    with mock.patch.object(dp.requests, 'get', side_effect=fake_get), mock.patch.object(dp.time, 'sleep'), \
            mock.patch.multiple(dp, **patches) if patches else mock.patch.object(dp, 'log', dp.log):
        return fn(since_date=since, limit=limit), asked


RWL_EXPORT = 'https://docs.google.com/spreadsheets/d/1Nmjv_FBmVAhXO7ruzY90d4zuN3-oze0p/export'


def rwl_routes(page=None, workbook=None):
    return [(dp.RWL_PAGE, _read(os.path.join(RWL_DIR, 'page.html')) if page is None else page),
            (RWL_EXPORT, _read(os.path.join(RWL_DIR, 'scores.xlsx')) if workbook is None else workbook)]


def run_rowlett(since=None, limit=None, routes=None, min_rows=10):
    return _run(dp.fetch_rowlett, routes or rwl_routes(), since=since, limit=limit, RWL_MIN_ROWS=min_rows)


class RowlettHelpers(unittest.TestCase):
    def test_cell_dates(self):
        self.assertEqual(dp._sheet_cell_dates('46121.0'), ['2026-04-09'])
        self.assertEqual(dp._sheet_cell_dates('12/10/25'), ['2025-12-10'])
        self.assertEqual(dp._sheet_cell_dates('8/6/24  9/9/24'), ['2024-08-06', '2024-09-09'])
        self.assertEqual(dp._sheet_cell_dates('04/2/2026'), ['2026-04-02'])
        self.assertEqual(dp._sheet_cell_dates('2/30/2026'), [])
        self.assertEqual(dp._sheet_cell_dates('TBD'), [])
        self.assertEqual(dp._sheet_cell_dates('462.0'), [])            # a staff total, not a date
        self.assertEqual(dp._sheet_cell_dates(''), [])

    def test_cell_numbers(self):
        self.assertEqual(dp._sheet_cell_numbers('92   82'), [92.0, 82.0])
        self.assertEqual(dp._sheet_cell_numbers('#DIV/0!'), [])

    def test_trade_name(self):
        self.assertEqual(dp._sheet_trade_name('Azin Enterprises Inc. DBA Red Corner'), 'Red Corner')
        self.assertEqual(dp._sheet_trade_name('Dbar Grill'), 'Dbar Grill')

    def test_header_layouts(self):
        self.assertEqual(dp._rwl_pairs(['Establishment Name', 'Address', 'Inspection Date', 'Score']), [(2, 3)])
        self.assertEqual(dp._rwl_pairs(['Establishment Name', 'Address', 'Number of Inspections Per Year',
                                        'Date', 'Score', 'Date', 'Score']), [(3, 4), (5, 6)])
        self.assertIsNone(dp._rwl_pairs(['Name', 'Street', 'Date', 'Score']))
        self.assertIsNone(dp._rwl_pairs(['Establishment Name', 'Address', 'Visited', 'Grade']))


class RowlettFetch(unittest.TestCase):
    def setUp(self):
        logging.disable(logging.CRITICAL)
        self.recs, self.asked = run_rowlett()
        self.by = {}
        for r in self.recs:
            self.by.setdefault(r['name'], []).append(r)

    def tearDown(self):
        logging.disable(logging.NOTSET)

    def test_reads_page_then_workbook(self):
        self.assertEqual(self.asked, [dp.RWL_PAGE, RWL_EXPORT + '?format=xlsx'])

    def test_record_shape(self):
        r = [x for x in self.by['151 Coffee'] if x['inspection_date'] == '2026-04-09'][0]
        self.assertEqual((r['address'], r['city'], r['state'], r['zip']), ('3525 Lakeview Parkway', 'Rowlett', 'TX', ''))
        self.assertEqual((r['risk_score'], r['original_score'], r['results']), (86, 86, 'Score 86'))
        self.assertEqual(r['source'], 'City of Rowlett Environmental Health')
        self.assertEqual(r['source_url'], dp.RWL_PAGE)
        self.assertEqual(r['metro'], 'DFW')
        self.assertEqual(r['violations'], [])
        rid = dp.make_restaurant_id('151 Coffee', '3525 Lakeview Parkway', 'Rowlett')
        self.assertEqual(r['source_id'], f'rwl_{rid}_20260409')

    def test_every_year_tab_read(self):
        dates = [r['inspection_date'] for r in self.by['151 Coffee']]
        self.assertEqual(sorted(dates), ['2025-03-31', '2025-11-19', '2026-04-09'])
        self.assertEqual({r['inspection_date'][:4] for r in self.recs}, {'2023', '2024', '2025', '2026'})

    def test_text_date_and_two_visits_in_one_cell(self):
        rose = {r['inspection_date']: r['risk_score'] for r in self.by['Ramblin Rose Club']}
        self.assertEqual(rose, {'2025-06-13': 97, '2025-12-10': 95})
        subway = {r['inspection_date']: r['risk_score'] for r in self.by['Subway']
                  if r['address'] == '3366 Lakeview Pkwy'}
        self.assertEqual(subway, {'2024-02-06': 85, '2024-08-06': 92, '2024-09-09': 82})

    def test_trade_name_and_low_scores(self):
        self.assertIn('Red Corner', self.by)
        self.assertNotIn('Azin Enterprises Inc. DBA Red Corner', self.by)
        self.assertEqual([r['risk_score'] for r in self.by["Napoli's"]], [57])

    def test_totals_rows_not_shipped(self):
        self.assertFalse([r for r in self.recs if not r['name'] or 'Average' in r['address']
                          or 'Total' in r['address']])

    def test_scope(self):
        for name in ('Walgreens #7737', 'Vapor Shop', 'Rowlett High School- Football Concessions',
                     'Wetzone Concessions'):
            self.assertNotIn(name, self.by, name)
        self.assertEqual({r.get('facility_kind') for r in self.by['Stephens Elementary']}, {'school'})
        self.assertEqual({r.get('facility_kind') for r in self.by['Wesleyan Christian Academy']}, {'school'})
        self.assertNotIn('facility_kind', self.by['Wing Stop'][0])

    def test_one_place_typed_two_ways_is_one_record(self):
        # '3001 Lakeview' in 2023-2024, '3001 Lakeview Parkway' since: the newest spelling.
        oumi = self.by['Oumi Sushi']
        self.assertEqual(sorted(r['inspection_date'] for r in oumi),
                         ['2023-10-17', '2024-03-12', '2024-07-02', '2026-01-14', '2026-11-12'])
        self.assertEqual({r['address'] for r in oumi}, {'3001 Lakeview Parkway'})
        self.assertEqual(len({r['source_id'].rsplit('_', 1)[0] for r in oumi}), 1)
        self.assertEqual(dp._rwl_place_key('QuikTrip (west)', '1900 Lakeview Parkway'),
                         dp._rwl_place_key('QuikTrip (West)', '1900 Lakeview Pkwy'))
        self.assertNotEqual(dp._rwl_place_key('Subway', '3366 Lakeview Pkwy'),
                            dp._rwl_place_key('Subway', '8405 Lakeview Pkwy'))

    def test_oldest_first_and_unique_ids(self):
        self.assertEqual(self.recs, sorted(self.recs, key=lambda r: (r['inspection_date'], r['risk_score'],
                                                                     r['source_id'])))
        self.assertEqual(len({r['source_id'] for r in self.recs}), len(self.recs))


class RowlettWindow(unittest.TestCase):
    def setUp(self):
        logging.disable(logging.CRITICAL)

    def tearDown(self):
        logging.disable(logging.NOTSET)

    def test_window_floor(self):
        everything, _ = run_rowlett()
        recs, _ = run_rowlett(since=datetime.now().strftime('%Y-%m-%d'))
        floor = (datetime.now() - timedelta(days=dp.RWL_REREAD_DAYS)).strftime('%Y-%m-%d')
        self.assertEqual(recs, [r for r in everything if r['inspection_date'] >= floor])

    def test_since_before_floor_reads_back(self):
        everything, _ = run_rowlett()
        recs, _ = run_rowlett(since='2025-01-01')
        self.assertEqual(recs, [r for r in everything if r['inspection_date'] >= '2025-01-01'])

    def test_limit_keeps_newest(self):
        recs, _ = run_rowlett(since='2023-01-01', limit=3)
        everything, _ = run_rowlett()
        self.assertEqual(recs, everything[-3:])


class RowlettFailsClosed(unittest.TestCase):
    def setUp(self):
        logging.disable(logging.CRITICAL)

    def tearDown(self):
        logging.disable(logging.NOTSET)

    def test_page_unreachable_uses_known_id(self):
        recs, asked = run_rowlett(routes=rwl_routes(page=503))
        self.assertTrue(recs)
        self.assertEqual(asked[-1], RWL_EXPORT + '?format=xlsx')

    def test_page_without_link_raises(self):
        with self.assertRaisesRegex(RuntimeError, 'links no Google Sheet'):
            run_rowlett(routes=rwl_routes(page=b'<html>Scores moved</html>'))

    def test_new_sheet_id_is_followed(self):
        page = b'<a href="https://docs.google.com/spreadsheets/d/1AbCdEfGhIjKlMnOpQrStUvWxYz012345/edit">x</a>'
        routes = [(dp.RWL_PAGE, page),
                  ('https://docs.google.com/spreadsheets/d/1AbCdEfGhIjKlMnOpQrStUvWxYz012345/export',
                   _read(os.path.join(RWL_DIR, 'scores.xlsx')))]
        recs, asked = run_rowlett(routes=routes)
        self.assertTrue(recs)

    def test_not_a_workbook_raises(self):
        with self.assertRaisesRegex(RuntimeError, 'not a workbook'):
            run_rowlett(routes=rwl_routes(workbook=b'<html>Sign in</html>'))

    def test_export_refused_raises(self):
        with self.assertRaisesRegex(RuntimeError, 'HTTP 404'):
            run_rowlett(routes=rwl_routes(workbook=404))

    def test_too_few_visits_raises(self):
        with self.assertRaisesRegex(RuntimeError, 'only .* visits'):
            run_rowlett(min_rows=dp.RWL_MIN_ROWS)

    def test_unknown_header_raises(self):
        content = _read(os.path.join(RWL_DIR, 'scores.xlsx'))
        import zipfile
        src = zipfile.ZipFile(io.BytesIO(content))
        out = io.BytesIO()
        with zipfile.ZipFile(out, 'w') as z:
            for n in src.namelist():
                data = src.read(n)
                if n == 'xl/worksheets/sheet1.xml':
                    data = data.replace(b'Establishment Name', b'Business')
                z.writestr(n, data)
        with self.assertRaisesRegex(RuntimeError, 'unknown header'):
            run_rowlett(routes=rwl_routes(workbook=out.getvalue()))

    def test_deadline_skips(self):
        with mock.patch.object(dp, '_past_deadline', return_value=True):
            recs, asked = run_rowlett()
        self.assertEqual((recs, asked), ([], []))


NAC_CSV = 'https://docs.google.com/spreadsheets/d/e/2PACX-'


def nac_routes(page=None, sheet=None):
    return [(dp.NAC_PAGE, _read(os.path.join(NAC_DIR, 'page.html')) if page is None else page),
            (NAC_CSV, _read(os.path.join(NAC_DIR, 'sheet.csv')) if sheet is None else sheet)]


def run_nac(since=None, limit=None, routes=None, min_rows=10):
    return _run(dp.fetch_nacogdoches, routes or nac_routes(), since=since, limit=limit, NAC_MIN_ROWS=min_rows)


class NacogdochesFetch(unittest.TestCase):
    def setUp(self):
        logging.disable(logging.CRITICAL)
        self.recs, self.asked = run_nac()
        self.by = {r['name']: r for r in self.recs}

    def tearDown(self):
        logging.disable(logging.NOTSET)

    def test_reads_page_then_published_csv(self):
        self.assertEqual(self.asked[0], dp.NAC_PAGE)
        self.assertTrue(self.asked[1].endswith('/pub?output=csv'), self.asked[1])

    def test_record_shape(self):
        r = self.by['Pizza Hut']
        self.assertEqual((r['address'], r['city'], r['state'], r['zip']), ('1632 South Street', 'Nacogdoches', 'TX', ''))
        self.assertEqual((r['inspection_date'], r['risk_score'], r['original_score'], r['results']),
                         ('2026-12-10', 99, 1, '1 demerits'))
        self.assertEqual(r['source'], 'City of Nacogdoches Inspection Services')
        self.assertEqual(r['source_url'], dp.NAC_PAGE)
        rid = dp.make_restaurant_id('Pizza Hut', '1632 South Street', 'Nacogdoches')
        self.assertEqual(r['source_id'], f'nac_{rid}_20261210')

    def test_demerits_become_the_score(self):
        self.assertEqual(self.by['Panda Express']['risk_score'], 100)
        self.assertEqual(self.by['Las Brazas']['risk_score'], 84)        # 16 demerits, a 2020 straggler
        self.assertEqual(self.by['Las Brazas']['inspection_date'], '2020-02-10')

    def test_scope(self):
        types = {r[0]: r[2] for r in csv.reader(open(os.path.join(NAC_DIR, 'sheet.csv'), encoding='utf-8'))}
        for name, t in types.items():
            if any(w in t.lower() for w in ('truck', 'roadside', 'mobile')):
                self.assertNotIn(dp._wm_title(name), self.by, name)
        self.assertNotIn('Daiquiri Island To Go', self.by)               # no demerits: not scored
        self.assertFalse([n for n in self.by if 'INVALID' in n.upper()])
        self.assertIn('Frogs', self.by)                                  # 'Food Service/Club'

    def test_one_record_per_row(self):
        self.assertEqual(len({r['source_id'] for r in self.recs}), len(self.recs))
        self.assertEqual(len(self.recs), 37)


class NacogdochesFailsClosed(unittest.TestCase):
    def setUp(self):
        logging.disable(logging.CRITICAL)

    def tearDown(self):
        logging.disable(logging.NOTSET)

    def test_window_floor(self):
        everything, _ = run_nac()
        recs, _ = run_nac(since=datetime.now().strftime('%Y-%m-%d'))
        floor = (datetime.now() - timedelta(days=dp.NAC_REREAD_DAYS)).strftime('%Y-%m-%d')
        self.assertEqual(recs, [r for r in everything if r['inspection_date'] >= floor])

    def test_header_changed_raises(self):
        sheet = _read(os.path.join(NAC_DIR, 'sheet.csv')).replace(b'Demerits', b'Score', 1)
        with self.assertRaisesRegex(RuntimeError, 'unknown header'):
            run_nac(routes=nac_routes(sheet=sheet))

    def test_unpublished_link_raises(self):
        page = b'<a href="https://docs.google.com/spreadsheets/d/1AbCdEfGhIjKlMnOpQrStUvWxYz012345/edit">x</a>'
        with self.assertRaisesRegex(RuntimeError, 'unpublished'):
            run_nac(routes=nac_routes(page=page))

    def test_page_without_link_raises(self):
        with self.assertRaisesRegex(RuntimeError, 'links no Google Sheet'):
            run_nac(routes=nac_routes(page=b'<html></html>'))

    def test_page_unreachable_uses_known_link(self):
        recs, asked = run_nac(routes=nac_routes(page=500))
        self.assertTrue(recs)
        self.assertIn(dp.NAC_PUB_ID, asked[-1])

    def test_too_few_rows_raises(self):
        with self.assertRaisesRegex(RuntimeError, 'only .* dated rows'):
            run_nac(min_rows=dp.NAC_MIN_ROWS)


if __name__ == '__main__':
    unittest.main()
