"""Tests for the San Angelo, TX fetcher (the city's monthly grade list).
No network: requests.Session.get is mocked.

tests/fixtures/san_angelo/grades_2026-11.pdf is the live list as published
for November 2026 (/DocumentCenter/View/2437) and grades_2026-02.pdf the
February 2026 one (/DocumentCenter/View/2109), whose columns sit further
left and which carries two mistyped dates. page.html is the Health
Inspections page's Related Documents widget verbatim."""
import os
import sys
import unittest
from collections import Counter, defaultdict
from unittest import mock

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
import dinescores_pipeline as dp  # noqa: E402

HERE = os.path.dirname(os.path.abspath(__file__))
SJT_DIR = os.path.join(HERE, 'fixtures', 'san_angelo')
NOV_URL = dp.SJT_BASE + '/DocumentCenter/View/2437/Retail-Food-Establishment-Grades-November-2026-PDF'


def _read(name, mode='rb'):
    with open(os.path.join(SJT_DIR, name), mode) as fh:
        return fh.read()


NOV = _read('grades_2026-11.pdf')
FEB = _read('grades_2026-02.pdf')
PAGE = _read('page.html', 'r')


class _Resp:
    def __init__(self, content, status=200):
        self.content = content if isinstance(content, bytes) else content.encode('utf-8')
        self.text = content if isinstance(content, str) else content.decode('latin-1')
        self.status_code = status


def _archive(answer_2109=FEB):
    """Routes for the archived months: February answers, the rest are gone."""
    routes = {f'{dp.SJT_BASE}/DocumentCenter/View/{i}': 404 for i in dp.SJT_ARCHIVE_IDS}
    routes[f'{dp.SJT_BASE}/DocumentCenter/View/2109'] = answer_2109
    return routes


def _run(routes=None, since=None, limit=None):
    """routes: {url: str | bytes | status int}. Returns (records, urls asked)."""
    if routes is None:
        routes = {dp.SJT_PAGE: PAGE, NOV_URL: NOV, **_archive()}
    asked = []

    def fake_get(self, url, timeout=None, **kw):
        asked.append(url)
        if url not in routes:
            raise AssertionError(f'unexpected GET {url}')
        answer = routes[url]
        return _Resp(b'', answer) if isinstance(answer, int) else _Resp(answer)

    with mock.patch.object(dp.requests.Session, 'get', fake_get), mock.patch.object(dp.time, 'sleep'):
        return dp.fetch_san_angelo(since_date=since, limit=limit), asked


class ListTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.nov = dp._sjt_rows(dp._oc_pdf_text_rows(NOV))
        cls.feb = dp._sjt_rows(dp._oc_pdf_text_rows(FEB))

    def test_link_read_from_the_page(self):
        self.assertEqual(dp._sjt_current_link(PAGE), (2437, NOV_URL))
        self.assertEqual(dp._sjt_current_link('<a href="/DocumentCenter/View/602/Risk-Form">Form</a>'),
                         (None, None))

    def test_every_row_reads(self):
        for rows in (self.nov, self.feb):
            for name, street, grade, date in rows:
                self.assertTrue(name, (name, street, grade, date))
                if street:
                    self.assertRegex(street, r'^\d|^COLLEGE HILLS$')
                if grade:
                    self.assertRegex(grade, r'^\d{1,3}$')
                    self.assertTrue(date)
        kinds = Counter((bool(s), bool(g)) for _, s, g, _ in self.nov)
        self.assertEqual(kinds[(True, True)], 538)       # establishments graded on their own
        self.assertEqual(kinds[(False, True)], 169)      # areas of the establishment above
        self.assertEqual(kinds[(True, False)], 22)       # graded by area, or not inspected yet

    def test_columns_from_each_header(self):
        # February's grade column starts at x 420, November's at 433: both read.
        self.assertIn(('1st BITE', '1724 S CHADBOURNE', '96', '11/13/2025'), self.feb)
        self.assertIn(("ALEJANDRO'S KITCHEN & TEQUILA, BAR", '', '98', '1/23/2026'), self.feb)
        self.assertIn(('HEB, DELI', '', '99', '10/27/2026'), self.nov)
        self.assertIn(('HEB', '3301 SHERWOOD WAY', '', ''), self.nov)

    def test_mistyped_dates_are_counted(self):
        visits, skipped, unread = dp._sjt_visits(self.feb, '2026-12-12')
        self.assertEqual(unread, 2)                       # '10/22025', '12//2025'
        self.assertTrue(all(v[3] < '2026-03-01' for v in visits))

    def test_names(self):
        self.assertEqual(dp._sjt_name('TEXAS ROADHOUSE, RESTAURANT'), 'Texas Roadhouse')
        self.assertEqual(dp._sjt_name('KEKOA KITCHEN & BAKERY (OP 11/2026)'), 'Kekoa Kitchen & Bakery')
        self.assertEqual(dp._sjt_name('THE STRIP (INACTIVE)'), 'The Strip')
        self.assertEqual(dp._sjt_name('CRACK-N-SIZZLE (5.1.26)'), 'Crack-N-Sizzle')
        self.assertEqual(dp._sjt_name('FIDDLESTRINGS, BAR INSIDE'), 'Fiddlestrings')
        self.assertEqual(dp._sjt_name("SHANNON SOUTH CAFÉ - KITCHEN"), 'Shannon South Café')
        self.assertEqual(dp._sjt_name('TINSELTOWN, SNACK #1'), 'Tinseltown')
        self.assertEqual(dp._sjt_name('CASA JALISCO GRILL & CANTINA (BAR)'), 'Casa Jalisco Grill & Cantina')
        self.assertEqual(dp._sjt_name('1st BITE'), '1st Bite')
        self.assertEqual(dp._sjt_name('MCALISTER\'S DELI #1249'), "McAlister's Deli #1249")
        self.assertEqual(dp._sjt_name('CITY LIMITS, #1'), 'City Limits, #1')
        self.assertEqual(dp._sjt_addr_key('1724 S. Chadbourne St'), ('1724', 'chadbourne'))


class FetchTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.records, cls.asked = _run(since='2025-01-01')
        cls.by_name = defaultdict(list)
        for r in cls.records:
            cls.by_name[(r['name'], r['address'])].append(r)

    def test_history_reads_the_archive(self):
        self.assertEqual(self.asked[:2], [dp.SJT_PAGE, NOV_URL])
        self.assertEqual(len(self.asked), 2 + len(dp.SJT_ARCHIVE_IDS))   # 2437 is not archived
        months = Counter(r['inspection_date'][:7] for r in self.records)
        self.assertGreater(months['2025-10'], 0)          # from February's list only

    def test_one_inspection_a_place_a_day(self):
        keys = Counter((dp.make_restaurant_id(r['name'], r['address'], 'San Angelo'), r['inspection_date'])
                       for r in self.records)
        self.assertEqual(max(keys.values()), 1)
        self.assertEqual(len({r['source_id'] for r in self.records}), len(self.records))
        heb = [r for r in self.by_name[('HEB', '3301 Sherwood Way')] if r['inspection_date'] == '2026-10-27']
        self.assertEqual(len(heb), 1)
        self.assertEqual(heb[0]['risk_score'], 99)        # the deli's 99 among five 100s
        self.assertIn('lowest of the areas', heb[0]['results'])
        roadhouse = self.by_name[('Texas Roadhouse', '3057 W Loop 306')]
        self.assertTrue(roadhouse)

    def test_record_shape(self):
        for r in self.records:
            self.assertEqual((r['city'], r['state'], r['source'], r['source_url']),
                             ('San Angelo', 'TX', dp.SJT_SOURCE, dp.SJT_PAGE))
            self.assertEqual(r['original_score'], r['risk_score'])
            self.assertTrue(0 <= r['risk_score'] <= 100)
            self.assertEqual(r['violations'], [])
            self.assertRegex(r['source_id'], r'^sjt_[0-9a-f]{16}_\d{8}$')
        self.assertEqual(self.records, sorted(self.records, key=lambda r: (r['inspection_date'], r['risk_score'],
                                                                            r['source_id'])))

    def test_left_out_by_name(self):
        names = ' | '.join(sorted({r['name'] for r in self.records})).lower()
        for word in ('mobile', 'dollar general', 'walgreen', 'host-', 'methodist', 'baptist church',
                     'elks lodge', 'fuel station', 'snack shack', 'holiday inn', 'little league', 'seasonal'):
            self.assertNotIn(word, names)
        self.assertFalse(dp.SJT_EXCLUDED_NAME_RE.search('STADIUM LANES'))   # a bowling alley
        self.assertTrue(dp.SJT_EXCLUDED_NAME_RE.search('LAKE VIEW STADIUM'))

    def test_kinds(self):
        kinds = {r['name']: r.get('facility_kind') for r in self.records}
        self.assertEqual(kinds['Central High School'], 'school')
        self.assertEqual(kinds['Shannon Hospital'], 'hospital')
        self.assertIsNone(kinds['Texas Roadhouse'])

    def test_weekly_reads_the_current_month_only(self):
        records, asked = _run(routes={dp.SJT_PAGE: PAGE, NOV_URL: NOV},
                              since=(dp.datetime.now() - dp.timedelta(days=7)).strftime('%Y-%m-%d'))
        self.assertEqual(asked, [dp.SJT_PAGE, NOV_URL])
        floor = (dp.datetime.now() - dp.timedelta(days=dp.SJT_REREAD_DAYS)).strftime('%Y-%m-%d')
        self.assertTrue(all(r['inspection_date'] >= floor for r in records))

    def test_archived_month_missing_is_skipped(self):
        records, asked = _run(routes={dp.SJT_PAGE: PAGE, NOV_URL: NOV, **_archive(404)}, since='2025-01-01')
        self.assertTrue(records)
        self.assertFalse(any(r['inspection_date'] < '2025-05-01' for r in records))


class FailureTest(unittest.TestCase):
    def test_no_link_raises(self):
        with self.assertRaisesRegex(RuntimeError, 'no grade list linked'):
            _run(routes={dp.SJT_PAGE: '<p>Health Inspections</p>'}, since='2026-12-01')

    def test_list_that_does_not_download_raises(self):
        with self.assertRaisesRegex(RuntimeError, 'did not download'):
            _run(routes={dp.SJT_PAGE: PAGE, NOV_URL: 404}, since='2026-12-01')

    def test_short_list_raises(self):
        with mock.patch.object(dp, 'SJT_MIN_ROWS', 10_000):
            with self.assertRaisesRegex(RuntimeError, 'graded rows in the list'):
                _run(routes={dp.SJT_PAGE: PAGE, NOV_URL: NOV}, since='2026-12-01')


if __name__ == '__main__':
    unittest.main()
