"""Tests for the City of Midlothian, TX cumulative score report. The report is
a PDF turned with /Rotate 90 and placed by TJ kerning, read with Sugar Land's
page reader (`_sgl_page_runs`, tested in test_sugar_land.py). The fixture
(tests/fixtures/midlothian/page1_runs.json) is what that reader gives for the
top of page 1 of the 2026-12-02 edition: its rules and text runs, business
names and streets only. Other shapes are built here as runs with made-up
places."""
import json
import os
import sys
import unittest
from unittest import mock

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
import dinescores_pipeline as dp  # noqa: E402

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
FIX = os.path.join(ROOT, 'tests', 'fixtures', 'midlothian', 'page1_runs.json')

# Column x positions on the city's page: name, street, then two columns a year
# from 2023 (first and second half).
NAME_X, STREET_X = 51.0, 144.84
COLS = {'2023a': 214.56, '2023b': 270.0, '2024a': 327.0, '2024b': 382.44,
        '2025a': 437.88, '2025b': 493.32, '2026a': 548.77, '2026b': 604.2}

ARCHIVE = """
<table summary="Archive"><tr><td><img alt="December 2, 2026 (PDF)"></td><td>
<span class="archive"><a href="Archive.aspx?ADID=9566">
<span>December 2, 2026 (PDF)  </span></a><br></span></td></tr></table>
<table summary="Archive"><tr><td><span class="archive">
<a href="Archive.aspx?ADID=9534"><span>November 3, 2026 (PDF)  </span></a></span></td></tr></table>
<table summary="Archive"><tr><td><span class="archive">
<a href="Archive.aspx?ADID=9482"><span>October 1, 2026 (PDF)  </span></a></span></td></tr></table>
"""


def _fixture():
    with open(FIX) as f:
        d = json.load(f)
    return list(d['rules']), [tuple(r) for r in d['runs']]


def _run(y, x, text):
    return (y, x, text, x + 2.2 * len(text), 4.44, y, x)


def _page(bands):
    """The fixture's header rows (years, column titles, the edition date)
    over made-up bands. bands: [[(line, x, text)]], one list per row."""
    rules, runs = _fixture()
    rules = [y for y in rules if y <= 65.9]
    runs = [r for r in runs if r[0] <= 64.5]
    top = 65.9
    for band in bands:
        for line, x, text in band:
            runs.append(_run(top + 4.3 + 5.64 * line, x, text))
        top += 6.0 + 5.64 * (1 + max(line for line, _x, _t in band))
        rules.append(top)
    return rules, runs


def _read(*pages):
    with mock.patch.object(dp, '_sgl_objects', return_value={}), \
            mock.patch.object(dp, '_pdf_fonts', return_value={}), \
            mock.patch.object(dp, '_pdf_page_order', return_value=list(range(len(pages)))), \
            mock.patch.object(dp, '_sgl_page_runs', side_effect=lambda objs, fonts, pn: pages[pn]):
        return dp._mlo_rows(b'%PDF-1.7')


def _visits(row):
    out = []
    for m, year in row['visits']:
        v, why = dp._mlo_visit(m, year, '2026-12-02', '2026-12-12')
        out.append(v or why)
    return out


# Made-up rows for the shapes the top of page 1 does not show.
SYNTHETIC = [
    [(0, NAME_X, 'Kroger- Deli'), (0, STREET_X, '1000 Example Blvd'),
     (0, COLS['2026a'], '03.02.2026  97'), (0, COLS['2026b'], '09.14.2026  92')],
    [(0, NAME_X, 'Kroger-Starbucks'), (0, STREET_X, '1000 Example Blvd'),
     (0, COLS['2026b'], '09.14.2026  100')],
    [(0, NAME_X, 'Sample Cafe'), (0, STREET_X, '10 Test St'),
     (0, COLS['2023a'], '08.01.2023 Passed'),
     (0, COLS['2025a'], '05.03.2025'), (1, COLS['2025a'], '95'),
     (0, COLS['2025b'], '08.26.2024 - 94'), (0, COLS['2026a'], '06.19-2025  94'),
     (0, COLS['2026b'], '12.01.26  98')],
    [(0, NAME_X, 'MISD SCHOOLS')],
    [(0, NAME_X, 'Example Middle School'), (0, STREET_X, '200 School Rd'),
     (0, COLS['2026a'], '02.10.2026  100')],
    [(0, NAME_X, 'COMMUNITY PARKS')],
    [(0, NAME_X, 'Example Concessions'), (0, STREET_X, '300 Field Dr'),
     (0, COLS['2026a'], '04.10.2026  100')],
    [(0, NAME_X, 'Odd Diner'), (0, STREET_X, '400 Test St'),
     (0, COLS['2026a'], 'see file')],
]


class ReaderTest(unittest.TestCase):
    def setUp(self):
        self.rows, self.edition, self.unread = _read(_fixture())
        self.by_name = {r['name']: r for r in self.rows}

    def test_edition_and_rows(self):
        self.assertEqual(self.edition, '2026-12-02')
        self.assertEqual(self.unread, [])
        self.assertEqual(list(self.by_name), [
            '287 Taco Shop', '7 Eleven - E Main', '7Eleven    FM 663', 'ABC Boba Tea & Smoothie',
            'ABC ICE aka Midlothian Ice', 'Adoriana Sushi', 'Aldi', "Ale's Kitchen",
            'Americas Best Value Inn'])
        self.assertEqual(self.by_name['287 Taco Shop']['street'], '2685 HWY 287')
        self.assertTrue(all(r['section'] == '' for r in self.rows))

    def test_a_row_of_visits(self):
        row = self.by_name['287 Taco Shop']
        self.assertEqual(_visits(row), [
            ('2023-03-13', 93), ('2023-08-29', 96), ('2024-02-17', 80), ('2024-08-26', 96),
            ('2025-02-21', 97), ('2025-08-26', 98), ('2026-03-24', 100), ('2026-08-27', 92)])
        self.assertEqual([y for _m, y in row['visits']],
                         ['2023', '2023', '2024', '2024', '2025', '2025', '2026', '2026'])

    def test_reinspections_are_more_lines_in_a_cell(self):
        got = _visits(self.by_name['7 Eleven - E Main'])
        self.assertIn(('2024-03-22', 90), got)
        self.assertIn(('2026-10-06', 87), got)
        self.assertIn(('2026-11-17', 96), got)
        self.assertEqual(len(got), 11)

    def test_a_cell_split_over_two_runs_is_one_visit(self):
        got = _visits(self.by_name['Aldi'])
        self.assertIn(('2026-08-07', 98), got)
        # '07.24.2024 99' typed in a 2025 column is skipped, not shipped
        self.assertIn("date outside its column's year", got)

    def test_a_name_keeps_its_spacing_for_the_name_reader(self):
        # 'FM 663' after four spaces is a location the street repeats
        self.assertEqual(self.by_name['7Eleven    FM 663']['name_raw'], '7Eleven    FM 663')


class ShapesTest(unittest.TestCase):
    def setUp(self):
        self.rows, _edition, self.unread = _read(_page(SYNTHETIC))
        self.by_name = {r['name']: r for r in self.rows}

    def test_section_headings_are_not_rows(self):
        self.assertNotIn('MISD SCHOOLS', self.by_name)
        self.assertNotIn('COMMUNITY PARKS', self.by_name)
        self.assertEqual(self.by_name['Example Middle School']['section'], 'MISD SCHOOLS')
        self.assertEqual(self.by_name['Example Concessions']['section'], 'COMMUNITY PARKS')
        self.assertEqual(self.by_name['Kroger- Deli']['section'], '')

    def test_typing_variants(self):
        got = _visits(self.by_name['Sample Cafe'])
        self.assertEqual(got, [
            'visit with no score',            # '08.01.2023 Passed'
            ('2025-05-03', 95),               # the score wrapped to the next line
            "date outside its column's year",  # a 2024 visit in a 2025 column
            "date outside its column's year",  # a 2025 visit in a 2026 column
            ('2026-12-01', 98),               # a two-digit year
        ])

    def test_a_cell_that_does_not_read_is_counted(self):
        self.assertEqual(self.unread, ['see file'])
        self.assertEqual(self.by_name['Odd Diner']['visits'], [])


class VisitTest(unittest.TestCase):
    def visit(self, text, year, edition='2026-12-02', today='2026-12-12'):
        return dp._mlo_visit(dp.MLO_VISIT_RE.search(text), year, edition, today)

    def test_scores(self):
        self.assertEqual(self.visit('03.13.2023  93', '2023'), (('2023-03-13', 93), ''))
        self.assertEqual(self.visit('2.07.2023  91', '2023'), (('2023-02-07', 91), ''))
        self.assertEqual(self.visit('08.01.2023', '2023'), (None, 'visit with no score'))
        self.assertEqual(self.visit('08.01.2023  910', '2023'), (None, 'score that does not read'))
        self.assertEqual(self.visit('02.30.2023  91', '2023'), (None, 'date that does not read'))

    def test_column_year_has_a_margin(self):
        # early January filed under the year before, late December under the next
        self.assertEqual(self.visit('01.05.2026  95', '2025'), (('2026-01-05', 95), ''))
        self.assertEqual(self.visit('12.28.2024  95', '2025'), (('2024-12-28', 95), ''))
        self.assertEqual(self.visit('07.24.2024  99', '2025')[0], None)

    def test_after_the_edition(self):
        self.assertEqual(self.visit('12.05.2026  95', '2026'), (None, 'date after the edition'))
        self.assertEqual(self.visit('12.05.2026  95', '2026', edition='', today='2026-12-04'),
                         (None, 'date after the edition'))


class NameTest(unittest.TestCase):
    def test_grocery_counters(self):
        self.assertEqual(dp._mlo_name('Kroger- Deli', '1000 Example Blvd'), ('Kroger', 'Deli'))
        self.assertEqual(dp._mlo_name('Tom Thumb - Meat / Seafood', '1 Test St'), ('Tom Thumb', 'Meat / Seafood'))
        self.assertEqual(dp._mlo_name('Walmart- Grocery', '1 Test St'), ('Walmart', 'Grocery'))
        self.assertEqual(dp._mlo_name('Kroger-Starbucks', '1000 Example Blvd'), ('Starbucks', ''))
        self.assertEqual(dp._mlo_name('Brookshires- Yummi Sushi', '1 Test St'), ('Yummi Sushi', ''))

    def test_aliases(self):
        self.assertEqual(dp._mlo_name('ABC ICE aka Midlothian Ice', '1111 B George Hopper'), ('ABC ICE', ''))
        self.assertEqual(dp._mlo_name('Hibachio (FKA Rising Sun Hibachi)', '1 Test St'), ('Hibachio', ''))

    def test_a_location_the_street_repeats(self):
        self.assertEqual(dp._mlo_name('Sonic -Plainview', '2220 Plainview'), ('Sonic', ''))
        self.assertEqual(dp._mlo_name('7Eleven    FM 663', '2430 FM 663'), ('7Eleven', ''))
        self.assertEqual(dp._mlo_name('7 Eleven - E Main', '1431 E Main'), ('7 Eleven', ''))
        self.assertEqual(dp._mlo_name('Taco Stand - Express', '100 Main St'), ('Taco Stand - Express', ''))


class ShipsTest(unittest.TestCase):
    def ships(self, name, section=''):
        return dp._mlo_ships(name, name, section)

    def test_restaurants_ship(self):
        self.assertEqual(self.ships('Adoriana Sushi'), (True, '', None))
        self.assertTrue(self.ships('287 Taco Shop')[0])

    def test_not_a_public_kitchen(self):
        for name in ('ABC ICE', 'Example Concessions', 'Courtyard by Marriott', 'Kroger Gas Station',
                     'Example Bookstore', 'Americas Best Value Inn'):
            section = 'COMMUNITY PARKS' if name == 'Example Concessions' else ''
            self.assertFalse(self.ships(name, section)[0], name)

    def test_kinds(self):
        self.assertEqual(self.ships('Java City (MHS)')[2], 'school')
        self.assertEqual(self.ships('Example Kitchen', 'MISD SCHOOLS')[2], 'school')
        self.assertEqual(self.ships('Legacy Oaks')[2], 'care')
        self.assertEqual(self.ships('Senior Activity Center')[2], 'senior')


class EditionsTest(unittest.TestCase):
    def test_newest_first(self):
        self.assertEqual(dp._mlo_editions(ARCHIVE), [
            ('2026-12-02', 9566, 'https://www.midlothian.tx.us/Archive.aspx?ADID=9566'),
            ('2026-11-03', 9534, 'https://www.midlothian.tx.us/Archive.aspx?ADID=9534'),
            ('2026-10-01', 9482, 'https://www.midlothian.tx.us/Archive.aspx?ADID=9482')])

    def test_nothing_linked(self):
        self.assertEqual(dp._mlo_editions('<html></html>'), [])
        self.assertEqual(dp._mlo_editions(None), [])


class FetchTest(unittest.TestCase):
    def setUp(self):
        self.pages = [_fixture(), _page(SYNTHETIC)]
        self.archive = ARCHIVE
        self.pdf = b'%PDF-1.7 test'
        self.urls = []

    def _get(self, session, url, binary=False):
        self.urls.append(url)
        return self.pdf if binary else self.archive

    def _fetch(self, since=None, min_places=5):
        with mock.patch.object(dp, '_mlo_get', side_effect=self._get), \
                mock.patch.object(dp, '_past_deadline', return_value=False), \
                mock.patch.object(dp, 'MLO_MIN_PLACES', min_places), \
                mock.patch.object(dp, '_hold_window_start') as hold, \
                mock.patch.object(dp, '_set_group_status') as status, \
                mock.patch.object(dp, '_note_source_lag'), \
                mock.patch.object(dp, '_sgl_objects', return_value={}), \
                mock.patch.object(dp, '_pdf_fonts', return_value={}), \
                mock.patch.object(dp, '_pdf_page_order', return_value=[0, 1]), \
                mock.patch.object(dp, '_sgl_page_runs', side_effect=lambda o, f, pn: self.pages[pn]):
            recs = dp.fetch_midlothian(since_date=since)
        return recs, hold, status

    def test_reads_the_newest_edition_only(self):
        recs, hold, status = self._fetch()
        self.assertEqual(self.urls, [dp.MLO_ARCHIVE, 'https://www.midlothian.tx.us/Archive.aspx?ADID=9566'])
        hold.assert_not_called()
        status.assert_not_called()
        names = {r['name'] for r in recs}
        self.assertIn('287 Taco Shop', names)
        self.assertIn('7 Eleven', names)
        self.assertIn('ABC Boba Tea & Smoothie', names)
        # an ice store, a motel, a park's stand ship nothing
        self.assertFalse(names & {'ABC ICE', 'Americas Best Value Inn', 'Example Concessions'})
        dates = [r['inspection_date'] for r in recs]
        self.assertEqual(dates, sorted(dates))
        self.assertGreaterEqual(dates[0], dp.MLO_HISTORY_START)

    def test_a_record(self):
        recs, _hold, _status = self._fetch()
        rec = next(r for r in recs if r['name'] == '287 Taco Shop' and r['inspection_date'] == '2024-02-17')
        self.assertEqual(rec['risk_score'], 80)
        self.assertEqual(rec['original_score'], 80)
        self.assertEqual((rec['city'], rec['state'], rec['metro'], rec['zip']), ('Midlothian', 'TX', 'DFW', ''))
        self.assertEqual(rec['address'], '2685 Hwy 287')
        self.assertEqual(rec['violations'], [])
        self.assertEqual(rec['inspection_type'], 'Inspection')
        self.assertEqual(rec['source'], dp.MLO_SOURCE)
        self.assertEqual(rec['source_url'], 'https://www.midlothian.tx.us/Archive.aspx?ADID=9566')
        rid = dp.make_restaurant_id('287 Taco Shop', '2685 Hwy 287', 'Midlothian')
        self.assertEqual(rec['source_id'], f'mlo_{rid}_20240217')

    def test_counters_share_the_store(self):
        recs, _hold, _status = self._fetch()
        kroger = [r for r in recs if r['name'] == 'Kroger']
        self.assertEqual(sorted((r['inspection_date'], r['inspection_type']) for r in kroger),
                         [('2026-03-02', 'Inspection (Deli)'), ('2026-09-14', 'Inspection (Deli)')])
        self.assertTrue(all(r['source_id'].endswith('_deli') for r in kroger))
        self.assertEqual([r['risk_score'] for r in recs if r['name'] == 'Starbucks'], [100])

    def test_schools_are_tagged(self):
        recs, _hold, _status = self._fetch()
        school = [r for r in recs if r['name'] == 'Example Middle School']
        self.assertEqual([r.get('facility_kind') for r in school], ['school'])

    def test_window(self):
        recs, _hold, _status = self._fetch(since='2026-11-01')
        newest_reread = (dp.datetime.now() - dp.timedelta(days=dp.MLO_REREAD_DAYS)).strftime('%Y-%m-%d')
        self.assertTrue(recs)
        self.assertTrue(all(r['inspection_date'] >= min('2026-11-01', newest_reread) for r in recs))

    def test_an_edition_that_does_not_download_holds(self):
        self.pdf = None
        recs, hold, status = self._fetch(since='2026-11-01')
        self.assertEqual(recs, [])
        self.assertEqual(hold.call_args.kwargs.get('key'), 'doc:9566')
        self.assertEqual(status.call_args.args[:2], (dp.MLO_GROUP, 'error'))

    def test_no_edition_raises(self):
        self.archive = '<html>moved</html>'
        with self.assertRaises(RuntimeError):
            self._fetch()

    def test_too_few_places_raises(self):
        with self.assertRaises(RuntimeError):
            self._fetch(min_places=50)

    def test_too_many_cells_that_do_not_read_raises(self):
        bad = [[(0, NAME_X, f'Diner {i}'), (0, STREET_X, f'{i} Test St'), (0, COLS['2026a'], 'see file')]
               for i in range(1, dp.MLO_UNREAD_MAX + 2)]
        self.pages = [_fixture(), _page(bad)]
        with self.assertRaises(RuntimeError):
            self._fetch()


class WiringTest(unittest.TestCase):
    def test_sunday_refresh_reads_it(self):
        with open(os.path.join(ROOT, '.github', 'workflows', 'refresh-data.yml')) as f:
            text = f.read()
        self.assertIn(' midlothian', text)

    def test_dispatch(self):
        with open(os.path.join(ROOT, 'dinescores_pipeline.py')) as f:
            text = f.read()
        self.assertIn("(('midlothian',), MLO_GROUP, fetch_midlothian)", text)


if __name__ == '__main__':
    unittest.main()
