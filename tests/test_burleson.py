"""Burleson TX: the city's Inspect2Go public portal, a list of every food
establishment, each establishment's visits and one report PDF per visit
(the city's score, the Texas 47-item form, a table of the items the
inspector wrote about and a Final Comment). Report fixtures
(tests/fixtures/burleson/report_<id>.json) are the PDF reader's rows of
real reports captured 2026-12-11, cut down to what the Burleson reader
uses (page 1's date and score, the Final Comment, the comments table),
with e-mail addresses replaced by owner@example.com. The listing is
nineteen real rows of the portal's list, the establishment page a real one."""
import json
import os
import re
import sys
import unittest
from unittest import mock

sys.path.insert(0, os.path.join(os.path.dirname(__file__), '..'))

import dinescores_pipeline as dp  # noqa: E402
import jev_reader  # noqa: E402

ROOT = os.path.join(os.path.dirname(__file__), '..')
FIX = os.path.join(os.path.dirname(__file__), 'fixtures', 'burleson')


def _pages(rid):
    with open(os.path.join(FIX, f'report_{rid}.json')) as f:
        return json.load(f)


def _text(name):
    with open(os.path.join(FIX, name), encoding='utf-8') as f:
        return f.read()


FAC = {'id': '1', 'name': 'Asian Cafe', 'street': '100 SW Wilshire Blvd', 'city': 'Burleson', 'zip': '76028'}


def _record(rid, listed=None, purpose='Routine'):
    rep, why = dp._bur_read_pages(_pages(rid))
    if rep is None:
        return None, why, None
    rec, why = dp._bur_record(FAC, (listed or rep['date'], purpose, rid), rep, f'https://example.test/{rid}')
    return rec, why, rep


class ReportTest(unittest.TestCase):

    def test_two_items_a_row_with_the_right_cell_set_further_left(self):
        # dompdf sizes the table's columns per report: here the right cell's
        # heading starts at x 268, left of where other reports split.
        rec, why, rep = _record('3737')
        self.assertEqual(why, '')
        self.assertEqual((rep['date'], rep['score']), ('2026-11-20', 92))
        self.assertEqual(rep['items'], {2: 'Shrimp t 48F', 14: 'Washed in -rep sink',
                                        34: 'Back dooor', 39: 'Air drying'})
        self.assertEqual([(v[1], v[2]) for v in rec['violations']], [
            ('priority', '2: Shrimp t 48F'),
            ('priority', '14: Washed in -rep sink'),
            ('core', '34: Back dooor'),
            ('core', '39: Air drying')])
        self.assertEqual((rec['risk_score'], rec['original_score'], rec['state'], rec['metro']),
                         (92, 92, 'TX', 'DFW'))
        self.assertEqual((rec['source'], rec['source_id'], rec['source_url']),
                         (dp.BUR_SOURCE, 'burleson_3737', 'https://example.test/3737'))
        self.assertEqual(rec['inspection_type'], 'Routine')

    def test_the_business_email_in_the_final_comment_never_ships(self):
        rec, _why, rep = _record('3737')
        self.assertEqual(rep['note'], ['owner@example.com'])
        self.assertNotIn('@', json.dumps(rec))

    def test_odd_last_item_spans_the_table(self):
        rec, _why, rep = _record('1939')
        self.assertEqual(sorted(rep['items']), [10, 32, 42, 43, 45])
        self.assertEqual(rep['items'][45], 'Floors behind equipment under sinks Walls')
        self.assertTrue(rec['violations'][0][2].startswith(
            '10: Tea Spigots On Tea Urns need to be taken apart and cleaned -The inside surfaces of the ice machine'))
        self.assertEqual(rec['violations'][1][2],
                         '32: Cutting boards are damaged, stained and need to be resurfaced or replaced')

    def test_cells_of_one_row_that_start_at_different_heights(self):
        # Item 19's long title pushes its heading above item 10's.
        _rec, _why, rep = _record('1917')
        self.assertEqual(rep['items'], {
            10: 'The soda guns need to be cleaned of biological growth.',
            19: 'The drain pipe under the hand sink is not connected and leaks wastewater',
            45: 'The floors under the cabinets containing the soda boxes need to be cleaned.'})

    def test_a_clean_visit(self):
        rec, why, rep = _record('3758')
        self.assertEqual((why, rep['score'], rec['risk_score'], rec['violations']), ('', 100, 100, []))

    def test_a_visit_to_a_place_that_had_closed_is_not_an_inspection(self):
        rec, why, _rep = _record('3418')
        self.assertEqual((rec, why), (None, 'the place had closed'))

    def test_a_store_still_selling_is_inspected(self):
        note = '**The store is going out of business and did not have any perishable foods in stock**'
        self.assertIsNone(dp.BUR_NOT_OPERATING_RE.search(note))
        self.assertTrue(dp.BUR_NOT_OPERATING_RE.search('This business has closed and is no longer operating'))

    def test_the_walk_through_before_opening_is_not_an_inspection(self):
        rec, why, _rep = _record('2737')
        self.assertEqual((rec, why), (None, 'pre-opening visit'))

    def test_a_two_digit_year_and_a_final_permitting_visit(self):
        # The report prints '28th Apr, 0025' and its page lists 04/28/0025.
        rec, why, rep = _record('2792')
        self.assertEqual(rep['date'], '2025-04-28')
        self.assertEqual((rec, why), (None, 'pre-opening visit'))

    def test_the_inspector_closing_the_place_is_an_f(self):
        # 'The restaurant must close until the water heater is repaired.' on a 94
        rec, why, rep = _record('3622')
        self.assertEqual((why, rep['score'], rec['original_score'], rec['risk_score'], rec['results']),
                         ('', 94, 94, dp.VERDICT_FAIL_RISK_CAP, 'Closed'))
        notes = [v[2] for v in rec['violations'] if v[0] == 'note']
        self.assertEqual(len(notes), 1)
        self.assertTrue(notes[0].startswith('The restaurant must close until the water heater is repaired.'))
        self.assertNotIn('@', notes[0])

    def test_doors_and_lids_closed_are_not_a_closure(self):
        for text in ('Dumpster lids not closed and side doors open',
                     'The back door was propped open and must remain closed unless there is a screen',
                     'The roll up service door needs to be sealed when closed to prevent insects from entering.',
                     'Location is closing at the end of October 2025.'):
            self.assertIsNone(dp.BUR_CLOSURE_RE.search(text), text)

    def test_listed_date_must_be_the_report_date(self):
        rec, why, _rep = _record('3737', listed='2026-11-21')
        self.assertIsNone(rec)
        self.assertIn('report dated 2026-11-20', why)

    def test_a_report_with_no_date_is_unread(self):
        # The early-2023 layout draws its values over an image.
        pages = [[[[700.0, 40.0, True, 'TOTAL/SCORE']], [[690.0, 470.0, False, '95']]]]
        self.assertEqual(dp._bur_read_pages(pages), (None, 'header not read'))

    def test_a_title_that_does_not_read_leaves_the_report_unread(self):
        pages = _pages('3758')
        table = pages[1]
        at = next(i for i, row in enumerate(table) if row[0][3] == 'Violation comments')
        table.insert(at + 1, [[500.0, 40.0, True, '7.'], [500.0, 60.0, False, 'Something else entirely']])
        self.assertEqual(dp._bur_read_pages(pages), (None, 'item 7 title not read'))

    def test_form_weights_label_the_lines(self):
        self.assertEqual([dp._bur_weight(n) for n in (1, 20, 21, 33, 34, 47)], [3, 3, 2, 2, 1, 1])

    def test_not_a_pdf(self):
        rep, why = dp._bur_report(b'<html>error</html>')
        self.assertIsNone(rep)


class ListingTest(unittest.TestCase):

    def setUp(self):
        self.facs, self.skipped = dp._bur_facilities(dp._bur_listing(_text('listing.html')))
        self.by_id = {f['id']: f for f in self.facs}

    def test_counters_of_a_store_are_the_store(self):
        self.assertEqual({self.by_id[i]['name'] for i in ('1897', '1896', '1852')}, {'Sprouts Farmers Market'})
        self.assertEqual({self.by_id[i]['name'] for i in ('1183', '1178', '1175')}, {'HEB Grocery'})

    def test_status_notes_come_off_the_name(self):
        self.assertEqual(self.by_id['1892']['name'], 'Utopian Eats')          # '**OUT OF BUSINESS** Utopian Eats'
        self.assertEqual(self.by_id['2127']['name'], "Church's Texas Chicken")
        self.assertEqual(self.by_id['981']['name'], 'The Burrito Loco')        # 'BURRITO LOCO THE'

    def test_left_out(self):
        for fid in ('1924',    # a vending machine
                    '1004',    # in-store sampling
                    '1240',    # a farmers-market vendor from Granbury
                    '1064',    # the farmers market itself
                    '1454',    # a church
                    '1839',    # a Fort Worth address
                    '1393',    # Caldwell
                    '1015'):   # '**CLOSED**' typed as the address
            self.assertNotIn(fid, self.by_id, fid)

    def test_addresses(self):
        self.assertEqual((self.by_id['981']['street'], self.by_id['981']['city'], self.by_id['981']['zip']),
                         ('3303 SW Wilshire Blvd', 'Joshua', '76058'))
        # '2305 W FM 917   JOSHUA, TEXAS 76058, BURLESON, Texas, 76028'
        self.assertEqual((self.by_id['952']['street'], self.by_id['952']['city'], self.by_id['952']['zip']),
                         ('2305 W FM 917', 'Joshua', '76058'))
        self.assertEqual(dp._bur_address('100 Main St, Burleson, TX, 79028'), ('100 Main St', 'Burleson', ''))

    def test_school_kitchens_ship(self):
        self.assertEqual(self.by_id['741']['name'], 'North Joshua Elementary Cafeteria')

    def test_visits_of_an_establishment(self):
        self.assertEqual(dp._bur_visits(_text('facility_1854.html')), [
            ('2026-10-02', 'Routine', '3656'), ('2026-04-01', 'Routine', '3341'),
            ('2025-10-03', 'Routine', '3021'), ('2025-04-28', 'Routine', '2792')])

    def test_a_page_that_did_not_load_is_unread(self):
        self.assertIsNone(dp._bur_visits(None))
        self.assertIsNone(dp._bur_visits('<html>Server Error</html>'))
        # a row the pattern no longer reads: the rows read are not every report link
        cut = _text('facility_1854.html').replace(
            '<td style="text-align: left;">10/03/2025</td>', '<td>10/03/2025</td><td></td>')
        self.assertNotEqual(cut, _text('facility_1854.html'))
        self.assertIsNone(dp._bur_visits(cut))


class FetchTest(unittest.TestCase):

    VISITS = {
        '2127': [('11/20/2026', 'Routine', '3737'), ('05/28/2026', 'Routine', '3418'),
                 ('11/21/2026', 'Complaint', '9001'), ('01/31/2024', 'Routine', '1917')],
        '1892': [('12/03/2026', 'Routine', '3758'), ('04/22/2025', 'Routine', '2737')],
        '981': [('02/12/2024', 'Routine', '1939')],
    }

    def setUp(self):
        self.asked = []

    def tearDown(self):
        dp._GROUP_STATUS.pop(dp.BUR_GROUP, None)
        dp._GROUP_NOTES.pop(dp.BUR_GROUP, None)
        dp._FRESHNESS_HOLDS.pop(dp.BUR_SOURCE, None)

    def _page(self, fid):
        rows = ''.join(
            f'<tr>\n<td align="left">{k + 1}</td>\n<td style="text-align: left;">{d}</td>\n'
            f'<td style="text-align: left;">\n{p}\n</td>\n<td>\n'
            f'<a href="https://1904.i2g20.com/food-inspection-pdf/{r}"\nclass="btn">View Pdf</a>\n</td>\n</tr>\n'
            for k, (d, p, r) in enumerate(self.VISITS.get(fid, [])))
        return f'<table><tr><th>Inspection Date</th></tr>{rows}</table>'

    def _get(self, session, url, pdf=False, tries=3):
        self.asked.append(url)
        if url == dp.BUR_LIST_URL:
            return _text('listing.html')
        m = re.search(r'/food-inspection/(\d+)$', url)
        if m:
            return None if m.group(1) == self.unread_page else self._page(m.group(1))
        rid = re.search(r'/food-inspection-pdf/(\d+)$', url).group(1)
        return None if rid == '1917' else f'%PDF-{rid}'.encode()

    def _fetch(self, since, unread_page=''):
        self.unread_page = unread_page
        rows = lambda pdf: _pages(pdf.decode()[5:])  # noqa: E731
        with mock.patch.object(dp, '_bur_get', self._get), \
                mock.patch.object(dp, '_oc_pdf_text_rows', rows), \
                mock.patch.object(dp, 'BUR_MIN_FACILITIES', 5), \
                mock.patch.object(dp, 'BUR_REREAD_DAYS', 0), \
                mock.patch.object(dp, '_past_deadline', lambda: False), \
                mock.patch.dict(os.environ, {'BACKFILL_UNTIL_DATE': ''}):
            return dp.fetch_burleson(since_date=since)

    def test_reads_routine_visits_in_the_window(self):
        recs = self._fetch('2024-01-01')
        self.assertEqual(sorted((r['name'], r['inspection_date'], r['risk_score']) for r in recs), [
            ("Church's Texas Chicken", '2026-11-20', 92),
            ('The Burrito Loco', '2024-02-12', 92),
            ('Utopian Eats', '2026-12-03', 100)])
        pdfs = [u for u in self.asked if 'pdf' in u]
        self.assertFalse(any(u.endswith('/9001') for u in pdfs))      # a complaint visit is never opened
        # 1917 did not download: held; the closed place and the walk-through are skipped
        holds = dp._FRESHNESS_HOLDS.get(dp.BUR_SOURCE, {})
        self.assertEqual([k.split('|')[1] for k in holds], ['report:1917'])
        self.assertNotIn(dp.BUR_GROUP, dp._GROUP_STATUS)

    def test_the_window_bounds_what_is_opened(self):
        self._fetch('2026-06-01')
        pdfs = sorted(u.rsplit('/', 1)[1] for u in self.asked if 'pdf' in u)
        self.assertEqual(pdfs, ['3737', '3758'])

    def test_short_list_raises(self):
        with mock.patch.object(dp, '_bur_get', self._get), \
                mock.patch.object(dp, '_past_deadline', lambda: False):
            self.unread_page = ''
            with self.assertRaises(RuntimeError):
                dp.fetch_burleson(since_date='2026-01-01')

    def test_unread_establishment_page_holds_and_goes_red(self):
        self._fetch('2026-06-01', unread_page='981')
        self.assertEqual(dp._GROUP_STATUS[dp.BUR_GROUP][0], 'error')
        self.assertTrue(any(k.endswith('fac:981') for k in dp._FRESHNESS_HOLDS[dp.BUR_SOURCE]))


class WiringTest(unittest.TestCase):

    def test_sunday_refresh_reads_it(self):
        with open(os.path.join(ROOT, '.github', 'workflows', 'refresh-data.yml')) as f:
            text = f.read()
        self.assertIn('burleson', re.search(r'SUNDAY="([^"]*)"', text).group(1).split())

    def test_city_score_is_never_rescored(self):
        self.assertIn(dp.BUR_SOURCE, jev_reader.SOURCE_TIER_SOURCES)

    def test_slug(self):
        with open(os.path.join(ROOT, 'dinescores_pipeline.py')) as f:
            self.assertIn("(('burleson',), BUR_GROUP, fetch_burleson)", f.read())

    def test_two_digit_years(self):
        self.assertEqual(dp._bur_day(25, 4, 28), '2025-04-28')
        self.assertEqual(dp._bur_day(2026, 2, 30), '')
        self.assertEqual(dp._bur_day(1899, 1, 1), '')


if __name__ == '__main__':
    unittest.main()
