"""Tests for the City of Princeton, TX score reports. No network and no saved
file: each report is built here as a small PDF drawn the way the city's are
(one Tj run per cell, a row's cells on one baseline), with made-up places at
made-up addresses and made-up initials."""
import os
import sys
import unittest
from unittest import mock

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
import dinescores_pipeline as dp  # noqa: E402


def _esc(text):
    return text.replace('\\', '\\\\').replace('(', '\\(').replace(')', '\\)').encode('latin-1')


def _pdf(lines):
    """A report: lines [[(x, text)]] drawn top-down, 11 points apart."""
    content = b''
    for i, cells in enumerate(lines):
        y = 740 - 11 * i
        for x, text in cells:
            content += b'BT\n/F1 9 Tf\n1 0 0 1 %d %d Tm\n(%s) Tj\nET\n' % (x, y, _esc(text))
    objs = [
        (1, b'<< /Type /Catalog /Pages 2 0 R >>'),
        (2, b'<< /Type /Pages /Kids [10 0 R] /Count 1 >>'),
        (5, b'<< /Type /Font /Subtype /Type1 /BaseFont /Helvetica /Encoding /WinAnsiEncoding >>'),
        (10, b'<< /Type /Page /Parent 2 0 R /MediaBox [0 0 612 792] /Contents 11 0 R '
             b'/Resources << /Font << /F1 5 0 R >> >> >>'),
        (11, b'<< /Length %d >>\nstream\n%s\nendstream' % (len(content), content)),
    ]
    out = b'%PDF-1.7\n'
    for num, obj in objs:
        out += b'%d 0 obj\n%s\nendobj\n' % (num, obj)
    return out + b'trailer\n<< /Root 1 0 R >>\n%%EOF\n'


def _new(name, address, day, score):
    """A row of the current layout: name, address, project number, 'XX date score'."""
    return [(41, name), (182, address), (309, '2026-010101'), (381, f'ZZ  {day}  {score}')]


def _old(name, day, score):
    """A row of the older layout: name, date, 'score - letter'."""
    return [(52, name), (330, day), (396, score)]


# The current report (July to September 2026): every row with its address.
REPORT_NEW = _pdf([
    [(41, 'Princeton  2026'), (182, 'Below 70 Closure'), (323, 'Project #'), (440, '2nd Inspection')],
    [(41, 'BUSINESS'), (182, 'ADDRESS')],
    _new('Oak Street Tacos', '100 W Princeton Drive', '8-14-26', '95'),
    _new('Walmart: Deli', '701 W Princeton Drive', '7-12-26', '93'),
    _new('Walmart:Bakery', '701 W Princeton Drive', '7-12-26', '100'),
    _new('Walmart Fuel Center', '701 W Princeton Drive', '7-12-26', '100'),
    _new('Dollar General', '900 E Princeton Drive', '7-13-26', '100'),
    _new('Pecan Pizza', '300 E College St', '7-20-26', '88'),
    _new('Pecan Pizza', '900 N 4th Street', '7-21-26', '91'),
    _new("Rivera's Grill", '320 Main Street', '7-25-26', '85'),
    _new('Bluebonnet Cafe', '50 W Princeton Dr', '9-1-26', '72'),
    _new('Kettle Korner', '615 W Princton Dr.', '7-30-26', '99'),
    [(41, 'Schools')],
    _new('Maple Grove Elementary', '1000 Maple Ln/1250', '8-20-26', '98'),
    _new('Culinary School', '1000 E Princeton Drive', '8-21-26', '100'),
    [(41, 'Day Cares')],
    _new('Sunny Days Learning Center', '20 Elm St', '9-2-26', '100'),
])

# An older report (January to March 2025): no addresses, names spelt another way.
REPORT_OLD = _pdf([
    _old('OAK ST TACOS', '1.15.25', '90 - A'),
    _old('PECAN PIZZA', '2.10.25', '84 - B'),
    _old('WALMART GROCERY, DELI', '2.11.25', '94/96'),
    _old('GHOST KITCHEN', '2.12.25', '99'),
    _old('OAK STREET TACOS', '6.30.24', '80'),
    _old('BLUEBONNET CAFE', '3.20.25', '77 - C'),
    _old('KETTLE CORNER', '3.21.25', '93'),
    _old('Kettle Korner', '3.22.25', 'A'),
])

# A report of April to June 2025 that prints the 3/20 visit again (score, then date).
REPORT_SPRING = _pdf([
    [(52, 'Bluebonnet Cafe'), (265, '77'), (323, '3/20/2025')],
    [(52, 'Bluebonnet Cafe'), (265, '94'), (323, '5/2/2025')],
])

PAGE = '''<html><body>
<a href="/DocumentCenter/View/100/Health-Ordinance">Health Ordinance (PDF)</a>
<a href="/DocumentCenter/View/900/Sep-2026">Health Inspections July - September 2026 (PDF)</a>
<a href="/DocumentCenter/View/800/Mar-2025">Health Inspections January - March 2025 (PDF)</a>
<a href="/DocumentCenter/View/850/Jun-2025">Health Inspections April - June 2025 (PDF)</a>
<a href="/DocumentCenter/View/801/Mar-2025-xlsx">Health Inspections January - March 2025 (XLSX)</a>
</body></html>'''

DOCS = {900: REPORT_NEW, 800: REPORT_OLD, 850: REPORT_SPRING}


def _fetch(docs=DOCS, page=PAGE, since='2021-01-01'):
    calls = []

    def fake_get(session, url, binary=False):
        calls.append(url)
        if url == dp.PRN_PAGE:
            return page
        doc = int(url.split('/View/')[1].split('/')[0])
        return docs.get(doc)
    with mock.patch.object(dp, '_prn_get', side_effect=fake_get), \
            mock.patch.object(dp, 'PRN_MIN_ROWS', 1), \
            mock.patch.object(dp, '_note_source_lag'), \
            mock.patch.object(dp, '_hold_window_start') as hold, \
            mock.patch.object(dp, '_set_group_status') as status:
        recs = dp.fetch_princeton(since_date=since)
    return recs, calls, hold, status


class PeriodTest(unittest.TestCase):
    def test_periods(self):
        self.assertEqual(dp._prn_period('Health Inspections July - September 2025 (PDF)'),
                         ('2025-07-01', '2025-09-30'))
        self.assertEqual(dp._prn_period('November 2023 - January 2024'), ('2023-11-01', '2024-01-31'))
        self.assertEqual(dp._prn_period('Health Inspections 2021 (PDF)'), ('2021-01-01', '2021-12-31'))
        self.assertIsNone(dp._prn_period('Health Inspections (PDF)'))

    def test_reports_newest_first_without_the_ordinance_or_spreadsheet(self):
        self.assertEqual([doc for doc, _url, _period in dp._prn_reports(PAGE)], [900, 850, 800])


class RowTest(unittest.TestCase):
    def test_current_layout(self):
        row = dp._prn_row([(41, 90, 'Oak Street Tacos'), (182, 260, '100 W Princeton Drive'),
                           (309, 350, '2026-010101'), (381, 440, 'ZZ  8-14-26  95')])
        self.assertEqual((row['name'], row['address'], row['dates'], row['scores']),
                         ('Oak Street Tacos', '100 W Princeton Drive', ['8-14-26'], ['95']))

    def test_older_layouts(self):
        row = dp._prn_row([(52, 90, 'PECAN PIZZA'), (330, 360, '83/B'), (462, 490, '11.08.23')])
        self.assertEqual((row['dates'], row['scores']), (['11.08.23'], ['83']))
        row = dp._prn_row([(78, 120, 'WALMART GROCERY, DELI'), (344, 380, '94/95/93/97')])
        self.assertEqual(row['scores'], ['94', '95', '93', '97'])
        self.assertEqual(dp._prn_row([(53, 90, 'X'), (396, 420, '87 -B')])['scores'], ['87'])

    def test_a_name_split_into_runs(self):
        # 'R' + "IVERA'S" touch and are one word; 'La' and ' Bella' keep their space.
        row = dp._prn_row([(52, 58.0, 'R'), (58.0, 90, "IVERA'S GRILL"), (330, 360, '1.15.25'), (396, 420, '90')])
        self.assertEqual(row['name'], "RIVERA'S GRILL")
        row = dp._prn_row([(52, 60.0, 'La'), (60.0, 90, ' Bella'), (330, 360, '1.15.25'), (396, 420, '90')])
        self.assertEqual(row['name'], 'La Bella')

    def test_days(self):
        self.assertEqual(dp._prn_day('8-14-26', '2026-12-12'), '2026-08-14')
        self.assertEqual(dp._prn_day('1/17/2023', '2026-12-12'), '2023-01-17')
        self.assertIsNone(dp._prn_day('12-30-26', '2026-12-12'))       # after today
        self.assertIsNone(dp._prn_day('2-30-25', '2026-12-12'))


class NameTest(unittest.TestCase):
    def test_store_counters(self):
        self.assertEqual(dp._prn_name('Walmart: Grocery/Produce'), ('Walmart', ['Grocery/Produce']))
        self.assertEqual(dp._prn_name('Walmart Grocery, Meat, Deli, Bakery'),
                         ('Walmart', ['Grocery', 'Meat', 'Deli', 'Bakery']))
        self.assertEqual(dp._prn_name('WALMART PRINCETON'), ('Walmart', ['']))

    def test_names(self):
        self.assertEqual(dp._prn_name('SAVORY SIP STORES, LLC SIP')[0], 'Sip')
        self.assertEqual(dp._prn_name('7 - ELEVEN')[0], '7-Eleven')
        self.assertEqual(dp._prn_name('MCDONALDS PRINCETON')[0][:5], 'McDon')

    def test_alike(self):
        key = lambda n: dp._prn_key(n, strict=False)  # noqa: E731
        self.assertTrue(dp._prn_alike(key('Quik Trip #1921'), key('Quick Trip')))
        self.assertTrue(dp._prn_alike(key('Sonic'), key('Sonic Drive In')))
        self.assertFalse(dp._prn_alike(key('Taco Bell'), key('Taco Bueno')))
        self.assertTrue(dp._prn_alike(key('Dutch Bros Coffee'), key("Dutch Brother's Coffee")))
        self.assertTrue(dp._prn_alike(key('Tokio House'), key('Tokyo House')))
        # At one house number a looser match: the same first four letters
        self.assertFalse(dp._prn_alike(key("Papa John's Pizza"), key('Papa Johns')))
        self.assertTrue(dp._prn_close(key("Papa John's Pizza"), key('Papa Johns')))
        self.assertTrue(dp._prn_same_street('princeton', 'princton'))


class FetchTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.recs, cls.calls, cls.hold, cls.status = _fetch()
        cls.by_name = {}
        for r in cls.recs:
            cls.by_name.setdefault(r['name'], []).append(r)

    def test_reads_the_page_and_each_report_once(self):
        self.assertEqual(self.calls[0], dp.PRN_PAGE)
        self.assertEqual(len(self.calls), 4)
        self.assertFalse(self.hold.called)
        self.assertFalse(self.status.called)

    def test_record(self):
        rec = [r for r in self.by_name['Oak Street Tacos'] if r['inspection_date'] == '2026-08-14'][0]
        self.assertEqual((rec['address'], rec['city'], rec['state'], rec['zip'], rec['metro']),
                         ('100 W Princeton Drive', 'Princeton', 'TX', '75407', 'DFW'))
        self.assertEqual((rec['risk_score'], rec['original_score'], rec['violations']), (95, 95, []))
        self.assertEqual(rec['source'], dp.PRN_SOURCE)
        self.assertEqual(rec['source_url'], dp.PRN_PAGE)

    def test_rows_with_no_address_join_their_place(self):
        days = sorted(r['inspection_date'] for r in self.by_name['Oak Street Tacos'])
        # 'OAK ST TACOS' on 1.15.25 joins; 6.30.24 is outside its report's months
        self.assertEqual(days, ['2025-01-15', '2026-08-14'])
        self.assertEqual({r['address'] for r in self.by_name['Oak Street Tacos']}, {'100 W Princeton Drive'})

    def test_a_name_two_places_share_is_left_out(self):
        self.assertEqual(sorted(r['inspection_date'] for r in self.by_name['Pecan Pizza']),
                         ['2026-07-20', '2026-07-21'])
        self.assertEqual(len({r['address'] for r in self.by_name['Pecan Pizza']}), 2)

    def test_a_name_with_no_address_anywhere_is_left_out(self):
        self.assertNotIn('Ghost Kitchen', self.by_name)

    def test_store_counters_are_one_place(self):
        walmart = self.by_name['Walmart']
        self.assertEqual({r['address'] for r in walmart}, {'701 W Princeton Drive'})
        self.assertEqual(sorted((r['inspection_date'], r['inspection_type'], r['risk_score']) for r in walmart), [
            ('2025-02-11', 'Inspection (Deli)', 96),
            ('2025-02-11', 'Inspection (Grocery)', 94),
            ('2026-07-12', 'Inspection (Bakery)', 100),
            ('2026-07-12', 'Inspection (Deli)', 93),
        ])
        self.assertEqual(len({r['source_id'] for r in walmart}), 4)

    def test_fuel_culinary_and_dollar_stores_are_left_out(self):
        self.assertNotIn('Dollar General', self.by_name)
        self.assertNotIn('Culinary School', self.by_name)
        self.assertNotIn('Walmart Fuel Center', self.by_name)

    def test_kinds_from_the_report_sections(self):
        self.assertEqual(self.by_name['Maple Grove Elementary'][0]['facility_kind'], 'school')
        self.assertEqual(self.by_name['Maple Grove Elementary'][0]['address'], '1000 Maple Ln')
        self.assertEqual(self.by_name['Sunny Days Learning Center'][0]['facility_kind'], 'childcare')
        self.assertNotIn('facility_kind', self.by_name['Bluebonnet Cafe'][0])

    def test_one_visit_in_two_reports_ships_once(self):
        visits = sorted((r['inspection_date'], r['risk_score']) for r in self.by_name['Bluebonnet Cafe'])
        self.assertEqual(visits, [('2025-03-20', 77), ('2025-05-02', 94), ('2026-09-01', 72)])

    def test_spellings_and_street_slips(self):
        # 'Kettle Korner' at '615 W Princton Dr.' (a slip of the street) and
        # 'KETTLE CORNER' with no address are one place; a letter alone ships nothing.
        kettle = self.by_name['Kettle Korner']
        self.assertEqual(sorted(r['inspection_date'] for r in kettle), ['2025-03-21', '2026-07-30'])

    def test_rivera(self):
        self.assertEqual([r['risk_score'] for r in self.by_name["Rivera's Grill"]], [85])


class FailureTest(unittest.TestCase):
    def test_a_report_that_does_not_download_holds_and_reports(self):
        docs = dict(DOCS)
        docs.pop(850)
        recs, _calls, hold, status = _fetch(docs=docs)
        self.assertTrue(recs)
        hold.assert_called_once()
        self.assertEqual(status.call_args[0][1], 'error')

    def test_no_reports_on_the_page(self):
        recs, _calls, hold, status = _fetch(page='<html></html>')
        self.assertEqual(recs, [])
        hold.assert_called_once()
        self.assertEqual(status.call_args[0][1], 'error')

    def test_too_few_rows_raises(self):
        with mock.patch.object(dp, '_prn_get', side_effect=lambda s, url, binary=False:
                               PAGE if url == dp.PRN_PAGE else _pdf([[(41, 'BUSINESS'), (182, 'ADDRESS')]])), \
                mock.patch.object(dp, '_note_source_lag'):
            with self.assertRaises(RuntimeError):
                dp.fetch_princeton(since_date='2021-01-01')


if __name__ == '__main__':
    unittest.main()
