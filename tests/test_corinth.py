"""Tests for the City of Corinth, TX yearly health inspection score PDF. No
network and no saved file: the score table is built here as a small PDF drawn
the way the city's file is (Microsoft Print to PDF: a Type0 font that carries
its descendant font inline, each cell placed by Tm and drawn with TJ, the
columns drifting right from row to row), with made-up places."""
import os
import sys
import unittest
from unittest import mock

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
import dinescores_pipeline as dp  # noqa: E402


def _hex(text):
    return b'<' + ''.join('%04X' % ord(c) for c in text).encode('ascii') + b'>'


def _score_pdf(pages):
    """A score file. pages: [[(x, y, text)]]."""
    cmap = (b'/CIDInit /ProcSet findresource begin 12 dict begin begincmap\n'
            b'1 begincodespacerange <0000> <FFFF> endcodespacerange\n'
            b'1 beginbfrange <0020> <007E> <0020> endbfrange\n'
            b'endcmap CMapName currentdict /CMap defineresource pop end end')
    objs = [
        (1, b'<< /Type /Catalog /Pages 2 0 R >>'),
        (2, b'<< /Type /Pages /Kids [%s] /Count %d >>'
            % (b' '.join(b'%d 0 R' % (10 + 2 * i) for i in range(len(pages))), len(pages))),
        # The descendant font is written inside the Type0 font, not as an object of its own.
        (5, b'<< /Type /Font /Subtype /Type0 /BaseFont /ABCDEF+Calibri /Encoding /Identity-H '
            b'/DescendantFonts [<< /Type /Font /Subtype /CIDFontType2 /BaseFont /ABCDEF+Calibri '
            b'/CIDSystemInfo << /Registry (Adobe) /Ordering (Identity) /Supplement 0 >> /DW 500 >>] '
            b'/ToUnicode 7 0 R >>'),
        (7, b'<< /Length %d >>\nstream\n%s\nendstream' % (len(cmap), cmap)),
    ]
    for i, cells in enumerate(pages):
        content = b''
        for x, y, text in cells:
            content += b'BT\n/F1 10 Tf\n1 0 0 1 %.2f %.2f Tm\n[%s] TJ\nET\n' % (x, y, _hex(text))
        objs.append((10 + 2 * i, b'<< /Type /Page /Parent 2 0 R /MediaBox [0 0 612 792] /Contents %d 0 R '
                                 b'/Resources << /Font << /F1 5 0 R >> >> >>' % (11 + 2 * i)))
        objs.append((11 + 2 * i, b'<< /Length %d >>\nstream\n%s\nendstream' % (len(content), content)))
    out = b'%PDF-1.7\n'
    for num, obj in objs:
        out += b'%d 0 obj\n%s\nendobj\n' % (num, obj)
    return out + b'trailer\n<< /Root 1 0 R >>\n%%EOF\n'


def _row(y, name, street, date, score, shift=0):
    cells = [(53, y, name)] if name else []
    return cells + [(282 + shift, y, street), (461 + shift, y, date), (531 + shift, y, score)]


TITLE = [(273, 760, 'City of Corinth'), (238, 745, 'Health Inspection Scores 2025'),
         (53, 730, 'Business'), (282, 730, 'Address'), (461, 730, 'Date'), (527, 730, 'Score')]
PAGE1 = TITLE + (
    _row(715, 'Fable Grill', '100 Oak Ridge Dr', '02-07-25', '96')
    + _row(700, 'Fable Grill', '100 Oak Ridge Dr', '08-14-25', '88')
    + _row(685, '', '200 Main St Suite 100', '03-28-25', '95')               # no name printed
    + _row(670, 'Grocer Town', '300 Market Rd', '02-28-25', '100')
    + _row(655, 'Albertsons - Starbucks', '400 FM 2181', '02-28-25', '100')
    + _row(640, 'Albertsons - Deli', '400 FM 2181', '02-28-25', '97')
    + _row(625, 'Albertsons', '400 FM 2181', '02-28-25', '99')
    + _row(610, 'Comfort Inn & Suites', '500 Stemmons Frwy', '05-24-25', '97')
    + _row(595, 'Walgreens', '600 FM 2181', '04-04-25', '100')
    + _row(580, 'Corinth Community Softball Fields', '700 Corinth Pkwy', '03-07-25', '100')
    + _row(565, 'Willow Elementary School', '800 Willow Dr', '04-29-25', '100', shift=18)   # columns drift
    + _row(550, 'Autumn Oaks of Corinth', '900 Corinth Pkwy', '04-04-25', '90', shift=18)
    + _row(535, 'Tree House Academy', '1000 FM 2181', '02-28-25', '100', shift=18)
)
PAGE2 = TITLE[:2] + (
    _row(715, "Lucy's Eats", '1100 Corinth Pkwy # 112', '07-11-25', '100')
    + _row(700, "Lucy's Eats", '1100 Corinth Pkwy # 112', '07-11-25', '100')     # printed twice
    + _row(685, 'Pine Cafe', '1200 Pine St', '07-11-24', '98')                  # a slip: 2024 in 2025's file
    + _row(670, 'Corinth Rehabilitation Suites on the Parkway', '1300 Corinth Pkwy', '06-27-25', '100',
           shift=43)
)
PDF = _score_pdf([PAGE1, PAGE2])
PAGE = ('<p><a href="/DocumentCenter/View/1009/Permits-Submittal-Process-English">Permit guide</a></p>'
        '<p>View the <a href="https://corinthtx.gov/DocumentCenter/View/1007/Health-Inspection-Scores-2025">'
        '&nbsp;2025 Health Inspections Scores</a></p>'
        '<a href="/DocumentCenter/View/1006/Sign-Permit-Checklist">Sign Permit Checklist</a>')


class ReaderTest(unittest.TestCase):
    def test_the_inline_descendant_font_is_mapped(self):
        objs = dp._sgl_objects(PDF)
        self.assertNotIn(5, dp._pdf_fonts(objs))          # the shared reader skips it
        self.assertIn(5, dp._cor_fonts(objs))

    def test_lines(self):
        lines = dp._cor_lines(PDF)
        self.assertEqual([t for _x, t in lines[0]], ['City of Corinth'])
        self.assertEqual([t for _x, t in lines[3]], ['Fable Grill', '100 Oak Ridge Dr', '02-07-25', '96'])

    def test_rows(self):
        self.assertIsNone(dp._cor_row([(53, 'Business'), (282, 'Address'), (461, 'Date'), (527, 'Score')]))
        self.assertEqual(dp._cor_row([(53, 'Fable Grill'), (300, '100 Oak Ridge Dr'), (480, '02-07-25'), (550, '96')]),
                         ('Fable Grill', '100 Oak Ridge Dr', '02-07-25', '96'))
        self.assertEqual(dp._cor_row([(282, '200 Main St'), (461, '03-28-25'), (534, '95')]),
                         ('', '200 Main St', '03-28-25', '95'))

    def test_days(self):
        self.assertEqual(dp._cor_day('05-02-25', 2025, '2026-12-12'), '2025-05-02')
        self.assertEqual(dp._cor_day('01-10-2026', 2025, '2026-12-12'), '2026-01-10')   # within the slack
        self.assertIsNone(dp._cor_day('07-11-24', 2025, '2026-12-12'))
        self.assertIsNone(dp._cor_day('02-30-25', 2025, '2026-12-12'))
        self.assertIsNone(dp._cor_day('12-18-25', 2025, '2025-12-01'))                  # after today

    def test_files(self):
        self.assertEqual(dp._cor_files(PAGE),
                         [(2025, 'https://corinthtx.gov/DocumentCenter/View/1007/Health-Inspection-Scores-2025')])
        two = PAGE + '<a href="/DocumentCenter/View/1500/Health-Inspection-Scores-2026">2026 Health Inspection Scores</a>'
        self.assertEqual([y for y, _u in dp._cor_files(two)], [2026, 2025])
        self.assertEqual(dp._cor_files('<a href="/DocumentCenter/View/3/Agenda-2025">2025 agenda</a>'), [])

    def test_names(self):
        self.assertEqual(dp._cor_name('Albertsons - Starbucks'), ('Starbucks', None))
        self.assertEqual(dp._cor_name('Albertsons - Deli'), ('Albertsons', None))
        self.assertEqual(dp._cor_name('XPlor'), ('XPlor', 'childcare'))
        self.assertEqual(dp._cor_name('Autumn Oaks of Corinth')[1], 'care')


class FetchTest(unittest.TestCase):
    def _fetch(self, since_date=None, pdf=PDF, min_rows=5):
        def get(_session, url, binary=False):
            return pdf if binary else PAGE
        self.status = []
        with mock.patch.object(dp, '_cor_get', side_effect=get), \
                mock.patch.object(dp, 'COR_MIN_ROWS', min_rows), \
                mock.patch.object(dp, '_note_source_lag'), \
                mock.patch.object(dp, '_set_group_status', side_effect=lambda *a: self.status.append(a)):
            return dp.fetch_corinth(since_date=since_date)

    def test_whole_file(self):
        recs = self._fetch()
        self.assertEqual(self.status, [])
        got = sorted((r['name'], r['address'], r['inspection_date'], r['risk_score'], r.get('facility_kind'))
                     for r in recs)
        self.assertEqual(got, [
            ('Albertsons', '400 FM 2181', '2025-02-28', 97, None),        # the deli is the store
            ('Albertsons', '400 FM 2181', '2025-02-28', 99, None),
            ('Autumn Oaks of Corinth', '900 Corinth Pkwy', '2025-04-04', 90, 'care'),
            ('Corinth Rehabilitation Suites on the Parkway', '1300 Corinth Pkwy', '2025-06-27', 100, 'care'),
            ('Fable Grill', '100 Oak Ridge Dr', '2025-02-07', 96, None),
            ('Fable Grill', '100 Oak Ridge Dr', '2025-08-14', 88, None),
            ('Grocer Town', '300 Market Rd', '2025-02-28', 100, None),
            ("Lucy's Eats", '1100 Corinth Pkwy # 112', '2025-07-11', 100, None),
            ('Starbucks', '400 FM 2181', '2025-02-28', 100, None),
            ('Tree House Academy', '1000 FM 2181', '2025-02-28', 100, 'childcare'),
            ('Willow Elementary School', '800 Willow Dr', '2025-04-29', 100, 'school'),
        ])
        for r in recs:
            self.assertEqual((r['city'], r['state'], r['metro'], r['source']),
                             ('Corinth', 'TX', 'DFW', 'City of Corinth Health Inspections'))
            self.assertEqual(r['source_url'], dp.COR_PAGE)
            self.assertEqual((r['original_score'], r['violations'], r['inspection_type']),
                             (r['risk_score'], [], 'Inspection'))
        ids = [r['source_id'] for r in recs]
        self.assertEqual(len(ids), len(set(ids)))                   # the store's two reports of a day

    def test_window(self):
        with mock.patch.object(dp, 'COR_REREAD_DAYS', 0):        # the window starts at since_date
            recs = self._fetch(since_date='2025-07-01')
        self.assertEqual(sorted(r['inspection_date'] for r in recs), ['2025-07-11', '2025-08-14'])

    def test_a_file_that_does_not_download_is_red(self):
        self.assertEqual(self._fetch(pdf=None), [])
        self.assertEqual(self.status[0][:2], ('Corinth TX', 'error'))

    def test_too_few_rows_raises(self):
        with self.assertRaises(RuntimeError):
            self._fetch(min_rows=50)


if __name__ == '__main__':
    unittest.main()
