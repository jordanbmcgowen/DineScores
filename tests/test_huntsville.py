"""Tests for the City of Huntsville, TX monthly inspection lists. No network
and no saved file: the lists are built here as small PDFs drawn the way the
city's Excel prints are (the text in a form XObject, each run placed by Tm
and drawn with the "'" operator, the page and font in an object stream),
with made-up places. The city's own PDFs name the staff member who saved
them, so none is kept."""
import os
import sys
import unittest
import zlib
from unittest import mock

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
import dinescores_pipeline as dp  # noqa: E402


def _esc(text):
    return text.replace('\\', '\\\\').replace('(', '\\(').replace(')', '\\)').encode('latin-1')


def _list_pdf(rows):
    """A one-page list. rows: [(x, y, text)], y counted down from the top,
    as the city's print places them (negative under a flipping cm)."""
    blocks = []
    for x, y, text in rows:
        blocks.append(b'BT\r\n/f-1a2b 10.00 Tf\r\n1.00 .00 .00 1.00 %.4f %.4f  Tm\r\n(%s)\'\r\nET\r\n'
                      % (x, -y, _esc(text)))
    form = b'1.00 .00 .00 1.00 .00 800.0 cm\r\n' + b''.join(blocks)
    form_z = zlib.compress(form)
    page_content = b'q\r\n/Fm-0a1 Do\r\nQ\r\n'
    packed = [
        (3, b'<< /Type /Page /Parent 2 0 R /Contents 4 0 R /Resources << /XObject << /Fm-0a1 5 0 R >> >> >>'),
        (6, b'<< /Type /Font /Subtype /Type1 /BaseFont /Helvetica >>'),
    ]
    head, body = [], b''
    for num, obj in packed:
        head.append(b'%d %d' % (num, len(body)))
        body += obj + b' '
    head = b' '.join(head) + b' '
    objstm = zlib.compress(head + body)
    objs = [
        (1, b'<< /Type /Catalog /Pages 2 0 R >>'),
        (2, b'<< /Type /Pages /Kids [3 0 R] /Count 1 >>'),
        (4, b'<< /Length %d >>\r\nstream\r\n%s\r\nendstream' % (len(page_content), page_content)),
        (5, b'<< /BBox [0 0 500 800] /Type /XObject /Subtype /Form /Resources << /Font << /f-1a2b 6 0 R >> >>'
            b' /Filter /FlateDecode /Length %d >>\r\nstream\r\n%s\r\nendstream' % (len(form_z), form_z)),
        (7, b'<< /Type /ObjStm /N 2 /First %d /Filter /FlateDecode /Length %d >>\r\nstream\r\n%s\r\nendstream'
            % (len(head), len(objstm), objstm)),
    ]
    out = b'%PDF-1.7\r\n'
    for num, obj in objs:
        out += b'%d 0 obj\r\n%s\r\nendobj\r\n' % (num, obj)
    return out + b'trailer\r\n<< /Root 1 0 R >>\r\n%%EOF\r\n'


def _entry(y, no, name_lines, street, score, findings):
    """The rows of one numbered entry: name lines, then the street, at
    x 0; 'Score: N' at x 165; findings at x 274 ('·' starts one)."""
    rows = [(0, y, f'{no}. {name_lines[0]}')]
    if score is not None:
        rows.append((165, y, f'Score: {score}' if score != '' else 'Score:'))
    for i, line in enumerate(name_lines[1:] + ([street] if street else []), 1):
        rows.append((0, y + 12 * i, line))
    for i, f in enumerate(findings):
        rows.append((274, y + 12 * i, f))
    return rows


NOVEMBER = (
    [(103, 20, 'November 2026 Routine Health Inspections')]
    + _entry(50, 1, ['Main Street Diner'], '1102 SH 190', 93,
             ['·Improper cold hold', '·Sanitizer tested too weak', 'in dish machine'])
    + _entry(100, 2, ['Harvest Grill & Bar - Pinecone', 'Restaurant Group LLC'], '525 11th St.', 100,
             ['·No critical violations observed'])
    + _entry(150, 3, ['Wal Mart Deli #285'], '141 IH-45 South', 88,
             ['·Improper hot hold', '·Pest observed'])
    + _entry(200, 4, ['Little Sprouts Preschool'], '1700 7th St', '', [])
    + _entry(250, 5, ['Taco Truck Uno'], None, 95, ['·Thermometer needed'])
    + _entry(300, 6, ['Pinewood Inn & Suites'], '201 Hill Park Cir', 97, ['·Expired product pulled from shelf'])
    + [(0, 350, '7. Corner Coffee CompanyScore: 94'), (0, 362, '2501 Sam Houston Ave'),
       (274, 350, '·Wiping cloths used improperly')]
    + _entry(400, 9, ['H.I.S.D. Oak Elementary - Child', 'Nutrition'], '603 HWY 190 East', 99, [])
)
NOVEMBER_RE = [(103, 20, 'November 2026 Health Re-Inspections'),
               (103, 40, 'No re-inspections were conducted for November 2026')]
OCTOBER = (
    [(103, 20, 'October 2026 Routine Health Inspections')]
    + _entry(50, 1, ['Main Street Diner'], '1102 US 190', 85, ['·Improper cooling'])
    + _entry(100, 2, ['Wal Mart Bakery #285'], '414 IH-45 South', 90, ['·Uncovered product found'])
    + _entry(150, 3, ["Smiley's Express #9"], '104 IH 45 South', 96, [])
    + _entry(200, 4, ["Smiley's Express #2"], '104 E SH 190', 92, [])
)
OCTOBER_RE = (
    [(103, 20, 'October 2026 Health Re-Inspections')]
    + _entry(50, 1, ['Main Street Diner'], '1102 Us190', 97, ['·Expired product pulled from cooler'])
)
SEPTEMBER = [(103, 20, 'September 2026 Routine Health Inspections')] + _entry(
    50, 1, ['Brookshire Bros.-Bakery'], '2601 11th St.', 98, [])
SEPTEMBER_RE = [(103, 20, 'September 2026 Re-Inspections')]

LISTS = {
    26775: ('November-2026-Routine-Health-Inspections', 'November 2026 Routine Health Inspections', NOVEMBER),
    26776: ('November-2026-Re-Inspections', 'November 2026 Re-Inspections', NOVEMBER_RE),
    26653: ('October-2026-Routine-Health-Inspections', 'October 2026 Routine Health Inspections', OCTOBER),
    26652: ('October-2026-Re-Inspections', 'October 2026 Re-Inspections', OCTOBER_RE),
    26553: ('September-2026-Routine-Health-Inspections', 'September 2026 Routine Health Inspections', SEPTEMBER),
    26554: ('September-2026-Re-inspections', 'Health Re-inspections September 2026', SEPTEMBER_RE),
}


def _page(lists=LISTS):
    links = ''.join(f'<li><a href="/DocumentCenter/View/{doc}/{slug}">{text}</a></li>'
                    for doc, (slug, text, _rows) in lists.items())
    return (f'<html><body><h1>Health Inspection Results</h1><ul>{links}'
            '<li><a href="/DocumentCenter/View/100/Food-Handler-Class">Food Handler Class</a></li></ul></body></html>')


class ReaderTest(unittest.TestCase):
    def test_runs_and_entries(self):
        entries = dp._hvl_entries(dp._hvl_runs(_list_pdf(NOVEMBER)))
        self.assertEqual([e['no'] for e in entries], [1, 2, 3, 4, 5, 6, 7, 9])
        first = entries[0]
        self.assertEqual(first['left'], ['Main Street Diner', '1102 SH 190'])
        self.assertEqual(first['score'], '93')
        # a line with no bullet continues the finding above
        self.assertEqual(first['findings'], ['Improper cold hold', 'Sanitizer tested too weak in dish machine'])
        # a blank Score: cell, and a score run into the name ('...CompanyScore: 94')
        self.assertEqual(entries[3]['score'], '')
        self.assertEqual((entries[6]['left'][0], entries[6]['score']), ('Corner Coffee Company', '94'))

    def test_an_empty_re_inspection_list(self):
        self.assertEqual(dp._hvl_entries(dp._hvl_runs(_list_pdf(NOVEMBER_RE))), [])

    def test_lists_on_the_page(self):
        lists = dp._hvl_lists(_page())
        self.assertEqual(len(lists), 6)
        self.assertIn((26775, 'https://www.huntsvilletx.gov/DocumentCenter/View/26775/'
                              'November-2026-Routine-Health-Inspections', '2026-11', 'routine'), lists)
        self.assertIn((26554, 'https://www.huntsvilletx.gov/DocumentCenter/View/26554/'
                              'September-2026-Re-inspections', '2026-09', 're'), lists)

    def test_month_day(self):
        self.assertEqual(dp._hvl_month_day('2026-11', '2026-12-12'), '2026-11-30')
        self.assertEqual(dp._hvl_month_day('2026-12', '2026-12-12'), '2026-12-12')
        self.assertEqual(dp._hvl_month_day('2024-02', '2026-12-12'), '2024-02-29')

    def test_names(self):
        self.assertEqual(dp._hvl_name("McDonald's - Pinecone Restaurant 21141 LLC"), "McDonald's")
        self.assertEqual(dp._hvl_name('7-Eleven, Inc'), '7-Eleven')
        self.assertEqual(dp._hvl_name('3 Sistas- American Soul'), '3 Sistas - American Soul')
        self.assertEqual(dp._hvl_store('Brookshire Bros.-Bakery'), ('Brookshire Bros.', 'Bakery'))
        self.assertEqual(dp._hvl_store('H.E.B. Meat Market & Seafood'), ('HEB', 'Meat Market & Seafood'))
        self.assertEqual(dp._hvl_store('Wal Mart Meat Market/ Curbside #285'),
                         ('Walmart #285', 'Meat Market / Curbside'))
        self.assertEqual(dp._hvl_store('Main Street Diner'), ('Main Street Diner', ''))
        # the street line, not the end of a wrapped name
        self.assertEqual(dp._hvl_name_street(['Raven Nest', '19th Hole', '457 IH-45 South']),
                         ('Raven Nest 19th Hole', '457 IH-45 South'))
        self.assertEqual(dp._hvl_name_street(['Taco Truck Uno']), ('Taco Truck Uno', ''))

    def test_same_place(self):
        self.assertTrue(dp._hvl_same_place('Texan - 1836 Steakhouse', '1836 Steakhouse'))
        self.assertTrue(dp._hvl_same_place("Papa Lacho's Bar & Grill", 'Papa Lachos Bar & Grill'))
        self.assertFalse(dp._hvl_same_place("Smiley's Express #2", "Smiley's Express #9"))
        self.assertFalse(dp._hvl_same_place('Snowfox K-145', 'Snowfruit 145'))


class FetchTest(unittest.TestCase):
    def setUp(self):
        self.lists = dict(LISTS)
        self.pdfs = {doc: _list_pdf(rows) for doc, (_s, _t, rows) in self.lists.items()}

    def _get(self, session, url, binary=False):
        if not binary:
            return _page(self.lists)
        doc = int(url.split('/View/')[1].split('/')[0])
        return self.pdfs.get(doc)

    def _fetch(self, **kw):
        with mock.patch.object(dp, '_hvl_get', side_effect=self._get), \
                mock.patch.object(dp, '_past_deadline', return_value=False), \
                mock.patch.object(dp, '_hold_freshness') as hold, \
                mock.patch.object(dp, '_set_group_status') as status, \
                mock.patch.object(dp, '_note_source_lag'):
            recs = dp.fetch_huntsville(since_date='2026-01-01', **kw)
        return recs, hold, status

    def test_fetch(self):
        recs, hold, status = self._fetch()
        hold.assert_not_called()
        status.assert_not_called()
        by = {}
        for r in recs:
            by.setdefault(r['name'], []).append(r)
        self.assertEqual(sorted(by), ['Brookshire Bros.', 'Corner Coffee Company', 'H.I.S.D. Oak Elementary - Child Nutrition',
                                      'Harvest Grill & Bar', 'Main Street Diner', "Smiley's Express #2",
                                      "Smiley's Express #9", 'Walmart #285'])
        # the preschool (no score), the truck (no street) and the inn (by name) ship nothing
        # one diner across three spellings of its street, its newest name and street
        diner = sorted(by['Main Street Diner'], key=lambda r: r['source_id'])
        self.assertEqual({r['address'] for r in diner}, {'1102 SH 190'})
        self.assertEqual(len({r['source_id'] for r in diner}), 3)
        self.assertEqual(sorted((r['inspection_date'], r['inspection_type'], r['risk_score']) for r in diner),
                         [('2026-10-31', 'Re-Inspection', 97), ('2026-10-31', 'Routine', 85),
                          ('2026-11-30', 'Routine', 93)])
        nov = next(r for r in diner if r['inspection_date'] == '2026-11-30')
        self.assertEqual(nov['original_score'], 93)
        self.assertEqual([v[2] for v in nov['violations']],
                         ['Improper cold hold', 'Sanitizer tested too weak in dish machine'])
        self.assertEqual((nov['city'], nov['state'], nov['zip'], nov['source']),
                         ('Huntsville', 'TX', '', 'City of Huntsville Health Inspections'))
        self.assertEqual(nov['source_url'], 'https://www.huntsvilletx.gov/DocumentCenter/View/26775/'
                                            'November-2026-Routine-Health-Inspections')
        rid = dp.make_restaurant_id('Main Street Diner', '1102 SH 190', 'Huntsville')
        self.assertEqual(nov['source_id'], f'hvl_{rid}_202611_routine')
        # 'No critical violations observed' is not a finding; the owner company is cut
        grill = by['Harvest Grill & Bar'][0]
        self.assertEqual((grill['risk_score'], grill['violations']), (100, []))
        # a store's counters share the store, the counter in the type (and a
        # street number typed 414 for 141 under the same store number)
        walmart = by['Walmart #285']
        self.assertEqual({r['address'] for r in walmart}, {'141 IH-45 South'})
        self.assertEqual(sorted(r['inspection_type'] for r in walmart), ['Routine (Bakery)', 'Routine (Deli)'])
        # two stores of one chain at one house number on different roads stay apart
        self.assertEqual(by["Smiley's Express #2"][0]['address'], '104 E SH 190')
        # 'Pest observed' names no vermin: a line, no F
        deli = next(r for r in walmart if r['inspection_type'] == 'Routine (Deli)')
        self.assertIn('Pest observed', [v[2] for v in deli['violations']])
        self.assertEqual(deli['risk_score'], 88)
        # schools ship tagged
        self.assertEqual(by['H.I.S.D. Oak Elementary - Child Nutrition'][0].get('facility_kind'), 'school')

    def test_a_list_out_of_order_holds_its_month(self):
        bad = [r if not r[2].startswith('2. Wal Mart') else (r[0], r[1], '1. Wal Mart Bakery #285') for r in OCTOBER]
        self.pdfs[26653] = _list_pdf(bad)
        recs, hold, status = self._fetch()
        hold.assert_called_once()
        self.assertEqual(hold.call_args[0][:2], (dp.HVL_SOURCE, '2026-10-31'))
        self.assertEqual(hold.call_args[1]['key'], 'doc:26653')
        self.assertEqual(status.call_args[0][:2], (dp.HVL_GROUP, 'error'))
        self.assertFalse([r for r in recs if r['inspection_date'] == '2026-10-31' and r['inspection_type'] == 'Routine'])

    def test_a_list_that_does_not_download_holds_its_month(self):
        del self.pdfs[26775]
        recs, hold, status = self._fetch()
        self.assertEqual(hold.call_args[1]['key'], 'doc:26775')
        self.assertEqual(status.call_args[0][:2], (dp.HVL_GROUP, 'error'))
        self.assertTrue(recs)

    def test_too_few_lists_raise(self):
        self.lists = {k: v for k, v in LISTS.items() if k in (26775, 26776)}
        with mock.patch.object(dp, '_hvl_get', side_effect=self._get), \
                mock.patch.object(dp, '_past_deadline', return_value=False):
            with self.assertRaises(RuntimeError):
                dp.fetch_huntsville(since_date='2026-01-01')


if __name__ == '__main__':
    unittest.main()
