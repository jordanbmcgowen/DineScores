"""Tests for the Town of Prosper, TX monthly Development Services reports. No
network and no saved file: the report table is built here as a small PDF
drawn the way the town's reports are (Calibri as a Type0 font with its own
widths, each cell placed by Tm and drawn with TJ, the rows between thin
filled rules, a Calibri ligature with no ToUnicode entry), with made-up
places. The town's reports name staff in their permit pages; none is kept."""
import os
import sys
import unittest
from unittest import mock

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
import dinescores_pipeline as dp  # noqa: E402

TI = chr(415)               # Calibri's 'ti' ligature glyph: a CID with no ToUnicode entry


def _hex(text):
    return b'<' + ''.join('%04X' % ord(c) for c in text).encode('ascii') + b'>'


def _tj(items):
    """A TJ array: strings as two-byte CIDs (the character's code), numbers
    as kerning in thousandths of an em."""
    return b'[' + b' '.join(_hex(i) if isinstance(i, str) else b'%d' % i for i in items) + b'] TJ'


def _report_pdf(pages):
    """A report. pages: [(cells, rules)], cells [(x, y, size, text or TJ
    items)], rules [y] drawn as 0.5-point rects 720 points long."""
    cmap = (b'/CIDInit /ProcSet findresource begin 12 dict begin begincmap\n'
            b'1 begincodespacerange <0000> <FFFF> endcodespacerange\n'
            b'1 beginbfrange <0020> <007E> <0020> endbfrange\n'
            b'endcmap CMapName currentdict /CMap defineresource pop end end')
    objs = [
        (1, b'<< /Type /Catalog /Pages 2 0 R >>'),
        (2, b'<< /Type /Pages /Kids [%s] /Count %d >>'
            % (b' '.join(b'%d 0 R' % (10 + 2 * i) for i in range(len(pages))), len(pages))),
        (5, b'<< /Type /Font /Subtype /Type0 /BaseFont /ABCDEF+Calibri /Encoding /Identity-H '
            b'/DescendantFonts [6 0 R] /ToUnicode 7 0 R >>'),
        (6, b'<< /Type /Font /Subtype /CIDFontType2 /BaseFont /ABCDEF+Calibri /DW 500 '
            b'/W [32 [226] 65 90 600 415 [520]] >>'),
        (7, b'<< /Length %d >>\nstream\n%s\nendstream' % (len(cmap), cmap)),
    ]
    for i, (cells, rules) in enumerate(pages):
        content = b''.join(b'30 %.2f 720 0.5 re f\n' % y for y in rules)
        for x, y, size, text in cells:
            items = [text] if isinstance(text, str) else text
            content += b'BT\n/F1 %g Tf\n1 0 0 1 %.2f %.2f Tm\n%s\nET\n' % (size, x, y, _tj(items))
        objs.append((10 + 2 * i, b'<< /Type /Page /Parent 2 0 R /MediaBox [0 0 792 612] /Contents %d 0 R '
                                 b'/Resources << /Font << /F1 5 0 R >> >> >>' % (11 + 2 * i)))
        objs.append((11 + 2 * i, b'<< /Length %d >>\nstream\n%s\nendstream' % (len(content), content)))
    out = b'%PDF-1.7\n'
    for num, obj in objs:
        out += b'%d 0 obj\n%s\nendobj\n' % (num, obj)
    return out + b'trailer\n<< /Root 1 0 R >>\n%%EOF\n'


# Columns: name x 30, type x 230, address x 330, score x 500, pass/fail x 680
HEADER = [
    (30, 700, 10, 'Business'), (75, 700, 10, 'Name'),          # two runs, one phrase
    (230, 700, 10, 'Business Type'),
    (330, 700, 10, 'Address / Event Name'),
    (500, 700, 10, 'Inspection'), (500, 690, 10, 'Score'),
    (680, 700, 10, 'Pass/Fail'),
]
RULES = [682, 655, 628, 601, 574, 547]


def _row(y, name, kind, addr, score, pf):
    return [(30, y, 9, name), (230, y, 9, kind), (330, y, 9, addr), (500, y, 9, score), (680, y, 9, pf)]


TABLE = (
    HEADER
    + _row(670, 'Nau' + TI + 'cal Grill', 'Restaurant', '5720 W. University Drive. Unit: 10', '92', 'Pass')
    + [(30, 641, 9, 'Mana Grill'), (230, 641, 9, 'Restaurant'), (330, 641, 9, '1191 Gates PKWY STE#300'),
       (500, 645, 9, 'Complaint In-'), (500, 637, 9, 'spection/Closure'), (680, 641, 9, 'Fail')]
    + [(30, 619, 9, 'Mi Luna Great Tex-'), (30, 611, 9, 'Mex'), (230, 615, 9, 'Restaurant'),
       (330, 615, 9, '850 S Preston Rd #60'), (500, 615, 9, '81'), (680, 615, 9, 'Pass')]
    + [(30, 588, 9, ['Richland High School:', -200, 'Union Coffee']), (230, 588, 9, 'School'),
       (330, 588, 9, '1001 South Coit Road'), (500, 588, 9, ['10', -20, '0']), (680, 588, 9, 'Pass')]
    + _row(561, 'Town Pool', 'Pool', '100 Lakewood Dr', 'Pool Inspection', 'Pass')
    + [(30, 530, 8, 'Note: A score is not assessed for pool inspections.'),
       (30, 520, 8, 'Routine inspections are scored 0-100.'),
       (380, 20, 8, 'Page 2')]
)
PERMITS = [(30, 700, 10, 'Building Permits Issued'), (30, 680, 10, 'Permit Number 2026-0001')]


class ReportTableTest(unittest.TestCase):
    def test_rows_read_from_the_table(self):
        rows, unread = dp._prs_rows(_report_pdf([(PERMITS, []), (TABLE, RULES)]))
        self.assertEqual(unread, [])
        self.assertEqual([r['name'] for r in rows], [
            'Nautical Grill', 'Mana Grill', 'Mi Luna Great Tex-Mex', 'Richland High School: Union Coffee',
            'Town Pool'])
        self.assertEqual(rows[0], {'name': 'Nautical Grill', 'type': 'Restaurant',
                                   'addr': '5720 W. University Drive. Unit: 10', 'score': '92', 'pf': 'Pass'})
        self.assertEqual(rows[1]['score'], 'Complaint Inspection/Closure')
        self.assertEqual(rows[3]['score'], '100')
        self.assertEqual(rows[4]['type'], 'Pool')

    def test_a_run_in_no_row_leaves_the_report_unread(self):
        stray = TABLE + [(30, 685, 9, 'Loose text')]
        rows, unread = dp._prs_rows(_report_pdf([(stray, RULES)]))
        self.assertIn(('in no row', 'Loose text', -685.0), unread)

    def test_a_continued_page_with_the_address_header_on_two_lines(self):
        head = [c for c in HEADER if c[3] != 'Address / Event Name']
        head += [(330, 709, 10, 'Address / Event'), (330, 690, 10, 'Name')]     # 2021's continued pages
        cells = head + [c for c in TABLE if c not in HEADER]
        rows, unread = dp._prs_rows(_report_pdf([(cells, RULES)]))
        self.assertEqual(unread, [])
        self.assertEqual(rows[0]['addr'], '5720 W. University Drive. Unit: 10')
        self.assertEqual(len(rows), 5)

    def test_a_table_with_no_score_header_is_unread(self):
        cells = [c for c in TABLE if c[3] not in ('Inspection', 'Score')]
        rows, unread = dp._prs_rows(_report_pdf([(cells, RULES)]))
        self.assertEqual(rows, [])
        self.assertEqual(unread, [('no header', 10)])

    def test_type0_widths(self):
        objs = dp._sgl_objects(_report_pdf([(TABLE, RULES)]))
        widths = dp._pdf_cid_widths(objs, objs[5])
        self.assertEqual(widths[None], 500.0)
        self.assertEqual(widths[32], 226.0)
        self.assertEqual(widths[ord('A')], 600.0)
        self.assertEqual(widths[ord('Z')], 600.0)
        self.assertEqual(widths[415], 520.0)
        self.assertNotIn(ord('a'), widths)
        self.assertEqual(dp._sgl_font_widths(objs, objs[5]), {})    # Sugar Land's callers: unchanged


class ArchiveTest(unittest.TestCase):
    PAGE = ('<a href="/Archive.aspx?ADID=371">Development Services Report June 2023</a>'
            '<a href="Archive.aspx?ADID=372">Development Services Monthly Report - July 2023</a>'
            '<a href="https://www.prospertx.gov/Archive.aspx?ADID=380">Development Services Monthly Report '
            '<span>August</span> 2023</a>'
            '<a href="/Archive.aspx?ADID=379">Development Services Monthly Report August 2023</a>'
            '<a href="/Archive.aspx?ADID=500">Monthly Development Report May 2024</a>'
            '<a href="/Archive.aspx?ADID=501">Planning &amp; Zoning Minutes May 2024</a>')

    def test_reports_by_month(self):
        self.assertEqual(dp._prs_reports(self.PAGE), [
            ('2023-06', 371, 'https://prospertx.gov/Archive.aspx?ADID=371'),
            ('2023-07', 372, 'https://prospertx.gov/Archive.aspx?ADID=372'),
            ('2023-08', 380, 'https://prospertx.gov/Archive.aspx?ADID=380'),   # the newest upload
            ('2024-05', 500, 'https://prospertx.gov/Archive.aspx?ADID=500'),
        ])


class CellTest(unittest.TestCase):
    def test_lines_and_hyphens(self):
        def run(row, col, text):
            return (row, col, text, col + 5 * len(text))
        self.assertEqual(dp._prs_cell([run(-645, 500, 'Complaint In-'), run(-637, 500, 'spection')]),
                         'Complaint Inspection')
        self.assertEqual(dp._prs_cell([run(-619, 30, 'Great Tex-'), run(-611, 30, 'Mex')]), 'Great Tex-Mex')
        self.assertEqual(dp._prs_cell([run(-600, 30, 'Union Coﬀee')]), 'Union Coffee')
        self.assertEqual(dp._prs_cell([run(-600, 30, 'Pre‐Opening')]), 'Pre-Opening')
        # runs that touch are one word, runs apart a space
        self.assertEqual(dp._prs_cell([(-600, 30, 'Comp', 50), (-600, 50.5, 'liant', 70),
                                       (-600, 75, 'Grill', 95)]), 'Compliant Grill')


class NameTest(unittest.TestCase):
    def test_schools(self):
        cases = {
            'Prosper HS - Main Kitchen': ('Prosper High School', 'Main Kitchen', ''),
            'Richland High School: Union Coffee': ('Richland High School', 'Union Coffee', ''),
            'Prosper ISD- Rucker Elem': ('Rucker Elementary School', '', ''),
            'Walnut Grove High School Greens to Grains': ('Walnut Grove High School', 'Greens to Grains', ''),
            'Prosper High School - Main Kitch-': ('Prosper High School', 'Main Kitchen', ''),
            'Rogers Middle School': ('Rogers Middle School', '', ''),
        }
        for raw, want in cases.items():
            self.assertEqual(dp._prs_name(raw, 'school'), want, raw)
        self.assertIsNone(dp._prs_name('Prosper HS Concession Stand', 'school')[0])
        self.assertIsNone(dp._prs_name('Cafeteria', 'school')[0])

    def test_stores_brands_and_departments(self):
        cases = {
            'Target: Starbucks': 'Starbucks',
            'HEB: Tokyo Gardens Catering': 'Tokyo Gardens Catering',
            "Dunkin' Donuts - Walmart": "Dunkin'",
            'Chick -Fil -A': 'Chick-Fil-A',
            'Wal-Mart Stores Texas, LLC #5288': 'Walmart',
            '7 ELEVEN INC/Laredo Taco': 'Laredo Taco',
        }
        for raw, want in cases.items():
            self.assertEqual(dp._prs_name(raw, None), (want, '', ''), raw)
        self.assertEqual(dp._prs_name('Fourteen Eighteen Coffeehouse: Bakery', None),
                         ('Fourteen Eighteen Coffeehouse', 'Bakery', ''))
        self.assertEqual(dp._prs_name('Kroger: Deli', None), ('Kroger', 'Deli', ''))

    def test_left_out_by_name(self):
        for raw in ('Prosper Liquor', 'Pop Shelf', 'Holiday Inn Express', 'Bluebonnet Wine and Spirits'):
            self.assertIsNone(dp._prs_name(raw, None)[0], raw)
        self.assertEqual(dp._prs_name('Kindercare of Prosper', 'childcare'), ('Kindercare of Prosper', '', ''))


class StreetTypeEventTest(unittest.TestCase):
    def test_streets(self):
        cases = {
            '5720 W. University Drive. Unit: 10': '5720 W University Dr Ste 10',
            '1191 Gates PKWY STE#300': '1191 Gates Pkwy Ste 300',
            '850 S Preston Rd #60': '850 S Preston Rd Ste 60',
            '1001 South Coit Road': '1001 S Coit Rd',
        }
        for raw, want in cases.items():
            self.assertEqual(dp._prs_street(raw), want, raw)
        self.assertEqual(dp._prs_street_word('1001 S Coit Rd'), 'coit')
        self.assertEqual(dp._prs_street_word('800 Somerville'), 'somerville')

    def test_types(self):
        self.assertEqual(dp._prs_type('Restaurant / School'), 'restaurant/school')
        self.assertEqual(dp._prs_type('Grocery Stroe'), 'grocery store')
        self.assertEqual(dp.PRS_SHIP_TYPES.get(dp._prs_type('Daycare')), 'childcare')
        self.assertNotIn(dp._prs_type('Pool'), dp.PRS_SHIP_TYPES)

    def test_events(self):
        cases = [
            ('98', 'Pass', ('score', 98, False)),
            ('66/Temporary Closure', 'Fail', ('score', 66, True)),
            ('90', 'Fail (Restaurant Closure)', ('score', 90, True)),
            ('2nd Follow-Up', 'Pass', ('clear', None, False)),
            ('Final Inspection', 'Pass', ('clear', None, False)),
            ('Complaint Inspection/Closure', 'Fail', ('closure', None, True)),
            ('Follow Up/Re-Opened', 'Pass', ('reopen', None, False)),
            ('Follow Up', 'Pass (Restaurant Re-Opened)', ('reopen', None, False)),
        ]
        for score, pf, want in cases:
            self.assertEqual(dp._prs_event({'score': score, 'pf': pf}), want, score)
        for score, pf in (('Follow Up/Remained Closed', 'Fail'), ('Imminent Health Hazard (Fire)', 'Fail'),
                          ('Electrical Fire/ Closure', 'Fail'), ('Pre-Opening', 'Pass'),
                          ('Complaint Inspection', 'Pass'), ('Follow Up', 'Fail')):
            self.assertIsNone(dp._prs_event({'score': score, 'pf': pf})[0], score)

    def test_same_place(self):
        st = '1050 W University Dr'
        self.assertTrue(dp._prs_same_place('Crumbl', 'Crumbl Cookies', st, st))
        self.assertFalse(dp._prs_same_place('Crumbl', 'Crumbl Cookies', st, '1060 W University Dr'))
        self.assertTrue(dp._prs_same_place('Kindercare of Prosper', 'Prosper Kinder Care'))
        self.assertTrue(dp._prs_same_place('H-E-B', 'H-E-B'))
        self.assertFalse(dp._prs_same_place('Taco Bell', 'Taco Casa', st, st))
        self.assertFalse(dp._prs_same_place('Sub', 'Subway', st, st))     # too short to be a start
        self.assertTrue(dp._prs_same_place('Tiff Treats', "Tiff's Treats Dallas II", st, st))
        self.assertTrue(dp._prs_same_place('Chic Fil A', 'Chick-Fil-A at Gates of Prosper', st, st))
        self.assertTrue(dp._prs_same_place("Chili's Grill & Bar", 'Chili\u2019s Bar & Grill', st, st))
        self.assertTrue(dp._prs_same_place('Lupe Napolis Italian Kitchen', "Lupe's Napoli Italian Kitchen", st, st))
        self.assertFalse(dp._prs_same_place('Chic Fil A', 'Chick-Fil-A at Gates of Prosper', st, '1060 W University Dr'))
        self.assertFalse(dp._prs_same_place('Kung Fu Tea', 'Kung Fu Sushi', st, st))


def _r(name, kind, addr, score, pf):
    return {'name': name, 'type': kind, 'addr': addr, 'score': score, 'pf': pf}


MONTHS = {
    '2026-01': [_r('Tex Grill', 'Restaurant', '1050 W. University Drive', '92', 'Pass'),
                _r('Prosper ISD- Rucker Elem', 'School', '1001 S. Coit Road', '100', 'Pass'),
                _r('Folsom Elementary', 'School', '1001 Somerville', '98', 'Pass'),
                _r('Town Pool', 'Pool', '100 Lakewood Dr', 'Pool Inspection', 'Pass')],
    '2026-02': [_r('Tex Grill', 'Restaurant', '1050 W University Dr', '66/Temporary Closure', 'Fail'),
                _r('Rucker Elementary: Cafeteria', 'School', '1001 South Coit Rd', '97', 'Pass'),
                _r('Prosper HS Concession Stand', 'School', '301 Eagle Dr', '95', 'Pass')],
    '2026-03': [_r('Tex Grill', 'Restaurant', '1050 W. University Drive', 'Follow Up', 'Pass'),
                _r('Crumbl Cookies', 'Bakery', '850 S Preston Rd #60', '95', 'Pass'),
                _r('Quick Stop', 'Convenience Store', 'Preston Rd', '90', 'Pass')],
    '2026-04': [_r('Tex Grill', 'Restaurant', '1050 W. University Drive', 'Imminent Health Hazard (Fire)', 'Fail'),
                _r('Crumbl', 'Bakery', '850 S. Preston Road Suite 60', '99', 'Pass')],
    '2026-05': [_r('Mana Grill', 'Restaurant', '1191 Gates PKWY STE#300', 'Complaint Inspection/Closure', 'Fail'),
                _r('Tex Grill', 'Restaurant', '1050 W. University Drive', '96', 'Pass')],
}
MONTHS['2026-06'] = list(MONTHS['2026-05'])            # June reprints May
DOCS = {month: 600 + i for i, month in enumerate(sorted(MONTHS))}
ARCHIVE = ''.join(f'<a href="/Archive.aspx?ADID={doc}">Development Services Monthly Report '
                  f'{dp.PRS_MONTHS[int(month[5:]) - 1].title()} {month[:4]}</a>'
                  for month, doc in DOCS.items())


class FetchTest(unittest.TestCase):
    def _fetch(self, since_date=None, unread_month=None):
        by_pdf = {b'%PDF-' + str(DOCS[m]).encode(): rows for m, rows in MONTHS.items()}

        def get(_session, url, binary=False):
            if url == dp.PRS_ARCHIVE:
                return ARCHIVE
            return b'%PDF-' + url.rsplit('=', 1)[1].encode()

        def rows(pdf):
            month = next(m for m, d in DOCS.items() if pdf == b'%PDF-' + str(d).encode())
            if month == unread_month:
                return [], [('no header', 10)]
            return [dict(r) for r in by_pdf[pdf]], []
        self.holds, self.status = [], []
        with mock.patch.object(dp, '_prs_get', side_effect=get), \
                mock.patch.object(dp, '_prs_rows', side_effect=rows), \
                mock.patch.object(dp, 'PRS_MIN_REPORTS', 3), \
                mock.patch.object(dp, '_note_source_lag'), \
                mock.patch.object(dp, '_hold_freshness', side_effect=lambda *a, **k: self.holds.append((a, k))), \
                mock.patch.object(dp, '_set_group_status', side_effect=lambda *a: self.status.append(a)):
            return dp.fetch_prosper(since_date=since_date)

    def test_whole_history(self):
        recs = self._fetch()
        self.assertEqual(self.status, [])
        by_name = {}
        for r in recs:
            by_name.setdefault(r['name'], []).append(r)
        self.assertEqual(sorted(by_name), ['Crumbl', 'Folsom Elementary School', 'Mana Grill',
                                           'Rucker Elementary School', 'Tex Grill'])
        for r in recs:
            self.assertEqual((r['city'], r['state'], r['zip'], r['metro']), ('Prosper', 'TX', '', 'DFW'))
            self.assertEqual(r['source'], dp.PRS_SOURCE)
            self.assertTrue(r['source_url'].startswith('https://prospertx.gov/Archive.aspx?ADID='))
        tex = by_name['Tex Grill']
        self.assertEqual([(r['inspection_date'], r['risk_score'], r['results']) for r in tex], [
            ('2026-01-31', 92, 'Pass'), ('2026-02-28', 65, 'Closure'),
            ('2026-03-31', None, 'Cleared to reopen'), ('2026-05-31', 96, 'Pass')])   # no fire row
        self.assertEqual(tex[1]['original_score'], 66)
        self.assertEqual(tex[2]['followup_status'], dp.REOPENING_STATUS)
        self.assertEqual(len({r['address'] for r in tex}), 1)
        rucker = by_name['Rucker Elementary School']
        self.assertEqual([r['inspection_type'] for r in rucker], ['Routine', 'Routine (Cafeteria)'])
        self.assertEqual({r['facility_kind'] for r in rucker}, {'school'})
        self.assertEqual(rucker[0]['address'], rucker[1]['address'])
        self.assertNotEqual(by_name['Folsom Elementary School'][0]['address'], rucker[0]['address'])
        crumbl = by_name['Crumbl']
        self.assertEqual([(r['inspection_date'], r['risk_score']) for r in crumbl],
                         [('2026-03-31', 95), ('2026-04-30', 99)])
        self.assertEqual({r['address'] for r in crumbl}, {'850 S Preston Rd Ste 60'})
        mana = by_name['Mana Grill']
        self.assertEqual(len(mana), 1)                          # June's reprint is skipped
        self.assertEqual((mana[0]['risk_score'], mana[0]['original_score'], mana[0]['inspection_type']),
                         (65, None, 'Complaint'))
        self.assertTrue(mana[0]['source_id'].endswith('_closure'))
        self.assertEqual(len({r['source_id'] for r in recs}), len(recs))

    def test_window_reads_the_month_before(self):
        recs = self._fetch(since_date='2026-03-01')
        tex = [r for r in recs if r['name'] == 'Tex Grill']
        # February's closure is read for the reopening, not shipped
        self.assertEqual([(r['inspection_date'], r['results']) for r in tex],
                         [('2026-03-31', 'Cleared to reopen'), ('2026-05-31', 'Pass')])
        self.assertTrue(all(r['inspection_date'] >= '2026-03-01' for r in recs))

    def test_an_unread_report_holds_its_month(self):
        recs = self._fetch(unread_month='2026-03')
        self.assertEqual([a for a, _k in self.holds], [(dp.PRS_SOURCE, '2026-03-31')])
        self.assertEqual(self.holds[0][1]['key'], f"doc:{DOCS['2026-03']}")
        self.assertEqual(self.status, [(dp.PRS_GROUP, 'error', '1 monthly reports unread')])
        self.assertFalse(any(r['inspection_date'] == '2026-03-31' for r in recs))


if __name__ == '__main__':
    unittest.main()
