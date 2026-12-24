"""Tests for Spokane County, WA (the Health District's yearly report file).
No network and no saved file: each report is built here as a small PDF drawn
the way the district's is (one BT block a run at its own Tm, two-byte glyph
codes that are the ASCII code less 29, the page drawn top down), with made-up
places at made-up addresses."""
import os
import sys
import unittest
from datetime import datetime, timedelta

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
import dinescores_pipeline as dp  # noqa: E402
import jev_reader  # noqa: E402


def _glyphs(text):
    out = ''
    for ch in text:
        code = ord(ch) - 29 if ord(ch) < 127 else ord(ch.encode('mac_roman')) - 30
        out += '<%04X>' % code
    return out.encode()


def _run(x, y, text, size=10.3803, font=b'F2'):
    return (b'q\n0.000000 0.000000 0.000000 rg\nBT\n0 Tr\n/%s %f Tf\n1 0 0.000000 -1 %f %f Tm\n[%s] TJ\nET\nQ\n'
            % (font, size, x, y, _glyphs(text)))


def _page(rows, first=False, period='12/31/2024to 1/15/2026', printed='1/21/2026'):
    """One page: rows are ('fac', name, address) | ('visit', 'MM/DD/YYYY',
    type) | ('item', 'NN', title), 17 units apart under the column heads."""
    c = b''
    y = 49.3
    if first:
        c += _run(277.0, 94.9, period, size=20.9203)
        y = 181.9
    c += _run(96.2, y + 0.1, 'Facility', font=b'F1') + _run(415.0, y, 'Address', font=b'F1')
    for row in rows:
        y += 17.0
        if row[0] == 'fac':
            address = row[2]
            c += _run(94.7, y + 0.7, row[1], font=b'F1')
            if isinstance(address, (list, tuple)):          # an address drawn in pieces
                x = 415.0
                for piece in address:
                    c += _run(x, y, piece, font=b'F1')
                    x += 6.0 * len(piece)
            else:
                c += _run(415.0, y, address, font=b'F1')
        elif row[0] == 'visit':
            mm, dd, yyyy = row[1].split('/')
            c += (_run(94.7, y, 'Inspection Date: ' + mm) + _run(184.2, y, '/') + _run(187.0, y, dd)
                  + _run(198.6, y, '/') + _run(201.4, y, yyyy) + _run(240.0, y + 0.8, row[2]))
            y += 14.6
            c += _run(101.4, y, 'Violations')
        else:
            y -= 5.5
            c += _run(107.2, y, row[1]) + _run(149.9, y, row[2])
    c += _run(565.9, 1012.0, 'Report Date:  ', size=8.30424) + _run(617.9, 1012.0, printed, size=8.30424)
    return c


def _pdf(pages, **kw):
    objs = [(1, b'<< /Type /Catalog /Pages 2 0 R >>')]
    kids = []
    for i, rows in enumerate(pages):
        content = _page(rows, first=(i == 0), **kw)
        pn, cn = 10 + 2 * i, 11 + 2 * i
        kids.append(b'%d 0 R' % pn)
        objs.append((pn, b'<</Contents[%d 0 R]/MediaBox[0.0 0.0 612.0 792.0]/Parent 2 0 R/Rotate 0/Type/Page>>' % cn))
        objs.append((cn, b'<< /Length %d >>\nstream\n%s\nendstream' % (len(content), content)))
    objs.append((2, b'<< /Type /Pages /Kids [%s] /Count %d >>' % (b' '.join(kids), len(kids))))
    out = b'%PDF-1.7\n'
    for num, obj in objs:
        out += b'%d 0 obj\n%s\nendobj\n' % (num, obj)
    return out + b'trailer\n<< /Root 1 0 R >>\n%%EOF\n'


COLD = 'Proper cold holding temperatures (5pts. if 42 degrees F to 45 degrees F)'
LABEL = 'Food properly labeled; proper date marking'
PIC = 'PIC present, demonstrates knowledge and performs duties to maintain AMC; certified manager on staff'
WARE = 'Warewashing facilities properly installed, maintained, used; sanitizer concentration; test strips av'

REPORT = [
    [('fac', 'ALDER STREET GRILL', '101 N Alder ST'),
     ('visit', '07/14/2025', 'ROUTINE INSPECTION'), ('item', '01', PIC), ('item', '21', COLD), ('item', '31', LABEL),
     ('fac', 'Birch Cafe LLC dba Birch & Bean', ['221 W ', '1', 'st AVE #D']),
     ('visit', '03/05/2025', 'ROUTINE INSPECTION'),
     ('visit', '08/06/2025', 'ROUTINE INSPECTION'), ('item', '06', 'Adequate handwashing facilities')],
    [('item', '41', WARE),
     ('fac', 'Cedar Sushi', '9000 E Sprague AVE 120'),
     ('visit', '05/01/2025', 'ROUTINE INSPECTION'), ('item', '17', 'Proper hot holding temperatures  (5pts. if 130'
                                                                 '  degrees F to 134 degrees F)'),
     ('item', '16', 'Proper cooling procedures'),
     ('visit', '05/15/2025', '1ST RE-INSPECTION'),
     ('visit', '06/02/2025', 'PRE OPERATIONAL'),
     ('fac', 'Dogwood Food Truck', '50 S Dogwood RD'),
     ('visit', '04/04/2025', 'ROUTINE INSPECTION'),
     ('fac', 'Elm Diner', '700 E Elm ST'),
     ('visit', '09/09/2025', 'ROUTINE INSPECTION'), ('item', '32', 'Insects, rodents, animals not present; entrance'
                                                                 ' controlled'),
     ('item', '45', 'Sewage, wastewater properly disposed'),
     ('visit', '09/23/2025', 'FOLLOW-UP INSPECTION'), ('item', '32', 'Insects, rodents, animals not present; '
                                                                   'entrance controlled'),
     ('fac', 'Fir Pizza', '12 N Nowhere LN'),
     ('visit', '10/10/2025', 'ROUTINE INSPECTION'),
     ('fac', 'Grove Elementary School', '300 W Grove ST'),
     ('visit', '11/11/2025', 'ROUTINE INSPECTION')],
]
PLACES = {
    '101 N ALDER ST': ('Spokane', '99201', 47.66, -117.42),
    '221 W 1ST AVE': ('Spokane', '99201', 47.655, -117.415),
    '9000 E SPRAGUE AVE': ('Spokane Valley', '99212', 47.657, -117.28),
    '50 S DOGWOOD RD': ('Spokane Valley', '99216', 47.65, -117.2),
    '700 E ELM ST': ('Cheney', '99004', 47.49, -117.57),
    '12 N NOWHERE LN': None,
    '300 W GROVE ST': ('Deer Park', '99006', 60.0, -117.47),          # a point outside the county
}


class GlyphTest(unittest.TestCase):
    def test_codes_are_ascii_less_29_and_mac_roman_past_it(self):
        self.assertEqual(dp._spk_char(ord('F') - 29), 'F')
        self.assertEqual(dp._spk_char(ord(' ') - 29), ' ')
        self.assertEqual(dp._spk_char(101), '\u00c9')                   # 'CAF\u00c9'
        self.assertEqual(dp._spk_char(60000), '')


class ReportTest(unittest.TestCase):
    def setUp(self):
        self.facs, self.meta = dp._spk_report(_pdf(REPORT))

    def test_period_and_printed_day(self):
        self.assertEqual(self.meta, {'printed': '2026-01-21', 'from': '2024-12-31', 'to': '2026-01-15', 'unread': 0})

    def test_facilities_and_addresses_drawn_in_pieces(self):
        self.assertEqual([f['name'] for f in self.facs],
                         ['ALDER STREET GRILL', 'Birch Cafe LLC dba Birch & Bean', 'Cedar Sushi', 'Dogwood Food Truck',
                          'Elm Diner', 'Fir Pizza', 'Grove Elementary School'])
        self.assertEqual(self.facs[1]['address'], '221 W 1st AVE #D')

    def test_visits_items_and_a_page_break_inside_a_visit(self):
        alder = self.facs[0]['visits']
        self.assertEqual([(v['date'], v['type']) for v in alder], [('2025-07-14', 'ROUTINE INSPECTION')])
        self.assertEqual([n for n, _ in alder[0]['items']], [1, 21, 31])
        birch = self.facs[1]['visits']
        self.assertEqual([v['date'] for v in birch], ['2025-03-05', '2025-08-06'])
        self.assertEqual(birch[0]['items'], [])
        self.assertEqual([n for n, _ in birch[1]['items']], [6, 41])       # item 41 is on the next page

    def test_text_for_the_audit_lists_visits_newest_first(self):
        text = dp._spk_text(_pdf(REPORT))
        self.assertIn('Facility: Birch Cafe LLC dba Birch & Bean\nAddress: 221 W 1st AVE #D\n'
                      'Inspection Date: 08/06/2025 ROUTINE INSPECTION\nViolations\n06 Adequate handwashing facilities',
                      text)
        self.assertLess(text.index('Inspection Date: 08/06/2025'), text.index('Inspection Date: 03/05/2025'))
        self.assertIn('41 ' + dp.SPK_TITLES[41], text)                    # cut at 100 characters in the file
        self.assertIn('21 ' + COLD, text)                                 # the rest as printed
        self.assertEqual(dp._spk_text(b'%PDF-1.4\n1 0 obj\n<< /Type /Catalog >>\nendobj\n'), '')


class PlaceTest(unittest.TestCase):
    def test_street_without_its_unit(self):
        for raw, street in (('1014 N Pines RD 120', '1014 N Pines RD'), ('221 W 1st AVE #D', '221 W 1st AVE'),
                            ('122 S Monroe  A', '122 S Monroe'), ('10198 W Highway 2', '10198 W Highway 2'),
                            ('10925 N Newport HWY 1', '10925 N Newport HWY'), ('10408  US-2  1', '10408 US-2'),
                            ('1005 S MAIN', '1005 S MAIN'), ('21651 E Country Vista DR A', '21651 E Country Vista DR')):
            self.assertEqual(dp._spk_street(raw)[0], street, raw)
        self.assertEqual(dp._spk_street('122 S Monroe  A')[1], '122 S Monroe A')
        self.assertEqual(dp._spk_key('221 W 1st AVE #D'), '221 W 1ST AVE')

    def test_names(self):
        self.assertEqual(dp._spk_name('Birch Cafe LLC dba Birch & Bean'), 'Birch & Bean')
        self.assertEqual(dp._spk_name('ALDER STREET GRILL, INC.'), 'Alder Street Grill')
        self.assertEqual(dp._spk_name('PIGGY MART (THE)'), 'The Piggy Mart')
        self.assertEqual(dp._spk_name('EWU PANDA EXPRESS'), 'EWU Panda Express')
        self.assertEqual(dp._spk_name('Cedar Sushi'), 'Cedar Sushi')

    def test_what_a_name_leaves_out(self):
        def out(n):
            return dp._spk_name_out(n, dp._spk_name(n))
        self.assertTrue(out('Dogwood Food Truck'))
        self.assertTrue(out('SPOKANE ARENA #203'))
        self.assertTrue(out('West Valley High School - Indoor Concession'))
        self.assertTrue(out('Compassion Catering'))
        self.assertTrue(out('WALGREENS #5818'))
        self.assertTrue(out('SPOKANE COUNTY JAIL'))
        self.assertEqual(out("BOBBY'S CAF\u00c9 & CATERING"), '')
        self.assertEqual(out("DURKIN'S LIQUOR BAR"), '')
        self.assertEqual(out('Elm Diner'), '')
        self.assertEqual(out('Grove Elementary School'), '')


class LinesTest(unittest.TestCase):
    def test_titles(self):
        self.assertEqual(dp._spk_title(21, COLD), ('Proper cold holding temperatures', True))
        self.assertEqual(dp._spk_title(41, WARE)[0], dp.SPK_TITLES[41])                 # cut at 100 characters
        self.assertEqual(dp._spk_title(1, PIC), (PIC, True))                            # as the form prints it
        self.assertEqual(dp._spk_title(32, 'Insects, rodents, animals not present; entrance controlled')[0],
                         'Insects, rodents, and animals not present')
        self.assertEqual(dp._spk_title(45, 'Sewage, wastewater properly disposed')[0], 'Wastewater properly disposed')
        # the form numbers another item here: its own words ship, and the reader says so
        self.assertEqual(dp._spk_title(6, 'Something else entirely'), ('Something else entirely', False))

    def test_no_title_reads_as_a_pest_or_sewage_finding(self):
        for n, title in dp.SPK_TITLES.items():
            self.assertFalse(dp.has_active_pest_or_sewage(f'{n:02d}: {title}'), title)
        self.assertEqual(len(dp.SPK_TITLES), 50)
        self.assertEqual(len(dp.SPK_POINTS), 50)

    def test_points_are_washingtons_each_item_once(self):
        stats = dp.collections_Counter()
        lines, points = dp._spk_lines_of([(21, COLD), (31, LABEL), (21, COLD)], stats)
        self.assertEqual(points, 15)
        self.assertEqual([v[1] for v in lines], ['priority', 'core'])
        self.assertEqual(lines[0][2], '21: Proper cold holding temperatures')
        self.assertEqual(dp._spk_lines_of([(17, 'Proper hot holding temperatures'), (16, 'Proper cooling procedures')],
                                          stats)[1], 50)
        # the form's values, as King County's open data carries them
        self.assertEqual({n: dp.SPK_POINTS[n] for n in (1, 3, 6, 7, 13, 16, 20, 21, 27, 30, 32, 45, 48, 50)},
                         {1: 5, 3: 25, 6: 10, 7: 15, 13: 15, 16: 25, 20: 15, 21: 10, 27: 10, 30: 3, 32: 5, 45: 5,
                          48: 2, 50: 2})

    def test_the_score_is_never_recomputed(self):
        self.assertIn(dp.SPK_SOURCE, jev_reader.SOURCE_TIER_SOURCES)


class FetchTest(unittest.TestCase):
    def setUp(self):
        self._saved = (dict(dp._GROUP_NOTES), dict(dp._GROUP_STATUS), dp._FRESHNESS, dict(dp._SPK_PLACES),
                       dp.SPK_MIN_FACILITIES, dp.SPK_MIN_VISITS, dp.log.level)
        dp._GROUP_NOTES.clear()
        dp._GROUP_STATUS.clear()
        dp._SPK_PLACES.clear()
        dp._SPK_PLACES.update(PLACES)
        dp.SPK_MIN_FACILITIES, dp.SPK_MIN_VISITS = 3, 3
        dp._FRESHNESS = {'sources': {}, 'groups': {}}
        dp.log.setLevel('ERROR')

    def tearDown(self):
        dp._GROUP_NOTES.clear(); dp._GROUP_NOTES.update(self._saved[0])
        dp._GROUP_STATUS.clear(); dp._GROUP_STATUS.update(self._saved[1])
        dp._FRESHNESS = self._saved[2]
        dp._SPK_PLACES.clear(); dp._SPK_PLACES.update(self._saved[3])
        dp.SPK_MIN_FACILITIES, dp.SPK_MIN_VISITS = self._saved[4], self._saved[5]
        dp.log.setLevel(self._saved[6])

    def load(self, **kw):
        kw.setdefault('since_date', '2024-12-31')
        return dp.fetch_spokane(pdf=_pdf(REPORT), **kw)

    def test_a_load_ships_routine_visits_graded(self):
        recs = self.load()
        by = {(r['name'], r['inspection_date']): r for r in recs}
        alder = by[('Alder Street Grill', '2025-07-14')]
        self.assertEqual(alder['risk_score'], 80)                        # 5 + 10 + 5
        self.assertIsNone(alder['original_score'])
        self.assertEqual((alder['city'], alder['zip'], alder['state'], alder['metro']),
                         ('Spokane', '99201', 'WA', 'Spokane'))
        self.assertEqual(alder['address'], '101 N Alder St')
        self.assertEqual((alder['latitude'], alder['longitude']), (47.66, -117.42))
        self.assertEqual([v[2][:3] for v in alder['violations']], ['01:', '21:', '31:'])
        self.assertEqual(alder['source_url'], dp.SPK_PAGE)
        self.assertEqual(alder['results'], "3 items cited: 15 red and 5 blue points on Washington's form")
        clean = by[('Birch & Bean', '2025-03-05')]
        self.assertEqual((clean['risk_score'], clean['violations'], clean['results']), (100, [], 'No items cited'))
        self.assertEqual(by[('Birch & Bean', '2025-08-06')]['risk_score'], 85)         # 10 + 5
        self.assertEqual(clean['address'], '221 W 1st Ave #D')
        cedar = by[('Cedar Sushi', '2025-05-01')]
        self.assertEqual((cedar['risk_score'], cedar['city']), (50, 'Spokane Valley'))

    def test_follow_ups_and_visits_that_are_not_inspections(self):
        recs = self.load()
        events = [r for r in recs if r.get('followup_status')]
        self.assertEqual([(r['name'], r['inspection_date'], r['followup_status']) for r in events],
                         [('Cedar Sushi', '2025-05-15', 'violations_corrected')])
        self.assertIn(events[0]['source_url'], dp.FOLLOWUP_DATASET_URLS)
        self.assertIsNone(events[0]['risk_score'])
        days = {(r['name'], r['inspection_date']) for r in recs}
        self.assertNotIn(('Cedar Sushi', '2025-06-02'), days)                 # pre-operational
        self.assertNotIn(('Elm Diner', '2025-09-23'), days)                   # a follow-up that still cites an item

    def test_pest_and_sewage_items_ship_in_neutral_wording(self):
        elm = [r for r in self.load() if r['name'] == 'Elm Diner'][0]
        self.assertEqual([v[2] for v in elm['violations']],
                         ['32: Insects, rodents, and animals not present', '45: Wastewater properly disposed'])
        self.assertEqual(elm['risk_score'], 90)
        self.assertFalse(any(dp.has_active_pest_or_sewage(v[2]) for v in elm['violations']))

    def test_scope_towns_and_kinds(self):
        recs = self.load()
        names = {r['name'] for r in recs}
        self.assertNotIn('Dogwood Food Truck', names)
        self.assertNotIn('Fir Pizza', names)                                  # asked, no town found
        school = [r for r in recs if r['name'] == 'Grove Elementary School'][0]
        self.assertEqual(school['facility_kind'], 'school')
        self.assertEqual((school['city'], school['latitude'], school['longitude']), ('Deer Park', None, None))
        self.assertEqual(len({r['source_id'] for r in recs}), len(recs))
        self.assertNotIn(dp.SPK_GROUP, dp._GROUP_STATUS)

    def test_one_place_typed_two_ways_ships_under_one_name(self):
        report = [[('fac', "Mac Daddy's", '808 W Main ST 106'),
                   ('visit', '01/11/2025', 'ROUTINE INSPECTION'),
                   ('fac', "MacDaddy's", '808 W Main ST 106'),
                   ('visit', '02/05/2025', 'ROUTINE INSPECTION'), ('item', '21', COLD),
                   ('visit', '07/30/2025', 'ROUTINE INSPECTION'),
                   ('fac', 'Twigs Bistro & Martini Bar', '401 E Farwell RD'),
                   ('visit', '03/03/2025', 'ROUTINE INSPECTION'),
                   ('fac', 'Twigs Bistro and Martini Bar', '401 E Farwell RD'),
                   ('visit', '03/03/2025', 'ROUTINE INSPECTION'), ('item', '06', 'Adequate handwashing facilities'),
                   # typed with and without its unit: one place, at the address with most visits
                   ('fac', 'Uno Taco', '2020 N Monroe ST'),
                   ('visit', '07/24/2025', 'ROUTINE INSPECTION'),
                   ('fac', 'Uno Taco', '2020 N Monroe ST C'),
                   ('visit', '03/13/2025', 'ROUTINE INSPECTION'),
                   ('visit', '07/31/2025', 'ROUTINE INSPECTION'),
                   # two different units are two places
                   ('fac', 'Vista Coffee', '14700 E Indiana AVE 100'),
                   ('visit', '04/01/2025', 'ROUTINE INSPECTION'),
                   ('fac', 'Vista Coffee', '14700 E Indiana AVE 2040'),
                   ('visit', '04/02/2025', 'ROUTINE INSPECTION')]]
        dp._SPK_PLACES['808 W MAIN ST'] = ('Spokane', '99201', 47.66, -117.42)
        dp._SPK_PLACES['401 E FARWELL RD'] = ('Spokane', '99218', 47.78, -117.4)
        dp._SPK_PLACES['2020 N MONROE ST'] = ('Spokane', '99205', 47.67, -117.43)
        dp._SPK_PLACES['14700 E INDIANA AVE'] = ('Spokane Valley', '99216', 47.67, -117.2)
        recs = dp.fetch_spokane(since_date='2024-12-31', pdf=_pdf(report))
        self.assertEqual({r['name'] for r in recs}, {"MacDaddy's", 'Twigs Bistro & Martini Bar', 'Uno Taco',
                                                     'Vista Coffee'})
        self.assertEqual({r['address'] for r in recs if r['name'] == 'Uno Taco'}, {'2020 N Monroe St C'})
        self.assertEqual(len({r['address'] for r in recs if r['name'] == 'Vista Coffee'}), 2)
        self.assertEqual(len({dp.make_restaurant_id(r['name'], r['address'], r['city']) for r in recs}), 5)
        twigs = sorted((r['source_id'], r['risk_score']) for r in recs if r['name'].startswith('Twigs'))
        self.assertEqual([s for _, s in twigs], [100, 90])                # both reports of the day, ids apart
        self.assertTrue(twigs[1][0].endswith('_2'))

    def test_the_window(self):
        recs = self.load(since_date='2025-08-01', until_date='2025-09-30')
        self.assertEqual(sorted((r['name'], r['inspection_date']) for r in recs),
                         [('Birch & Bean', '2025-08-06'), ('Elm Diner', '2025-09-09')])
        self.assertNotIn('report', dp._FRESHNESS['sources'].get(dp.SPK_SOURCE, {}))

    def test_a_weekly_run_ships_a_file_once(self):
        latest = (datetime.now() - timedelta(days=5)).strftime('%Y-%m-%d')
        dp._FRESHNESS['sources'][dp.SPK_SOURCE] = {'group': dp.SPK_GROUP, 'latest': latest}
        since = (datetime.now() - timedelta(days=6)).strftime('%Y-%m-%d')
        first = dp.fetch_spokane(since_date=since, pdf=_pdf(REPORT))
        self.assertEqual(len(first), 7)                                       # a new file ships whole
        sig = dp._FRESHNESS['sources'][dp.SPK_SOURCE]['report']
        self.assertTrue(sig.startswith('2026-01-21|2024-12-31..2026-01-15|7|'))
        self.assertEqual(dp.fetch_spokane(since_date=since, pdf=_pdf(REPORT)), [])
        self.assertIn('about once a year', dp._GROUP_NOTES[dp.SPK_GROUP])
        # the district replaces the file: the next run ships it
        again = dp.fetch_spokane(since_date=since, pdf=_pdf(REPORT, printed='1/20/2027'))
        self.assertEqual(len(again), 7)
        self.assertTrue(dp._FRESHNESS['sources'][dp.SPK_SOURCE]['report'].startswith('2027-01-20|'))

    def test_addresses_the_table_was_never_asked_about(self):
        del dp._SPK_PLACES['700 E ELM ST']
        recs = self.load(since_date=None)
        self.assertNotIn('Elm Diner', {r['name'] for r in recs})
        status, detail = dp._GROUP_STATUS[dp.SPK_GROUP]
        self.assertEqual(status, 'error')
        self.assertIn('scripts/spokane_towns.py', detail)
        self.assertNotIn('report', dp._FRESHNESS['sources'].get(dp.SPK_SOURCE, {}))

    def test_a_file_that_does_not_read_raises(self):
        dp.SPK_MIN_FACILITIES = 50
        with self.assertRaises(RuntimeError):
            self.load()

    def test_a_missing_table_stops_the_fetch(self):
        dp._SPK_PLACES.clear()
        saved = dp.SPK_PLACES_FILE
        dp.SPK_PLACES_FILE = os.path.join(os.path.dirname(__file__), 'no_such_table.json')
        try:
            with self.assertRaises(OSError):
                self.load()
        finally:
            dp.SPK_PLACES_FILE = saved


class TownScriptTest(unittest.TestCase):
    """scripts/spokane_towns.py: what it asks the geocoders (no request made)."""

    @classmethod
    def setUpClass(cls):
        sys.path.insert(0, os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))), 'scripts'))
        import spokane_towns
        cls.st = spokane_towns

    def test_zip_towns(self):
        self.assertEqual(self.st.zip_town('99206'), 'Spokane Valley')
        self.assertEqual(self.st.zip_town('99208'), 'Spokane')
        self.assertEqual(self.st.zip_town('99004'), 'Cheney')
        self.assertEqual(self.st.zip_town('98101'), '')

    def test_other_spellings(self):
        v = self.st.variants
        self.assertEqual(v('12120 N DIVISON')[:2], ['12120 N DIVISION', '12120 N DIVISION ST'])
        self.assertEqual(v('1005 S MAIN')[:2], ['1005 S MAIN ST', '1005 S MAIN AVE'])       # streets run north-south
        self.assertEqual(v('1804 W FRANCIS')[0], '1804 W FRANCIS AVE')
        self.assertEqual(v('10414 W SR 2 HWY 7'), ['10414 W SUNSET HWY'])
        self.assertEqual(v('39824 N SR 2'), ['39824 N NEWPORT HWY'])
        self.assertEqual(v('1194 W SUMMIT PKY'), ['1194 W SUMMIT PKWY'])
        self.assertEqual(v('501 S THOR AVE'), ['501 S THOR ST'])
        self.assertEqual(v('414 1/2 W SPRAGUE AVE')[0], '414 W SPRAGUE AVE')
        self.assertEqual(v('101 N ALDER ST'), ['101 N ALDER AVE'])

    def test_a_street_two_towns_have_is_settled_by_the_facility_s_name(self):
        hits = [('99006', 47.95, -117.47), ('99031', 47.43, -117.38)]
        self.assertEqual(self.st.by_name({'Deer Park Drive In'}, hits), hits[0])
        self.assertIsNone(self.st.by_name({'Main Street Diner'}, hits))
        self.assertEqual(self.st.by_name({'EWU PUB Market'}, [('99004', 47.49, -117.58), ('99006', 47.95, -117.47)]),
                         ('99004', 47.49, -117.58))

    def test_the_committed_table(self):
        import json
        with open(dp.SPK_PLACES_FILE, encoding='utf-8') as fh:
            table = json.load(fh)['places']
        self.assertGreaterEqual(len(table), dp.SPK_PLACES_MIN)
        placed = [v for v in table.values() if v]
        self.assertGreater(len(placed), 0.9 * len(table))
        south, north, west, east = dp.SPK_BOX
        for town, zip5, lat, lng in placed:
            self.assertEqual(self.st.zip_town(zip5), town)
            self.assertTrue(south <= lat <= north and west <= lng <= east, (town, zip5, lat, lng))


class RegisteredTest(unittest.TestCase):
    def test_the_page_is_a_search_page_everywhere(self):
        root = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
        for path in ('src/officialLink.js', 'functions/_lib/followups.js'):
            with open(os.path.join(root, path), encoding='utf-8') as fh:
                self.assertIn(dp.SPK_PAGE, fh.read(), path)
        self.assertIn(dp.SPK_PAGE, dp.FOLLOWUP_DATASET_URLS)

    def test_runs_on_sundays(self):
        root = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
        with open(os.path.join(root, '.github/workflows/refresh-data.yml'), encoding='utf-8') as fh:
            sunday = [ln for ln in fh if 'SUNDAY="' in ln][0]
        self.assertIn(' spokane', sunday)


if __name__ == '__main__':
    unittest.main()
