"""Tests for the Porter County Health Department's monthly report PDFs
(Valparaiso, Portage, Chesterton IN). No network and no saved file: each
report is built here as a small PDF drawn the way the county's are (a
spreadsheet printed landscape: one line per cited row, the place, date and
type repeated or left blank on a visit's later rows, a cell's wrapped text
printed above its row, the inspector's name the last cell of the line), with
made-up places and made-up staff."""
import json
import os
import re
import sys
import unittest
from collections import Counter
from unittest import mock

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, ROOT)
import dinescores_pipeline as dp  # noqa: E402
import jev_reader  # noqa: E402

STAFF = 'Staffer Testname'          # a made-up inspector: must never reach a record or the log


def _text(*parts):
    with open(os.path.join(*parts), encoding='utf-8') as f:
        return f.read()


def _hex(text):
    return b'<' + ''.join('%04X' % ord(c) for c in text).encode('ascii') + b'>'


def _pdf(pages):
    """A report. pages: [[(x, y, text)]], y counted down from the top of a
    landscape page. The font is a Type0 font that carries its descendant
    font inline, as the county's printer writes it."""
    cmap = (b'/CIDInit /ProcSet findresource begin 12 dict begin begincmap\n'
            b'1 begincodespacerange <0000> <FFFF> endcodespacerange\n'
            b'2 beginbfrange <0020> <007E> <0020> <00A0> <00FF> <00A0> endbfrange\n'
            b'endcmap CMapName currentdict /CMap defineresource pop end end')
    objs = [
        (1, b'<< /Type /Catalog /Pages 2 0 R >>'),
        (2, b'<< /Type /Pages /Kids [%s] /Count %d >>'
            % (b' '.join(b'%d 0 R' % (10 + 2 * i) for i in range(len(pages))), len(pages))),
        (5, b'<< /Type /Font /Subtype /Type0 /BaseFont /ABCDEF+Calibri /Encoding /Identity-H '
            b'/DescendantFonts [<< /Type /Font /Subtype /CIDFontType2 /BaseFont /ABCDEF+Calibri '
            b'/CIDSystemInfo << /Registry (Adobe) /Ordering (Identity) /Supplement 0 >> /DW 500 >>] '
            b'/ToUnicode 7 0 R >>'),
        (7, b'<< /Length %d >>\nstream\n%s\nendstream' % (len(cmap), cmap)),
    ]
    for i, cells in enumerate(pages):
        content = b''
        for x, y, text in cells:
            content += b'BT\n/F1 7 Tf\n1 0 0 1 %.2f %.2f Tm\n[%s] TJ\nET\n' % (x, 600 - y, _hex(text))
        objs.append((10 + 2 * i, b'<< /Type /Page /Parent 2 0 R /MediaBox [0 0 792 612] /Contents %d 0 R '
                                 b'/Resources << /Font << /F1 5 0 R >> >> >>' % (11 + 2 * i)))
        objs.append((11 + 2 * i, b'<< /Length %d >>\nstream\n%s\nendstream' % (len(content), content)))
    out = b'%PDF-1.7\n'
    for num, obj in objs:
        out += b'%d 0 obj\n%s\nendobj\n' % (num, obj)
    return out + b'trailer\n<< /Root 1 0 R >>\n%%EOF\n'


HEAD = [(60, 14, 'Porter County Health Department Food Inspections'),
        (50, 30, 'Facility Name'), (200, 30, 'Address'), (320, 30, 'City'), (370, 30, 'Date'),
        (410, 30, 'Type'), (465, 30, 'Priority'), (500, 30, 'Observation'), (640, 30, 'Code'),
        (694, 30, 'Corrected'), (731, 30, 'Inspector')]


def _row(y, count='', place=None, purpose='Routine', tier='', obs='', code='', corrected='', staff=True):
    """One printed line. place = (name, address, city, 'M/D/YY'), or None for
    a later row of a visit that leaves the place cells blank. A clean row
    (count '0') prints its inspector a little right of the type."""
    cells = [(33, y, count)] if count else []
    if place:
        name, address, city, date = place
        cells += [(50, y, name), (200, y, address), (320, y, city), (370, y, date), (410, y, purpose)]
    if count == '0':
        return cells + ([(452, y, STAFF)] if staff else [])
    cells += [(465, y, tier)] if tier else []
    cells += [(500, y, obs)] if obs else []
    cells += [(640, y, code)] if code else []
    cells += [(694, y, corrected)] if corrected else []
    return cells + ([(735, y, STAFF)] if staff else [])


GRILL = ('Fable Grill', '100 Oak St', 'Valparaiso', '6/3/26')
SCHOOL = ('Cedar Elementary School', '200 School Rd', 'Portage', '6/4/26')
CAFE = ('Restaurant', '300 Elm Rd', 'Chesterton', '6/5/26')
DINER = ('River Diner', '400 Lake St', 'Valparaiso', '6/8/26')
TACO = ('Fable Tacos', '500 Main St', 'Hebron', '6/9/26')
BAKERY = ('Birch Bakery', '600 Pine Ave', 'Kouts', '6/10/26')
DELI = ('Maple Deli', '700 Birch Ln', 'Portage', '6/11/26')

JUNE = HEAD + (
    _row(44, '2', GRILL, tier='P', obs='Raw chicken stored over salad greens in the walk-in cooler.',
         code='186', corrected='No')
    + _row(56, tier='C', obs='Floor tiles broken under the dish machine.', code='346', corrected='No')
    + _row(68, '0', SCHOOL)
    # a wrapped name and observation print above their row
    + [(50, 78, 'Willow Creek Family'), (500, 78, 'Hand sink blocked by a stack of')]
    + _row(86, '1', CAFE, tier='PF', obs='clean pans at the front line.', code='146', corrected='Yes')
    # one section cited twice counts once, at its most severe tier
    + _row(98, '2', DINER, tier='C', obs='Cooler door gasket torn on the reach-in unit.', code='186')
    + _row(110, tier='P', obs='Cut melons held at 50 F in the salad bar.', code='186')
    # no tier printed: the keyword tier
    + _row(122, '1', TACO, obs='Live cockroaches seen under the prep table near the fryer.', code='211')
    # a name the spreadsheet printed as an error on the first row
    + _row(134, '2', ('#VALUE!', BAKERY[1], BAKERY[2], BAKERY[3]), tier='C',
           obs='Bulk flour bins not labelled with their contents.', code='267')
    + _row(146, '', BAKERY, tier='C', obs='Wiping cloths left on the prep counter.', code='274')
    # one row printed twice
    + _row(158, '1', DELI, tier='C', obs='Ice scoop stored in the ice machine bin.', code='268')
    + _row(170, '', DELI, tier='C', obs='Ice scoop stored in the ice machine bin.', code='268')
    # visits that ship nothing as graded inspections
    + _row(182, '0', ('Fable Grill', '100 Oak St', 'Valparaiso', '6/17/26'), purpose='Follow Up')
    + _row(194, '1', ('River Diner', '400 Lake St', 'Valparaiso', '6/18/26'), purpose='Follow-up',
           tier='P', obs='Cut melons still held at 48 F in the salad bar.', code='186')
    + _row(206, '1', ('Oak Pub', '800 Oak St', 'Portage', '6/19/26'), purpose='Complaint',
           tier='C', obs='Restroom door left open to the kitchen.', code='380')
    + _row(218, '0', ('Pine Coffee', '900 Pine Ave', 'Chesterton', '6/22/26'), purpose='Pre-Opening')
    + _row(230, '1', ('Fair Lemonade', '1 Fairgrounds Rd', 'Valparaiso', '6/23/26'), purpose='Temporary',
           tier='C', obs='No hand sink set up at the stand on arrival.', code='300')
    + _row(242, '0', ('Kona Ice', 'Mobile', 'Valparaiso', '6/24/26'))
    + _row(254, '0', ('Luke Store #99', '50 Rail Rd', 'Portage', '6/25/26'))
    + _row(266, '0', ('Fable Thai Smoke', '60 Ridge Rd', 'Valparaiso', '6/26/26'))
)
JUNE_PDF = _pdf([JUNE])


def _read(pages):
    stats = Counter()
    return dp._ptr_rows(dp._ptr_lines(_pdf(pages)), stats), stats


class Reader(unittest.TestCase):

    def test_rows_read_with_their_cells(self):
        rows, _stats = _read([JUNE])
        first = rows[0]
        self.assertEqual(first['key'], ('Fable Grill', '100 Oak St', 'Valparaiso', '6/3/26', 'Routine'))
        self.assertEqual(first['count'], '2')
        self.assertEqual(first['tier'], 'P')
        self.assertEqual(first['code'], '186')
        self.assertEqual(first['corrected'], 'No')
        self.assertTrue(first['obs'].startswith('Raw chicken'))
        second = rows[1]
        self.assertEqual(second['key'], first['key'])         # a blank place cell is the visit above's
        self.assertFalse(second['dated'])
        self.assertEqual(second['count'], '')

    def test_the_inspector_column_is_never_read(self):
        rows, _stats = _read([JUNE])
        self.assertNotIn(STAFF, json.dumps(rows))

    def test_a_clean_row_reads_nothing_after_its_type(self):
        rows, _stats = _read([JUNE])
        school = next(r for r in rows if r['key'][0] == 'Cedar Elementary School')
        self.assertEqual((school['count'], school['obs'], school['tier']), ('0', '', ''))

    def test_wrapped_text_printed_above_a_row_joins_it(self):
        rows, _stats = _read([JUNE])
        cafe = next(r for r in rows if r['key'][1] == '300 Elm Rd')
        self.assertEqual(cafe['key'][0], 'Willow Creek Family Restaurant')
        self.assertEqual(cafe['obs'], 'Hand sink blocked by a stack of clean pans at the front line.')
        self.assertEqual(cafe['corrected'], 'Yes')

    def test_a_later_page_needs_no_header(self):
        page2 = _row(44, '1', ('Elm Cafe', '10 Elm Rd', 'Porter', '6/29/26'), tier='C',
                     obs='Light shield missing over the prep sink.', code='365')
        rows, _stats = _read([JUNE, page2])
        self.assertEqual(rows[-1]['key'][0], 'Elm Cafe')

    def test_a_report_with_no_inspector_header_raises(self):
        with self.assertRaises(ValueError):
            _read([[c for c in JUNE if c[2] != 'Inspector']])


class Groups(unittest.TestCase):

    def _groups(self, cells):
        stats = Counter()
        rows = dp._ptr_rows(dp._ptr_lines(_pdf([cells])), stats)
        return dp._ptr_groups(rows, stats), stats

    def test_rows_group_into_visits_that_number_their_count(self):
        groups, stats = self._groups(JUNE)
        by_name = {g[1][0]['key'][0]: g for g in groups if g[1][0]['key'][4] == 'Routine'}
        self.assertEqual(by_name['Fable Grill'][0], 2)
        self.assertEqual(len(by_name['Fable Grill'][1]), 2)
        self.assertEqual(by_name['Cedar Elementary School'][0], 0)
        self.assertEqual(by_name['Birch Bakery'][0], 2)              # '#VALUE!' takes the row's name
        self.assertNotIn('#VALUE!', by_name)
        self.assertEqual((by_name['Maple Deli'][0], len(by_name['Maple Deli'][1])), (1, 1))
        self.assertEqual(stats['a row printed twice'], 1)

    def test_rows_that_do_not_number_their_count_are_unread(self):
        cells = HEAD + (_row(44, '3', GRILL, tier='C', obs='Wall behind the fryer greasy and dirty.', code='351')
                        + _row(56, tier='C', obs='Ceiling tile missing over the walk-in door.', code='352'))
        groups, _stats = self._groups(cells)
        self.assertEqual(groups[0][0], None)

    def test_a_count_printed_on_a_visits_last_row(self):
        cells = HEAD + (
            _row(44, '', GRILL, tier='C', obs='Wall behind the fryer greasy and dirty.', code='351')
            + _row(56, '2', GRILL, tier='C', obs='Ceiling tile missing over the walk-in door.', code='352')
            + _row(68, '', DINER, tier='C', obs='Mop sink faucet leaking onto the floor.', code='320')
            + _row(80, '2', DINER, tier='PF', obs='No test strips for the quat sanitizer.', code='209'))
        groups, _stats = self._groups(cells)
        self.assertEqual([(g[0], len(g[1])) for g in groups], [(2, 2), (2, 2)])

    def test_two_visits_of_one_place_and_day_split_on_their_counts(self):
        cells = HEAD + (
            _row(44, '1', GRILL, tier='C', obs='Wall behind the fryer greasy and dirty.', code='351')
            + _row(56, '2', GRILL, tier='C', obs='Ceiling tile missing over the walk-in door.', code='352')
            + _row(68, '', GRILL, tier='C', obs='Mop sink faucet leaking onto the floor.', code='320'))
        groups, _stats = self._groups(cells)
        self.assertEqual([(g[0], len(g[1])) for g in groups], [(1, 1), (2, 2)])


class Records(unittest.TestCase):

    def _records(self, cells=JUNE):
        stats = Counter()
        rows = [r for r in dp._ptr_rows(dp._ptr_lines(_pdf([cells])), stats)
                if r['key'][4].lower() != 'temporary']
        out = {}
        for n, grows in dp._ptr_groups(rows, stats):
            key = grows[0]['key']
            why = dp._ptr_name_out(key[0])
            rec, why2 = (None, why) if why else dp._ptr_record(key, n, grows)
            out[(key[0], key[3])] = rec or (why or why2)
        return out

    def test_the_score_counts_each_section_once_at_its_printed_tier(self):
        recs = self._records()
        grill = recs[('Fable Grill', '6/3/26')]
        self.assertEqual(grill['risk_score'], 94)
        self.assertEqual((grill['priority_violations'], grill['core_violations']), (1, 1))
        self.assertEqual(grill['violations'][0][1:], ['priority', 'Section 186: Raw chicken stored over salad '
                                                                  'greens in the walk-in cooler.'])
        diner = recs[('River Diner', '6/8/26')]
        self.assertEqual(diner['risk_score'], 95)                    # 186 cited twice: once, as priority
        self.assertEqual(len(diner['violations']), 2)
        self.assertEqual(grill['inspection_date'], '2026-06-03')
        self.assertEqual((grill['state'], grill['source'], grill['source_url']),
                         ('IN', dp.PTR_SOURCE, dp.PTR_PAGE))

    def test_a_blank_tier_takes_the_keyword_tier(self):
        taco = self._records()[('Fable Tacos', '6/9/26')]
        line = taco['violations'][0]
        self.assertEqual(line[1], dp.classify_violation(
            'Live cockroaches seen under the prep table near the fryer.')[1])

    def test_a_row_corrected_during_the_visit_says_so(self):
        cafe = self._records()[('Willow Creek Family Restaurant', '6/5/26')]
        self.assertTrue(cafe['violations'][0][2].endswith('front line. Corrected on site.'))
        self.assertEqual(cafe['risk_score'], 98)

    def test_a_clean_visit_scores_100_and_a_school_is_tagged(self):
        recs = self._records()
        school = recs[('Cedar Elementary School', '6/4/26')]
        self.assertEqual((school['risk_score'], school['violations']), (100, []))
        self.assertEqual(dp.institution_kind(school['name'], '', 'IN'), 'school')

    def test_follow_ups_and_other_visits(self):
        recs = self._records()
        fixed = recs[('Fable Grill', '6/17/26')]
        self.assertEqual((fixed['followup_status'], fixed['risk_score']), ('violations_corrected', None))
        self.assertEqual(recs[('River Diner', '6/18/26')], 'a follow-up with items still open')
        self.assertEqual(recs[('Oak Pub', '6/19/26')], 'a complaint visit')
        self.assertEqual(recs[('Pine Coffee', '6/22/26')], 'a pre opening visit')
        self.assertNotIn(('Fair Lemonade', '6/23/26'), recs)

    def test_names_left_out(self):
        recs = self._records()
        self.assertEqual(recs[('Kona Ice', '6/24/26')], 'a ball-field stand, truck, camp or club by name')
        self.assertEqual(recs[('Luke Store #99', '6/25/26')], 'a fuel, convenience or liquor store by name')
        self.assertIsInstance(recs[('Fable Thai Smoke', '6/26/26')], dict)     # a cuisine word keeps it

    def test_no_staff_name_reaches_a_record(self):
        self.assertNotIn(STAFF, json.dumps(list(self._records().values())))


class Names(unittest.TestCase):

    def test_the_trade_name_ships(self):
        cases = {
            'Maple Donuts Inc. (Fable Donuts)': ('Fable Donuts', ''),
            "Fable Burgers --Valparaiso Burgers (Fable Burgers)": ('Fable Burgers', ''),
            'Cedar Middle School-- Extra Milk Cooler': ('Cedar Middle School', 'Extra Milk Cooler'),
            'Fable Burgers / Chesterton': ('Fable Burgers', ''),
            'Lakeside Club / Food Permit': ('Lakeside Club', ''),
            'Fable Tacos/ Fable Holdings, Inc.': ('Fable Tacos', ''),
            'Fable Pizza-Chesterton': ('Fable Pizza', ''),
            'Fable Pizza - Portage': ('Fable Pizza', ''),
            'Shorewood Commons POA/ FOODS': ('Shorewood Commons POA', ''),
            'CafÃ© Fable': ('Café Fable', ''),
        }
        for raw, want in cases.items():
            self.assertEqual(dp._ptr_name_parts(raw), want, raw)

    def test_a_counter_goes_to_the_visit_type(self):
        rec, _why = dp._ptr_record(('Cedar Middle School-- Extra Milk Cooler', '1 School Rd', 'Valparaiso',
                                    '6/2/26', 'Routine'), 0, [])
        self.assertEqual((rec['name'], rec['inspection_type']), ('Cedar Middle School', 'Routine (Extra Milk Cooler)'))

    def test_a_town_in_capitals_is_title_cased(self):
        rec, _why = dp._ptr_record(('Fable Grill', '100 Oak St', 'VALPARAISO', '6/2/26', 'Routine'), 0, [])
        self.assertEqual(rec['city'], 'Valparaiso')

    def test_shops_stands_and_clubs_by_name(self):
        self.assertTrue(dp._ptr_name_out('Valparaiso Youth Soccer (Soccer)'))
        self.assertTrue(dp._ptr_name_out('Kona Ice'))
        self.assertTrue(dp._ptr_name_out('Luke Store #12'))
        self.assertEqual(dp._ptr_name_out('Fable Grill'), '')
        self.assertEqual(dp._ptr_name_out('Fable Thai Smoke'), '')


# --- fetch --------------------------------------------------------------------

BASE = 'https://www.in.gov/localhealth/portercounty/files/'


def _month_pdf(month, day=2):
    """A small file of one month: one cited visit and one clean one."""
    date = f'{int(month[5:]):d}/{day}/{month[2:4]}'
    return _pdf([HEAD + _row(44, '1', ('Elm Cafe', '10 Elm Rd', 'Porter', date), tier='C',
                             obs='Light shield missing over the prep sink.', code='365')
                 + _row(56, '0', ('Ash Noodles', '20 Ash Rd', 'Portage', date))])


MONTHS = {'2026-03': 'March', '2026-04': 'April', '2026-05': 'May', '2026-06': 'June',
          '2026-07': 'July', '2026-08': 'August'}


def _site(files=None, extra=()):
    """(page, blobs): the county's page linking each month's file."""
    if files is None:
        files = [(BASE + f'{label}%202026%20Food%20Service%20Inspections.pdf', f'{label} 2026 Inspections',
                  JUNE_PDF if month == '2026-06' else _month_pdf(month))
                 for month, label in MONTHS.items()]
        # an older month posted as two files is not read
        files += [(BASE + 'December-2025-Inspections.pdf', 'December 2025 Inspections', b'%PDF-1.7 broken'),
                  (BASE + 'December-2025-Violations.pdf', 'December 2025 Violations', b'%PDF-1.7 broken')]
    files = list(files) + list(extra)
    page = '<ul>' + ''.join(f'<li><a href="{u}">{t}</a></li>' for u, t, _b in files) + '</ul>'
    return page, {u.replace(' ', '%20'): b for u, _t, b in files}


class Links(unittest.TestCase):

    def test_month_files_are_listed_with_their_month(self):
        page, _blobs = _site()
        links = dp._ptr_links(page)
        months = sorted(m for _u, _t, m, _k in links)
        self.assertEqual(months, ['2025-12', '2025-12'] + sorted(MONTHS))
        kinds = {t: k for _u, t, _m, k in links}
        self.assertEqual(kinds['December 2025 Violations'], 'violations')
        self.assertEqual(kinds['June 2026 Inspections'], 'inspections')

    def test_the_edit_host_is_read_from_the_public_host(self):
        page = ('<a href="https://edit.in.gov/localhealth/portercounty/files/July 2026 Inspections.pdf">'
                'July 2026</a>')
        url = dp._ptr_links(page)[0][0]
        self.assertTrue(url.startswith('https://www.in.gov/'))
        self.assertNotIn(' ', url)


class Fetch(unittest.TestCase):

    def _fetch(self, site, since='2026-06-01', **kw):
        page, blobs = site

        def get(session, url, binary=False):
            return page if url == dp.PTR_PAGE else blobs.get(url)
        self.holds = []
        with mock.patch.object(dp, '_ptr_get', get), \
                mock.patch.object(dp, '_set_group_status') as status, \
                mock.patch.object(dp, '_hold_window_start', lambda *a, **k: self.holds.append((a, k))), \
                mock.patch.object(dp, '_hold_freshness'), \
                mock.patch.object(dp, '_hold_given_up', lambda *a, **k: False), \
                mock.patch.object(dp, '_note_source_lag'):
            with self.assertLogs('dinescores', level='INFO') as logs:
                got = dp.fetch_porter_in(since_date=since, **kw)
        self.status = status
        self.logs = '\n'.join(logs.output)
        return got

    def test_the_months_in_the_window_ship(self):
        got = self._fetch(_site())
        names = {r['name'] for r in got}
        self.assertIn('Fable Grill', names)
        self.assertIn('Willow Creek Family Restaurant', names)
        self.assertIn('Birch Bakery', names)
        self.assertNotIn('Kona Ice', names)
        self.assertNotIn('Fair Lemonade', names)
        self.assertTrue(all(r['inspection_date'] >= '2026-06-01' for r in got))
        self.assertIn('2026-07-02', {r['inspection_date'] for r in got})
        school = next(r for r in got if r['name'] == 'Cedar Elementary School')
        self.assertEqual(school['facility_kind'], 'school')
        self.assertEqual([r['inspection_date'] for r in got], sorted(r['inspection_date'] for r in got))
        self.assertEqual(len({r['source_id'] for r in got}), len(got))
        self.assertEqual(self.holds, [])
        self.status.assert_not_called()

    def test_no_staff_name_is_logged_or_shipped(self):
        got = self._fetch(_site())
        self.assertNotIn(STAFF, self.logs)
        self.assertNotIn(STAFF, json.dumps(got))

    def test_an_unread_file_holds_the_window_and_turns_the_group_red(self):
        page, blobs = _site()
        blobs[BASE + 'July%202026%20Food%20Service%20Inspections.pdf'] = None
        got = self._fetch((page, blobs))
        self.assertTrue(got)
        self.assertEqual(len(self.holds), 1)
        self.assertEqual(self.holds[0][1]['key'], 'report:2026-07')
        self.assertEqual(self.status.call_args[0][:2], (dp.PTR_GROUP, 'error'))

    def test_a_file_whose_visits_do_not_read_is_unread(self):
        bad = _pdf([HEAD + _row(44, '3', GRILL, tier='C', obs='Wall behind the fryer greasy and dirty.',
                                code='351')])
        page, blobs = _site()
        blobs[BASE + 'August%202026%20Food%20Service%20Inspections.pdf'] = bad
        self._fetch((page, blobs))
        self.assertEqual(self.holds[0][1]['key'], 'report:2026-08')

    def test_a_visit_printed_in_two_months_ships_once(self):
        page, blobs = _site()
        blobs[BASE + 'July%202026%20Food%20Service%20Inspections.pdf'] = JUNE_PDF
        got = self._fetch((page, blobs))
        grills = [r for r in got if r['name'] == 'Fable Grill' and r['inspection_date'] == '2026-06-03']
        self.assertEqual(len(grills), 1)

    def test_too_few_links_raise(self):
        with mock.patch.object(dp, '_ptr_get', lambda s, u, binary=False: '<p>nothing</p>'):
            with self.assertRaises(RuntimeError):
                dp.fetch_porter_in(since_date='2026-06-01')

    def test_a_page_that_does_not_answer_raises(self):
        with mock.patch.object(dp, '_ptr_get', lambda s, u, binary=False: None):
            with self.assertRaises(RuntimeError):
                dp.fetch_porter_in(since_date='2026-06-01')

    def test_a_backfill_chunk_stops_at_its_until_date(self):
        got = self._fetch(_site(), until_date='2026-06-30')
        self.assertTrue(got)
        self.assertTrue(all(r['inspection_date'] <= '2026-06-30' for r in got))

    def test_test_mode_returns_at_most_the_limit(self):
        got = self._fetch(_site(), since=None, limit=2)
        self.assertLessEqual(len(got), 2)


# --- wiring -------------------------------------------------------------------

class Wiring(unittest.TestCase):

    def test_the_source_is_scored_on_the_printed_tiers(self):
        self.assertIn(dp.PTR_SOURCE, jev_reader.SOURCE_TIER_SOURCES)
        self.assertIn(dp.PTR_SOURCE, jev_reader.SOURCE_TIER_SCORE_SOURCES)
        self.assertEqual(jev_reader.score_policy(dp.PTR_SOURCE), 'source_tiers')
        self.assertEqual(jev_reader.tier_policy(dp.PTR_SOURCE), 'fixed')

    def test_the_slug_runs_on_sundays(self):
        wf = _text(ROOT, '.github', 'workflows', 'refresh-data.yml')
        self.assertIn('portercounty', re.search(r'SUNDAY="([^"]*)"', wf).group(1).split())
        for other in ('MIDWEEK', 'THURSDAY'):
            self.assertNotIn('portercounty', re.search(other + r'="([^"]*)"', wf).group(1).split())
        self.assertIn("(('portercounty', 'valparaiso'), PTR_GROUP, fetch_porter_in)", _text(dp.__file__))

    def test_every_record_links_the_page_everywhere(self):
        self.assertIn(dp.PTR_PAGE, dp.FOLLOWUP_DATASET_URLS)
        self.assertIn(f"'{dp.PTR_PAGE}'", _text(ROOT, 'functions', '_lib', 'followups.js'))
        self.assertIn(f"'{dp.PTR_PAGE.rstrip('/')}'", _text(ROOT, 'src', 'officialLink.js'))

    def test_no_name_is_defined_twice(self):
        src = _text(dp.__file__)
        self.assertEqual(len(re.findall(r'^def fetch_porter_in\(', src, re.M)), 1)
        self.assertEqual(len(re.findall(r'^PTR_SOURCE = ', src, re.M)), 1)

    def test_these_fixtures_name_nobody(self):
        text = _text(__file__)
        self.assertEqual(re.findall(r'[\w.+-]+@(?!example\.org)[\w-]+\.[a-z]{2,}', text), [])
        self.assertEqual(re.findall(r'\(\s*\d{3}\s*\)\s*\d{3}-\d{4}', text), [])
        json.dumps(text)


if __name__ == '__main__':
    unittest.main()
