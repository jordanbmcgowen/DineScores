"""Tests for the Vanderburgh County Health Department's weekly report PDFs
(Evansville IN). No network and no saved file: each report is built here as
a small PDF laid out the way the county's are (five columns of 9-point text,
a filter line naming the week above the column header, wrapped cells, a cell
typed in at 12 points, a footer at 7.5), with made-up places. The county's
file names carry a member of staff's first name, so the made-up ones here
carry 'Staffname' and the tests check it is never logged."""
import json
import logging
import os
import re
import sys
import unittest
from unittest import mock

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, ROOT)
import dinescores_pipeline as dp  # noqa: E402
import jev_reader  # noqa: E402

COLS = (37, 149, 261, 372, 483)


def _text(*parts):
    with open(os.path.join(*parts), encoding='utf-8') as f:
        return f.read()


def _esc(text):
    return text.replace('\\', '\\\\').replace('(', '\\(').replace(')', '\\)').encode('cp1252')


def _pdf(pages):
    """A report. pages: [[(x, y, text, size)]], y counted down from the top."""
    objs = [
        (1, b'<< /Type /Catalog /Pages 2 0 R >>'),
        (2, b'<< /Type /Pages /Kids [%s] /Count %d >>'
            % (b' '.join(b'%d 0 R' % (10 + 2 * i) for i in range(len(pages))), len(pages))),
        (5, b'<< /Type /Font /Subtype /Type1 /BaseFont /Helvetica /Encoding /WinAnsiEncoding >>'),
    ]
    for i, runs in enumerate(pages):
        content = b''
        for x, y, text, size in runs:
            content += b'BT\n/F1 %.1f Tf\n1 0 0 1 %.2f %.2f Tm\n(%s) Tj\nET\n' % (size, x, 760 - y, _esc(text))
        objs.append((10 + 2 * i, b'<< /Type /Page /Parent 2 0 R /MediaBox [0 0 612 792] /Contents %d 0 R '
                                 b'/Resources << /Font << /F1 5 0 R >> >> >>' % (11 + 2 * i)))
        objs.append((11 + 2 * i, b'<< /Length %d >>\nstream\n%s\nendstream' % (len(content), content)))
    out = b'%PDF-1.7\n'
    for num, obj in objs:
        out += b'%d 0 obj\n%s\nendobj\n' % (num, obj)
    return out + b'trailer\n<< /Root 1 0 R >>\n%%EOF\n'


def _head(kind, first, last):
    """The top of page 1: a title, the filter line and the column header."""
    filt = (f"[ (Inspection) Inspection Date between '{first} and {last}' AND "
            f"(Facility) Facility Type = 'Restaurant' ]")
    if kind == 'all':
        cols = ['(Facility) Facility', 'Address', 'Inspection Date', 'Violations', 'Comments']
    else:
        cols = ['(Facility) Facility', 'Address', 'Violation Type', 'Observation', 'Comments']
    cut = filt.index(' AND ')
    runs = [(37, 30, 'Food Inspection Report', 12.0), (37, 50, filt[:cut], 7.0), (37, 58, filt[cut + 1:], 7.0)]
    # the header's first cell is two runs, as Chrome prints it
    runs += [(37, 80, '(Facility)', 9.0), (84, 80, 'Facility Name', 9.0)]
    runs += [(x, 80, c, 9.0) for x, c in zip(COLS[1:], cols[1:])]
    return runs


def _rows(y, rows, gap=30):
    """Body runs: each row is five cells, a cell is a str or [lines]."""
    runs = []
    for row in rows:
        for x, cell in zip(COLS, row):
            for k, line in enumerate([cell] if isinstance(cell, str) else cell):
                if line:
                    runs.append((x, y + 10 * k, line, 9.0))
        y += gap
    return runs, y


def _footer(y=770):
    return [(37, y, 'Printed 11/30/2026', 7.5), (520, y, 'Page 1 of 1', 7.5)]


# The week of 2026-11-01: an inspection list and its findings.
ALL_ROWS, _ = _rows(100, [
    ['Oak Street Grill', '100 Oak St', 'November 2, 2026', '2', ''],
    [['RIVER CITY', 'DINER'], '200 Main St', 'November 2, 2026', '1', ''],
    ['Pine Cafe', '300 Pine Ave', 'November 3, 2026', '0', 'No noted violations.'],
    ['Lake Tacos', '400 Lake Rd', 'November 3, 2026', '0', 'Approved for re- opening.'],
    ['Elm Bakery', '500 Elm St', 'November 4, 2026', '0', 'Prior violation corrected.'],
    ['Maple Bistro', '600 Maple Dr', 'November 4, 2026', '1', 'Follow-up to complaint.'],
    ['Birch Pizza', '700 Birch Ln', 'November 5, 2026', '3', ''],
    ['Speedway #9999', '800 Fuel Way', 'November 5, 2026', '0', 'No noted violations.'],
    ['Cedar Elementary', '900 School Rd', 'November 6, 2026', '0',
     ['Observed no violations', 'at time of inspection.']],
    ['Ash Noodles', '110 Ash St', 'November 6, 2026', '0', ['Owner asked about a', 'new walk-in cooler.']],
    ['Old Week Cafe', '120 Old Rd', 'October 1, 2026', '0', 'No noted violations.'],
])
VIO_ROWS, _ = _rows(100, [
    ['Oak Street Grill', '100 Oak St', 'P', ['Raw eggs stored over', 'lettuce in cooler.'], ''],
    ['Oak Street Grill', '100 Oak St', 'C', 'Floor tiles cracked.', ''],
    [['RIVER CITY', 'DINER'], '200 Main St', 'Pf', 'No test strips.', 'Owner to order.'],
    ['Maple Bistro', '600 Maple Dr', 'C', 'Hood filters dusty.', ''],
    # Birch Pizza lists three violations but the county printed two
    ['Birch Pizza', '700 Birch Ln', '', 'Hand sink blocked.', ''],
    ['Birch Pizza', '700 Birch Ln', 'C', 'Wall needs paint.', ''],
])
ALL_PDF = _pdf([_head('all', '11/01/2026', '11/07/2026') + ALL_ROWS
                # a count a member of staff typed in at 12 points, just below its row
                + _footer()])
VIO_PDF = _pdf([_head('vio', '11/01/2026', '11/07/2026') + VIO_ROWS + _footer()])

# The week of 2026-08-23: the old layout, counts all 0 (shipped nothing).
OLD_ALL = _pdf([_head('all', '08/23/2026', '08/29/2026')
                + _rows(100, [['Oak Street Grill', '100 Oak St', 'August 24, 2026', '0', '']])[0]])
OLD_VIO = _pdf([_head('vio', '08/23/2026', '08/29/2026')
                + _rows(100, [['Oak Street Grill', '100 Oak St', 'P', 'Raw eggs over lettuce.', '']])[0]])

BASE = 'http://vanderburghhealth.org/wp-content/uploads/2026/{m}/'


def _page(files):
    return ''.join(f'<p><a href="{href}">{text}</a></p>' for href, text in files) + \
        '<p><a href="/wp-content/uploads/2026/01/Permit-Application.pdf">Permit application</a></p>'


def _site(files=None, extra=None):
    """(page html, {https url: bytes}) for the weeks given."""
    files = files or [
        (BASE.format(m='11') + 'Staffname-November-Week-1-All.pdf', 'November Week 1 No Violations', ALL_PDF),
        (BASE.format(m='11') + 'Staffname-November-Week-1-Vio.pdf', 'November Week 1 Violations', VIO_PDF),
    ]
    files = files + (extra or [])
    page = _page([(h, t) for h, t, _ in files]) + ''.join(
        # older files, uploaded before any window here: never downloaded
        f'<p><a href="http://vanderburghhealth.org/wp-content/uploads/2025/06/Example-{i}.pdf">'
        f'June Week {i} Violations</a></p>'
        for i in range(dp.VBH_MIN_LINKS))
    blobs = {re.sub(r'^http://', 'https://', h): b for h, _, b in files}
    return page, blobs


class Reader(unittest.TestCase):

    def test_the_inspection_list_reads_as_its_week_and_rows(self):
        kind, rng, ftype, rows, problems = dp._vbh_table(ALL_PDF)
        self.assertEqual((kind, rng, ftype, problems), ('all', ('2026-11-01', '2026-11-07'), 'Restaurant', []))
        self.assertEqual(rows[0], ['Oak Street Grill', '100 Oak St', 'November 2, 2026', '2', ''])
        # a name wrapped over two lines is one cell
        self.assertEqual(rows[1][0], 'RIVER CITY DINER')
        self.assertEqual(rows[8][4], 'Observed no violations at time of inspection.')
        self.assertEqual(len(rows), 11)

    def test_the_findings_read_as_their_week_and_rows(self):
        kind, rng, _ftype, rows, problems = dp._vbh_table(VIO_PDF)
        self.assertEqual((kind, rng, problems), ('vio', ('2026-11-01', '2026-11-07'), []))
        self.assertEqual(rows[0], ['Oak Street Grill', '100 Oak St', 'P', 'Raw eggs stored over lettuce in cooler.', ''])
        self.assertEqual(rows[4][2], '')

    def test_a_cell_typed_in_at_another_size_joins_its_row(self):
        runs, _ = _rows(100, [['Oak Street Grill', '100 Oak St', 'November 2, 2026', '', '']])
        pdf = _pdf([_head('all', '11/01/2026', '11/07/2026') + runs + [(372, 104, '2', 12.0)]])
        _kind, _rng, _ft, rows, problems = dp._vbh_table(pdf)
        self.assertEqual((rows, problems), ([['Oak Street Grill', '100 Oak St', 'November 2, 2026', '2', '']], []))

    def test_a_second_page_without_a_header_continues_the_table(self):
        p1 = _head('all', '11/01/2026', '11/07/2026') + _rows(100, [['A Place', '1 A St', 'November 2, 2026', '0', '']])[0]
        p2 = _rows(40, [['B Place', '2 B St', 'November 3, 2026', '0', '']])[0] + _footer()
        _kind, _rng, _ft, rows, problems = dp._vbh_table(_pdf([p1, p2]))
        self.assertEqual([r[0] for r in rows], ['A Place', 'B Place'])
        self.assertEqual(problems, [])

    def test_a_file_with_no_column_header_is_a_problem(self):
        kind, _rng, _ft, _rows_, problems = dp._vbh_table(_pdf([[(37, 40, 'Something else', 9.0)]]))
        self.assertIsNone(kind)
        self.assertIn('no column header on page 1', problems)

    def test_dates(self):
        self.assertEqual(dp._vbh_day('November 3, 2026'), '2026-11-03')
        self.assertEqual(dp._vbh_day('Sept. 3, 2026'), None)
        self.assertEqual(dp._vbh_day('February 30, 2026'), None)

    def test_links_are_read_over_https_and_only_the_report_files(self):
        page, _ = _site()
        links = dp._vbh_links(page)
        self.assertTrue(all(u.startswith('https://vanderburghhealth.org/') for u, _t, _m in links))
        self.assertNotIn('Permit application', [t for _u, t, _m in links])
        self.assertEqual(links[0][1:], ('November Week 1 No Violations', '2026-11'))


class Week(unittest.TestCase):

    def setUp(self):
        all_rows = dp._vbh_table(ALL_PDF)[3]
        vio_rows = dp._vbh_table(VIO_PDF)[3]
        self.visits, self.stats, self.unread, self.orphans, self.places = dp._vbh_week(
            all_rows, vio_rows, ('2026-11-01', '2026-11-07'), '2026-12-14')

    def test_a_visit_ships_only_when_its_findings_number_its_count(self):
        names = [v[0] for v in self.visits]
        self.assertIn('Oak Street Grill', names)
        self.assertNotIn('Birch Pizza', names)
        self.assertEqual(self.unread, ['its findings do not number its count'])

    def test_a_visit_dated_outside_its_week_is_left_out(self):
        self.assertNotIn('Old Week Cafe', [v[0] for v in self.visits])
        self.assertEqual(self.stats['dated outside its week'], 1)

    def test_every_finding_names_a_listed_place(self):
        self.assertEqual((self.orphans, self.places), (0, 4))

    def test_one_visit_printed_twice_is_one_visit(self):
        all_rows = dp._vbh_table(ALL_PDF)[3]
        visits, stats, _un, _o, _p = dp._vbh_week(all_rows + [all_rows[2]], [], ('2026-11-01', '2026-11-07'),
                                                  '2026-12-14')
        self.assertEqual(sum(1 for v in visits if v[0] == 'Pine Cafe'), 1)
        self.assertEqual(stats['printed twice'], 1)

    def test_two_visits_of_one_place_share_its_findings_only_when_one_is_cited(self):
        all_rows = [['Oak Street Grill', '100 Oak St', 'November 2, 2026', '0', ''],
                    ['Oak Street Grill', '100 Oak St', 'November 5, 2026', '1', '']]
        vio = [['Oak Street Grill', '100 Oak St', 'C', 'Floor tiles cracked.', '']]
        visits = dp._vbh_week(all_rows, vio, ('2026-11-01', '2026-11-07'), '2026-12-14')[0]
        self.assertEqual([(v[2], len(v[5])) for v in visits], [('2026-11-02', 0), ('2026-11-05', 1)])


class Records(unittest.TestCase):

    def _rec(self, count, comment, rows=(), name='Oak Street Grill'):
        return dp._vbh_record(name, '100 Oak St', '2026-11-02', count, comment, list(rows))

    def test_the_score_is_the_printed_tiers(self):
        rec, why = self._rec(3, '', [('P', 'Raw eggs over lettuce.', ''), ('Pf', 'No test strips.', ''),
                                     ('C', 'Floor tiles cracked.', '')])
        self.assertEqual(why, '')
        self.assertEqual(rec['risk_score'], 100 - 5 - 2 - 1)
        self.assertEqual([l[1] for l in rec['violations']], ['priority', 'priority_foundation', 'core'])
        self.assertEqual((rec['city'], rec['state'], rec['zip'], rec['source_url']),
                         ('Evansville', 'IN', '', dp.VBH_PAGE))
        self.assertEqual(rec['source_id'], 'vbh_%s_20261102' % dp.make_restaurant_id('Oak Street Grill',
                                                                                      '100 Oak St', 'Evansville'))
        self.assertEqual(rec['total_violations'], 3)

    def test_a_blank_tier_takes_the_keyword_tier(self):
        rec, _ = self._rec(1, '', [('', 'Hand sink blocked.', '')])
        self.assertEqual(rec['violations'][0][1], dp.classify_violation('Hand sink blocked.')[1])

    def test_a_finding_with_no_words_still_counts(self):
        rec, _ = self._rec(1, '', [('Pf', '', '')])
        self.assertEqual(rec['risk_score'], 98)
        self.assertIn('no description', rec['violations'][0][2])

    def test_a_findings_comment_is_a_note_on_it(self):
        rec, _ = self._rec(1, '', [('Pf', 'No test strips.', 'Owner to order.')])
        self.assertEqual(rec['violations'][1][:2], [dp.NOTE_CATEGORY, dp.NOTE_TIER_ON_CITED])
        self.assertEqual(rec['risk_score'], 98)

    def test_a_clean_visit_that_says_so_has_no_line(self):
        for comment in ('No noted violations.', 'Observed no violations at time of inspection.', ''):
            rec, _ = self._rec(0, comment)
            self.assertEqual((rec['risk_score'], rec['violations'], rec['inspection_type']), (100, [], 'Inspection'))

    def test_any_other_comment_is_an_inspectors_note(self):
        rec, _ = self._rec(0, 'Owner asked about a new walk-in cooler.')
        self.assertEqual(rec['violations'], [[dp.NOTE_CATEGORY, dp.NOTE_TIER,
                                              'Owner asked about a new walk-in cooler.']])
        self.assertEqual(rec['risk_score'], 100)

    def test_an_opening_approval_ships_nothing(self):
        for comment in ('Approved for operation.', 'Approved for re- opening.', 'Approved to open.'):
            self.assertEqual(self._rec(0, comment), (None, 'an opening or re-opening approval'))

    def test_a_follow_up_that_found_everything_corrected_is_the_corrected_tag(self):
        rec, _ = self._rec(0, 'Prior violation corrected.')
        self.assertEqual((rec['followup_status'], rec['inspection_type'], rec['risk_score'], rec['violations']),
                         ('violations_corrected', 'Follow-up', None, []))
        self.assertIn(rec['source_url'], dp.FOLLOWUP_DATASET_URLS)

    def test_any_other_follow_up_ships_nothing(self):
        self.assertEqual(self._rec(1, 'Follow-up to complaint.', [('C', 'Hood filters dusty.', '')]),
                         (None, 'a follow-up'))
        self.assertEqual(self._rec(0, 'Prior violations not corrected.'), (None, 'a follow-up'))

    def test_a_visit_that_says_its_findings_were_corrected_on_site_is_graded(self):
        rec, _ = self._rec(1, 'Violation corrected during inspection.', [('P', 'Raw eggs over lettuce.', '')])
        self.assertEqual((rec['inspection_type'], rec['risk_score']), ('Inspection', 95))

    def test_names(self):
        self.assertEqual(dp._vbh_ship_name('RIVER CITY DINER'), dp._dvs_case('RIVER CITY DINER'))
        self.assertEqual(dp._vbh_ship_name('Pine Cafe, LLC'), 'Pine Cafe')
        self.assertTrue(dp._vbh_name_out('Speedway #9999'))
        self.assertEqual(dp._vbh_name_out('Cedar Elementary'), '')
        self.assertEqual(dp.institution_kind('Cedar Elementary', '', 'IN'), 'school')


class Fetch(unittest.TestCase):

    def _fetch(self, site, since='2026-10-01', **kw):
        page, blobs = site

        def get(session, url, binary=False):
            return page if url == dp.VBH_PAGE else blobs.get(url)
        self.holds, self.fresh = [], []
        with mock.patch.object(dp, '_vbh_get', get), \
                mock.patch.object(dp, '_set_group_status') as status, \
                mock.patch.object(dp, '_hold_window_start', lambda *a, **k: self.holds.append((a, k))), \
                mock.patch.object(dp, '_hold_freshness', lambda *a, **k: self.fresh.append((a, k))), \
                mock.patch.object(dp, '_hold_given_up', lambda *a, **k: False), \
                mock.patch.object(dp, '_note_source_lag'):
            with self.assertLogs('dinescores', level='INFO') as logs:
                got = dp.fetch_vanderburgh(since_date=since, **kw)
        self.status = status
        self.logs = '\n'.join(logs.output)
        return got

    def test_a_week_ships_its_visits(self):
        got = self._fetch(_site())
        by_name = {r['name']: r for r in got}
        self.assertEqual(sorted(by_name), ['Ash Noodles', 'Cedar Elementary', 'Elm Bakery', 'Oak Street Grill',
                                           'Pine Cafe', 'River City Diner'])
        self.assertEqual(by_name['Oak Street Grill']['risk_score'], 94)
        self.assertEqual(by_name['River City Diner']['risk_score'], 98)
        self.assertEqual(by_name['Cedar Elementary']['facility_kind'], 'school')
        self.assertEqual(by_name['Elm Bakery']['followup_status'], 'violations_corrected')
        self.assertEqual([r['inspection_date'] for r in got], sorted(r['inspection_date'] for r in got))
        self.assertEqual(self.holds, [])
        self.assertEqual(self.fresh, [])
        self.status.assert_not_called()

    def test_the_staff_name_in_a_file_name_is_never_logged(self):
        self._fetch(_site(files=[
            (BASE.format(m='11') + 'Staffname-November-Week-1-All.pdf', 'November Week 1 No Violations', b'<html>'),
        ]))
        self.assertNotIn('Staffname', self.logs)
        self.assertIn('November Week 1 No Violations', self.logs)

    def test_an_unread_file_holds_the_window_and_turns_the_group_red(self):
        site = _site(extra=[(BASE.format(m='11') + 'Week-2.pdf', 'November Week 2 Violations', b'%PDF-1.7 broken')])
        got = self._fetch(site)
        self.assertTrue(got)
        self.assertEqual(len(self.holds), 1)
        self.assertEqual(self.holds[0][1]['key'], 'report:november-week-2-violations')
        self.assertEqual(self.status.call_args[0][:2], (dp.VBH_GROUP, 'error'))

    def test_a_week_missing_one_of_its_files_is_held(self):
        all_only = [(BASE.format(m='11') + 'All.pdf', 'November Week 1 No Violations', ALL_PDF)]
        got = self._fetch(_site(files=all_only))
        self.assertEqual(got, [])
        self.assertEqual(self.fresh[0][0][1], '2026-11-01')
        self.assertEqual(self.fresh[0][1]['key'], 'week:2026-11-01')
        self.assertEqual(self.status.call_args[0][:2], (dp.VBH_GROUP, 'error'))

    def test_a_week_whose_findings_name_no_listed_place_is_held(self):
        vio, _ = _rows(100, [[f'Gone Place {i}', f'{i} Gone St', 'C', 'Wall dirty.', ''] for i in range(5)])
        files = [(BASE.format(m='11') + 'All.pdf', 'November Week 1 No Violations', ALL_PDF),
                 (BASE.format(m='11') + 'Vio.pdf', 'November Week 1 Violations',
                  _pdf([_head('vio', '11/01/2026', '11/07/2026') + vio]))]
        got = self._fetch(_site(files=files))
        self.assertEqual(got, [])
        self.assertEqual(self.fresh[0][1]['key'], 'week:2026-11-01')

    def test_a_week_before_the_counts_were_printed_ships_nothing(self):
        files = [(BASE.format(m='09') + 'Old-All.pdf', 'August Week 4 No Violations', OLD_ALL),
                 (BASE.format(m='09') + 'Old-Vio.pdf', 'August Week 4 Violations', OLD_VIO)]
        got = self._fetch(_site(files=files), since='2026-08-01')
        self.assertEqual(got, [])
        self.status.assert_not_called()

    def test_files_uploaded_before_the_window_are_not_downloaded(self):
        files = [(BASE.format(m='08') + 'Old-All.pdf', 'August Week 4 No Violations', OLD_ALL)]
        page, blobs = _site(extra=files)
        asked = []

        def get(session, url, binary=False):
            asked.append(url)
            return page if url == dp.VBH_PAGE else blobs.get(url)
        with mock.patch.object(dp, '_vbh_get', get), mock.patch.object(dp, '_set_group_status'), \
                mock.patch.object(dp, '_hold_window_start'), mock.patch.object(dp, '_note_source_lag'):
            dp.fetch_vanderburgh(since_date='2026-10-01')
        self.assertFalse(any('Old-All' in u for u in asked))

    def test_too_few_links_raise(self):
        with mock.patch.object(dp, '_vbh_get', lambda s, u, binary=False: '<p>nothing</p>'):
            with self.assertRaises(RuntimeError):
                dp.fetch_vanderburgh(since_date='2026-10-01')

    def test_a_backfill_chunk_stops_at_its_until_date(self):
        got = self._fetch(_site(), until_date='2026-11-03')
        self.assertTrue(got)
        self.assertTrue(all(r['inspection_date'] <= '2026-11-03' for r in got))

    def test_test_mode_returns_at_most_the_limit(self):
        with mock.patch.object(dp, 'VBH_HISTORY_START', '2000-01-01'):
            got = self._fetch(_site(), since=None, limit=2)
        self.assertLessEqual(len(got), 2)


# --- wiring -------------------------------------------------------------------

class Wiring(unittest.TestCase):

    def test_the_source_is_scored_on_the_printed_tiers(self):
        self.assertIn(dp.VBH_SOURCE, jev_reader.SOURCE_TIER_SOURCES)
        self.assertIn(dp.VBH_SOURCE, jev_reader.SOURCE_TIER_SCORE_SOURCES)
        self.assertEqual(jev_reader.score_policy(dp.VBH_SOURCE), 'source_tiers')
        self.assertEqual(jev_reader.tier_policy(dp.VBH_SOURCE), 'fixed')

    def test_the_slug_runs_on_sundays(self):
        wf = _text(ROOT, '.github', 'workflows', 'refresh-data.yml')
        self.assertIn('vanderburgh', re.search(r'SUNDAY="([^"]*)"', wf).group(1).split())
        for other in ('MIDWEEK', 'THURSDAY'):
            self.assertNotIn('vanderburgh', re.search(other + r'="([^"]*)"', wf).group(1).split())
        self.assertIn("(('vanderburgh', 'evansville'), VBH_GROUP, fetch_vanderburgh)", _text(dp.__file__))

    def test_every_record_links_the_page_everywhere(self):
        self.assertIn(dp.VBH_PAGE, dp.FOLLOWUP_DATASET_URLS)
        self.assertIn(f"'{dp.VBH_PAGE}'", _text(ROOT, 'functions', '_lib', 'followups.js'))
        # the search page list holds prefixes with no trailing slash
        self.assertIn(f"'{dp.VBH_PAGE.rstrip('/')}'", _text(ROOT, 'src', 'officialLink.js'))

    def test_no_name_is_defined_twice(self):
        src = _text(dp.__file__)
        self.assertEqual(len(re.findall(r'^def fetch_vanderburgh\(', src, re.M)), 1)
        self.assertEqual(len(re.findall(r'^VBH_SOURCE = ', src, re.M)), 1)

    def test_these_fixtures_name_nobody(self):
        text = _text(__file__)
        self.assertEqual(re.findall(r'[\w.+-]+@(?!example\.org)[\w-]+\.[a-z]{2,}', text), [])
        self.assertEqual(re.findall(r'\(\s*\d{3}\s*\)\s*\d{3}-\d{4}', text), [])
        json.dumps(text)


if __name__ == '__main__':
    unittest.main()
