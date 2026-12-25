"""Tests for Iowa's old statewide inspection site (iowa.safefoodinspection.com,
frozen 2026-10-14). No network and no saved file: the search grid is written
here in the site's markup and each report is a small PDF laid out the way
the state's are (the header with the inspecting department, the 57-item
grid, the cited provisions with their P / PF / C, the published comment and
the signatures), with made-up places and made-up people. The reports name
the permit holder, the person in charge and the inspector and print a
telephone; the fixtures carry made-up values in those places only to prove
they never ship."""
import json
import os
import sys
import threading
import unittest
from unittest import mock

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, ROOT)
import dinescores_pipeline as dp  # noqa: E402
import jev_reader  # noqa: E402

PEOPLE = ('Robin Placeholder', 'Casey Examplename', 'Jordan Sample Holder', '555-0100')


def _esc(text):
    return text.replace('\\', '\\\\').replace('(', '\\(').replace(')', '\\)').encode('cp1252')


def _pdf(pages):
    """pages: [[(x, y, text)]] in PDF coordinates (y up)."""
    objs = [
        (1, b'<< /Type /Catalog /Pages 2 0 R >>'),
        (2, b'<< /Type /Pages /Kids [%s] /Count %d >>'
            % (b' '.join(b'%d 0 R' % (10 + 2 * i) for i in range(len(pages))), len(pages))),
        (5, b'<< /Type /Font /Subtype /Type1 /BaseFont /Helvetica /Encoding /WinAnsiEncoding >>'),
    ]
    for i, rows in enumerate(pages):
        content = b''
        for x, y, text in rows:
            content += b'BT\n/F1 7 Tf\n1 0 0 1 %.2f %.2f Tm\n(%s) Tj\nET\n' % (x, y, _esc(text))
        objs.append((10 + 2 * i, b'<< /Type /Page /Parent 2 0 R /MediaBox [0 0 612 792] /Contents %d 0 R '
                                 b'/Resources << /Font << /F1 5 0 R >> >> >>' % (11 + 2 * i)))
        objs.append((11 + 2 * i, b'<< /Length %d >>\nstream\n%s\nendstream' % (len(content), content)))
    out = b'%PDF-1.4\n'
    for num, obj in objs:
        out += b'%d 0 obj\n%s\nendobj\n' % (num, obj)
    return out + b'trailer\n<< /Root 1 0 R >>\n%%EOF\n'


def report(entries=(), out=None, cos=(), repeat=(), rf_count=None, reason='Routine', date='8/14/2026',
           comment=(), grid_items=57):
    """A report. entries: [(item, code, level, [comment rows], due)]; the grid
    marks out `out` (default: the cited items)."""
    out = {e[0] for e in entries} if out is None else set(out)
    if rf_count is None:
        rf_count = len({i for i in out if i <= 29})
    p0 = [(488, 738, 'Page 1 of 2'), (211, 722, 'Food Establishment Inspection Report'),
          (39, 705, 'Fable County Public Health'), (235, 705, 'No. Of Risk Factor/Intervention Violations'),
          (436, 705, str(rf_count)), (447, 705, 'Date: '), (467, 705, date),
          (447, 697, 'Time In: '), (476, 697, '9:00 AM'),
          (39, 688, '100 Example Ave'), (235, 688, 'No. Of Repeat Factor/Intervention Violations'),
          (436, 688, str(len(repeat))), (447, 688, 'Time Out:'), (480, 688, '9:40 AM'),
          (39, 680, 'Fable City, IA 50000'),
          (39, 668, 'Establishment: '), (91, 668, 'FABLE GRILL'), (235, 668, 'Address: '), (267, 668, '100 OAK ST'),
          (341, 668, 'City/State: '), (406, 668, 'Zip: '), (420, 668, '50309'), (497, 668, 'Telephone: '),
          (536, 668, PEOPLE[3]),
          (341, 660, 'DES MOINES'), (364, 660, ', IA'),
          (39, 649, 'License/Permit#:'), (235, 649, 'Permit Holder: '), (285, 649, PEOPLE[2]),
          (341, 649, 'Inspection '), (406, 649, 'Est. Type: '), (497, 649, 'Risk Category: '),
          (39, 641, ' 12345 - Food Service Establishment License'), (341, 641, 'Reason: '), (371, 641, reason),
          (497, 641, 'Risk Level 3 (High)'),
          (151, 626, 'FOODBORNE ILLNESS RISK FACTORS AND PUBLIC HEALTH INTERVENTIONS')]
    left = list(range(1, 15)) + list(range(30, 43))
    right = list(range(15, 30)) + list(range(43, 58))
    for col, items in ((0, left), (1, right)):
        for n, item in enumerate(items):
            if item > grid_items:
                continue
            y = 600 - 10 * n
            status = 'OUT' if item in out else 'IN'
            if item in cos:
                status += ', (*)'
            if item in repeat:
                status += ', R'
            if col == 0:
                p0 += [(44 if item >= 10 else 48, y, f'{item}.'), (58, y, f'Grid item {item}'), (274, y, status)]
            else:
                p0 += [(302, y, f'{item}.'), (316, y, f'Grid item {item}'), (549, y, status)]
    p1 = [(487, 738, 'Page 2 of 2'), (180, 703, 'P - Priority          PF- Priority Foundation          C - Core'),
          (151, 684, 'FOODBORNE ILLNESS RISK FACTORS AND PUBLIC HEALTH INTERVENTIONS'),
          (47, 662, 'Item '), (78, 662, 'Violation of '), (126, 662, 'Priority Level'), (319, 662, 'Comment'),
          (506, 662, 'Correct By Date'), (42, 654, 'Number'), (89, 654, 'Code')]
    y = 638
    for item, code, level, words, due in entries:
        p1 += [(39, y, f'{item}.'), (75, y, code), (125, y, level), (175, y, words[0]), (499, y, due)]
        for w in words[1:]:
            y -= 8
            p1.append((175, y, w))
        y -= 16
    p1 += [(-32, 364, 'Unofficial Copy'), (41, y - 10, 'Inspection Published Comment:')]
    y -= 18
    for c in comment:
        p1.append((41, y, c))
        y -= 8
    p1 += [(39, y - 10, 'The following guidance documents have been issued:'),
           (112, y - 60, PEOPLE[0]), (428, y - 60, PEOPLE[1]), (97, y - 69, 'Person In Charge'),
           (445, y - 69, 'Inspector'), (270, 58, 'Visit dial.iowa.gov')]
    return _pdf([p0, p1])


ROW = {'name': 'FABLE GRILL', 'address': '100 Oak St  Des Moines, IA 50309', 'jurisdiction': 'DIA', 'visits': []}


def record(pdf, day='2026-08-14', row=ROW):
    return dp._ia_record(row, day, dp._ia_report(pdf), dp.IA_URL)


class ReportTests(unittest.TestCase):
    def test_routine_report_is_scored_on_its_printed_levels(self):
        pdf = report(entries=[
            (22, '3-501.16(A)(2)', 'P', ['Observation: Milk at 45F in the reach-in cooler.',
                                         'Corrected by: moved the milk to the walk-in.'], 'COS'),
            (16, '4-501.114', 'P', ['Observation: Sanitizer bucket above 400ppm.'], '8/17/2026'),
            (16, '4-601.11(A)', 'PF', ['Observation: Slicer has dried food debris.'], '8/20/2026'),
            (16, '4-601.11(A)', 'C', ['Observation: Slicer guard dusty.'], '8/20/2026'),
            (55, '6-501.12', 'C', ['Observation: Floor under the fryer greasy.'], '8/28/2026'),
        ], cos={22}, repeat={55}, comment=['Discussed date marking with the manager.'])
        rec, why, _dropped = record(pdf)
        self.assertEqual(why, '')
        # 3-501.16 P, 4-501.114 P, 4-601.11 PF (its worst), 6-501.12 C
        self.assertEqual((rec['priority_violations'], rec['priority_foundation_violations'], rec['core_violations']),
                         (2, 1, 1))
        self.assertEqual(rec['risk_score'], 100 - 10 - 2 - 1)
        self.assertEqual((rec['name'], rec['address'], rec['city'], rec['state'], rec['zip']),
                         ('Fable Grill', '100 Oak St', 'Des Moines', 'IA', '50309'))
        self.assertEqual(rec['source_id'], 'ia_12345_20260814')
        lines = [v[2] for v in rec['violations'] if v[0] != dp.NOTE_CATEGORY]
        self.assertEqual(lines[0], '22: Milk at 45F in the reach-in cooler. Corrected by: moved the milk to the walk-in.')
        self.assertIn('55: Floor under the fryer greasy. Repeat violation.', lines)
        notes = [v[2] for v in rec['violations'] if v[0] == dp.NOTE_CATEGORY]
        self.assertEqual(notes, ['Discussed date marking with the manager.'])

    def test_people_and_the_telephone_never_ship(self):
        pdf = report(entries=[(10, '6-301.11', 'PF', ['Observation: No soap at the hand sink.'], 'COS')],
                     comment=['A routine inspection was conducted on 8/14/26.', 'Robin Placeholder was present.',
                              'Keep soap stocked at every hand sink.'])
        rec, _why, dropped = record(pdf)
        blob = json.dumps(rec)
        for value in PEOPLE + ('Placeholder', 'Examplename'):
            self.assertNotIn(value, blob)
        self.assertEqual(dropped, 1)
        self.assertIn('10: No soap at the hand sink. Corrected on site.', blob)
        self.assertIn('Keep soap stocked at every hand sink.', blob)
        self.assertNotIn('routine inspection was conducted', blob)

    def test_clean_report_ships_at_100(self):
        rec, why, _ = record(report())
        self.assertEqual(rec['risk_score'], 100)

    def test_a_report_that_does_not_cross_check_is_unread(self):
        cases = [
            report(entries=[(22, '3-501.16', 'P', ['Observation: Milk at 45F.'], 'COS')], out={22, 20}),
            report(entries=[(22, '3-501.16', 'X', ['Observation: Milk at 45F.'], 'COS')]),
            report(grid_items=30),
        ]
        for pdf in cases:
            with self.assertRaises(dp._IaUnread):
                record(pdf)
        with self.assertRaises(dp._IaUnread):
            record(report(), day='2026-08-15')

    def test_a_header_count_that_counts_otherwise_still_reads(self):
        rec, _why, _ = record(report(entries=[(22, '3-501.16', 'P', ['Observation: Milk at 45F.'], 'COS')],
                                     rf_count=3))
        self.assertEqual(rec['risk_score'], 95)

    def test_a_provision_printed_with_no_level_takes_its_items_tier(self):
        rec, _why, _ = record(report(entries=[(48, '4-303.11', ' ', ['Observation: No sanitizer set up.'], 'COS'),
                                              (35, '3-501.13(A)', ' ', ['Observation: Fish thawing in ROP.'], 'COS')]))
        tiers = {v[2].split(':')[0]: v[1] for v in rec['violations']}
        self.assertIn(tiers['48'], ('priority', 'priority_foundation', 'core'))
        self.assertIn(tiers['35'], ('priority', 'priority_foundation', 'core'))

    def test_other_visits_ship_nothing(self):
        rec, why, _ = record(report(reason='Physical Recheck'))
        self.assertIsNone(rec)

    def test_closure_caps_at_65(self):
        pdf = report(entries=[(38, '6-501.111', 'P', ['Observation: Live cockroaches in the dish area.',
                                                      'The establishment is closed until a recheck.'], '8/15/2026')])
        rec, _why, _ = record(pdf)
        self.assertEqual(rec['risk_score'], 65)
        self.assertEqual(rec['results'], 'Closed')

    def test_place_reads_the_grid_address_and_the_name(self):
        row = dict(ROW, name='FORT, THE', address='100 Oak St  West Des Moines, IA 50265-1234')
        self.assertEqual(dp._ia_place(row, {'street': '', 'city': '', 'zip': ''}),
                         ('The Fort', '100 Oak St', 'West Des Moines', '50265'))
        row = dict(ROW, address='odd')
        self.assertEqual(dp._ia_place(row, {'street': '100 OAK ST', 'city': 'DES MOINES , IA', 'zip': '50309'}),
                         ('Fable Grill', '100 Oak St', 'Des Moines', '50309'))

    def test_source_is_scored_from_its_levels(self):
        self.assertIn(dp.IA_SOURCE, jev_reader.SOURCE_TIER_SCORE_SOURCES)
        self.assertIn(dp.IA_SOURCE, jev_reader.SOURCE_TIER_SOURCES)


def grid_row(name, address, date, typ, n, past=()):
    past_rows = ''.join(
        f'<tr class="GridItem" NonFormattedNameAddress="{name}"><td align="center">{d}</td>'
        f'<td align="center" style="width:10%;">{t}</td><td align="center"></td><td align="center">'
        f'<input type="image" name="ctl00$MainContent$gvInspections$ctl{n:02d}$gvPastInspections$ctl{k + 2:02d}'
        f'$btnInspectionReport" /></td></tr>' for k, (d, t) in enumerate(past))
    return (f'<tr class="GridItem" NonFormattedNameAddress="{name} {address}">\n<td style="width:20%;">\n'
            f'{name}<BR><div style="font-size:9px">{address} </div> <div style="font-size:9px">{PEOPLE[3]} </div>\n'
            f'</td><td align="center" style="width:10%;">{date}</td><td align="center" style="width:10%;">{typ}</td>'
            f'<td style="width:10%;">DIA</td><td align="center" style="width:10%;"><a>Violation(s) 1</a></td>'
            f'<td align="center" style="width:3%;"><input type="image" name="ctl00$MainContent$gvInspections$ctl{n:02d}'
            f'$btnInspectionReport" /></td><td style="width:10%;"><table class="Grid"><tr class="GridHeader"><th>x</th></tr>'
            f'{past_rows}</table></td></tr>')


def result_page(rows, count):
    return ('<html><form><input type="hidden" name="__VIEWSTATE" value="vs" />'
            '<table>' + ''.join(rows) + f'</table><span class="summaryRow"><CENTER>{count} record(s) found. </CENTER>'
            '</span></form></html>')


class GridTests(unittest.TestCase):
    def test_rows_read_the_latest_and_past_visits(self):
        page = result_page([grid_row('FABLE GRILL', '100 Oak St  Des Moines, IA 50309', '08/14/2026', 'Routine', 2,
                                     past=[('02/03/2026', 'Physical Recheck'), ('01/20/2026', 'Routine')])], 1)
        rows = dp._ia_rows(page)
        self.assertEqual(len(rows), 1)
        self.assertEqual(rows[0]['name'], 'FABLE GRILL')
        self.assertEqual(rows[0]['address'], '100 Oak St  Des Moines, IA 50309')
        self.assertEqual([(d, t) for d, t, _b in rows[0]['visits']],
                         [('2026-08-14', 'Routine'), ('2026-02-03', 'Physical Recheck'), ('2026-01-20', 'Routine')])
        self.assertNotIn(PEOPLE[3], json.dumps(rows))

    def test_chunks_cover_the_window(self):
        chunks = dp._ia_chunks('2026-09-01', '2026-10-14')
        rest = [c for c in chunks if c[0] == 'Restaurant/Caterer']
        self.assertEqual(rest[0][1], '2026-09-01')
        self.assertEqual(rest[-1][2], '2026-10-14')
        self.assertEqual(len({c[0] for c in chunks}), len(dp.IA_CLASSES))

    def test_a_window_after_the_freeze_reads_nothing(self):
        with mock.patch.object(dp, '_ia_post', side_effect=AssertionError('no request')):
            self.assertEqual(dp.fetch_iowa(since_date='2026-11-01'), [])

    def test_job_splits_a_full_search_and_reads_reports(self):
        page = result_page([grid_row('FABLE GRILL', '100 Oak St  Des Moines, IA 50309', '08/14/2026', 'Routine', 2,
                                     past=[('01/20/2023', 'Routine')]),
                            grid_row('FABLE COUNTY JAIL', '1 Jail Rd  Des Moines, IA 50309', '08/10/2026', 'Routine', 3)], 2)
        searched = []

        def fake_search(session, cls, a, b):
            searched.append((a, b))
            return (dp.IA_SEARCH_CAP, '') if (a, b) == ('2026-08-01', '2026-08-15') else (2, page)

        pdf = report(entries=[(22, '3-501.16', 'P', ['Observation: Milk at 45F.'], 'COS')])

        def fake_post(session, data=None, url=dp.IA_URL, binary=False):
            if binary:
                return pdf
            return "<script>window.open('/Common/ExternalFileViewer.aspx?ID=1&amp;Key=2')</script>"
        state = {'reports': 0, 'lock': threading.Lock()}
        with mock.patch.object(dp, '_ia_search', side_effect=fake_search), \
                mock.patch.object(dp, '_ia_post', side_effect=fake_post):
            res = dp._ia_job(('Restaurant/Caterer', '2026-08-01', '2026-08-15'), dp.IA_HISTORY_START, 0, state)
        self.assertEqual(searched[0], ('2026-08-01', '2026-08-15'))
        self.assertEqual(len(searched), 3)
        self.assertEqual(res['failed'], '')
        # the jail is left out; the 2023 visit is before the history start
        self.assertEqual(len(res['records']), 2)
        self.assertEqual(res['records'][0]['risk_score'], 95)
        self.assertEqual(res['skipped']['an excluded institution by name'], 2)


    def test_history_chunk_ships_only_its_window(self):
        page = result_page([grid_row('FABLE GRILL', '100 Oak St  Des Moines, IA 50309', '08/14/2026', 'Routine', 2,
                                     past=[('03/05/2025', 'Routine'), ('01/20/2023', 'Routine'),
                                           ('06/02/2021', 'Routine')])], 1)
        posted = []

        def fake_post(session, data=None, url=dp.IA_URL, binary=False):
            if binary:
                return report(entries=[(22, '3-501.16', 'P', ['Observation: Milk at 45F.'], 'COS')],
                              date='1/20/2023')
            posted.append(data)
            return "<script>window.open('/Common/ExternalFileViewer.aspx?ID=1&amp;Key=2')</script>"
        state = {'reports': 0, 'lock': threading.Lock()}
        with mock.patch.object(dp, '_ia_search', return_value=(1, page)), \
                mock.patch.object(dp, '_ia_post', side_effect=fake_post):
            res = dp._ia_job(('Restaurant/Caterer', '2026-08-01', '2026-08-15'), '2023-01-01', 0, state,
                             '2024-09-30')
        # only the 2023 visit is in the window: 2026 and 2025 are stored, 2021 is before it
        self.assertEqual(len(posted), 1)
        self.assertEqual([r['inspection_date'] for r in res['records']], ['2023-01-20'])

    def test_fetch_reads_the_history_window_from_tp_history(self):
        seen = {}

        def fake_job(job, visit_from, limit_reports, state, visit_to=dp.IA_LAST_DAY):
            seen[(visit_from, visit_to)] = True
            return {'records': [], 'skipped': {}, 'unread': {}, 'listed': 0, 'reports': 0,
                    'dropped': 0, 'cut': False, 'failed': ''}
        env = {'TP_HISTORY': '2023-01-01..2024-10-01', 'BACKFILL_UNTIL_DATE': '2026-10-14'}
        with mock.patch.dict(os.environ, env), mock.patch.object(dp, '_ia_job', side_effect=fake_job):
            dp.fetch_iowa(since_date='2026-10-01')
        self.assertEqual(list(seen), [('2023-01-01', '2024-09-30')])
        seen.clear()
        with mock.patch.dict(os.environ, {'BACKFILL_UNTIL_DATE': '2026-10-14'}), \
                mock.patch.object(dp, '_ia_job', side_effect=fake_job):
            os.environ.pop('TP_HISTORY', None)
            dp.fetch_iowa(since_date='2026-10-01')
        self.assertEqual(list(seen), [(dp.IA_HISTORY_START, dp.IA_LAST_DAY)])


if __name__ == '__main__':
    unittest.main()
