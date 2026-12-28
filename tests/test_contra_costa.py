"""Contra Costa County CA (Contra Costa Health's food facility inspection
search and its report PDFs). Every fixture here is synthetic: the reports are
built below with the county's layout (positions, bold headings, marks) and
made-up places and people, and the pages are cut down to the elements the
reader looks for."""
import os
import sys
import unittest

sys.path.insert(0, os.path.join(os.path.dirname(__file__), '..'))

import dinescores_pipeline as dp  # noqa: E402
import jev_reader  # noqa: E402


def _esc(text):
    return text.replace('\\', '\\\\').replace('(', '\\(').replace(')', '\\)').encode('latin-1')


def _pdf(pages):
    """[[(y, x, bold, text)] per page] -> a PDF the pipeline's reader reads."""
    out = [b'%PDF-1.4\n']
    page_nums = [5 + 2 * i for i in range(len(pages))]

    def obj(num, body):
        out.append(b'%d 0 obj\n' % num + body + b'\nendobj\n')
    obj(1, b'<< /Type /Catalog /Pages 2 0 R >>')
    obj(2, b'<< /Type /Pages /Kids [' + b' '.join(b'%d 0 R' % n for n in page_nums)
        + b'] /Count %d >>' % len(pages))
    obj(3, b'<< /Type /Font /Subtype /Type1 /BaseFont /Helvetica >>')
    obj(4, b'<< /Type /Font /Subtype /Type1 /BaseFont /Helvetica-Bold >>')
    for num, runs in zip(page_nums, pages):
        content = b''.join(b'BT /%s 9 Tf 1 0 0 1 %d %d Tm (%s) Tj ET\n'
                           % (b'F2' if bold else b'F1', x, y, _esc(text)) for y, x, bold, text in runs)
        obj(num, b'<< /Type /Page /Parent 2 0 R /Resources << /Font << /F1 3 0 R /F2 4 0 R >> >> '
                 b'/Contents %d 0 R >>' % (num + 1))
        obj(num + 1, b'<< /Length %d >>\nstream\n' % len(content) + content + b'\nendstream')
    out.append(b'trailer << /Root 1 0 R >>\n%%EOF\n')
    return b''.join(out)


def _header(title='FOOD FACILITY ROUTINE INSPECTION REPORT', date='11/10/2026', placard='PASS',
            letterhead_top=-59):
    rows = [
        (-41, 189, True, title),
        (letterhead_top, 242, True, 'Environmental Health Division'),
        (letterhead_top - 16, 178, True, '2120 Diamond Boulevard, Suite 100, Concord, CA 94520'),
        (letterhead_top - 33, 175, True, '(925) 608-5500 FAX (925) 608-5502 (www.cchealth.org/eh)'),
        (-117, 18, False, 'DBA/Name:'), (-116, 66, False, 'TEST NOODLE HOUSE'),
        (-117, 360, False, 'Risk Category: '), (-117, 426, False, '3'),
        (-117, 492, False, 'Date:'), (-116, 522, False, date),
        (-129, 18, False, 'Address:'), (-129, 276, False, 'City/Zip:'), (-129, 456, False, 'Program Record #:'),
        (-134, 54, False, '100 SAMPLE ST'), (-134, 324, False, 'MARTINEZ, 94553'), (-134, 522, False, 'PR0000001'),
        (-147, 18, False, 'Owner/Operator:'), (-147, 252, False, 'Person in Charge:'),
        (-152, 78, False, 'EXAMPLE, PAT'), (-152, 318, False, 'PAT EXAMPLE'),
        (-195, 18, False, 'A $ 376 /hr (1hr minimum) fee may be charged for verified complaints'),
    ]
    if placard:
        rows.append((-226, 279, True, placard))
    return rows


def _footer(page=1, of=1):
    return [(-769, 18, False, 'Specialist Email: inspector@example.org'),
            (-771, 462, False, f'Page {page} of {of}'),
            (-778, 204, False, 'OWNER@EXAMPLE.COM; SECOND@EXAMPLE-RESTAURANT.CO')]


def _routine_report(placard='PASS', notes=(), bold_notes=(), extra_items=()):
    rows = _header(placard=placard) + [
        (-242, 270, True, 'Violation Comments'),
        (-267, 24, True, '07. Proper hot and cold holding temperatures'), (-267, 553, True, 'Major'),
        (-279, 24, False, 'Observations:'), (-279, 90, False, 'Cooked rice measured at 69 F on the counter.'),
        (-291, 24, False, 'Corrective Action:'),
        (-303, 24, False, 'Potentially hazardous foods shall be held at or below 41 F or at or above 135 F.'),
        (-330, 24, True, '22. No rodents, insects, birds, or animals'), (-330, 553, True, 'Minor'),
        (-342, 24, False, 'Observations:'),
        (-342, 90, False, 'Rodent droppings on the shelf above the prep table. Maria stated pest control'),
        (-354, 90, False, 'comes monthly.'),
        (-366, 24, False, 'Corrective Action:'),
        (-378, 24, False, 'The premises shall be kept free of vermin: rodents, cockroaches and flies.'),
        # the mark printed a hair off its heading's line
        (-400, 462, True, 'Corrected On Site'),
        (-404, 24, True, '35. Equipment/utensils-approved; installed; clean; good repair'),
        (-416, 24, False, 'Observations:'), (-416, 90, False, 'Grease on the hood filters. Cleaned during inspection.'),
        # ticked with no observation, which the history leaves out
        (-440, 24, True, '44. Floors, walls and ceiling: built, maintained and clean'),
    ] + list(extra_items) + [(-470, 200, True, 'General Inspection Observations')]
    y = -490
    for text in notes:
        rows.append((y, 24, False, text))
        y -= 24
    for text in bold_notes:
        rows.append((y, 24, True, text))
        y -= 24
    rows += [(-700, 24, False, 'Specialist: J. SAMPLE'), (-712, 24, False, 'Received by: P. EXAMPLE')]
    return _pdf([rows + _footer()])


FAC = {'id': 'FA0000001', 'name': 'TEST NOODLE HOUSE', 'street': '100 SAMPLE ST', 'city': 'MARTINEZ', 'zip': '94553',
       'history': [{'date': '2026-11-10', 'type': 'Routine Inspection', 'kind': 'routine', 'items': 3,
                    'majors': 1, 'placard': 'Green'}],
       'reports': [], 'full': True}
REP = {'irg': '0A1B2C3D-0000-4000-8000-000000000001', 'date': '2026-11-10', 'title': 'Routine Inspection',
       'kind': 'routine', 'permit': 'PR0000001', 'permit_type': 'RESTAURANT 26-49'}


def _shipped(report_bytes, fac=FAC, rep=REP):
    by_fac, unread, dups = dp._cceh_checked([(fac, rep, dp._cceh_report(report_bytes))])
    assert not unread, unread
    (fac2, reps), = by_fac.values()
    (rep2, report, action), = dp._cceh_plan(reps)
    return action, dp._cceh_record(fac2, rep2, report, dp._cceh_kind_of(fac2, rep2['permit_type']))


class ContraCostaReportTest(unittest.TestCase):

    def test_header_placard_items_and_marks(self):
        rep = dp._cceh_report(_routine_report())
        self.assertEqual((rep['name'], rep['date'], rep['street'], rep['city_zip'], rep['record'], rep['placard']),
                         ('TEST NOODLE HOUSE', '2026-11-10', '100 SAMPLE ST', 'MARTINEZ, 94553', 'PR0000001', 'Pass'))
        items = {it['item']: it for it in rep['items']}
        self.assertEqual(sorted(items), [7, 22, 35, 44])
        self.assertTrue(items[7]['major'])
        self.assertTrue(items[22]['minor'] and not items[22]['major'])
        self.assertTrue(items[35]['cos'])
        self.assertEqual(items[44]['words'], '')
        # the standard corrective action never reaches the words
        self.assertNotIn('vermin', items[22]['words'])
        self.assertIn('comes monthly', items[22]['words'])
        self.assertFalse(rep['closed'])

    def test_letterhead_higher_on_complaint_reports(self):
        rows = _header(title='COMPLAINT INVESTIGATION REPORT', placard='', letterhead_top=-31)
        rows = [(y if y > -100 else y + 20, x, b, t) for y, x, b, t in rows]
        rep = dp._cceh_report(_pdf([rows + [(-300, 200, True, 'General Inspection Observations'),
                                            (-320, 24, False, 'No violations observed at the time of the visit.')]
                                    + _footer()]))
        self.assertEqual((rep['name'], rep['date']), ('TEST NOODLE HOUSE', '2026-11-10'))

    def test_missing_page_and_heading_do_not_read(self):
        rows = _header() + [(-242, 270, True, 'Violation Comments')]
        with self.assertRaisesRegex(ValueError, 'pages'):
            dp._cceh_report(_pdf([rows + _footer(1, 2)]))
        with self.assertRaisesRegex(ValueError, 'before the first item'):
            dp._cceh_report(_pdf([rows + [(-279, 24, False, 'Corrective Action:'), (-291, 24, False, 'Code text.')]
                                  + _footer()]))

    def test_observation_with_no_heading_is_a_note(self):
        # The county prints some observations under no form item, and its
        # history does not count them: a certificate brought in, a sink with
        # no soap corrected on site. They ship as the inspector's notes.
        rows = _header() + [
            (-242, 270, True, 'Violation Comments'),
            (-267, 462, True, 'Corrected On Site'),
            (-279, 24, False, 'Observations:'), (-279, 90, False, 'No soap at the hand sink. Refilled.'),
            (-300, 24, True, '27. Food separated and protected'),
            (-313, 24, False, 'Observations:'), (-313, 90, False, 'Raw eggs above lettuce in the cooler.'),
            (-325, 24, False, 'Corrective Action:'),
            (-337, 24, False, 'Food must always be protected from contamination.'),
            (-349, 24, False, 'Observations:'), (-349, 90, False, 'Buildup on several knives.'),
            (-370, 24, True, '44. Floors, walls and ceiling: built, maintained and clean'),
            (-383, 24, False, 'Observations:'), (-383, 90, False, 'Holes in the wall by the back door.'),
        ]
        rep = dp._cceh_report(_pdf([rows + _footer()]))
        self.assertEqual([(it['item'], it['words']) for it in rep['items']],
                         [(27, 'Raw eggs above lettuce in the cooler.'), (44, 'Holes in the wall by the back door.')])
        self.assertFalse(rep['items'][0]['cos'])
        self.assertEqual(rep['loose'], ['No soap at the hand sink. Refilled. Corrected on site.',
                                        'Buildup on several knives.'])
        self.assertIn('Buildup on several knives.', ' '.join(line[2] for line in dp._cceh_notes(rep)))

    def test_score_lines_and_contacts(self):
        action, rec = _shipped(_routine_report(notes=(
            'Monthly pest control service provided. Hood cleaned twice a year by a contractor.',
            'Person in charge: Pat Example, (925) 555-0100.',
        )))
        self.assertEqual(action, 'inspection')
        # 7 Major: priority; 22 on a risk factor: priority foundation; 35: core.
        # 44 had no observation and the history leaves it out: not cited.
        self.assertEqual((rec['priority_violations'], rec['priority_foundation_violations'],
                          rec['core_violations'], rec['risk_score']), (1, 1, 1, 92))
        self.assertEqual(rec['results'], 'Pass')
        self.assertEqual(rec['source_url'], dp.CCEH_REPORT_URL.format(REP['irg']))
        # the visit's own key, not the report id the county keeps changing
        self.assertEqual(rec['source_id'], 'cceh_fa0000001_pr0000001_20261110_routine')
        self.assertEqual(rec['supersedes_source_id'], 'contracosta_')
        self.assertEqual((rec['name'], rec['address'], rec['city'], rec['zip']),
                         ('Test Noodle House', '100 Sample St', 'Martinez', '94553'))
        lines = [v[2] for v in rec['violations'] if v[0] != 'note']
        self.assertEqual(lines[0], '07: Cooked rice measured at 69 F on the counter.')
        self.assertTrue(lines[1].startswith('22: Rodent droppings on the shelf'))
        self.assertNotIn('Maria', lines[1])
        self.assertTrue(lines[2].endswith('Corrected on site.'))
        notes = [v[2] for v in rec['violations'] if v[0] == 'note']
        self.assertEqual(notes, ['Monthly pest control service provided. Hood cleaned twice a year by a contractor.'])
        text = ' '.join(v[2] for v in rec['violations'])
        for leak in ('@', 'EXAMPLE', 'Example', '555', 'SAMPLE, J'):
            self.assertNotIn(leak, text)

    def test_pest_title_when_no_words(self):
        rows = _header() + [
            (-242, 270, True, 'Violation Comments'),
            (-267, 24, True, '22. No rodents, insects, birds, or animals'), (-267, 553, True, 'Major'),
            (-279, 24, False, 'Corrective Action:'), (-291, 24, False, 'The premises shall be free of vermin.'),
        ]
        fac = dict(FAC, history=[dict(FAC['history'][0], items=1)])
        _, rec = _shipped(_pdf([rows + _footer()]), fac=fac)
        self.assertEqual(rec['violations'][0][2], dp.CCEH_PEST_TITLE)
        # the registered wording: a pest chip, never an F from the title alone
        self.assertTrue(jev_reader.cited_pest_item(dp.CCEH_PEST_TITLE))

    def test_conditional_pass_and_closure_caps(self):
        fac = dict(FAC, history=[dict(FAC['history'][0], placard='Yellow')])
        _, rec = _shipped(_routine_report(placard='CONDITIONAL PASS'), fac=fac)
        self.assertEqual((rec['risk_score'], rec['results']), (79, 'Conditional Pass'))
        _, rec = _shipped(_routine_report(placard='CLOSURE', notes=(
            'Facility is hereby closed by this Division due to rodent droppings.',)))
        self.assertEqual((rec['risk_score'], rec['results']), (65, 'Closure'))

    def test_history_placard_when_the_report_prints_none(self):
        fac = dict(FAC, history=[dict(FAC['history'][0], placard='Yellow')])
        _, rec = _shipped(_routine_report(placard=''), fac=fac)
        self.assertEqual(rec['results'], 'Conditional Pass')
        # a routine visit with no placard anywhere still ships, on its items
        fac = dict(FAC, history=[dict(FAC['history'][0], placard='')])
        action, rec = _shipped(_routine_report(placard=''), fac=fac)
        self.assertEqual((action, rec['risk_score'], rec['results']), ('inspection', 92, 'Inspected'))

    def test_history_count_and_duplicates(self):
        report = dp._cceh_report(_routine_report())
        # the history lists two items: the report's cited items do not match
        fac = dict(FAC, history=[dict(FAC['history'][0], items=2)])
        _, unread, _ = dp._cceh_checked([(fac, REP, report)])
        self.assertEqual(len(unread), 1)
        # a second, empty report of the same visit is the same visit filed twice
        empty = dp._cceh_report(_pdf([_header() + _footer()]))
        rep2 = dict(REP, irg='0A1B2C3D-0000-4000-8000-000000000002')
        by_fac, unread, dups = dp._cceh_checked([(FAC, REP, report), (FAC, rep2, empty)])
        self.assertEqual((len(unread), dups), (0, 1))
        self.assertEqual([r['irg'] for r, _ in by_fac['FA0000001'][1]], [REP['irg']])
        # the same visit listed twice, both copies full: one ships
        rep3 = dict(REP, irg='0A1B2C3D-0000-4000-8000-000000000003')
        by_fac, unread, dups = dp._cceh_checked([(FAC, rep3, report), (FAC, REP, report)])
        self.assertEqual((len(unread), dups), (0, 1))
        self.assertEqual([r['irg'] for r, _ in by_fac['FA0000001'][1]], [REP['irg']])


class ContraCostaHoldTest(unittest.TestCase):
    """A report its history disagrees with reads the same way next week: it
    is logged, never held (the 2025 backfill pinned the county at
    2025-02-02 that way). A report that does not download still holds."""

    def test_only_a_failed_download_holds(self):
        import requests
        from unittest import mock
        fac = dict(FAC, history=[dict(FAC['history'][0], items=2),
                                 {'date': '2026-11-12', 'type': 'Routine Inspection', 'kind': 'routine',
                                  'items': 0, 'majors': 0, 'placard': 'Green'}])
        mismatched = dict(REP)
        lost = dict(REP, irg='0A1B2C3D-0000-4000-8000-000000000009', date='2026-11-12')
        full = dict(fac, reports=[mismatched, lost])
        row = {'name': fac['name'], 'street': fac['street'], 'zip': fac['zip']}
        report = _routine_report()

        def pdf(irg):
            if irg == lost['irg']:
                raise requests.ConnectionError('reset')
            return report
        holds = {}
        with mock.patch.multiple(dp, CCEH_ZIPS=('94553',), CCEH_MIN_FACILITIES=0, CCEH_REREAD_PAUSE=0,
                                 CCEH_REREAD_DAYS=3650,
                                 _cceh_list_zip=lambda z: [row], _cceh_open=lambda r: [(fac, 'page')],
                                 _cceh_full=lambda page: page, _cceh_facility=lambda page: full,
                                 _cceh_pdf=pdf, _FRESHNESS_HOLDS=holds, _FETCH_DEADLINE=None), \
                self.assertLogs(dp.log, 'WARNING') as logs:
            out = dp.fetch_contra_costa(since_date='2026-11-01')
        self.assertEqual(out, [])
        self.assertEqual(sorted(holds.get(dp.CCEH_SOURCE, {})), [f"2026-11-12|{lost['irg']}"])
        self.assertTrue(any("does not read: 4 items against the history's 2" in m for m in logs.output))
        dp._GROUP_STATUS.pop(dp.CCEH_GROUP, None)

    def test_an_old_failed_download_does_not_hold(self):
        """While a backlog drains, a report older than the re-read margin
        that does not download is logged, not held: an earlier run read it,
        and holding it pinned the window at its date every week
        (2026-12-20). A recent one still holds."""
        import requests
        from datetime import date, timedelta
        from unittest import mock
        old = (date.today() - timedelta(days=dp.CCEH_REREAD_DAYS + 60)).isoformat()
        recent = (date.today() - timedelta(days=5)).isoformat()
        reps = [dict(REP, irg='0A1B2C3D-0000-4000-8000-000000000021', date=old),
                dict(REP, irg='0A1B2C3D-0000-4000-8000-000000000022', date=recent)]
        fac = dict(FAC, history=[dict(FAC['history'][0], date=recent)])
        full = dict(fac, reports=reps)
        row = {'name': FAC['name'], 'street': FAC['street'], 'zip': FAC['zip']}

        def pdf(irg):
            raise requests.ConnectionError('reset')
        holds = {}
        with mock.patch.multiple(dp, CCEH_ZIPS=('94553',), CCEH_MIN_FACILITIES=0, CCEH_REREAD_PAUSE=0,
                                 _cceh_list_zip=lambda z: [row], _cceh_open=lambda r: [(fac, 'page')],
                                 _cceh_full=lambda page: page, _cceh_facility=lambda page: full,
                                 _cceh_pdf=pdf, _FRESHNESS_HOLDS=holds, _FETCH_DEADLINE=None), \
                self.assertLogs(dp.log, 'WARNING') as logs:
            out = dp.fetch_contra_costa(since_date=(date.today() - timedelta(days=200)).isoformat())
        self.assertEqual(out, [])
        self.assertEqual(sorted(holds.get(dp.CCEH_SOURCE, {})), [f"{recent}|{reps[1]['irg']}"])
        self.assertTrue(any('1 reports from before' in m and 'not held' in m for m in logs.output))
        dp._GROUP_STATUS.pop(dp.CCEH_GROUP, None)

    def test_a_deadline_cut_drops_the_newest_reports(self):
        """Reports are read oldest first, so a deadline cut holds at the
        oldest report NOT read and the next window starts later. Read in
        facility order, the cut held the county at its window's first day
        every Sunday (2026-12-13)."""
        from unittest import mock
        reps = [dict(REP, irg=f'0A1B2C3D-0000-4000-8000-00000000001{i}', date=d)
                for i, d in enumerate(('2026-11-20', '2026-11-15', '2026-11-10'))]
        full = dict(FAC, reports=reps)
        row = {'name': FAC['name'], 'street': FAC['street'], 'zip': FAC['zip']}
        read, cut = [], []

        def pdf(irg):
            read.append(irg)
            cut.append(True)       # the deadline passes after the first report
            return _routine_report()
        holds = {}
        with mock.patch.multiple(dp, CCEH_ZIPS=('94553',), CCEH_MIN_FACILITIES=0, CCEH_REREAD_PAUSE=0,
                                 CCEH_WORKERS=1, _past_deadline=lambda: bool(cut),
                                 _cceh_list_zip=lambda z: [row], _cceh_open=lambda r: [(FAC, 'page')],
                                 _cceh_full=lambda page: page, _cceh_facility=lambda page: full,
                                 _cceh_pdf=pdf, _FRESHNESS_HOLDS=holds), \
                self.assertLogs(dp.log, 'INFO'):
            out = dp.fetch_contra_costa(since_date='2026-11-01')
        self.assertEqual(read, [reps[2]['irg']])
        self.assertEqual([r['inspection_date'] for r in out], ['2026-11-10'])
        self.assertEqual(sorted(holds.get(dp.CCEH_SOURCE, {})),
                         [f"2026-11-15|{reps[1]['irg']}", f"2026-11-20|{reps[0]['irg']}"])
        self.assertTrue(all(not counted for counted, _ in holds[dp.CCEH_SOURCE].values()))
        dp._GROUP_STATUS.pop(dp.CCEH_GROUP, None)


def _r(date, kind, placard='', closed=False, reopened=False, not_health=False):
    return ({'irg': date + kind, 'date': date, 'kind': kind},
            {'placard': placard, 'closed': closed, 'reopened': reopened, 'not_health': not_health})


class ContraCostaPlanTest(unittest.TestCase):

    def _plan(self, *visits):
        return [(rep['date'], rep['kind'], action) for rep, _, action in dp._cceh_plan(list(visits))]

    def test_closure_still_closed_reopening(self):
        self.assertEqual(self._plan(
            _r('2026-11-10', 'routine', 'Closure', closed=True),
            _r('2026-11-13', 'reinspection', closed=True),
            _r('2026-11-13', 'replacard', 'Placard Pending', reopened=True),
            _r('2026-12-01', 'replacard', 'Closure', closed=True),
            _r('2026-12-20', 'reinspection'),
        ), [('2026-11-10', 'routine', 'inspection'), ('2026-11-13', 'reinspection', 'still closed'),
            ('2026-11-13', 'replacard', 'reopening'), ('2026-12-01', 'replacard', 'inspection'),
            ('2026-12-20', 'reinspection', 'follow-up')])

    def test_reopening_with_a_placard_and_findings_is_scored(self):
        closed = _r('2026-12-10', 'routine', 'Closure', closed=True)
        reopen = _r('2026-12-17', 'replacard', 'Conditional Pass', reopened=True)
        reopen[1]['items'] = [{'num': 7, 'mark': 'major'}]
        self.assertEqual(self._plan(closed, reopen),
                         [('2026-12-10', 'routine', 'inspection'), ('2026-12-17', 'replacard', 'inspection')])
        clean = _r('2026-12-17', 'replacard', 'Pass', reopened=True)
        self.assertEqual(self._plan(closed, clean)[1][2], 'reopening')

    def test_a_later_closure_is_a_new_one(self):
        self.assertEqual(self._plan(
            _r('2026-07-01', 'routine', 'Closure', closed=True),
            _r('2026-07-02', 'reinspection', closed=True),
            _r('2026-10-06', 'complaint', closed=True),
        ), [('2026-07-01', 'routine', 'inspection'), ('2026-07-02', 'reinspection', 'still closed'),
            ('2026-10-06', 'complaint', 'inspection')])

    def test_complaints_and_followups_ship_only_closures(self):
        self.assertEqual(self._plan(
            _r('2026-05-01', 'complaint'),
            _r('2026-05-02', 'reinspection', 'Pass'),
            _r('2026-05-03', 'reinspection', reopened=True),
        ), [('2026-05-01', 'complaint', 'follow-up'), ('2026-05-02', 'reinspection', 'inspection'),
            ('2026-05-03', 'reinspection', 'follow-up')])

    def test_fire_closure_changes_no_grade(self):
        self.assertEqual(self._plan(
            _r('2026-05-01', 'complaint', closed=True, not_health=True),
            _r('2026-05-05', 'reinspection', reopened=True),
        ), [('2026-05-01', 'complaint', 'not a health closure'), ('2026-05-05', 'reinspection', 'follow-up')])

    def test_closure_wording(self):
        def closed(note):
            rows = _header(placard='') + [(-300, 200, True, 'General Inspection Observations'), (-320, 24, False, note)]
            return dp._cceh_report(_pdf([rows + _footer()]))
        self.assertTrue(closed('Facility is hereby closed due to no hot water.')['closed'])
        self.assertTrue(closed('PERMIT SUSPENDED due to an imminent health hazard.')['closed'])
        self.assertFalse(closed('This facility was closed on 3/4/26 for no hot water.')['closed'])
        rep = closed('Facility was closed on 3/4/26. Hot water is available and the facility is okay to re-open.')
        self.assertTrue(rep['reopened'])
        rep = closed('Facility is hereby closed due to extensive fire damage. Submit plans for the remodel.')
        self.assertTrue(rep['closed'] and rep['not_health'])
        rep = closed('Facility is hereby closed due to fire damage and rodent droppings in the kitchen.')
        self.assertFalse(rep['not_health'])


FACILITY_PAGE = '''<html><body><h2>Inspection History</h2>
<span id="MainContent_CCCHSDSearchCtl_CCCHSDFacilityCtl_NameLBL" title="FA0000001">TEST NOODLE HOUSE</span>
<a id="MainContent_CCCHSDSearchCtl_CCCHSDFacilityCtl_AddressHL" href="https://maps.example/">100 SAMPLE ST<br />MARTINEZ, CA 94553</a>
<a id="MainContent_CCCHSDSearchCtl_CCCHSDFacilityInspectionReportsCtl_ShowFullReportsLBTN" href="javascript:x">View full inspection reports...</a>
<a id="MainContent_CCCHSDSearchCtl_CCCHSDFacilityInspectionReportsCtl_ReportsGridView_DocumentTitleHL_0" href="https://hsdmobile.cchealth.org/WSFFISMobile/ViewOBDInspectionReport.aspx?IRG=0a1b2c3d-0000-4000-8000-000000000001" target="_blank">11/10/2026 Routine Inspection</a>
</td><td><span id="MainContent_CCCHSDSearchCtl_CCCHSDFacilityInspectionReportsCtl_ReportsGridView_Label3_0" title="PR0000001">RESTAURANT 26-49</span>
<table id="MainContent_CCCHSDSearchCtl_CCCHSDFacilityInspectionsCtl_InspectionsGridView">
<tr><td valign="top"><font face="Verdana" color="Black"><b>11/10/2026</b></font></td><td valign="top"><font face="Verdana" color="Black">
<span id="MainContent_CCCHSDSearchCtl_CCCHSDFacilityInspectionsCtl_InspectionsGridView_Label1_0"><b>Routine Inspection</b></span>
<span id="x_ViolationsGridView_0_ViolationDescriptionLBL_0">MAJOR violation - Proper hot and cold holding temperatures<br /></span>
<span id="x_ViolationsGridView_0_ViolationDescriptionLBL_1">Minor violation - No rodents, insects, birds, or animals<br /></span>
<span id="x_ViolationsGridView_0_ViolationDescriptionLBL_2">35. Equipment/utensils-approved; installed; clean; good repair<br /></span>
</font></td><td valign="top"><img id="x_InspectionsGridView_GradeIMG_0" title="Green: Pass - no more than one major violation" src="g.png" /></td></tr>
<tr><td valign="top" style="font-weight:bold;">05/02/2026</td><td valign="top" style="font-weight:normal;">
<span id="MainContent_CCCHSDSearchCtl_CCCHSDFacilityInspectionsCtl_InspectionsGridView_Label1_1" style="font-weight:bold;">REINSPECTION</span>
</td><td valign="top"><img id="x_InspectionsGridView_GradeIMG_1" title="Red: Closed - the facility is closed" src="r.png" /></td></tr>
</table></body></html>'''

RESULTS_PAGE = '''<html><body><span>2 matches.</span><table id="x_ResultsGridView">
<tr><th>Name</th></tr>
<tr><td><a id="x_FacilityNameLBTN_0" href="javascript:__doPostBack(&#39;ctl00$MainContent$CCCHSDSearchCtl$ResultsGridView$ctl02$FacilityNameLBTN&#39;,&#39;&#39;)">TEST NOODLE HOUSE</a></td>
<td><span id="x_AddressLBL_0">100 SAMPLE ST, </span><span id="x_Label5a_0">MARTINEZ</span></td></tr>
<tr><td><a id="x_FacilityNameLBTN_1" href="javascript:__doPostBack(&#39;ctl00$MainContent$CCCHSDSearchCtl$ResultsGridView$ctl03$FacilityNameLBTN&#39;,&#39;&#39;)">SAMPLE TACOS &amp; MORE</a></td>
<td><span id="x_AddressLBL_1">200 EXAMPLE AVE</span><span id="x_Label5a_1">PACHECO</span></td></tr>
</table></body></html>'''


class ContraCostaPagesTest(unittest.TestCase):

    def test_facility_page_both_markups(self):
        fac = dp._cceh_facility(FACILITY_PAGE)
        self.assertEqual((fac['id'], fac['name'], fac['street'], fac['city'], fac['zip'], fac['full']),
                         ('FA0000001', 'TEST NOODLE HOUSE', '100 SAMPLE ST', 'MARTINEZ', '94553', True))
        h = fac['history']
        self.assertEqual([(x['date'], x['kind'], x['items'], x['majors'], x['placard']) for x in h],
                         [('2026-11-10', 'routine', 3, 1, 'Green'), ('2026-05-02', 'reinspection', 0, 0, 'Red')])
        self.assertEqual(fac['reports'], [{
            'irg': '0A1B2C3D-0000-4000-8000-000000000001', 'date': '2026-11-10', 'title': 'Routine Inspection',
            'kind': 'routine', 'permit': 'PR0000001', 'permit_type': 'RESTAURANT 26-49'}])

    def test_results_grid(self):
        rows = dp._cceh_results(RESULTS_PAGE)
        self.assertEqual(dp._cceh_match_count(RESULTS_PAGE), 2)
        self.assertEqual([(r['name'], r['street'], r['city']) for r in rows],
                         [('TEST NOODLE HOUSE', '100 SAMPLE ST', 'MARTINEZ'),
                          ('SAMPLE TACOS & MORE', '200 EXAMPLE AVE', 'PACHECO')])
        self.assertTrue(rows[0]['target'].endswith('ctl02$FacilityNameLBTN'))

    def test_types_names_and_kinds(self):
        for t in ('RESTAURANT 0-25', 'BAKERY 0-2500 SQ FT', 'COCKTAIL LOUNGE/BAR', 'SCHOOL CAFETERIA',
                  'SCHOOL W/1 ON-CAMPUS FOOD SERVICE LOCATION', 'SNF 51-100 BEDS'):
            self.assertTrue(dp._cceh_type_ships(t), t)
        for t in ('RETAIL MARKETS 2501-6000 SQ FT', 'CATERING OPERATION', 'INTERMITTENT SNACK BAR',
                  'SCHOOL LUNCH/FEEDING PROGRAM HOURLY CHARGE', 'CHARITABLE FEED NON-FOOD BANK PERMIT',
                  'PUBLIC POOL', 'EVENT CENTER'):
            self.assertFalse(dp._cceh_type_ships(t), t)
        fac = {'name': 'SAMPLE HIGH SCHOOL'}
        self.assertEqual(dp._cceh_kind_of(fac, 'SCHOOL CAFETERIA'), 'school')
        self.assertEqual(dp._cceh_kind_of({'name': 'SAMPLE CARE CENTER'}, 'SNF 51-100 BEDS'), 'care')
        self.assertTrue(dp._cceh_name_ships('TEST NOODLE HOUSE'))

    def test_registered(self):
        self.assertIn(dp.CCEH_SOURCE, jev_reader.SOURCE_TIER_SOURCES)


if __name__ == '__main__':
    unittest.main()
