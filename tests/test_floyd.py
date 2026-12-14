"""Tests for the Floyd County (IN) Health Department's report pages and
report PDFs. No network and no saved file: the index and year pages are
written here in in.gov's markup and each report is a small PDF laid out the
way the department's are (State Form 57480: the header, the risk factor and
good retail practice grids with their COS and R boxes, the observations and
the published comment, then the signatures), with made-up places and
made-up people. The reports name the permit holder, the person in charge
and the inspector and print a telephone; the fixtures carry made-up values
in those places only to prove they never ship."""
import json
import os
import sys
import unittest
from unittest import mock

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, ROOT)
import dinescores_pipeline as dp  # noqa: E402
import jev_reader  # noqa: E402

PEOPLE = ('Robin Placeholder', 'Casey Examplename', 'Jordan Sample Holder', '555-0100')


def _esc(text):
    # a backslash before a carriage return stays as it is: the department's
    # software wraps long strings that way (a PDF line continuation)
    out = text.replace('\\', '\\\\').replace('\\\\\r', '\\\r')
    return out.replace('(', '\\(').replace(')', '\\)').encode('cp1252')


def _pdf(pages):
    """A report. pages: [[(x, y, text)]], y counted down from the top (the
    reader's y is y - 760)."""
    objs = [
        (1, b'<< /Type /Catalog /Pages 2 0 R >>'),
        (2, b'<< /Type /Pages /Kids [%s] /Count %d >>'
            % (b' '.join(b'%d 0 R' % (10 + 2 * i) for i in range(len(pages))), len(pages))),
        (5, b'<< /Type /Font /Subtype /Type1 /BaseFont /Helvetica /Encoding /WinAnsiEncoding >>'),
    ]
    for i, rows in enumerate(pages):
        content = b''
        for x, y, text in rows:
            content += b'BT\n/F1 8 Tf\n1 0 0 1 %.2f %.2f Tm\n(%s) Tj\nET\n' % (x, 760 - y, _esc(text))
        objs.append((10 + 2 * i, b'<< /Type /Page /Parent 2 0 R /MediaBox [0 0 612 792] /Contents %d 0 R '
                                 b'/Resources << /Font << /F1 5 0 R >> >> >>' % (11 + 2 * i)))
        objs.append((11 + 2 * i, b'<< /Length %d >>\nstream\n%s\nendstream' % (len(content), content)))
    out = b'%PDF-1.7\n'
    for num, obj in objs:
        out += b'%d 0 obj\n%s\nendobj\n' % (num, obj)
    return out + b'trailer\n<< /Root 1 0 R >>\n%%EOF\n'


RF_TITLES = {1: 'Person-in-charge present', 3: 'Management, food employee', 5: 'Procedures for vomiting',
             10: 'Adequate handwashing sinks', 16: 'Food-contact surfaces; cleaned & sanitized',
             20: 'Proper cooling time and temperature', 22: 'Proper cold holding temperatures',
             23: 'Proper date marking and disposition', 28: 'Toxic substances properly identified'}


def _title_rows(date='7/13/2026'):
    return [(131.4, 2.4, 'RETAIL FOOD ESTABLISHMENT'), (131.4, 12.0, 'INSPECTION REPORT'),
            (131.4, 29.3, 'State Form 57480 (7/24)'), (131.4, 44.0, 'FLOYD COUNTY HEALTH DEPARTMENT')]


def _repeat_header(date='7/13/2026', name='FABLE GRILL'):
    return [(131.4, 2.4, 'RETAIL FOOD ESTABLISHMENT INSPECTION REPORT'),
            (131.4, 12.8, 'State Form 57480 (7/24) License/Permit #'),
            (380.6, 23.7, ' 11178 - Retail Food License'), (507.6, 23.7, 'Date'), (531.0, 23.7, date),
            (131.4, 27.1, 'FLOYD COUNTY HEALTH DEPARTMENT'),
            (23.6, 54.5, 'Establishment'), (170.6, 54.5, 'Address'), (320.9, 54.5, 'City/State'),
            (445.9, 54.5, 'Zip Code'), (521.7, 54.5, 'Telephone'),
            (23.6, 67.6, name), (170.6, 67.6, '100 Oak St'), (320.9, 67.6, 'New Albany, IN'),
            (445.9, 67.6, '47150'), (521.7, 67.6, PEOPLE[3])]


def report(entries=(), out_rf=None, grp_out=None, cos=(), repeat=(), rf_count=None, purpose='Routine',
           est_type='Food Establishment', date='7/13/2026', name='FABLE GRILL', comment=(), city='New Albany, IN',
           statuses=None):
    """A report PDF. entries: [(item, citation text, [continuation lines])];
    the grid marks out the items of `out_rf` (default: the cited items 1-29)
    and `grp_out` (default: the cited items 30-56)."""
    cited = {e[0] for e in entries}
    out_rf = {i for i in cited if i <= 29} if out_rf is None else set(out_rf)
    grp_out = {i for i in cited if i >= 30} if grp_out is None else set(grp_out)
    if rf_count is None:
        rf_count = len(out_rf)
    p0 = _title_rows(date)
    p0 += [(283.3, 27.0, 'Release Date'), (469.3, 27.0, '7/24/2026'), (507.6, 27.0, 'Date'), (551.5, 27.0, date),
           (283.3, 42.0, 'No. of Risk Factor/Intervention Violations'), (493.4, 42.0, str(rf_count)),
           (507.6, 42.0, 'Time In'), (568.7, 42.0, '10:00'),
           (283.3, 57.1, 'No. of Repeat Risk Factor/Intervention Violations'), (493.4, 57.1, '0'),
           (507.6, 57.1, 'Time Out'), (568.7, 57.1, '10:30'),
           (23.6, 72.0, 'Establishment'), (137.0, 72.0, 'Address'), (250.4, 72.0, 'City/State'),
           (363.8, 72.0, 'Zip Code'), (477.2, 72.0, 'Telephone'),
           (23.6, 85.1, name), (137.0, 85.1, '100 Oak St'), (250.4, 85.1, city), (363.8, 85.1, '47150'),
           (477.2, 85.1, PEOPLE[3]),
           (23.6, 103.0, 'License/Permit #'), (137.0, 103.0, 'Permit Holder'), (250.4, 103.0, 'Purpose of Inspection'),
           (363.8, 103.0, 'Est. Type'), (477.2, 103.0, 'Risk Category'),
           (23.6, 116.1, ' 11178 - Retail Food License'), (137.0, 116.1, PEOPLE[2]), (250.4, 116.1, purpose),
           (363.8, 116.1, est_type), (477.2, 116.1, 'Risk Level 3 (Medium)'),
           (152.9, 135.0, 'FOODBORNE ILLNESS RISK FACTORS AND PUBLIC HEALTH INTERVENTIONS'),
           (47.6, 172.0, 'Compliance Status'), (254.3, 172.0, 'COS'), (284.8, 172.0, 'R'),
           (335.6, 172.0, 'Compliance Status'), (542.3, 172.0, 'COS'), (574.3, 172.0, 'R')]
    for item in range(1, 30):
        left = item <= 16
        y = 186.0 + 11.5 * ((item - 1) if left else (item - 17))
        status = (statuses or {}).get(item) or ('OUT' if item in out_rf else 'IN')
        nx, sx, tx, cx, rx = (29.4 if item >= 10 else 31.4, 47.3, 79.6, 258.9, 286.0) if left else \
            (317.4, 335.3, 367.6, 546.9, 575.0)
        p0 += [(nx, y, str(item)), (sx, y, status), (tx, y, RF_TITLES.get(item, f'Risk factor item {item}'))]
        if item in cos:
            p0.append((cx, y, 'X'))
        if item in repeat:
            p0.append((rx, y, 'X'))
    p1 = _repeat_header(date, name)
    p1 += [(254.5, 86.5, 'GOOD RETAIL PRACTICES'),
           (47.6, 125.0, 'Compliance Status'), (254.3, 125.0, 'COS'), (284.8, 125.0, 'R'),
           (335.6, 125.0, 'Compliance Status'), (542.3, 125.0, 'COS'), (574.3, 125.0, 'R')]
    for item in range(30, 57):
        left = item <= 42
        y = 140.0 + 11.8 * ((item - 30) if left else (item - 43))
        nx, ox, tx, cx, rx = (29.4, 58.3, 79.6, 258.9, 286.0) if left else (317.4, 346.3, 367.6, 546.9, 575.0)
        p1 += [(nx, y, str(item)), (tx, y, f'Good retail practice item {item}')]
        if item in grp_out:
            p1.append((ox, y, 'X'))
        if item in cos:
            p1.append((cx, y, 'X'))
        if item in repeat:
            p1.append((rx, y, 'X'))
    p1 += [(29.4, 470.0, '57'), (47.3, 470.0, 'N/A'), (79.6, 470.0, 'Outdoor Food Operation'),
           (317.4, 470.0, '58'), (335.3, 470.0, 'N/A'), (367.6, 470.0, 'Mobile Retail Food Establishment'),
           (23.6, 490.0, PEOPLE[0]), (23.6, 499.8, 'Person In Charge (Signature)'), (509.3, 499.8, 'Date:'),
           (23.6, 514.0, PEOPLE[1] + ', Food Specialist'), (23.6, 523.8, 'Inspector (Signature)')]
    pages = [p0, p1]
    if entries or comment:
        p2 = _repeat_header(date, name)
        p2 += [(216.6, 86.5, 'OBSERVATIONS AND CORRECTIVE ACTIONS'),
               (65.0, 99.8, 'Based on an inspection this day, the item(s) noted below identify violations'),
               (523.0, 99.8, 'Complete by Date:'), (33.6, 106.9, 'Item'),
               (65.0, 108.4, 'Violations cited in this report must be corrected within the time frames below'),
               (28.7, 116.7, 'Number'), (65.0, 116.7, 'Food Code.')]
        y = 130.5
        for item, text, more in entries:
            p2 += [(38.2 if item >= 10 else 40.2, y, str(item)), (65.0, y, text), (536.6, y, '7/20/2026')]
            for i, m in enumerate(more):
                p2.append((65.0, y + 9.8 * (i + 1), m))
            y += 18.0 + 9.8 * len(more)
        y += 2
        p2.append((23.6, y, 'Published Comment'))
        for i, c in enumerate(comment):
            p2.append((112.5, y + 9.8 * i, c))
        y += 9.8 * max(1, len(comment)) + 26
        p2 += [(23.6, y, PEOPLE[0]), (23.6, y + 9.8, 'Person In Charge (Signature)'), (509.3, y + 9.8, 'Date:'),
               (531.2, y + 9.8, date), (23.6, y + 23.6, PEOPLE[1] + ', Food'), (23.6, y + 33.4, 'Specialist'),
               (23.6, y + 43.2, 'Inspector (Signature)'), (509.3, y + 43.2, 'Date:')]
        pages.append(p2)
    return _pdf(pages)


URL = 'https://www.in.gov/dA/abc123/Fable-Grill-7-13-26.pdf?language_id=1'


def record(pdf, url=URL):
    return dp._floyd_record(dp._floyd_report(pdf), url)


class ReportTests(unittest.TestCase):
    def test_routine_report_is_scored_on_its_printed_tiers(self):
        pdf = report(entries=[
            (16, 'Violation of Code [410 IAC 7-26-299(a)(1),(a)(2)] (P): Measured chlorine sanitizer below', ['50ppm.']),
            (16, 'Violation of Code [410 IAC 7-26-306(a)] (PF): Observed biofilm in the ice machine.', []),
            (23, 'Violation of Code [410 IAC 7-26-215(a)or(b)] (P): Observed soup past its 7 day date mark.', []),
            (47, 'Violation of Code [410 IAC 7-26-286(a),(b),or(c)] (Core): Observed a broken freezer door.', []),
            (55, 'Violation of Code [410 IAC 7-26-442(a)] (Core): Observed missing grout.', []),
            (55, 'Violation of Code [410 IAC 7-26-442(a)] (Core): Observed missing grout by the fryer.', []),
        ], cos={23}, repeat={47}, comment=['Review the illness reporting policy with staff.'])
        rec, why, dropped = record(pdf)
        self.assertEqual(why, '')
        self.assertEqual((rec['priority_violations'], rec['priority_foundation_violations'], rec['core_violations']),
                         (2, 1, 2))
        self.assertEqual(rec['risk_score'], 100 - 10 - 2 - 2)
        self.assertEqual(rec['inspection_date'], '2026-07-13')
        self.assertEqual((rec['name'], rec['address'], rec['city'], rec['state'], rec['zip']),
                         ('Fable Grill', '100 Oak St', 'New Albany', 'IN', '47150'))
        self.assertEqual(rec['source_url'], URL)
        self.assertEqual(rec['source_id'], 'floyd_11178_20260713_routine')
        lines = [v for v in rec['violations'] if v[0] != dp.NOTE_CATEGORY]
        self.assertEqual(lines[0][2], '16: Measured chlorine sanitizer below 50ppm.')
        self.assertIn('23: Observed soup past its 7 day date mark. Corrected on site.', [v[2] for v in lines])
        self.assertIn('47: Observed a broken freezer door. Repeat violation.', [v[2] for v in lines])
        self.assertEqual([v[1] for v in lines], ['priority', 'priority_foundation', 'priority', 'core', 'core', 'core'])
        notes = [v for v in rec['violations'] if v[0] == dp.NOTE_CATEGORY]
        self.assertEqual([n[2] for n in notes], ['Review the illness reporting policy with staff.'])

    def test_people_and_the_telephone_never_ship(self):
        pdf = report(entries=[(22, 'Violation of Code [410 IAC 7-26-213(a)(2),(b)] (P): Measured milk at 45F.', [])],
                     comment=['Spoke with Robin Placeholder about the cooler. Robin Placeholder was present.',
                              'Keep the cooler at 41F or below.'])
        rec, _why, dropped = record(pdf)
        blob = json.dumps(rec)
        for value in PEOPLE + ('Placeholder', 'Examplename', 'Robin'):
            self.assertNotIn(value, blob)
        self.assertEqual(dropped, 1)
        self.assertIn('Spoke with staff about the cooler.', blob)
        self.assertIn('Keep the cooler at 41F or below.', blob)

    def test_a_full_name_is_never_half_written(self):
        for said in ('Robin Placeholder stated the cooler broke.', 'Spoke with Robin Placeholder about it.',
                     'Talked to Robin and Casey Examplename about it.'):
            out = dp._hndr_unname(said)
            self.assertNotIn('Robin', out)
            self.assertNotIn('Placeholder', out)
            self.assertNotIn('Examplename', out)
        self.assertTrue(dp._hndr_named('Spoke with staff Placeholder about it.'))

    def test_clean_report_with_no_observation_page_ships_at_100(self):
        rec, why, _ = record(report())
        self.assertEqual(why, '')
        self.assertEqual(rec['risk_score'], 100)
        self.assertEqual([v for v in rec['violations'] if v[0] != dp.NOTE_CATEGORY], [])

    def test_header_count_of_every_item_is_accepted(self):
        pdf = report(entries=[(28, 'Violation of Code [410 IAC 7-26-456(a)] (PF): Observed an unlabeled bottle.', []),
                              (47, 'Violation of Code [410 IAC 7-26-286(a)] (Core): Observed a broken door.', [])],
                     rf_count=2)
        rec, why, _ = record(pdf)
        self.assertEqual(rec['risk_score'], 97)

    def test_header_count_that_matches_nothing_does_not_read(self):
        pdf = report(entries=[(28, 'Violation of Code [410 IAC 7-26-456(a)] (PF): Observed an unlabeled bottle.', [])],
                     rf_count=3)
        with self.assertRaises(dp._FloydUnread):
            record(pdf)

    def test_grid_out_item_with_no_citation_does_not_read(self):
        pdf = report(entries=[(28, 'Violation of Code [410 IAC 7-26-456(a)] (PF): Observed an unlabeled bottle.', [])],
                     out_rf={20, 28}, rf_count=2)
        with self.assertRaises(dp._FloydUnread):
            record(pdf)

    def test_2025_report_takes_each_items_usual_tier(self):
        pdf = report(entries=[(22, 'Observed sliced tomatoes at 47F.', []),
                              (37, '37 222 Observed no written notification of allergens.', []),
                              (51, 'Observed a leak under the hand sink.', []),
                              (51, 'Observed no backflow preventer on the hose bib.', [])])
        rec, _why, _ = record(pdf)
        lines = {v[2]: v[1] for v in rec['violations']}
        self.assertEqual(lines['22: Observed sliced tomatoes at 47F.'], 'priority')
        self.assertIn('37: Observed no written notification of allergens.', lines)
        self.assertEqual(lines['51: Observed a leak under the hand sink.'], 'core')
        self.assertEqual(lines['51: Observed no backflow preventer on the hose bib.'], 'priority')
        # item 51 with no section is one citation, at its most severe
        self.assertEqual(rec['priority_violations'], 2)

    def test_backslash_from_a_wrapped_string_is_taken_out(self):
        pdf = report(entries=[(23, 'Violation of Code [410 IAC 7-26-215(a)or(b)] (P): Observed chi\\\rcken past',
                               ['its date mark.'])])
        rec, _why, _ = record(pdf)
        self.assertEqual(rec['violations'][0][2], '23: Observed chicken past its date mark.')

    def test_followup_that_cites_nothing_is_a_corrected_followup(self):
        rec, why, _ = record(report(purpose='Follow-up'))
        self.assertEqual(rec['followup_status'], 'violations_corrected')
        self.assertEqual(rec['source_url'], dp.FLOYD_INDEX_URL)
        self.assertIn(dp.FLOYD_INDEX_URL, dp.FOLLOWUP_DATASET_URLS)
        rec, why, _ = record(report(purpose='Follow-up', entries=[
            (22, 'Violation of Code [410 IAC 7-26-213(a)(2)] (P): Measured milk at 45F.', [])]))
        self.assertIsNone(rec)
        self.assertEqual(why, 'a follow-up with items still open')

    def test_other_visits_ship_nothing_even_with_an_empty_grid(self):
        for purpose, why in (('Complaint', 'a complaint visit'), ('Pre-operational', 'a pre-operational visit'),
                             ('Temporary', 'a temporary event'), ('Other', 'another kind of visit')):
            rec, got, _ = record(report(purpose=purpose, statuses={i: '' for i in range(1, 30)}))
            self.assertIsNone(rec)
            self.assertEqual(got, why)

    def test_a_follow_up_is_read_before_a_routine_visit(self):
        for purpose in ('Routine Follow-up', 'Re-inspection'):
            rec, why, _ = record(report(purpose=purpose))
            self.assertEqual(rec['followup_status'], 'violations_corrected')

    def test_mobile_and_temporary_establishments_ship_nothing(self):
        for est in ('Mobile', 'Temporary - Retail', 'Non-permanent', 'Mobile, Temporary - Retail'):
            rec, why, _ = record(report(est_type=est))
            self.assertIsNone(rec, est)
        rec, why, _ = record(report(est_type='Food Establishment, Mobile, Temporary - Retail'))
        self.assertIsNotNone(rec)

    def test_names_follow_indiana_rules(self):
        rec, why, _ = record(report(name='CIRCLE K #4702230'))
        self.assertIsNone(rec)
        rec, why, _ = record(report(name='FABLE ELEMENTARY SCHOOL'))
        self.assertEqual(rec['facility_kind'], 'school')
        self.assertEqual(rec['name'], 'Fable Elementary School')

    def test_closure_caps_at_65(self):
        pdf = report(entries=[(38, 'Violation of Code [410 IAC 7-26-450(a)(3)] (PF): Observed live cockroaches.',
                               ['The establishment is closed until a follow-up inspection.'])])
        rec, _why, _ = record(pdf)
        self.assertEqual(rec['risk_score'], 65)
        self.assertEqual(rec['results'], 'Closed')

    def test_address_outside_indiana_ships_nothing(self):
        rec, why, _ = record(report(city='Louisville, KY'))
        self.assertIsNone(rec)

    def test_older_layout_is_not_read(self):
        rec, why, _ = record(_pdf([[(22, 10, 'Retail Food Inspection Report'), (397, 15, 'Floyd County Health Department')]]))
        self.assertIsNone(rec)
        self.assertEqual(why, 'a report on the older layout')

    def test_source_is_scored_from_tiers(self):
        self.assertIn(dp.FLOYD_SOURCE, jev_reader.SOURCE_TIER_SCORE_SOURCES)
        self.assertIn(dp.FLOYD_SOURCE, jev_reader.SOURCE_TIER_SOURCES)


INDEX = """<html><body>
<a href="/counties/floyd/health-department/environmental-health/food-service/food-establishment-inspections/food-service-inspections-retail">2023</a>
<a href="/counties/floyd/health-department/environmental-health/food-service/food-establishment-inspections/retail-inspections-2025">2025</a>
<a href="/counties/floyd/health-department/environmental-health/food-service/food-establishment-inspections/retail-inspections-2026">2026</a>
<a href="/counties/floyd/health-department/environmental-health/food-service/food-establishment-inspections/school-food-inspections-2026">2026</a>
<a href="/counties/floyd/health-department/environmental-health/food-service/food-establishment-inspections/school-concession-inspections-2024">2024</a>
<a href="/counties/floyd/health-department/environmental-health/food-service/food-establishment-inspections/2026-temporary">2026</a>
</body></html>"""


def year_page(links):
    return '<html><body>' + ''.join(f'<a href="{u}">{t}</a>\n' for u, t in links) + '</body></html>'


class ListTests(unittest.TestCase):
    def test_index_names_the_retail_and_school_pages(self):
        pages = dp._floyd_pages(INDEX, 2025, 2026)
        self.assertEqual(sorted(pages), [2025, 2026])
        self.assertEqual(len(pages[2026]), 2)
        self.assertTrue(all('temporary' not in u and 'concession' not in u for us in pages.values() for u in us))

    def test_links_read_their_dates_and_are_quoted(self):
        links = dp._floyd_links(year_page([
            ('/dA/aa11/Fable-Grill-7-13-26.pdf?language_id=1', 'Fable Grill 07-13-2026'),
            ('/dA/bb22/Fable Cafe 3-2-26.pdf?language_id=1', 'Fable Cafe (State Street) Follow-Up 3-2-26'),
            ('/dA/aa11/Fable-Grill-7-13-26.pdf?language_id=1', 'Fable Grill 07-13-2026'),
            ('https://elsewhere.example/x.pdf', 'Elsewhere 1-1-2026'),
        ]))
        self.assertEqual(len(links), 2)
        self.assertEqual(links[0][1], '2026-07-13')
        self.assertEqual(links[1][1], '2026-03-02')
        self.assertIn('Fable%20Cafe', links[1][0])


class FetchTests(unittest.TestCase):
    def _run(self, docs, since='2026-06-01'):
        calls = []

        def fake_get(url, pdf=False):
            calls.append(url)
            got = docs.get(url)
            if isinstance(got, Exception):
                raise got
            if got is None:
                raise dp._FloydUnread('HTTP 404')
            return got
        with mock.patch.object(dp, '_floyd_get', side_effect=fake_get), \
                mock.patch.object(dp, 'FLOYD_MIN_LINKS', 1), \
                mock.patch.object(dp, '_hold_freshness') as hold, \
                mock.patch.object(dp, '_hold_window_start') as hold_start, \
                mock.patch.object(dp, '_set_group_status') as status, \
                mock.patch.object(dp, '_note_source_lag'), \
                mock.patch.object(dp, 'datetime', wraps=dp.datetime) as dt:
            dt.now.return_value = dp.datetime(2026, 7, 30)
            out = dp.fetch_floyd_in(since_date=since)
        return out, calls, hold, hold_start, status

    def test_end_to_end(self):
        base = dp.FLOYD_INDEX_URL
        r_url = 'https://www.in.gov/dA/aa11/Fable-Grill-7-13-26.pdf?language_id=1'
        f_url = 'https://www.in.gov/dA/cc33/Fable-Grill-Follow-Up-7-20-26.pdf?language_id=1'
        t_url = 'https://www.in.gov/dA/dd44/Fable-Kettle-Corn-Temporary-7-4-26.pdf?language_id=1'
        old_url = 'https://www.in.gov/dA/ee55/Fable-Grill-1-5-26.pdf?language_id=1'
        bad_url = 'https://www.in.gov/dA/ff66/Fable-Diner-7-15-26.pdf?language_id=1'
        docs = {
            base: INDEX,
            base + 'retail-inspections-2026': year_page([
                ('/dA/aa11/Fable-Grill-7-13-26.pdf?language_id=1', 'Fable Grill 07-13-2026'),
                ('/dA/cc33/Fable-Grill-Follow-Up-7-20-26.pdf?language_id=1', 'Fable Grill Follow-Up 07-20-2026'),
                ('/dA/dd44/Fable-Kettle-Corn-Temporary-7-4-26.pdf?language_id=1', 'Fable Kettle Corn (Temporary) 07-04-2026'),
                ('/dA/ee55/Fable-Grill-1-5-26.pdf?language_id=1', 'Fable Grill 01-05-2026'),
                ('/dA/ff66/Fable-Diner-7-15-26.pdf?language_id=1', 'Fable Diner 07-15-2026'),
            ]),
            base + 'school-food-inspections-2026': year_page([]),
            r_url: report(entries=[(22, 'Violation of Code [410 IAC 7-26-213(a)(2)] (P): Measured milk at 45F.', [])]),
            f_url: report(purpose='Follow-up', date='7/20/2026'),
            bad_url: report(entries=[(22, 'Violation of Code [410 IAC 7-26-213(a)(2)] (P): Measured milk at 45F.', [])],
                            out_rf={20, 22}, rf_count=2, date='7/15/2026', name='FABLE DINER'),
        }
        out, calls, hold, hold_start, status = self._run(docs)
        self.assertEqual(len(out), 2)
        self.assertEqual(out[0]['risk_score'], 95)
        self.assertEqual(out[1]['followup_status'], 'violations_corrected')
        self.assertNotIn(t_url, calls)                 # a temporary event by its link
        self.assertNotIn(old_url, calls)               # outside the window
        self.assertFalse(hold.called)                  # an unread report is never held
        status.assert_not_called()

    def test_refused_list_holds_and_reports_blocked(self):
        docs = {dp.FLOYD_INDEX_URL: dp._FloydBlocked('HTTP 403')}
        out, calls, hold, hold_start, status = self._run(docs)
        self.assertEqual(out, [])
        self.assertEqual(status.call_args[0][1], 'blocked')
        hold_start.assert_called()

    def test_link_to_a_missing_file_is_not_held(self):
        base = dp.FLOYD_INDEX_URL
        url = 'https://www.in.gov/dA/aa11/Fable-Grill-7-13-26.pdf?language_id=1'
        docs = {
            base: INDEX,
            base + 'retail-inspections-2026': year_page([
                ('/dA/aa11/Fable-Grill-7-13-26.pdf?language_id=1', 'Fable Grill 07-13-2026')]),
            base + 'school-food-inspections-2026': year_page([]),
            url: dp._FloydMissing('the linked file is not on the site'),
        }
        out, calls, hold, hold_start, status = self._run(docs)
        self.assertEqual(out, [])
        self.assertFalse(hold.called)
        status.assert_not_called()

    def test_missing_file_is_read_from_the_sites_not_found_page(self):
        class Answer:
            status_code, url, content, text = 200, 'https://www.in.gov/core/404/', b'<html>', '<html>'
        with mock.patch.object(dp.requests.Session, 'get', return_value=Answer()):
            with self.assertRaises(dp._FloydMissing):
                dp._floyd_get('https://www.in.gov/dA/zz/x.pdf', pdf=True)

    def test_report_that_does_not_download_holds_its_day(self):
        base = dp.FLOYD_INDEX_URL
        docs = {
            base: INDEX,
            base + 'retail-inspections-2026': year_page([
                ('/dA/aa11/Fable-Grill-7-13-26.pdf?language_id=1', 'Fable Grill 07-13-2026')]),
            base + 'school-food-inspections-2026': year_page([]),
        }
        out, calls, hold, hold_start, status = self._run(docs)
        self.assertEqual(out, [])
        self.assertEqual(hold.call_args[0][1], '2026-07-13')
        self.assertEqual(status.call_args[0][1], 'error')


if __name__ == '__main__':
    unittest.main()
