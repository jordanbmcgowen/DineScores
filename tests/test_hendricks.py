"""Tests for the Hendricks County Health Department's food inspection pages
and report PDFs. No network and no saved file: the pages are written here in
the site's markup and each report is a small PDF laid out the way the
county's are (the header rows, the citations at the left with the
inspector's words beside them and the rule's text under them, the Risk /
COS / Repeat labels, the summary and the published comments), with made-up
places and made-up people. The county's reports name the person in charge,
the inspector, the certified food handler and the permit holder; the
fixtures carry made-up names in those places only to prove they never
ship."""
import json
import os
import re
import sys
import unittest
from unittest import mock
from urllib.parse import unquote_plus

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, ROOT)
import dinescores_pipeline as dp  # noqa: E402
import jev_reader  # noqa: E402


def _text(*parts):
    with open(os.path.join(*parts), encoding='utf-8') as f:
        return f.read()


def _esc(text):
    return text.replace('\\', '\\\\').replace('(', '\\(').replace(')', '\\)').encode('cp1252')


def _pdf(pages):
    """A report. pages: [[(x, y, text)]], y counted down from the top; the
    reader's y is y - 760, so a row below 696 is in the page footer."""
    objs = [
        (1, b'<< /Type /Catalog /Pages 2 0 R >>'),
        (2, b'<< /Type /Pages /Kids [%s] /Count %d >>'
            % (b' '.join(b'%d 0 R' % (10 + 2 * i) for i in range(len(pages))), len(pages))),
        (5, b'<< /Type /Font /Subtype /Type1 /BaseFont /Helvetica /Encoding /WinAnsiEncoding >>'),
    ]
    for i, rows in enumerate(pages):
        content = b''
        for x, y, text in rows:
            content += b'BT\n/F1 9 Tf\n1 0 0 1 %.2f %.2f Tm\n(%s) Tj\nET\n' % (x, 760 - y, _esc(text))
        objs.append((10 + 2 * i, b'<< /Type /Page /Parent 2 0 R /MediaBox [0 0 612 792] /Contents %d 0 R '
                                 b'/Resources << /Font << /F1 5 0 R >> >> >>' % (11 + 2 * i)))
        objs.append((11 + 2 * i, b'<< /Length %d >>\nstream\n%s\nendstream' % (len(content), content)))
    out = b'%PDF-1.7\n'
    for num, obj in objs:
        out += b'%d 0 obj\n%s\nendobj\n' % (num, obj)
    return out + b'trailer\n<< /Root 1 0 R >>\n%%EOF\n'


EST_HEAD = [(17.4, 'Establishment'), (174, 'Address'), (309, 'City/State'), (417, 'Zip Code'), (492, 'Telephone')]
LIC_HEAD = [(17.4, 'License/Permit #'), (125.4, 'Permit Holder'), (309, 'Purpose of Inspection'),
            (417, 'Est Type'), (535, 'Risk Category')]
FOOTER = [(17.4, 720, 'Person in Charge: Robin Placeholder'), (309, 720, 'Inspector: Casey Placeholder')]


def _header(y, name='FABLE GRILL', zip_code='46123'):
    rows = [(x, y, t) for x, t in EST_HEAD]
    rows += [(17.4, y + 8, name), (174, y + 8, '100 OAK ST'), (309, y + 8, 'AVON, IN'),
             (417, y + 8, zip_code), (492, y + 8, '555-0100')]
    return rows


def _entry(y, cite, words=(), rule=(), tier='P', cos='No', repeat='No'):
    """Rows of one citation from y; (rows, the next entry's y)."""
    rows = [(18, y, cite), (535, y, '12/20/2026')]
    ly = y
    for i, w in enumerate(words):
        rows.append((105, ly, w))
        ly += 10
    if rule:
        ly += 14 if words else 0
        for r in rule:
            rows.append((105, ly, r))
            ly += 10
    ly = max(ly, y + 10)
    for label, value in (('Risk:', tier), ('COS:', cos), ('Repeat:', repeat)):
        rows.append((28.2, ly, label))
        if value:
            rows.append((60, ly, value))
        ly += 10
    return rows, ly + 12


def _report(entries=(), purpose='Routine', day='11/20/2026', count=None, summary='auto', comments=(),
            form='410 IAC 7-26', zip_code='46123', second_page=()):
    """A report PDF. entries: [dict(cite, words, rule, tier, cos, repeat)] on
    page 1; second_page: more entries on page 2."""
    page = [(17.4, 30, f'Food Establishment Inspection Report  {form}')]
    page += _header(63, zip_code=zip_code)
    page += [(x, 91, t) for x, t in LIC_HEAD]
    page += [(17.4, 99, '7001'), (125.4, 99, 'Taylor Placeholder'), (309, 99, purpose),
             (417, 99, 'Restaurant'), (535, 99, 'High')]
    n = len(entries) + len(second_page) if count is None else count
    page += [(17.4, 115, 'Risk Factor/Intervention Violations'), (200, 115, str(n)), (300, 115, f'Date: {day}')]
    page += [(17.4, 127, 'Certified Food Manager Exp.'), (17.4, 135, 'Morgan Placeholder 01/01/2028')]
    page += [(17.4, 160, 'Based on an inspection this day, the items noted below identify the violations')]
    y = 190
    for e in entries:
        rows, y = _entry(y, **e)
        page += rows
    pages = [page]
    tail = page
    if second_page:
        p2 = _header(47)
        y = 80
        for e in second_page:
            rows, y = _entry(y, **e)
            p2 += rows
        pages.append(p2)
        tail = p2
    every = list(entries) + list(second_page)
    if summary == 'auto':
        tiers = [str(e.get('tier', 'P')).lower() for e in every]
        summary = (tiers.count('p'), tiers.count('pf'), tiers.count('core') + tiers.count('c'))
    if summary is not None:
        tail.append((22.8, y, 'Summary of Violations: P: %d Pf: %d Core: %d' % summary))
        y += 14
    if comments:
        tail.append((17.4, y, 'Published Comment'))
        y += 12
        for c in comments:
            tail.append((17.4, y, c))
            y += 10
    for p in pages:
        p += FOOTER
    return _pdf(pages)


PLACE = {'p': '7001', 'e': '9001', 'ship_name': 'Fable Grill', 'address': '100 Oak St', 'town': 'Avon'}
URL = dp.HNDR_REPORT_PREFIX + '7001_5001_F.pdf'

RAW_CHICKEN = dict(cite='37-35-a',
                   words=['Observed raw chicken stored above ready-to-eat salad',
                          'in the walk-in cooler. Moved during the inspection.'],
                   rule=['(a) Food shall be protected from cross contamination by separating',
                         'raw animal foods from ready-to-eat food.'],
                   tier='P', cos='Yes')
SINGLE_SERVICE = dict(cite='45-60', words=(), tier='Core', repeat='Yes',
                      rule=['(a) Single-service articles shall be stored in a clean dry location',
                            'where they are not exposed to splash, dust or insects and rodents.'])
CHICKEN_AGAIN = dict(cite='37-35-b', words=['Raw eggs over produce in the reach-in.'], tier='Pf')


def _record(pdf, place=PLACE, day='2026-11-20', inspection='5001'):
    return dp._hndr_record(place, dp._hndr_report(pdf), URL, day, inspection)


# --- the report --------------------------------------------------------------

class Report(unittest.TestCase):

    def test_the_header(self):
        rep = dp._hndr_report(_report([RAW_CHICKEN]))
        self.assertEqual(rep['form'], '7-26')
        self.assertEqual((rep['day'], rep['count'], rep['zip'], rep['purpose']),
                         ('2026-11-20', 1, '46123', 'Routine'))
        self.assertEqual(rep['summary'], (1, 0, 0))

    def test_entries_and_their_labels(self):
        rep = dp._hndr_report(_report([RAW_CHICKEN, SINGLE_SERVICE]))
        self.assertEqual([(e['item'], e['section'], e['para'], e['tier'], e['cos'], e['repeat'])
                          for e in rep['entries']],
                         [(37, '35', 'a', 'P', 'Yes', 'No'), (45, '60', '', 'Core', 'No', 'Yes')])

    def test_the_rule_and_the_correct_by_date_are_not_the_observation(self):
        rep = dp._hndr_report(_report([RAW_CHICKEN, SINGLE_SERVICE]))
        self.assertEqual(dp._hndr_observation(rep['entries'][0]),
                         'Observed raw chicken stored above ready-to-eat salad in the walk-in cooler. '
                         'Moved during the inspection.')
        self.assertEqual(dp._hndr_observation(rep['entries'][1]), '')

    def test_a_named_paragraph_with_no_marker_ends_at_its_last_paragraph(self):
        e = dict(cite='20-41-b', words=['Sliced tomatoes at 52 F in the prep cooler.'],
                 rule=['Cold holding of time/temperature control for safety food.'], tier='P')
        rep = dp._hndr_report(_report([e]))
        self.assertEqual(dp._hndr_observation(rep['entries'][0]), 'Sliced tomatoes at 52 F in the prep cooler.')

    def test_an_entry_on_the_second_page(self):
        rep = dp._hndr_report(_report([RAW_CHICKEN], second_page=[SINGLE_SERVICE]))
        self.assertEqual([e['item'] for e in rep['entries']], [37, 45])
        # the repeated header on page 2 is not read into the last entry
        self.assertNotIn('Oak', json.dumps(rep['entries']))

    def test_the_footer_and_the_header_people_are_never_read(self):
        rep = dp._hndr_report(_report([RAW_CHICKEN], comments=['All good.']))
        text = json.dumps(rep)
        for who in ('Robin', 'Casey', 'Taylor', 'Morgan', '555-0100'):
            self.assertNotIn(who, text)

    def test_comments(self):
        rep = dp._hndr_report(_report([RAW_CHICKEN], comments=['Walk-in cooler gasket is torn.',
                                                               'Replace it this week.']))
        self.assertEqual(rep['comments'], ['Walk-in cooler gasket is torn.', 'Replace it this week.'])

    def test_the_older_form_is_not_read(self):
        rep = dp._hndr_report(_report([RAW_CHICKEN], form='410 IAC 7-24'))
        self.assertEqual((rep['form'], rep['entries']), ('7-24', []))
        self.assertEqual(_record(_report([RAW_CHICKEN], form='410 IAC 7-24')),
                         (None, 'a report on the older 7-24 form', 0))


# --- the record --------------------------------------------------------------

class Record(unittest.TestCase):

    def test_a_routine_visit(self):
        rec, why, dropped = _record(_report([RAW_CHICKEN, SINGLE_SERVICE, CHICKEN_AGAIN]))
        self.assertEqual((why, dropped), ('', 0))
        # each item and section once, at its worst: 37-35 priority, 45-60 core
        self.assertEqual((rec['priority_violations'], rec['priority_foundation_violations'],
                          rec['core_violations'], rec['risk_score']), (1, 0, 1, 94))
        self.assertEqual(rec['inspection_type'], 'Routine')
        self.assertEqual((rec['name'], rec['address'], rec['city'], rec['state'], rec['zip']),
                         ('Fable Grill', '100 Oak St', 'Avon', 'IN', '46123'))
        self.assertEqual((rec['source'], rec['source_url'], rec['source_id'], rec['metro']),
                         (dp.HNDR_SOURCE, URL, 'hndr_7001_5001', 'Indianapolis'))
        lines = [v[2] for v in rec['violations']]
        self.assertEqual(lines[0], '37: Observed raw chicken stored above ready-to-eat salad in the walk-in '
                                   'cooler. Moved during the inspection. Corrected on site.')
        self.assertEqual(lines[1], '45: Single-use/single-service articles: properly stored & used. '
                                   'Repeat violation.')
        self.assertEqual(lines[2], '37: Raw eggs over produce in the reach-in.')
        self.assertEqual([v[1] for v in rec['violations']], ['priority', 'core', 'priority_foundation'])
        self.assertNotIn('shall', json.dumps(rec))
        self.assertNotIn('rodents', json.dumps(rec))

    def test_a_clean_routine_visit(self):
        rec, why, _ = _record(_report([], summary=None))
        self.assertEqual((rec['risk_score'], rec['violations'], why), (100, [], ''))

    def test_a_pest_or_sewage_item_with_no_words_ships_the_registered_title(self):
        e = dict(cite='38-63', words=(), rule=['(a) The premises shall be maintained free of insects,',
                                               'rodents and other pests.'], tier='Pf')
        rec, _, _ = _record(_report([e]))
        self.assertEqual(rec['violations'][0][2], '38: Insects, rodents, and animals not present')

    def test_a_clean_follow_up_is_the_corrected_tag(self):
        rec, why, _ = _record(_report([], purpose='Followup', summary=None))
        self.assertEqual((rec['inspection_type'], rec['results'], rec['followup_status'], rec['source_url']),
                         ('Follow-up', 'Violations corrected', 'violations_corrected', dp.HNDR_SEARCH_PAGE))
        self.assertIsNone(rec['risk_score'])
        self.assertIn(dp.HNDR_SEARCH_PAGE, dp.FOLLOWUP_DATASET_URLS)

    def test_a_follow_up_with_items_open_ships_nothing(self):
        self.assertEqual(_record(_report([RAW_CHICKEN], purpose='Follow-up')),
                         (None, 'a follow-up with items still open', 0))

    def test_visits_that_are_not_inspections_ship_nothing(self):
        self.assertEqual(_record(_report([RAW_CHICKEN], purpose='Complaint')), (None, 'a complaint visit', 0))
        self.assertEqual(_record(_report([], purpose='Pre-Operational', summary=None)),
                         (None, 'a pre-operational visit', 0))
        self.assertEqual(_record(_report([], purpose='Other', summary=None)), (None, 'another kind of visit', 0))

    def test_reports_that_do_not_add_up_are_unread(self):
        bad = [
            _report([RAW_CHICKEN, SINGLE_SERVICE], count=3),                   # count is not the entries
            _report([RAW_CHICKEN, SINGLE_SERVICE], summary=(2, 0, 0)),         # summary is not the tiers
            _report([RAW_CHICKEN, SINGLE_SERVICE], summary=None),              # no summary under entries
            _report([dict(RAW_CHICKEN, tier='X')], summary=(0, 0, 0)),         # a tier the reader does not know
            _report([RAW_CHICKEN], purpose='Survey'),                          # a purpose it does not know
            _report([RAW_CHICKEN], day='11/21/2026'),                          # another day's report
        ]
        for pdf in bad:
            with self.assertRaises(dp._HndrUnread):
                _record(pdf)

    def test_a_closure_caps_the_score(self):
        rec, _, _ = _record(_report([RAW_CHICKEN], comments=[
            'The establishment is hereby closed until the sewage backup is repaired.']))
        self.assertEqual((rec['risk_score'], rec['results']), (65, 'Closed'))

    def test_a_closure_for_building_work_does_not(self):
        rec, _, _ = _record(_report([RAW_CHICKEN], comments=['The kitchen is hereby closed for remodel work.']))
        self.assertEqual((rec['risk_score'], rec['results']), (95, ''))

    def test_a_school_is_tagged(self):
        rec, _, _ = _record(_report([]), place=dict(PLACE, ship_name='Avon Middle School North', kind='school'))
        self.assertEqual(rec['facility_kind'], 'school')


# --- comments, people ---------------------------------------------------------

class Notes(unittest.TestCase):

    def test_comments_ship_as_notes_without_people_or_contacts(self):
        rec, _, dropped = _record(_report([RAW_CHICKEN], comments=[
            'No violations were observed at the time of inspection.',
            'Walk-in cooler gasket is torn; talked with the store manager, Alex Placeholder.',
            'Jamie Placeholder walked me through the cooler.',
            'Send the invoice for the repair to owner@example.org.',
        ]))
        notes = [v for v in rec['violations'] if v[0] == dp.NOTE_CATEGORY]
        text = json.dumps(notes)
        self.assertEqual(dropped, 1)
        for gone in ('Alex', 'Jamie', '@', 'No violations'):
            self.assertNotIn(gone, text)
        self.assertIn('Walk-in cooler gasket is torn; talked with the store manager.', text)
        self.assertTrue(all(v[1] == dp.NOTE_TIER for v in notes))
        # notes never count toward the score
        self.assertEqual(rec['risk_score'], 95)

    def test_unname(self):
        self.assertEqual(dp._hndr_unname('Riley stated the cooler was fixed.'), 'Staff stated the cooler was fixed.')
        self.assertEqual(dp._hndr_unname('Strainer was removed from the sink.'), 'Strainer was removed from the sink.')
        self.assertEqual(dp._hndr_unname('Person-in-charge pulled the log.'), 'Person-in-charge pulled the log.')
        self.assertEqual(dp._hndr_unname('Quinn Placeholder, the person in charge, agreed.'),
                         'the person in charge, agreed.')

    def test_an_observation_that_names_someone_is_written_by_role(self):
        e = dict(cite='2-14', words=['Riley stated no employee health policy is on file.'], tier='Pf')
        rec, _, _ = _record(_report([e]))
        self.assertEqual(rec['violations'][0][2], '2: Staff stated no employee health policy is on file.')


# --- the pages ---------------------------------------------------------------

SEARCH = ('<html><form><select name="TownSelect" id="TownSelect">'
          '<option value="ALL">ALL</option><option value="Avon">Avon</option>'
          '<option value="Plainfield">Plainfield</option><option value="Mobile Unit">Mobile Unit</option>'
          '<option value="Avon">Avon</option></select></form></html>')


def _list_page(town, rows):
    links = ''.join(f'<tr><td><a href="Food_InspectionList.aspx?p={p}&amp;e={e}&amp;src=web">{label}</a></td></tr>'
                    for p, e, label in rows)
    return f'<html><h3>Results of Search for [{town}]</h3><table>{links}</table></html>'


def _place_page(links):
    body = ''.join(f'<a href="{href}">Inspection Dated: {day}</a><br>' for href, day in links)
    if not links:
        body = 'There are no published records for this permit.'
    return f'<html><a href="Food_EstablishmentList.aspx">Go Back to Establishment List</a>{body}</html>'


def _href(permit, inspection):
    return f'https://hcapps.co.hendricks.in.us/webview/EnvHealth\\FoodInspections\\{permit}_{inspection}_F.pdf'


class Pages(unittest.TestCase):

    def test_towns(self):
        self.assertEqual(dp._hndr_towns(SEARCH), ['Avon', 'Plainfield'])

    def test_list_rows(self):
        page = _list_page('Avon', [('7001', '9001', 'FABLE GRILL in AVON at 100 OAK ST'),
                                   ('7002', '9002', 'PINE &amp; OAK CAFE in Avon at 5 W MAIN ST'),
                                   ('7003', '9003', 'NO STREET HERE')])
        self.assertEqual(dp._hndr_list_rows(page, 'Avon'), [
            {'p': '7001', 'e': '9001', 'name': 'FABLE GRILL', 'street': '100 OAK ST', 'town': 'Avon'},
            {'p': '7002', 'e': '9002', 'name': 'PINE & OAK CAFE', 'street': '5 W MAIN ST', 'town': 'Avon'},
            {'p': '7003', 'e': '9003', 'name': 'NO STREET HERE', 'street': '', 'town': 'Avon'}])

    def test_report_links(self):
        page = _place_page([(_href('7001', '5002'), '11/20/2026'), (_href('7001', '5001'), '03/02/2026')])
        self.assertEqual(dp._hndr_reports(page, '7001'), [
            (dp.HNDR_REPORT_PREFIX + '7001_5001_F.pdf', '2026-03-02', '5001'),
            (dp.HNDR_REPORT_PREFIX + '7001_5002_F.pdf', '2026-11-20', '5002')])
        self.assertEqual(dp._hndr_reports(_place_page([]), '7001'), [])

    def test_report_links_that_are_not_the_permits_are_unread(self):
        for page in (_place_page([(_href('7009', '5001'), '11/20/2026')]),
                     _place_page([('https://example.org/x.pdf', '11/20/2026')]),
                     _place_page([(_href('7001', '5001'), '13/40/2026')]),
                     '<html>Go Back to Establishment List Inspection Dated: soon</html>'):
            with self.assertRaises(dp._HndrUnread):
                dp._hndr_reports(page, '7001')


# --- requests ------------------------------------------------------------------

class FakeResponse:
    def __init__(self, status, text='', content=None):
        self.status_code, self.text = status, text
        self.content = content if content is not None else text.encode()


class FakeSession:
    def __init__(self, answers):
        self.answers, self.calls = list(answers), 0

    def get(self, url, timeout=None):
        self.calls += 1
        return self.answers.pop(0) if len(self.answers) > 1 else self.answers[0]


F5_PAGE = ('<html><head><title>Error Page</title></head><body>The requested URL was rejected. Please consult '
           'with your administrator.<br/><br/>Your support ID is 0000<h2>Error {}</h2>F5 site</body></html>')


class Requests(unittest.TestCase):

    def get(self, answers, **kw):
        session = FakeSession(answers)
        with mock.patch.object(dp, '_hndr_session', return_value=session), \
                mock.patch.object(dp.time, 'sleep'), mock.patch.object(dp, '_past_deadline', return_value=False):
            try:
                return dp._hndr_get(dp.HNDR_SEARCH_PAGE, **kw), session.calls
            except Exception as e:
                return e, session.calls

    def test_a_page(self):
        self.assertEqual(self.get([FakeResponse(200, SEARCH)], marker=dp.HNDR_SEARCH_MARK), (SEARCH, 1))

    def test_a_gateway_timeout_is_an_outage_not_a_block(self):
        # the load balancer's error template says "rejected" on a 504 too
        err, calls = self.get([FakeResponse(504, F5_PAGE.format('504 - Gateway Timeout'))],
                              marker=dp.HNDR_SEARCH_MARK)
        self.assertIsInstance(err, dp._HndrUnread)
        self.assertEqual((str(err), calls), ('HTTP 504', dp.HNDR_TRIES))
        self.assertTrue(dp.TIPP_OUTAGE_RE.match(str(err)))
        # and a timeout that clears on the next try reads
        self.assertEqual(self.get([FakeResponse(504, F5_PAGE.format('504')), FakeResponse(200, SEARCH)],
                                  marker=dp.HNDR_SEARCH_MARK), (SEARCH, 2))

    def test_a_rejection_is_a_block(self):
        for status in (200, 403):
            err, calls = self.get([FakeResponse(status, F5_PAGE.format('Request Rejected'))],
                                  marker=dp.HNDR_SEARCH_MARK)
            self.assertIsInstance(err, dp._HndrBlocked)
            self.assertEqual(calls, 1)

    def test_a_report(self):
        pdf = _report([])
        self.assertEqual(self.get([FakeResponse(200, '', pdf)], pdf=True), (pdf, 1))
        err, calls = self.get([FakeResponse(404, 'not found')], pdf=True)
        self.assertEqual((type(err), calls), (dp._HndrUnread, 1))


# --- a whole run ----------------------------------------------------------------

class FakeSite:
    """The county's site: towns, lists, establishment pages and reports."""

    def __init__(self, lists, places, reports, down=(), slow=None):
        self.lists, self.places, self.reports, self.down = lists, places, reports, set(down)
        self.slow = dict(slow or {})       # town -> how many times its list times out
        self.asked = []

    def get(self, url, marker=None, pdf=False):
        self.asked.append(url)
        if url == dp.HNDR_SEARCH_PAGE:
            return SEARCH
        if url.startswith(dp.HNDR_LIST_URL):
            town = unquote_plus(re.search(r'TownSelect=([^&]*)', url).group(1))
            if self.slow.get(town):
                self.slow[town] -= 1
                raise dp._HndrUnread('HTTP 504')
            return _list_page(town, self.lists.get(town, []))
        if url.startswith(dp.HNDR_PLACE_URL):
            p = re.search(r'[?&]p=(\d+)', url).group(1)
            if p in self.down:
                raise dp._HndrUnread('HTTP 503')
            return _place_page(self.places.get(p, []))
        if url in self.reports:
            body = self.reports[url]
            if isinstance(body, Exception):
                raise body
            return body
        raise dp._HndrUnread('HTTP 404')


def _run(site, **kw):
    holds, statuses = [], []
    with mock.patch.object(dp, '_hndr_get', site.get), \
            mock.patch.object(dp, 'HNDR_MIN_TOWNS', 2), mock.patch.object(dp, 'HNDR_MIN_PLACES', 1), \
            mock.patch.object(dp, '_backfill_until', return_value=None), \
            mock.patch.object(dp, '_hold_window_start', lambda *a, **k: holds.append(('window', a, k))), \
            mock.patch.object(dp, '_hold_freshness', lambda *a, **k: holds.append(('day', a, k))), \
            mock.patch.object(dp, '_set_group_status', lambda *a: statuses.append(a)), \
            mock.patch.object(dp, '_note_source_lag', lambda *a: None), \
            mock.patch.object(dp.time, 'sleep'), mock.patch.object(dp, '_past_deadline', return_value=False):
        out = dp.fetch_hendricks_in(since_date='2025-06-01', **kw)
    return out, holds, statuses


class Run(unittest.TestCase):

    def site(self, **kw):
        lists = {'Avon': [('7001', '9001', 'FABLE GRILL in AVON at 100 OAK ST'),
                          ('7002', '9002', 'CIRCLE K #4512 in AVON at 9 E MAIN ST'),
                          ('7003', '9003', 'AVON MIDDLE SCHOOL NORTH in AVON at 1 SCHOOL RD')],
                 'Plainfield': [('7004', '9004', 'PINE CAFE in PLAINFIELD at CORNER OF MAIN'),
                                ('7005', '9005', 'BIRCH DINER in PLAINFIELD at 7 ELM ST')]}
        places = {'7001': [(_href('7001', '5001'), '11/20/2026'), (_href('7001', '5000'), '01/10/2025'),
                           (_href('7001', '5002'), '12/01/2026')],
                  '7003': [(_href('7003', '5101'), '10/02/2026')],
                  '7005': [(_href('7005', '5201'), '09/15/2026')]}
        reports = {dp.HNDR_REPORT_PREFIX + '7001_5001_F.pdf': _report([RAW_CHICKEN]),
                   dp.HNDR_REPORT_PREFIX + '7001_5002_F.pdf': _report([], purpose='Followup', day='12/01/2026',
                                                                         summary=None),
                   dp.HNDR_REPORT_PREFIX + '7003_5101_F.pdf': _report([], day='10/02/2026', summary=None),
                   dp.HNDR_REPORT_PREFIX + '7005_5201_F.pdf': dp._HndrUnread('HTTP 500')}
        reports.update(kw.pop('reports', {}))
        return FakeSite(lists, places, reports, **kw)

    def test_a_run(self):
        site = self.site()
        out, holds, statuses = _run(site)
        got = {(r['name'], r['inspection_date'], r['inspection_type'], r.get('facility_kind')) for r in out}
        self.assertEqual(got, {('Fable Grill', '2026-11-20', 'Routine', None),
                               ('Fable Grill', '2026-12-01', 'Follow-up', None),
                               ('Avon Middle School North', '2026-10-02', 'Routine', 'school')})
        # the report before the window is never downloaded, the gas station and
        # the row with no street address are never opened, and the search
        # asks one town at a time, never ALL or Mobile Unit
        self.assertNotIn(dp.HNDR_REPORT_PREFIX + '7001_5000_F.pdf', site.asked)
        self.assertFalse(any('p=7002' in u or 'p=7004' in u for u in site.asked))
        lists = [u for u in site.asked if u.startswith(dp.HNDR_LIST_URL)]
        self.assertEqual(lists, [dp.HNDR_LIST_URL + '?SearchEstName=&TownSelect=Avon',
                                 dp.HNDR_LIST_URL + '?SearchEstName=&TownSelect=Plainfield'])
        # a report that did not download holds its day, counted
        self.assertEqual([(h[0], h[1][1], h[2]['key'], h[2]['counted']) for h in holds],
                         [('day', '2026-09-15', 'report:5201', True)])
        self.assertEqual(statuses[-1][:2], (dp.HNDR_GROUP, 'error'))

    def test_a_report_that_does_not_read_is_logged_not_held(self):
        site = self.site(reports={dp.HNDR_REPORT_PREFIX + '7005_5201_F.pdf': _report([RAW_CHICKEN], count=4,
                                                                                     day='09/15/2026')})
        out, holds, statuses = _run(site)
        self.assertEqual(len(out), 3)
        self.assertEqual((holds, statuses), ([], []))

    def test_an_outage_is_held_not_counted(self):
        site = self.site(down={'7001', '7003', '7005'})
        with mock.patch.object(dp, 'HNDR_OUTAGE_MIN', 2), mock.patch.object(dp, 'HNDR_WORKERS', 1):
            out, holds, statuses = _run(site)
        self.assertEqual(out, [])
        self.assertTrue(holds)
        self.assertTrue(all(h[2]['counted'] is False for h in holds))
        self.assertIn('stopped answering', statuses[-1][2])

    def test_a_town_with_a_space_is_asked_as_the_form_asks(self):
        site = self.site()
        site.lists['North Salem'] = [('7006', '9006', 'ELM GRILL in NORTH SALEM at 3 ELM ST')]
        towns = SEARCH.replace('<option value="Mobile Unit">', '<option value="North Salem">North Salem</option>'
                               '<option value="Mobile Unit">')
        with mock.patch.object(sys.modules[__name__], 'SEARCH', towns):
            _run(site)
        self.assertIn(dp.HNDR_LIST_URL + '?SearchEstName=&TownSelect=North+Salem', site.asked)

    def test_a_town_that_times_out_is_asked_again_after_the_others(self):
        site = self.site(slow={'Avon': 1})
        out, holds, statuses = _run(site)
        self.assertEqual(len(out), 3)
        lists = [u.rsplit('=', 1)[1] for u in site.asked if u.startswith(dp.HNDR_LIST_URL)]
        self.assertEqual(lists, ['Avon', 'Plainfield', 'Avon'])
        self.assertEqual([h[2]['key'] for h in holds], ['report:5201'])

    def test_a_town_that_never_answers_waits_and_the_others_ship(self):
        site = self.site(slow={'Avon': 9})
        out, holds, statuses = _run(site)
        # Avon's places wait for the next run; Plainfield's report still holds its day
        self.assertEqual(out, [])
        self.assertIn(('window', 'list:Avon', False), [(h[0], h[2]['key'], h[2]['counted']) for h in holds])
        self.assertIn(('day', 'report:5201', True), [(h[0], h[2]['key'], h[2]['counted']) for h in holds])
        self.assertEqual(statuses[-1][:2], (dp.HNDR_GROUP, 'error'))
        site = self.site(slow={'Plainfield': 9}, reports={})
        out, holds, statuses = _run(site)
        self.assertEqual(len(out), 3)
        self.assertEqual([(h[0], h[2]['key'], h[2]['counted']) for h in holds], [('window', 'list:Plainfield', False)])
        self.assertIn("the list of Plainfield did not read (HTTP 504)", statuses[-1][2])

    def test_most_towns_unanswered_is_an_unread_list(self):
        site = self.site(slow={'Avon': 9, 'Plainfield': 9})
        with mock.patch.object(dp, 'HNDR_LIST_UNREAD_MAX', 1):
            out, holds, statuses = _run(site)
        self.assertEqual(out, [])
        self.assertEqual(holds, [('window', (dp.HNDR_SOURCE, '2025-06-01'), {'counted': False, 'key': 'list'})])
        self.assertEqual(statuses[-1][:2], (dp.HNDR_GROUP, 'error'))

    def test_a_refusal_is_blocked(self):
        site = self.site()

        def refuse(url, marker=None, pdf=False):
            raise dp._HndrBlocked('HTTP 403')
        site.get = refuse
        out, holds, statuses = _run(site)
        self.assertEqual(out, [])
        self.assertEqual(statuses[-1][:2], (dp.HNDR_GROUP, 'blocked'))
        self.assertEqual(holds[0][2], {'counted': False, 'key': 'list'})


# --- wiring -------------------------------------------------------------------

class Wiring(unittest.TestCase):

    def test_the_source_is_scored_on_the_printed_tiers(self):
        self.assertIn(dp.HNDR_SOURCE, jev_reader.SOURCE_TIER_SOURCES)
        self.assertIn(dp.HNDR_SOURCE, jev_reader.SOURCE_TIER_SCORE_SOURCES)
        self.assertEqual(jev_reader.score_policy(dp.HNDR_SOURCE), 'source_tiers')
        self.assertEqual(jev_reader.tier_policy(dp.HNDR_SOURCE), 'fixed')

    def test_the_slug_runs_on_sundays(self):
        wf = _text(ROOT, '.github', 'workflows', 'refresh-data.yml')
        self.assertIn('hendricks', re.search(r'SUNDAY="([^"]*)"', wf).group(1).split())
        for other in ('MIDWEEK', 'THURSDAY'):
            self.assertNotIn('hendricks', re.search(other + r'="([^"]*)"', wf).group(1).split())
        self.assertIn("(('hendricks', 'hendrickscounty'), HNDR_GROUP, fetch_hendricks_in)", _text(dp.__file__))

    def test_follow_ups_link_the_search_page_everywhere(self):
        self.assertIn(dp.HNDR_SEARCH_PAGE, dp.FOLLOWUP_DATASET_URLS)
        self.assertIn(f"'{dp.HNDR_SEARCH_PAGE}'", _text(ROOT, 'functions', '_lib', 'followups.js'))
        self.assertIn(f"'{dp.HNDR_SEARCH_PAGE}'", _text(ROOT, 'src', 'officialLink.js'))

    def test_the_site_is_asked_with_forward_slashes(self):
        self.assertNotIn('\\', dp.HNDR_REPORT_PREFIX)
        self.assertNotIn('%5C', _text(dp.__file__).split('# ─── HENDRICKS COUNTY')[1].split('def save_to_json')[0])

    def test_these_fixtures_name_nobody(self):
        text = _text(__file__)
        self.assertEqual(re.findall(r'[\w.+-]+@(?!example\.org)[\w-]+\.[a-z]{2,}', text), [])
        self.assertEqual(re.findall(r'\(\s*\d{3}\s*\)\s*\d{3}-\d{4}', text), [])


if __name__ == '__main__':
    unittest.main()
