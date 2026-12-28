"""Tests for the 2026-12-03 sources: the Wisconsin local health departments
on HealthSpace, Kentucky's statewide CDP list and Marion County IN
(Indianapolis). No network: requests.Session is faked with pages captured
live 2026-12-03 (tests/fixtures/healthspace: Wauwatosa's first facility list
page, Belair Cantina's facility page and its 2026-11-17 report, and a Brown
County report that writes one code up three times; tests/fixtures/kentucky:
Carlisle County's whole list; tests/fixtures/marion_in: four licences of the
GeoJSON list, Panera Bread #1085's inspection list and two violation pages)."""
import json
import os
import re
import sys
import unittest
from unittest import mock

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
import dinescores_pipeline as dp  # noqa: E402
import jev_reader  # noqa: E402

FIX = os.path.join(os.path.dirname(os.path.abspath(__file__)), 'fixtures')


def _load(*parts):
    with open(os.path.join(FIX, *parts), encoding='utf-8') as fh:
        return fh.read()


class _Resp:
    def __init__(self, text, status=200, url=''):
        self.text = text
        self.status_code = status
        self.url = url


def _isolated(fn):
    """Run fn with the group status, notes and freshness holds restored after."""
    saved = (dict(dp._GROUP_STATUS), dict(dp._GROUP_NOTES))
    dp._GROUP_STATUS.clear()
    dp._GROUP_NOTES.clear()
    try:
        with mock.patch.object(dp.time, 'sleep'), \
                mock.patch.object(dp, '_hold_freshness') as hold, \
                mock.patch.object(dp, '_hold_window_start') as hold_window:
            out = fn()
            return out, dict(dp._GROUP_STATUS), hold, hold_window
    finally:
        dp._GROUP_STATUS.clear()
        dp._GROUP_STATUS.update(saved[0])
        dp._GROUP_NOTES.clear()
        dp._GROUP_NOTES.update(saved[1])


# ─── HealthSpace Wisconsin ───────────────────────────────────────────────────

HS_LIST = _load('healthspace', 'list.html')
HS_FACILITY = _load('healthspace', 'facility.html')
HS_REPORT = _load('healthspace', 'report.html')
HS_REPEATED = _load('healthspace', 'report_repeated_code.html')
BELAIR = '99562FB40B095CF3852581B60064F7ED'


def _hs_page(first, rows=50, next_link=True):
    """The fixture list page as the view's page starting at row `first`
    (its own rows 0-49 renumbered), with or without the Next links."""
    def shift(m):
        return f'{m.group(1)}{int(m.group(2)) + first}{m.group(3)}'
    page = re.sub(r'(repeatFacilities[:_])(\d+)([:_])', shift, HS_LIST)
    if not next_link:
        page = page.replace('__Next__lnk', '__Gone__lnk')
    return page


HS_LAST = _hs_page(50, next_link=False)


class _HsSession:
    def __init__(self, report=HS_REPORT, facility=HS_FACILITY, pages=None):
        self.report, self.facility = report, facility
        self.pages = list(pages or [HS_LAST])           # what each Next answers, in turn
        self.posts = 0
        self.calls = []

    def request(self, method, url, data=None, **kw):
        self.calls.append((method, url))
        if method == 'POST':
            self.posts += 1
            page = self.pages[min(self.posts, len(self.pages)) - 1]
            if isinstance(page, Exception):
                raise page
            return _Resp(page)
        if 'module_facilities.xsp' in url:
            return _Resp(HS_LIST)
        if 'formFacility.xsp' in url:
            return _Resp(self.facility if BELAIR in url else '<html>General information</html>')
        if 'formInspection.xsp' in url:
            return _Resp(self.report)
        return _Resp('', status=404)


def _hs_run(session, since='2026-11-10'):
    def go():
        with mock.patch.object(dp.requests, 'Session', return_value=session), \
                mock.patch.dict(os.environ, {'HSP_CLIENTS': 'wi/Wauwatosa/Web.nsf'}):
            return dp.fetch_healthspace_wi(since_date=since)
    return _isolated(go)


class HealthSpaceParseTests(unittest.TestCase):
    def test_list_rows(self):
        rows = dp._hsp_list_rows(HS_LIST)
        self.assertEqual(len(rows), 50)
        self.assertEqual([r['idx'] for r in rows], list(range(50)))   # the view's running index
        self.assertEqual(rows[0], {'id': '129B0185C83E088F852581B60064F881', 'idx': 0,
                                   'name': '87TH ST. BISTRO',
                                   'address': '9200 W WISCONSIN AVE, WAUWATOSA WI 53226',
                                   'last': '2026-04-07', 'type': 'Retail Food - Serving Meals'})
        belair = next(r for r in rows if r['id'] == BELAIR)
        self.assertEqual(belair['last'], '2026-11-17')

    def test_history(self):
        hist = dp._hsp_history(HS_FACILITY)
        self.assertEqual(hist[0]['date'], '2026-11-17')
        self.assertEqual(hist[0]['type'], 'Routine')
        # '1 priority foundation, 1 core, 1 repeat': the repeat is not a tier
        self.assertEqual(hist[0]['counts'], (0, 1, 1))
        self.assertTrue(hist[0]['unid'] and 'Wauwatosa_EHS_Live.nsf' in hist[0]['bang'])
        self.assertIn((0, 0, 0), [h['counts'] for h in hist])        # 'No items found'

    def test_report_and_score(self):
        lines = dp._hsp_report_lines(HS_REPORT)
        self.assertEqual([(ln[0], ln[1], ln[3]) for ln in lines],
                         [('48', '4-204.116 (A)', 'priority_foundation'), ('48', '4-302.13 (B)', 'core')])
        violations, score, counts = dp._hsp_violations(lines)
        self.assertEqual(counts, (0, 1, 0))                          # item 48 once, at its worst
        self.assertEqual(score, 98)
        self.assertTrue(violations[0][2].startswith('48: 4-204.116 (A) The manual warewashing'))
        self.assertNotIn('WAREWASHING - HEATERS', violations[0][2])

    def test_repeated_code_and_tier_prefix(self):
        lines = dp._hsp_report_lines(HS_REPEATED)
        self.assertEqual(len(lines), 5)
        self.assertEqual(len({(ln[0], ln[1], ln[3]) for ln in lines}), 3)
        self.assertFalse(any(ln[4].upper().startswith('PRIORITY') for ln in lines))

    def test_pest_title_never_ships_alone(self):
        lines = [('38', '6-501.111 (A)', 'CONTROLLING PESTS - INSECTS, RODENTS', 'priority_foundation', '')]
        violations, _, _ = dp._hsp_violations(lines)
        self.assertEqual(violations[0][2], 'Food Code 6-501.111 (A)')
        self.assertFalse(dp._text_forces_f(violations[0][2]))

    def test_unknown_tier_is_unread(self):
        with self.assertRaises(dp._HspUnread):
            dp._hsp_report_lines(HS_REPORT.replace('>Priority Foundation<', '>Critical<'))

    def test_names_and_types(self):
        self.assertEqual(dp._hsp_name('A&J CATALANO FRUIT & LEMONADE #1 - NFRY-A3W4VE - ATCP 6020'),
                         'A&J Catalano Fruit & Lemonade #1')
        self.assertFalse(dp._hsp_ships({'type': 'Retail Food - Not Serving Meals', 'name': 'X Mart'}))
        self.assertFalse(dp._hsp_ships({'type': 'Retail Food - Serving Meals - Mobile', 'name': 'Taco'}))
        self.assertTrue(dp._hsp_ships({'type': 'Retail Food - Serving Meals', 'name': 'Belair Cantina'}))


class HealthSpaceFetchTests(unittest.TestCase):
    def test_fetch(self):
        session = _HsSession()
        records, status, hold, _ = _hs_run(session)
        self.assertEqual(status, {})
        self.assertEqual(session.posts, 1)
        r = next(r for r in records if r['name'] == 'Belair Cantina Tosa')
        self.assertEqual((r['state'], r['zip'], r['city'], r['inspection_date'], r['risk_score']),
                         ('WI', '53213', 'Wauwatosa', '2026-11-17', 98))
        self.assertEqual(r['source'], 'Wauwatosa Health Department (WI)')
        self.assertIn(r['source'], dp.HSP_SOURCES)
        hold.assert_not_called()

    def test_count_mismatch_drops_and_holds(self):
        session = _HsSession(report=HS_REPEATED)          # three codes where the history says two
        records, status, hold, _ = _hs_run(session)
        self.assertFalse(any(r['name'] == 'Belair Cantina Tosa' for r in records))
        self.assertEqual(status[dp.HSP_GROUP][0], 'error')
        hold.assert_called()

    def test_list_reads_to_the_page_without_next(self):
        session = _HsSession(pages=[_hs_page(50), _hs_page(100), _hs_page(150, next_link=False)])
        rows = dp._hsp_list(session, 'https://x/clients/wi/Wauwatosa/Web.nsf')
        self.assertEqual(session.posts, 3)                       # three Next clicks
        self.assertEqual(len(rows), 50)                          # the fixture's 50 ids, once each

    def test_list_page_that_skips_rows_is_unread(self):
        # A Next whose answer timed out was applied anyway; the retry moved on again.
        session = _HsSession(pages=[_hs_page(100)])
        with self.assertRaises(dp._HspUnread) as cm:
            dp._hsp_list(session, 'https://x/clients/wi/Wauwatosa/Web.nsf')
        self.assertIn('starts at row 100, not 50', str(cm.exception))

    def test_list_page_repeated_is_unread(self):
        session = _HsSession(pages=[HS_LIST])                    # the first page again
        with self.assertRaises(dp._HspUnread):
            dp._hsp_list(session, 'https://x/clients/wi/Wauwatosa/Web.nsf')

    def test_list_read_again_in_a_fresh_session(self):
        session = _HsSession(pages=[dp.requests.exceptions.ReadTimeout('slow'), HS_LAST])
        with mock.patch.object(dp, 'HSP_LIST_RETRIES', 1), \
                mock.patch.object(dp, 'HSP_LIST_RETRY_PAUSE', 0):
            records, status, _, hold_window = _hs_run(session)
        self.assertEqual(status, {})
        self.assertTrue(any(r['name'] == 'Belair Cantina Tosa' for r in records))
        hold_window.assert_not_called()

    def test_list_unread_twice_holds(self):
        timeout = dp.requests.exceptions.ReadTimeout('slow')
        session = _HsSession(pages=[timeout])
        with mock.patch.object(dp, 'HSP_LIST_RETRIES', 1), \
                mock.patch.object(dp, 'HSP_LIST_RETRY_PAUSE', 0):
            records, status, _, hold_window = _hs_run(session)
        self.assertEqual(records, [])
        self.assertEqual(status[dp.HSP_GROUP][0], 'error')
        self.assertIn('facility list unread (ReadTimeout)', status[dp.HSP_GROUP][1])
        hold_window.assert_called_once()
        self.assertEqual(hold_window.call_args.kwargs['key'], 'list')

    def test_deadline_before_a_client_reads_nothing(self):
        # Past the deadline a client's list is not read at all: Milwaukee's
        # list alone can take half an hour, and the Source QA re-read of
        # 2026-12-27 ran into its timeout that way with nothing saved.
        session = _HsSession()
        with mock.patch.object(dp, '_past_deadline', return_value=True):
            records, status, _, hold_window = _hs_run(session)
        self.assertEqual((records, session.calls), ([], []))
        self.assertEqual(status[dp.HSP_GROUP][0], 'skipped')
        self.assertEqual(hold_window.call_args.kwargs, {'counted': False, 'key': 'list'})

    def test_deadline_stops_the_list_between_pages(self):
        session = _HsSession(pages=[_hs_page(50), HS_LAST])
        with mock.patch.object(dp, '_past_deadline', return_value=True):
            with self.assertRaisesRegex(dp._HspUnread, 'deadline'):
                dp._hsp_list(session, 'https://x/clients/wi/Wauwatosa/Web.nsf')
        self.assertEqual(session.posts, 0)

    def test_reports_after_the_until_date_are_not_opened(self):
        # a history chunk or the Source QA re-read ends at its until date
        for until, read in (('2026-11-16', False), ('2026-11-17', True)):
            session = _HsSession()
            with mock.patch.dict(os.environ, {'BACKFILL_UNTIL_DATE': until, 'HSP_UNTIL_DATE': ''}):
                records, status, _, _ = _hs_run(session)
            self.assertEqual(any(r['name'] == 'Belair Cantina Tosa' for r in records), read, until)
            self.assertEqual(any('formInspection.xsp' in u for _, u in session.calls), read, until)

    def test_jev_policy(self):
        label = 'City of Milwaukee Health Department (WI)'
        self.assertEqual(jev_reader.score_policy(label), 'source_tiers')
        self.assertEqual(jev_reader.tier_policy(label), 'fixed')


# ─── Kentucky ────────────────────────────────────────────────────────────────

KY_PAGE = _load('kentucky', 'carlisle.html')


class _KySession:
    def __init__(self, page=KY_PAGE):
        self.page = page

    def get(self, url, **kw):
        return _Resp(self.page, url=url)

    def post(self, url, data=None, **kw):
        assert data[dp._KY_PAGER + '_PageSize'] == dp.KY_PAGE_SIZE
        return _Resp(self.page, url=url)


def _ky_run(page=KY_PAGE, since='2026-01-01'):
    def go():
        with mock.patch.object(dp.requests, 'Session', return_value=_KySession(page)), \
                mock.patch.dict(os.environ, {'KY_COUNTIES': 'Carlisle'}):
            return dp.fetch_kentucky(since_date=since)
    return _isolated(go)


class KentuckyTests(unittest.TestCase):
    def test_rows(self):
        rows = dp._ky_rows(KY_PAGE)
        self.assertEqual(len(rows), 17)
        bardwell = next(r for r in rows if r['name'] == 'BARDWELL GROCERY')
        self.assertEqual((bardwell['date'], bardwell['score']), ('11/3/2026', '97'))
        self.assertEqual(len(bardwell['items']), 3)

    def test_count_mismatch_is_unread(self):
        with self.assertRaises(dp._KyUnread):
            dp._ky_rows(KY_PAGE.replace('17</span>', '18</span>', 1) if '17</span>' in KY_PAGE
                        else re.sub(r'17((?:&nbsp;|\s)*Items)', r'18\1', KY_PAGE, count=1))

    def test_fetch(self):
        records, status, _, _ = _ky_run()
        self.assertEqual(status, {})
        names = {r['name'] for r in records}
        self.assertIn('Carlisle County Schools', names)             # a school kitchen, since 2026-12-09
        self.assertNotIn('Carlisle County Fairgrounds', names)      # no inspection
        r = next(r for r in records if r['name'] == 'Mi Rancho Mexican Grill')
        self.assertEqual((r['state'], r['city'], r['inspection_date'], r['risk_score'], r['original_score']),
                         ('KY', 'Cunningham', '2026-11-09', 98, 98))               # '98/A'
        self.assertEqual([v[2] for v in r['violations']],
                         ['Utensil, equipment and linens: properly stored, dried, handled',
                          'Garbage/refuse properly disposed; facilities maintained'])

    def test_other_programs_are_left_out(self):
        rows = [{'name': 'SUNNY POOL', 'street': '1 MAIN ST', 'city': 'X', 'date': '11/1/2026',
                 'score': '98', 'items': []},
                {'name': 'HOLIDAY INN', 'street': '2 MAIN ST', 'city': 'X', 'date': '11/1/2026',
                 'score': '90', 'items': ['Ice containers in rooms; adequate, clean, good repair']},
                {'name': 'GOOD EATS', 'street': '3 MAIN ST', 'city': 'X', 'date': '11/1/2026',
                 'score': '95', 'items': ['Sewage and wastewater properly disposed',
                                          'Insects, rodents, and animals not present']}]
        skipped = dp.defaultdict(int)
        out = [dp._ky_record('Fayette', r, skipped) for r in rows]
        self.assertEqual(out[:2], [None, None])
        self.assertEqual([v[2] for v in out[2]['violations']],
                         ['Wastewater properly disposed', 'Insects, rodents, and animals not present'])
        self.assertFalse(any(dp._text_forces_f(v[2]) for v in out[2]['violations']))
        self.assertEqual(out[2]['metro'], 'Lexington')

    def test_tiny_statewide_read_raises(self):
        with mock.patch.object(dp.requests, 'Session', return_value=_KySession()), \
                mock.patch.object(dp.time, 'sleep'), mock.patch.dict(os.environ, {'KY_COUNTIES': ''}):
            with self.assertRaises(RuntimeError):
                dp.fetch_kentucky()

    def test_jev_policy(self):
        self.assertEqual(jev_reader.score_policy(dp.KY_SOURCE, 98), 'official')
        self.assertEqual(jev_reader.tier_policy(dp.KY_SOURCE), 'fixed')


# ─── Marion County IN ────────────────────────────────────────────────────────

MARI_LICENCES = _load('marion_in', 'licences.json')
MARI_INSPECTIONS = _load('marion_in', 'inspections.html')
MARI_VIOLATIONS = _load('marion_in', 'violations.html')
MARI_NONE = _load('marion_in', 'violations_none.html')


class _MariSession:
    def __init__(self, violations=MARI_VIOLATIONS):
        self.violations = violations
        self.urls = []

    def get(self, url, **kw):
        self.urls.append(url)
        if url.endswith('/Accela/GetMapRecords'):
            return _Resp(MARI_LICENCES)
        if '/Inspection/Index' in url:
            return _Resp(MARI_INSPECTIONS)
        if re.search(r'/Violations/Index\?id=(33299362|33038821)&', url):
            return _Resp(self.violations)
        if '/Violations/Index' in url:
            return _Resp(MARI_NONE)
        return _Resp('', status=404)


def _mari_run(session, since='2025-01-01'):
    def go():
        with mock.patch.object(dp, '_RelayFallbackSession', return_value=session), \
                mock.patch.object(dp, 'MARI_MIN_FEATURES', 1):
            return dp.fetch_marion_in(since_date=since)
    return _isolated(go)


class MarionTests(unittest.TestCase):
    def test_parse(self):
        visits = dp._mari_inspections(MARI_INSPECTIONS)
        self.assertEqual(visits[0], ('Recheck', '2026-06-29', 'In Compliance', '33453086'))
        lines = dp._mari_violations(MARI_VIOLATIONS)
        self.assertEqual(len(lines), 5)
        self.assertEqual(lines[0][:2], ('Section 260 - Function of temperature measuring devices', 'core'))
        self.assertEqual(dp._mari_violations(MARI_NONE), [])
        with self.assertRaises(dp._MariUnread):
            dp._mari_violations(MARI_VIOLATIONS.replace('<td>Core</td>', '<td>Critical</td>', 1))

    def test_fetch(self):
        session = _MariSession()
        records, status, hold, _ = _mari_run(session)
        self.assertEqual(status, {})
        # the truck and the event are out; the school ships since 2026-12-09, tagged
        self.assertEqual({r['name'] for r in records}, {'Panera Bread #1085', 'Elc At Brook Park'})
        self.assertEqual({dp.record_facility_kind(r) for r in records if r['name'] == 'Elc At Brook Park'},
                         {'school'})
        by_date = {r['inspection_date']: r for r in records if r['name'] == 'Panera Bread #1085'}
        self.assertNotIn('2026-06-29', by_date)                                  # a recheck
        r = by_date['2026-06-22']
        self.assertEqual((r['state'], r['metro'], r['risk_score'], r['core_violations']),
                         ('IN', 'Indianapolis', 95, 5))
        self.assertTrue(r['violations'][0][2].startswith('Section 260: No visible thermometer'))
        self.assertEqual(by_date['2025-02-05']['risk_score'], 100)
        self.assertIsNotNone(r['latitude'])
        hold.assert_not_called()

    def test_routine_in_violation_without_lines_is_unread(self):
        session = _MariSession(violations=MARI_NONE)
        records, status, hold, _ = _mari_run(session)
        self.assertNotIn('2026-06-22', {r['inspection_date'] for r in records})
        self.assertEqual(status[dp.MARI_GROUP][0], 'error')
        hold.assert_called()

    def test_jev_policy(self):
        self.assertEqual(jev_reader.score_policy(dp.MARI_SOURCE), 'source_tiers')
        self.assertEqual(jev_reader.tier_policy(dp.MARI_SOURCE), 'fixed')


if __name__ == '__main__':
    unittest.main()
