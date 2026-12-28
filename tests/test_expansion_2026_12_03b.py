"""Tests for Arkansas (ADH's public inspection search, statewide) and Rhode
Island (RIDOH on Tyler publicportals, statewide), 2026-12-03. No network:
pages captured live 2026-12-03 (tests/fixtures/arkansas: one page of the
2026-11-20 list, viewstate trimmed, and 10 Box Cost-Plus #347's observations;
tests/fixtures/rhode_island: the 2026-11-24 day list, one facility's history
and its full report)."""
import json
import os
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


# ─── Arkansas ────────────────────────────────────────────────────────────────

AR_LIST = _load('arkansas', 'list.html')
AR_OBS = _load('arkansas', 'observations.html')


class ArkansasParsingTest(unittest.TestCase):
    def test_list_rows(self):
        rows = dp._ar_rows(AR_LIST)
        self.assertEqual(len(rows), 15)
        self.assertNotIn(None, rows)
        first = rows[0]
        self.assertEqual(first['name'], '10 Box Cost-Plus #347')
        self.assertEqual(first['date'], '2026-11-20')
        self.assertEqual(first['type'], 'Routine')
        self.assertEqual(first['count'], 3)
        self.assertTrue(first['link'].endswith('$lnkViolations'))
        # a row that cited nothing has no observations link
        clean = [r for r in rows if r['name'] == 'Best Donuts Of Pottsville'][0]
        self.assertIsNone(clean['link'])
        self.assertEqual(clean['count'], 0)
        self.assertEqual(dp.PA_TOTAL_RE.search(AR_LIST).group(1), '127')

    def test_observations(self):
        date, facility, items = dp._ar_parse_violations(AR_OBS)
        self.assertEqual(date, '2026-11-20')
        self.assertIn('10 Box Cost-Plus #347', facility)
        self.assertEqual(len(items), 3)
        self.assertEqual(items[0][0], '20 CAR 192-701')
        self.assertIsNone(dp._ar_parse_violations('<html>no panel</html>'))

    def test_address(self):
        self.assertEqual(dp._ar_parse_address('8801 Geyer Springs Rd    Little Rock, AR 72209 '),
                         ('8801 Geyer Springs Rd', 'Little Rock', '72209'))
        self.assertIsNone(dp._ar_parse_address('1 Main St    Memphis, TN 38103'))

    def test_items_and_tiers(self):
        # 20 CAR 19C-SSS is Food Code subpart (C+1)-SSS; 3-501 is told apart by its title
        self.assertEqual(dp._ar_item('20 CAR 192-501 (a)', 'Cold Holding'), 22)
        self.assertEqual(dp._ar_item('20 CAR 192-501', '(A) (1) PHF/ (TCS FOOD) Hot Holding'), 21)
        self.assertEqual(dp._ar_item('20 CAR 192-501', 'Date marking for ready to eat food'), 23)
        self.assertEqual(dp._ar_item('20 CAR 192-302', 'Separation, Packaging, & Segregation'), 15)
        self.assertIsNone(dp._ar_item('Rule 5', 'x'))
        # each form item counts once, at its most severe line
        items = [('20 CAR 192-501', 'Cold Holding', 'Beans at 50F'),
                 ('20 CAR 192-501', 'Cold Holding', 'Milk at 48F'),
                 ('20 CAR 191-102 (b)', 'Certified Food Protection Manager', 'None on staff')]
        out, risk, p, pf, c = dp._ar_violations(items)
        self.assertEqual(len(out), 3)
        self.assertEqual((p, pf, c), (1, 0, 1))
        self.assertEqual(risk, 94)
        self.assertEqual(out[0][1], 'priority')
        self.assertTrue(out[0][2].startswith('Cold Holding: Beans'))

    def test_build_and_exclusions(self):
        row = {'name': "Charly's Taqueria", 'address': '1 Main St    Springdale, AR 72764',
               'date': '2026-11-20', 'type': 'Routine', 'violations': []}
        rec, why = dp._ar_build(row)
        self.assertIsNone(why)
        self.assertEqual(rec['risk_score'], 100)
        self.assertEqual(rec['metro'], 'Northwest Arkansas')
        self.assertEqual(rec['state'], 'AR')
        self.assertTrue(rec['source_id'].startswith('ar_'))
        self.assertEqual(rec['source_id'], dp._ar_build(dict(row))[0]['source_id'])
        for name in ('Mi Casita Mexican Food #2 Mobi', 'BULL SHOALS FOOD PANTRY', 'BI-YU CATERING',
                     'Pulaski County Jail'):
            self.assertIsNone(dp._ar_build(dict(row, name=name))[0], name)
        school = dp._ar_build(dict(row, name='Little Rock Elementary School'))[0]     # ships since 2026-12-09
        self.assertEqual(dp.record_facility_kind(school), 'school')

    def test_only_routine_ships(self):
        self.assertTrue(dp._ar_wanted({'type': 'Routine'}))
        self.assertFalse(dp._ar_wanted({'type': 'Follow-up'}))

    def test_registered(self):
        self.assertIn(dp.AR_SOURCE, jev_reader.SOURCE_TIER_SCORE_SOURCES)
        self.assertIn(dp.AR_SOURCE, jev_reader.SOURCE_TIER_SOURCES)


# ─── Rhode Island ────────────────────────────────────────────────────────────

RI_PAGES = json.loads(_load('rhode_island', 'search_day.json'))
RI_HISTORY = json.loads(_load('rhode_island', 'history.json'))
RI_REPORT = _load('rhode_island', 'report.html')
RI_DAY = '2026-11-24'
RI_BRIDGE = 'MjQwMzcy'


class _Resp:
    def __init__(self, body, status=200):
        self.status_code = status
        self._body = body
        self.text = body if isinstance(body, str) else json.dumps(body)

    def json(self):
        if isinstance(self._body, str):
            raise ValueError('not json')
        return self._body


class _FakeSession:
    def __init__(self, report=RI_REPORT):
        self.report = report
        self.day_urls = {dp._tp_search_url(dp.RI_API, {'keyword': '', 'from': RI_DAY, 'to': RI_DAY}, n): page
                         for n, page in enumerate(RI_PAGES)}

    def get(self, url, headers=None, timeout=None):
        if url in self.day_urls:
            return _Resp(self.day_urls[url])
        if '/search/' in url:
            return _Resp([])
        if url.endswith('inspectionsData/' + RI_BRIDGE):
            return _Resp(RI_HISTORY)
        if '/inspectionsData/' in url:
            return _Resp([])
        if '_report_full.cfm' in url:
            return _Resp(self.report)
        return _Resp('', 404)


class RhodeIslandTest(unittest.TestCase):
    def test_address(self):
        cases = {
            '195 OLD FORGE ROAD EAST GREENWICH RI 02818': ('195 Old Forge Road', 'East Greenwich', '02818'),
            '2244 PLAINFIELD PK UNIT 6 CRANSTON RI 02921': ('2244 Plainfield Pk Unit 6', 'Cranston', '02921'),
            '10 MAIN ST N PROVIDENCE RI 02911': ('10 Main St', 'North Providence', '02911'),
            '1 WEST WARWICK AVE WARWICK RI 02886': ('1 West Warwick Ave', 'Warwick', '02886'),
            'BUILDING 2 SMITHFIELD RI 02828': ('Building 2', 'Smithfield', '02828'),
        }
        for raw, want in cases.items():
            self.assertEqual(dp._ri_parse_address(raw), want, raw)
        self.assertIsNone(dp._ri_parse_address('12 MAIN ST BOSTON MA 02110'))
        self.assertIsNone(dp._ri_parse_address('12 MAIN ST NOWHERE RI 02110'))

    def test_report_words_agree_with_history(self):
        insp = [i for i in RI_HISTORY if i['inspectionId'] == 5620748][0]
        words = dp._ri_report_words(RI_REPORT)
        self.assertEqual(sorted(n for n, ws in words.items() for _ in ws), dp._ri_items_of(insp['violations']))
        # the continuation page's rows (another column layout) are read too
        self.assertIn(55, words)
        self.assertTrue(all(not w.endswith('Violation.') for ws in words.values() for w in ws))
        self.assertIn('not controlled. Evidence: rodent droppings', words[38][0])
        self.assertIsNone(dp._ri_report_words('<html>error</html>'))

    def test_fetch(self):
        with mock.patch.object(dp.requests, 'Session', lambda: _FakeSession()), \
                mock.patch.object(dp.time, 'sleep'), \
                mock.patch.object(dp, '_hold_freshness'), \
                mock.patch.object(dp, 'TP_REREAD_PAUSE', 0):
            recs = dp.fetch_rhode_island(since_date=RI_DAY)
        self.assertEqual(len(recs), 1)            # the 2025 routine falls before the window
        r = recs[0]
        self.assertEqual((r['name'], r['city'], r['state'], r['zip']),
                         ('Bridge At Cherry Hill The', 'Johnston', 'RI', '02919'))
        self.assertEqual(r['source_id'], 'ri_5620748')
        self.assertNotIn('_ri_viol', r)
        self.assertTrue(r['source_url'].startswith('https://ri.healthinspections.us/_templates/'))
        texts = [v[2] for v in r['violations']]
        self.assertEqual(len(texts), 9)            # ten observations, item 15 twice
        self.assertTrue(any(t.startswith('Insects, rodents, and animals not present: The presence') for t in texts))
        self.assertEqual((r['priority_violations'], r['priority_foundation_violations'], r['core_violations']),
                         (3, 1, 5))
        self.assertEqual(r['risk_score'], 78)
        self.assertEqual(dp.calculate_vetted_grade(r['risk_score'], ' ||| '.join(texts)), 'F')

    def test_report_that_disagrees_ships_titles(self):
        with mock.patch.object(dp.requests, 'Session', lambda: _FakeSession(report='<html>nothing</html>')), \
                mock.patch.object(dp.time, 'sleep'), \
                mock.patch.object(dp, '_hold_freshness'), \
                mock.patch.object(dp, 'TP_REREAD_PAUSE', 0):
            recs = dp.fetch_rhode_island(since_date=RI_DAY)
        texts = [v[2] for v in recs[0]['violations']]
        self.assertIn('Insects, rodents, and animals not present', texts)    # the registered pest title
        self.assertEqual(recs[0]['risk_score'], 78)                          # same score either way
        self.assertEqual(jev_reader.cited_pest_item('Insects, rodents, and animals not present'),
                         'pests_unspecified')

    def test_build_filters(self):
        row = {'name': 'SOME DINER', 'mapAddress': '1 MAIN ST NEWPORT RI 02840', 'id': RI_BRIDGE,
               'columns': {'2': 'License Type: Seats -  Less than 50'}}
        hist = [i for i in RI_HISTORY]
        recs, _ = dp._ri_build(row, hist, '2026-11-01', RI_DAY)
        self.assertEqual(len(recs), 1)
        for licence in ('Cash Registers - 1-2', 'Food Service (Non-Profit)', 'Mobile Food Service'):
            out, _ = dp._ri_build(dict(row, columns={'2': f'License Type: {licence}'}), hist, '2026-11-01', RI_DAY)
            self.assertEqual(out, [], licence)
        for name in ('ADVINIACARE SUMMIT COMMONS', 'SMITH HILL CHURCH'):
            out, _ = dp._ri_build(dict(row, name=name), hist, '2026-11-01', RI_DAY)
            self.assertEqual(out, [], name)
        out, _ = dp._ri_build(dict(row, name='ST MARY SCHOOL'), hist, '2026-11-01', RI_DAY)   # since 2026-12-09
        self.assertEqual([dp.record_facility_kind(r) for r in out], ['school'])
        # a non-profit kitchen ships when its name names a kind (since 2026-12-24)
        nonprofit = dict(row, columns={'2': 'License Type: Food Service (Non-Profit)'})
        for name, kind in (('ST PHILIPS SCHOOL', 'school'), ('DUDLEY STREET CAFE RI HOSPITAL', 'hospital')):
            out, _ = dp._ri_build(dict(nonprofit, name=name), hist, '2026-11-01', RI_DAY)
            self.assertEqual([r['facility_kind'] for r in out], [kind], name)
        for name in ('OAKLAND BEACH VOLUNTEER FIRE COMPANY', 'ST VINCENT DE PAUL FOOD PANTRY AT ST JOSEPH SCHOOL'):
            out, _ = dp._ri_build(dict(nonprofit, name=name), hist, '2026-11-01', RI_DAY)
            self.assertEqual(out, [], name)
        # Re-Inspections never ship
        re_insp = [dict(i, columns=dict(i['columns'], **{'1': 'Inspection Purpose: Re-Inspection'}))
                   for i in hist]
        self.assertEqual(dp._ri_build(row, re_insp, '2026-11-01', RI_DAY)[0], [])

    def test_registered(self):
        self.assertIn(dp.RI_SOURCE, jev_reader.SOURCE_TIER_SCORE_SOURCES)
        self.assertIn(dp.RI_SOURCE, jev_reader.SOURCE_TIER_SOURCES)


    def test_weekly_window_lists_late_posted_days(self):
        seen = {}

        def fake_tp_fetch(cfg, since_date, limit):
            seen.update(cfg)
            return []
        orig = dp._tp_fetch
        dp._tp_fetch = fake_tp_fetch
        try:
            dp.fetch_rhode_island(since_date='2026-12-20')
        finally:
            dp._tp_fetch = orig
        self.assertEqual(seen['listing_margin_days'], dp.RI_LISTING_MARGIN_DAYS)
        self.assertGreaterEqual(dp.RI_LISTING_MARGIN_DAYS, 21)

if __name__ == '__main__':
    unittest.main()
