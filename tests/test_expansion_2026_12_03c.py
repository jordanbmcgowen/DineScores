"""Tests for the northern New England and Idaho sources of 2026-12-03:
Maine statewide (the CDC Health Inspection Program search), Vermont statewide
(the Department of Health's safefoodinspection.com search and report PDFs),
Eastern Idaho Public Health (Paragon) and Southwest District Health ID
(Hedgehog). No network: pages captured live 2026-12-03 (tests/fixtures/maine:
the 2026-10-22 results page, individuals' names on tattoo licences replaced,
and four inspection pages; tests/fixtures/vermont: the first results page of
2026-11-16..20 and one routine report)."""
import os
import sys
import unittest
from unittest import mock

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
import dinescores_pipeline as dp  # noqa: E402
import jev_reader  # noqa: E402

FIX = os.path.join(os.path.dirname(os.path.abspath(__file__)), 'fixtures')


def _load(*parts, binary=False):
    with open(os.path.join(FIX, *parts), 'rb' if binary else 'r', **({} if binary else {'encoding': 'utf-8'})) as fh:
        return fh.read()


def _sunday():
    with open(os.path.join(os.path.dirname(__file__), '..', '.github', 'workflows', 'refresh-data.yml')) as f:
        return next(l for l in f.read().splitlines() if l.strip().startswith('SUNDAY=')) + ' '


class MaineTest(unittest.TestCase):
    def test_failed_caps_at_c(self):
        self.assertEqual(dp.ME_FAILED_RISK_CAP, 79)
        self.assertEqual(dp._me_capped(84, True), 79)     # a failed visit is never an A or B
        self.assertEqual(dp._me_capped(62, True), 62)     # a cap only lowers
        self.assertEqual(dp._me_capped(84, False), 84)

    def test_results_page(self):
        rows = dp._me_parse_results(_load('maine', 'results_2026-10-22.html'), '2026-10-22', '2026-10-22')
        self.assertEqual(len(rows), 29)
        by_lic = {r[0]: r for r in rows}
        self.assertEqual(by_lic['3449'][1:4], ('MAES CAFE', '158 & 160 CENTER ST, BATH, ME 04530', 'EATING AND CATERING'))
        self.assertEqual(by_lic['3449'][4], [('182145', '2026-10-22')])
        ships = {r[1] for r in rows if dp.ME_SHIP_TYPE_RE.match(r[3])}
        self.assertIn('MAES CAFE', ships)
        self.assertIn('CHINA ONE', ships)
        self.assertNotIn('HOLLIS ELEMENTARY SCHOOL', ships)       # EATING - SCHOOL
        self.assertNotIn('ARTIST, ONE', ships)                    # body piercer
        self.assertNotIn('LOON RIDGE', ships)                     # lodging only
        # the towns that license their own (Portland, Lewiston) type 'MUN - ...'
        for typ in ('MUN - EATING PLACE', 'MUN - EATING PLACE TAKEOUT', 'MUN - EATING PLACE - LIMITED MENU',
                    'EATING PLACE TIER 2'):
            self.assertTrue(dp.ME_SHIP_TYPE_RE.match(typ), typ)
        for typ in ('MUN - EATING PLACE - MOBILE', 'MUN - EATING PLACE - TEMPORARY', 'MUN - EATING - SCHOOL',
                    'EATING PLACE - MOBILE STICK BUILT', 'MUN - CATERING'):
            self.assertFalse(dp.ME_SHIP_TYPE_RE.match(typ), typ)
        # school kitchens and senior meal sites ship tagged (since 2026-12-24)
        for typ, kind in (('EATING - SCHOOL', 'school'), ('MUN - EATING - SCHOOL CATERING', 'school'),
                          ('EATING - SCHOOL SATELLITE', 'school'), ('SR CITIZEN MEALS', 'senior'),
                          ('MUN - SR CITIZEN MEALS', 'senior'), ('EATING PLACE - MOBILE', ''),
                          ('CORRECTIONAL FACILITY', ''), ('YOUTH CAMP - FOOD SERVICE', '')):
            self.assertEqual(dp._me_type_kind(typ), kind, typ)
        # a row count that disagrees with the printed count raises
        page = _load('maine', 'results_2026-10-22.html').replace('29 inspections found', '30 inspections found')
        with self.assertRaises(RuntimeError):
            dp._me_parse_results(page, '2026-10-22', '2026-10-22')

    def test_failed_inspection_lines_and_score(self):
        purpose, date, status, lines, other = dp._me_detail(_load('maine', 'detail_182145.html'))
        self.assertEqual((purpose, date, status, other), ('REGULAR', '2026-10-22', 'Failed', 0))
        self.assertEqual(len(lines), 10)
        self.assertEqual(sum(1 for crit, _ in lines if crit), 5)
        v = dp._me_violations(lines)
        self.assertEqual(sum(1 for x in v if x[1] == 'priority'), 5)
        self.assertEqual(dp.calc_risk_score(v)[0], 70)           # 100 - 5x5 - 5x1
        # the state's standard pest sentence is not a recorded pest
        pest = [x[2] for x in v if x[2].startswith('6-501.111')]
        self.assertTrue(pest)
        self.assertFalse(any(dp._text_forces_f(t) for t in pest))

    def test_no_violations_and_campground_lines(self):
        self.assertEqual(dp._me_detail(_load('maine', 'detail_182130.html')),
                         ('REGULAR', '2026-10-21', 'Passed', [], 0))
        # counts say 0 / 0 while two campground rules are listed: food lines only
        self.assertEqual(dp._me_detail(_load('maine', 'detail_181574.html'))[3:], ([], 2))
        # the guest register (counted) is a lodging rule: nothing food-related
        self.assertEqual(dp._me_detail(_load('maine', 'detail_182136.html'))[3:], ([], 1))

    def test_counts_must_add_up(self):
        page = _load('maine', 'detail_182145.html').replace('5 Non-critical', '6 Non-critical')
        self.assertIsNone(dp._me_detail(page))
        self.assertIsNone(dp._me_detail('<html>error</html>'))


class VermontTest(unittest.TestCase):
    def test_school_licence(self):
        # a school's kitchen ships tagged as a school since 2026-12-24
        self.assertTrue(dp.VT_SCHOOL_LICENSE_RE.search('2494 - School License'))
        self.assertFalse(dp.VT_SCHOOL_LICENSE_RE.search('14002 - Caterer - Home License'))
        self.assertFalse(dp.VT_SHIP_LICENSE_RE.search('2494 - School License'))

    def test_short_chunk_is_read_again(self):
        page = _load('vermont', 'results_page1.html')
        page = page.replace('Page$', 'NoPage$')       # one page of 15 rows
        searches = []

        def answers(counts):
            def post(s, data, binary=False, url=None):
                if data is None and url is None:
                    return page
                if data and data.get(dp.VT_FIELD_PREFIX + 'btnSearch'):
                    n = counts[min(len(searches), len(counts) - 1)]
                    searches.append(n)
                    return page.replace('72 record(s) found', f'{n} record(s) found')
                return ''
            return post

        with mock.patch.object(dp, '_vt_post', answers([16, 15])), \
                mock.patch.object(dp, '_hold_freshness'), mock.patch.object(dp.time, 'sleep'):
            dp.fetch_vermont(since_date='2099-01-01')
        self.assertEqual(searches, [16, 15])
        searches.clear()
        with mock.patch.object(dp, '_vt_post', answers([16])), \
                mock.patch.object(dp, '_hold_freshness'), mock.patch.object(dp.time, 'sleep'):
            with self.assertRaisesRegex(RuntimeError, '15 rows read of 16'):
                dp.fetch_vermont(since_date='2099-01-01')
        self.assertEqual(searches, [16, 16])

    def test_empty_chunk_is_zero_not_an_error(self):
        # A range in which no place's latest visit falls (the Source QA
        # re-read's last chunk over Christmas week, 2026-12-24..27) answers
        # an empty grid with no count: it read as a failure and the whole
        # window was lost.
        full = _load('vermont', 'results_page1.html').replace('Page$', 'NoPage$')
        # the visits are only counted here: on 2026-12-30 "40 days ago" fell on
        # the page's own 11/20/2026 and the test tried to read their reports
        full = full.replace('72 record(s) found', '15 record(s) found').replace('/2026', '/2016')
        empty = _load('vermont', 'results_empty.html')
        self.assertIsNone(dp.VT_FOUND_RE.search(empty))
        self.assertEqual(dp._vt_rows(empty), [])
        answers = []

        def post(s, data, binary=False, url=None):
            if data is None and url is None:
                return empty
            if data and data.get(dp.VT_FIELD_PREFIX + 'btnSearch'):
                answers.append(data[dp.VT_FIELD_PREFIX + 'dteInspectionBeginDate$txtDate'])
                return full if len(answers) == 1 else empty
            return ''
        since = (dp.datetime.now() - dp.timedelta(days=40)).strftime('%Y-%m-%d')
        with mock.patch.dict(os.environ, {'BACKFILL_UNTIL_DATE': since, 'VT_UNTIL_DATE': ''}), \
                mock.patch.object(dp, '_vt_post', post), mock.patch.object(dp, '_hold_freshness'), \
                mock.patch.object(dp, '_set_group_status') as status, mock.patch.object(dp.time, 'sleep'):
            dp.fetch_vermont(since_date=since)
        self.assertEqual(len(answers), 2)            # two chunks, the second one empty
        self.assertFalse([c for c in status.call_args_list if c.args[1] == 'error'])
        # a page that is not a results page at all still fails
        with mock.patch.object(dp, '_vt_post', lambda s, d, binary=False, url=None:
                               empty if d is None else '<html>busy</html>'), \
                mock.patch.object(dp, '_hold_freshness'), mock.patch.object(dp.time, 'sleep'):
            with self.assertRaisesRegex(RuntimeError, 'no result count'):
                dp.fetch_vermont(since_date='2099-01-01')

    def test_result_rows_with_past_inspections(self):
        rows = dp._vt_rows(_load('vermont', 'results_page1.html'))
        self.assertEqual(len(rows), 15)
        name, addr, visits = rows[0]
        self.assertEqual((name, addr), ('BENNINGTON THEATER', '331 Main ST Bennington, VT 05201'))
        self.assertEqual(visits[0], ('2026-11-20', 'Routine', 100,
                                     'ctl00$MainContent$gvInspections$ctl02$btnInspectionReport'))
        self.assertEqual(visits[1][:3], ('2025-03-25', 'Routine', None))
        self.assertIn('gvPastInspections', visits[1][3])
        self.assertTrue(all(v[0] for _, _, vs in rows for v in vs))

    def test_report(self):
        rep = dp._vt_report(_load('vermont', 'report_routine.pdf', binary=True))
        self.assertEqual((rep['name'], rep['street'], rep['csz'], rep['date'], rep['purpose']),
                         ('RESIDENCE INN', '71 RATHE RD', 'Colchester/VT/05446', '11/20/2026', 'Routine'))
        self.assertEqual((rep['score'], rep['debit']), (98, 2))
        self.assertTrue(dp.VT_SHIP_LICENSE_RE.search(rep['licenses']))
        self.assertEqual([(l['item'], l['code'], l['critical']) for l in rep['lines']],
                         [('18', '5-207.18(a)', False), ('29', '5-211.29', False)])
        self.assertTrue(rep['lines'][1]['words'].endswith('General cleaning needed of the indirect drains in the kitchen.'))
        v = dp._vt_violations(rep['lines'])
        self.assertTrue(v[0][2].startswith('18: 5-207.18(a) Single-service item'))
        self.assertEqual({x[1] for x in v}, {'core'})
        self.assertIsNone(dp._vt_report(b'not a pdf'))

    def test_licences_and_names(self):
        ships = dp.VT_SHIP_LICENSE_RE.search
        self.assertTrue(ships('9733 - Caterer - Commercial License'))
        self.assertTrue(ships('17443 - Restaurant - Seating 0-25 License, 17445 - Bakery - Small Commercial License'))
        self.assertFalse(ships('4330 - School License'))
        self.assertFalse(ships('14431 - Caterer - Home License'))
        self.assertFalse(ships('19287 - Bakery - Home License'))
        for n in ('UHSD #32', 'MIDDLEBURY UNION HIGH SCH', 'BURLINGTON MONTHLY MEETING OF FRIENDS',
                  'RIVER VALLEY TECH CENTER CULINARY ARTS'):
            self.assertTrue(dp._tp_institutional(n) or dp.VT_EXCLUDED_NAME_RE.search(n), n)
        for n in ("DOMINO'S PIZZA", 'MULE BAR', 'CHAMPLAIN FARMS B4', 'THE OLD POST'):
            self.assertFalse(dp._tp_institutional(n) or dp.VT_EXCLUDED_NAME_RE.search(n), n)

    def test_pest_sentences(self):
        std = '35: 5-214.35(a) Insects, rodents and vermin inadequately prevented from entering, living, or breeding in establishment- '
        self.assertFalse(dp._text_forces_f(std + 'Back door does not close tightly.'))
        self.assertTrue(dp._text_forces_f(std + 'Mouse droppings were observed in the food storage area.'))


class IdahoTest(unittest.TestCase):
    def test_eastern_idaho_config(self):
        cfg = dp.IO_PORTALS['eiph']
        self.assertEqual(cfg['db'], 'id/bonnevilleidahofalls/inspect.nsf')
        self.assertEqual((cfg['state'], cfg['default_city']), ('ID', 'Idaho Falls'))
        prefixes = [c['prefix'] for c in dp.IO_PORTALS.values()]
        self.assertEqual(len(prefixes), len(set(prefixes)))
        with mock.patch.object(dp, '_fetch_paragon', return_value=[]) as f:
            dp.fetch_eastern_idaho(since_date='2026-11-01')
        f.assert_called_once_with('eiph', '2026-11-01', None)
        cfg = dp.IO_PORTALS['seiph']
        self.assertEqual((cfg['db'], cfg['state']), ('id/bannockpocatello/inspect.nsf', 'ID'))
        with mock.patch.object(dp, '_fetch_paragon', return_value=[]) as f:
            dp.fetch_southeastern_idaho(since_date='2026-11-01')
        f.assert_called_once_with('seiph', '2026-11-01', None)

    def test_swdh_counts_tell_a_clean_visit(self):
        cfg = dp.HH_PORTALS['swdhid']
        fac = {'id': 'f1', 'last': '2026-11-13'}
        insp = [
            {'id': 'a', 'inspectionDate': '2026-11-13T10:00:00-07:00', 'inspectionType': 'Standard Frequency Inspection',
             'inspectionReason': ' Routine', 'hasInfractions': None,
             'criticalInfractionCount': 0, 'nonCriticalInfractionCount': 0},
            {'id': 'b', 'inspectionDate': '2026-11-20T10:00:00-07:00', 'inspectionType': 'Standard Frequency Inspection',
             'inspectionReason': ' Routine', 'hasInfractions': None,
             'criticalInfractionCount': 0, 'nonCriticalInfractionCount': 2},
            {'id': 'c', 'inspectionDate': '2026-11-25T10:00:00-07:00', 'inspectionType': 'Follow Up Inspection',
             'inspectionReason': 'On-site', 'criticalInfractionCount': 0, 'nonCriticalInfractionCount': 0},
        ]
        from collections import defaultdict
        skipped = defaultdict(int)
        cands, newest = dp._hh_candidates(cfg, fac, insp, '2026-11-01', skipped)
        self.assertEqual([c['id'] for c in cands], ['a', 'b'])          # the follow-up does not ship
        self.assertTrue(dp._hh_clean_is_believable(cfg, cands[0], []))
        self.assertFalse(dp._hh_clean_is_believable(cfg, cands[1], []))  # 2 core citations unpublished
        self.assertIn('Restaurant - Full Service', cfg['ship_types'])
        self.assertNotIn('Low Risk', cfg['ship_types'])
        self.assertNotIn('Institutional - School', cfg['ship_types'])


class PolicyTest(unittest.TestCase):
    def test_jev_policy_and_weekly_run(self):
        for src in (dp.ME_SOURCE, dp.HH_PORTALS['swdhid']['source'], dp.IO_PORTALS['eiph']['source'],
                    dp.IO_PORTALS['seiph']['source']):
            self.assertIn(src, jev_reader.SOURCE_TIER_SCORE_SOURCES)
            self.assertIn(src, jev_reader.SOURCE_TIER_SOURCES)
        # Vermont's score is the state's own: never re-scored
        self.assertIn(dp.VT_SOURCE, jev_reader.SOURCE_TIER_SOURCES)
        self.assertNotIn(dp.VT_SOURCE, jev_reader.SOURCE_TIER_SCORE_SOURCES)
        sunday = _sunday()
        for slug in ('maine', 'vermont', 'easternidaho', 'swdhid', 'southeasternidaho'):
            self.assertIn(f' {slug} ', sunday.replace('"', ' '))


if __name__ == '__main__':
    unittest.main()
