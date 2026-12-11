"""Merced County CA (the county's own inspection pages: one list of every
facility, one page of every inspection per facility). Fixtures captured
2026-12-11; the list is cut to 18 rows."""
import os
import sys
import unittest
from unittest import mock

sys.path.insert(0, os.path.join(os.path.dirname(__file__), '..'))

import dinescores_pipeline as dp  # noqa: E402

FIX = os.path.join(os.path.dirname(__file__), 'fixtures', 'merced')


def _page(name):
    with open(os.path.join(FIX, name), encoding='utf-8', errors='replace') as f:
        return f.read()


def _fac(fid):
    return dp._merc_list(_page('list.html'))[fid]


class MercedTest(unittest.TestCase):

    def setUp(self):
        dp._FRESHNESS_HOLDS.pop(dp.MERC_SOURCE, None)
        dp._GROUP_STATUS.pop(dp.MERC_GROUP, None)

    tearDown = setUp

    def test_list_rows_and_trade_names(self):
        rows = dp._merc_list(_page('list.html'))
        self.assertEqual(len(rows), 18)
        self.assertEqual(rows['FA0010490']['name'], '88 Bao Bao')            # '101 Merced Inc. DBA:  88 Bao Bao'
        self.assertEqual(rows['FA0009188']['last'], '2024-05-01')
        self.assertEqual((rows['FA0009188']['city'], rows['FA0009188']['street']),
                         ('Los Banos', '390 N. Mercey Springs Road'))

    def test_list_that_does_not_parse_raises(self):
        page = _page('list.html').replace('<td align="center"><a href="FoodInspectDetail.aspx?id=FA0010490">',
                            '<td align="center" class="x"><a href="FoodInspectDetail.aspx?id=FA0010490">')
        with self.assertRaises(RuntimeError):
            dp._merc_list(page)

    def test_inspections_add_up(self):
        insps = dp._merc_inspections(_page('FA0009188.html'))
        self.assertEqual([(i['date'], i['rating'], i['total'], i['why']) for i in insps],
                         [('2024-05-01', 'Satisfactory', 9.0, ''),
                          ('2024-03-28', 'Unsatisfactory - reinspection required', 14.0, '')])
        broken = _page('FA0009188.html').replace('<td align="center">7.00</td>', '<td align="center">3.00</td>', 1)
        self.assertEqual(dp._merc_inspections(broken)[1]['why'], 'points do not add up to the total')

    def test_record_ships_points_and_caps_unsatisfactory(self):
        fac = _fac('FA0009188')
        insps = dp._merc_inspections(_page('FA0009188.html'))
        areas = dp._merc_areas(insps)
        self.assertTrue(dp._merc_ships(fac['name'], areas))
        unsat = dp._merc_record(fac, insps[1], areas)
        self.assertEqual((unsat['original_score'], unsat['risk_score']), (14, dp.MERC_UNSATISFACTORY_CAP))
        self.assertEqual(unsat['results'], 'Unsatisfactory - reinspection required')
        self.assertEqual(unsat['priority_violations'], 1)                      # the 7-point hot holding item
        self.assertEqual(unsat['core_violations'], 7)
        self.assertEqual(unsat['total_violations'], 8)
        self.assertTrue(any(v[2].startswith('Observed that facility was using hot dog warmer')
                            for v in unsat['violations']))
        sat = dp._merc_record(fac, insps[0], areas)
        self.assertEqual((sat['original_score'], sat['risk_score']), (9, 91))
        self.assertEqual(sat['priority_foundation_violations'], 1)
        self.assertEqual(sat['source_id'], 'merced_FA0009188_20240501')
        self.assertEqual(sat['source_url'], dp.MERC_DETAIL_URL.format('FA0009188'))
        self.assertFalse(any('Correct' in v[2] and 'shall' in v[2] for v in sat['violations']))

    def test_clean_visit_and_opening_approval(self):
        fac = _fac('FA0009962')
        insps = dp._merc_inspections(_page('FA0009962.html'))
        clean = dp._merc_record(fac, insps[0], dp._merc_areas(insps))
        self.assertEqual((clean['risk_score'], clean['violations']), (100, []))
        self.assertTrue(dp._merc_is_opening(insps[2]))                       # PLAN REVIEW FINAL: Ok to open.
        self.assertFalse(dp._merc_is_opening(insps[0]))
        change = dp._merc_inspections(_page('FA0005581.html'))[1]
        self.assertTrue(dp._merc_is_opening(change))                         # CHANGE OF OWNERSHIP: Ok to open.

    def test_zero_point_rows_ship_as_notes(self):
        fac = _fac('FA0005581')
        insps = dp._merc_inspections(_page('FA0005581.html'))
        rec = dp._merc_record(fac, insps[0], dp._merc_areas(insps))
        notes = [v for v in rec['violations'] if v[0] == dp.NOTE_CATEGORY]
        self.assertEqual(len(notes), 1)
        self.assertIn('convert bar to walk-in', notes[0][2])
        self.assertEqual(rec['total_violations'], len(rec['violations']) - 1)

    def test_roach_line_reaches_the_text_rule(self):
        fac = _fac('FA0006189')
        insps = dp._merc_inspections(_page('FA0006189.html'))
        rec = dp._merc_record(fac, insps[-1], dp._merc_areas(insps))
        self.assertEqual(rec['risk_score'], 97)
        self.assertTrue(any(dp.has_active_pest_or_sewage(v[2]) for v in rec['violations']))

    def test_title_fallbacks(self):
        pest = {'words': '', 'requirement': 'Each food facility shall be kept free of live animals and vermin. '
                                            '(114259.1, 114259.4, 114259.5)'}
        self.assertEqual(dp._merc_line(pest), dp.MERC_PEST_TITLE)
        temp = {'words': '', 'requirement': 'Potentially hazardous foods shall be held at or below 41°/ 45°F or at '
                                            'or above 135°F. (113996, 113998, 114037, 114343(a))'}
        self.assertEqual(dp._merc_line(temp), 'Potentially hazardous foods shall be held at or below 41°/ 45°F or '
                                              'at or above 135°F.')
        words = {'words': 'Observed no soap. Call Pat at 209-555-0101 or pat.smith@countyofmerced.com',
                 'requirement': 'x'}
        self.assertNotIn('555', dp._merc_line(words))
        self.assertNotIn('@', dp._merc_line(words))

    def test_market_without_kitchen_stays_out(self):
        insps = dp._merc_inspections(_page('FA0010299.html'))
        self.assertFalse(dp._merc_ships('Some Market', dp._merc_areas(insps)))
        self.assertTrue(dp._merc_ships('Taqueria', {'0101 FOOD ESTAB. W/FOOD PREP 0-49 SEATS (HM4)'}))
        self.assertTrue(dp._merc_ships('MCRM Senior Meals Program', {'0184 LIMITED SERVICE CHARITABLE FEEDING OP.'}))
        self.assertFalse(dp._merc_ships('Food Pantry', {'0184 LIMITED SERVICE CHARITABLE FEEDING OP.'}))
        school = dp._merc_record({'id': 'FA1', 'name': 'Bear Creek Elementary', 'street': '1 Main St',
                                  'city': 'Merced'},
                                 dp._merc_inspections(_page('FA0009962.html'))[0], {'0122 CAFETERIA [SCHOOL]'})
        self.assertEqual(school['facility_kind'], 'school')

    def test_fetch_reads_the_window_and_holds_unread(self):
        pages = {dp.MERC_LIST_URL: _page('list.html'),
                 dp.MERC_DETAIL_URL.format('FA0009188'): _page('FA0009188.html'),
                 dp.MERC_DETAIL_URL.format('FA0006189'): _page('FA0006189.html')}

        def fake_get(url):
            if url in pages:
                return pages[url]
            raise dp.requests.RequestException('HTTP 500')

        with mock.patch.object(dp, '_merc_get', side_effect=fake_get), \
                mock.patch.object(dp, 'MERC_MIN_FACILITIES', 5):
            recs = dp.fetch_merced(since_date='2024-03-01', limit=None)
        ids = {r['source_id'] for r in recs}
        self.assertIn('merced_FA0009188_20240328', ids)
        self.assertIn('merced_FA0006189_20261019', ids)
        self.assertNotIn('merced_FA0006189_20221114', ids)                  # before the window
        self.assertIn(dp.MERC_SOURCE, dp._FRESHNESS_HOLDS)                  # pages that 500 are held

    def test_schedule(self):
        with open(os.path.join(os.path.dirname(__file__), '..', '.github', 'workflows',
                               'refresh-data.yml')) as f:
            sunday = next(l for l in f.read().splitlines() if l.strip().startswith('SUNDAY='))
        self.assertIn('merced', sunday.replace('"', ' ').split())


if __name__ == '__main__':
    unittest.main()
