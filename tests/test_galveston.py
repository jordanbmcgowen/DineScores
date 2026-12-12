"""Tests for the Galveston County Health District's inspection search. No
network: every search answer is built here from made-up places at made-up
addresses, shaped like the site's guest Apex answers."""
import os
import sys
import unittest
from datetime import datetime, timedelta
from unittest import mock

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
import dinescores_pipeline as dp  # noqa: E402


def _iso(days_ago):
    return (datetime.now() - timedelta(days=days_ago)).strftime('%Y-%m-%d')


_IDS = iter(range(1, 10 ** 6))


def _insp(days_ago, score=95, kind='Regular Inspection', grade='Pass', iid=None):
    return {'inspectionId': iid or f'a0W{next(_IDS):09d}', 'inspectionDate': _iso(days_ago) if days_ago is not None else None,
            'inspectionType': kind, 'score': score, 'grade': grade, 'gradeKey': grade.lower()}


def _case(name, street, csz='GALVESTON, TX 77550', ctype='Restaurant', insps=(), cid=None):
    insps = list(insps)
    dated = sorted((i for i in insps if i.get('inspectionDate')), key=lambda i: i['inspectionDate'], reverse=True)
    last = dict(dated[0]) if dated else ({'score': 100, 'grade': 'Pass'} if insps else None)
    return {'caseId': cid or f'a0L{next(_IDS):09d}', 'orgName': name, 'street': street, 'cityStateZip': csz,
            'address': f'{street} {csz}', 'caseType': ctype, 'caseStatus': 'Active',
            'totalInspections': len(insps), 'lastInspection': last, 'inspections': insps}


class AddressTest(unittest.TestCase):
    def test_forms(self):
        cases = [
            (_case('A', '11942 HWY 6', 'SANTA FE, TX 77510'), ('11942 Hwy 6', 'Santa Fe', '77510')),
            (_case('A', '2120 A Post Office Street', 'Galveston, Texas 77550'),
             ('2120 A Post Office Street', 'Galveston', '77550')),
            (_case('A', '104 PARK, KEMAH 77565', ''), ('104 Park', 'Kemah', '77565')),
            (_case('A', '609 BRADFORD STE #203', 'KEMAH, 77546'), ('609 Bradford Ste #203', 'Kemah', '77546')),
            (_case('A', '915 6TH ST', 'TEXAS CITY, TX'), ('915 6th St', 'Texas City', '')),
            (_case('A', '1 MAIN ST', 'LAMARQUE, TX 77568'), ('1 Main St', 'La Marque', '77568')),
            (_case('A', '2 BAY RD', 'CLEAR LAKE SHORE, TX 77565'), ('2 Bay Rd', 'Clear Lake Shores', '77565')),
            (_case('A', '3 BAY RD', ''), ('', '', '')),
        ]
        for case, want in cases:
            self.assertEqual(dp._gal_address(case), want, case['street'])


class NameTest(unittest.TestCase):
    def test_names(self):
        self.assertEqual(dp._gal_name('SEASIDE GRILL- ATTN: JANE DOE'), 'Seaside Grill')
        self.assertEqual(dp._gal_name('GULF HOLDINGS: PIER TACOS'), 'Pier Tacos')
        self.assertEqual(dp._gal_name('ACME FOODS LLC DBA HARBOR PHO'), 'Harbor Pho')
        self.assertEqual(dp._gal_name('BAYOU BURGERS, LLC'), 'Bayou Burgers')
        self.assertEqual(dp._gal_name('LODGE HALL #12 (N P)'), 'Lodge Hall #12')
        self.assertEqual(dp._gal_name("Mixed Case Cafe"), 'Mixed Case Cafe')


class TermsTest(unittest.TestCase):
    def test_street_terms(self):
        self.assertEqual(dp._gal_street_term('2901 FM 1764, Suite B'), 'FM 1764')
        self.assertEqual(dp._gal_street_term('609 BRADFORD STE #203'), 'BRADFORD')
        self.assertEqual(dp._gal_street_term('1 Hope Blvd.'), 'Hope Blvd')
        self.assertEqual(dp._gal_street_term('100 GULF FRWY N, SUITE A'), 'GULF FRWY N')
        self.assertEqual(dp._gal_street_term('PIER 21'), '')
        self.assertEqual(dp._gal_street_term('12 AVE'), '')

    def test_horizon(self):
        res = [_case('A', '1 A ST', insps=[_insp(d)]) for d in (3, 10, 40)]
        self.assertEqual(dp._gal_horizon(res), _iso(40))
        res.insert(0, _case('B', '2 B ST'))                        # no inspection: sorted first
        self.assertEqual(dp._gal_horizon(res), _iso(40))
        self.assertIsNone(dp._gal_horizon(list(reversed(res))))      # not newest first: unknown

    def test_children(self):
        res = [_case('A', '10 SEAWALL BLVD'), _case('B', '20 SEAWALL BLVD #4'), _case('C', 'PIER 21')]
        self.assertEqual(dp._gal_children('77550', 'zip', res), [('SEAWALL BLVD', 'street')])
        kids = dp._gal_children('SEAWALL BLVD', 'street', res)
        self.assertEqual(kids[0], ('0 SEAWALL BLVD', 'num'))
        self.assertEqual(len(kids), 10)
        self.assertEqual(dp._gal_children('4 SEAWALL BLVD', 'num', res)[3], ('34 SEAWALL BLVD', 'num'))
        self.assertEqual(dp._gal_children('234 SEAWALL BLVD', 'num', res), [])
        self.assertEqual(dp._gal_children('GALVESTON', 'town', res), [])


def _fake_search(answers, asked=None):
    def search(term):
        if asked is not None:
            asked.append(term)
        got = answers.get(term)
        if isinstance(got, Exception):
            raise got
        return got if got is not None else ([], False)
    return search


class CrawlTest(unittest.TestCase):
    def _crawl(self, answers, since, budget=300, history=False):
        asked = []
        with mock.patch.object(dp, '_gal_search', side_effect=_fake_search(answers, asked)), \
                mock.patch.object(dp, 'GAL_DELAY', 0):
            out = dp._gal_crawl(since, budget, history)
        return out, asked

    def test_a_cut_older_than_the_window_needs_nothing_more(self):
        res = [_case(f'P{i}', f'{i} OCEAN DR', insps=[_insp(i)]) for i in range(1, 101)]
        (cases, failed, left, searches, seed), asked = self._crawl({'77550': (res, True)}, _iso(30))
        self.assertEqual(len(cases), 100)
        self.assertEqual((failed, left), ([], []))
        self.assertNotIn('OCEAN DR', asked)
        self.assertEqual(searches, len(dp.GAL_ZIPS) + len(dp.GAL_TOWN_TERMS))

    def test_a_cut_inside_the_window_searches_its_streets_and_splits_them(self):
        zip_res = [_case(f'P{i}', f'{i} OCEAN DR', insps=[_insp(i)]) for i in range(1, 101)]
        hidden = _case('Hidden Cafe', '7 OCEAN DR', insps=[_insp(120)])
        street_res = [_case(f'Q{i}', f'{i}0 OCEAN DR', insps=[_insp(i)]) for i in range(1, 101)]
        answers = {'77550': (zip_res, True), 'OCEAN DR': (street_res, True), '7 OCEAN DR': ([hidden], False)}
        (cases, failed, left, searches, seed), asked = self._crawl(answers, _iso(200))
        self.assertIn(hidden['caseId'], cases)
        self.assertIn('OCEAN DR', asked)
        self.assertIn('0 OCEAN DR', asked)
        self.assertNotIn('07 OCEAN DR', asked)                     # '7 OCEAN DR' was not cut
        self.assertEqual(left, [])

    def test_the_budget_leaves_needed_searches(self):
        zip_res = [_case(f'P{i}', f'{i} OCEAN DR', insps=[_insp(i)]) for i in range(1, 101)]
        (cases, failed, left, searches, seed), _asked = self._crawl(
            {'77510': (zip_res, True)}, _iso(200), budget=3)
        self.assertEqual(searches, 3)
        self.assertTrue(left)

    def test_a_failed_search_is_reported(self):
        (cases, failed, left, searches, seed), _asked = self._crawl({'77550': dp._GalError('HTTP 503')}, _iso(30))
        self.assertEqual(failed, ['77550'])

    def test_history_reads_the_streets_and_names_it_finds(self):
        res = [_case('Seaside Grill', '5 HARBOR WAY', insps=[_insp(900)])]
        (cases, failed, left, searches, seed), asked = self._crawl({'77550': (res, False)}, _iso(3000), history=True)
        self.assertIn('HARBOR WAY', asked)
        self.assertIn('SEASIDE', asked)


class RecordsTest(unittest.TestCase):
    def test_what_ships(self):
        shared = _insp(20, 88, iid='a0WSHARED')
        cases = [
            _case('SEASIDE GRILL- ATTN: JANE DOE', '5 HARBOR WAY', insps=[
                _insp(10, 72, grade='Reinspection Required'), _insp(12, 100, kind='Follow-up Inspection'),
                _insp(400, 91), _insp(None, 90), dict(shared)]),
            _case('SEASIDE GRILL', '5 HARBOR WAY', insps=[dict(shared), _insp(30, 0)]),     # renewal case
            _case('ISLAND POOL', '6 HARBOR WAY', ctype='Pool', insps=[_insp(5, 100)]),
            _case('TACO TRUCK', '7 HARBOR WAY', ctype='Mobile Food', insps=[_insp(5, 99)]),
            _case('DOLLAR GENERAL #1', '8 HARBOR WAY', ctype='Grocery', insps=[_insp(5, 99)]),
            _case('HARBOR FRIENDS FOOD CLUB (N P)', '9 HARBOR WAY', ctype='Food Facility', insps=[_insp(5, 99)]),
            _case('F.O.E. AERIE #99', '13 HARBOR WAY', ctype='Bar', insps=[_insp(5, 99)]),
            _case('BAYSIDE ELEMENTARY', '10 HARBOR WAY', ctype='Educational Building', insps=[_insp(6, 98)]),
            _case('LITTLE STARS ACADEMY', '11 HARBOR WAY', 'DICKINSON, TX 77539', ctype='Child Day Care',
                  insps=[_insp(7, 97)]),
            _case('GULF COAST SEAFOOD', '12 HARBOR WAY', 'SAN LEON, TX 77539', ctype='Establishment',
                  insps=[_insp(8, 85)]),
        ]
        recs, skipped = dp._gal_records({c['caseId']: c for c in cases}, _iso(100), '9999-12-31')
        got = sorted((r['name'], r['inspection_date'], r['risk_score'], r['results'], r.get('facility_kind', ''))
                     for r in recs)
        self.assertEqual(got, sorted([
            ('Seaside Grill', _iso(10), 72, 'Reinspection Required', ''),
            ('Seaside Grill', _iso(20), 88, 'Pass', ''),
            ('Bayside Elementary', _iso(6), 98, 'Pass', 'school'),
            ('Little Stars Academy', _iso(7), 97, 'Pass', 'childcare'),
            ('Gulf Coast Seafood', _iso(8), 85, 'Pass', ''),
        ]))
        for r in recs:
            self.assertEqual((r['state'], r['metro'], r['source'], r['inspection_type']), ('TX', '', dp.GAL_SOURCE, 'Routine'))
            self.assertEqual(r['original_score'], r['risk_score'])
            self.assertTrue(r['source_id'].startswith('gchd_a0W'))
            self.assertEqual(r['source_url'], dp.GAL_PAGE)
        self.assertEqual({r['city'] for r in recs if r['name'] == 'Gulf Coast Seafood'}, {'San Leon'})
        self.assertEqual(skipped['case type Pool'], 1)
        self.assertEqual(skipped['case type Mobile Food'], 1)
        self.assertEqual(skipped['fee-exempt non-profit or lodge kitchen'], 2)
        self.assertEqual(skipped['no score'], 1)
        self.assertEqual(skipped['no date'], 1)


class FetchTest(unittest.TestCase):
    def _fetch(self, answers, since=None, min_cases=1):
        with mock.patch.object(dp, '_gal_search', side_effect=_fake_search(answers)), \
                mock.patch.object(dp, 'GAL_DELAY', 0), \
                mock.patch.object(dp, 'GAL_MIN_CASES', min_cases), \
                mock.patch.object(dp, '_hold_window_start') as hold, \
                mock.patch.object(dp, '_set_group_status') as status, \
                mock.patch.object(dp, '_note_source_lag'):
            recs = dp.fetch_galveston(since_date=since or _iso(7))
        return recs, hold, status

    def test_weekly(self):
        res = [_case('Seaside Grill', '5 HARBOR WAY', insps=[_insp(10, 93), _insp(400, 80)])]
        recs, hold, status = self._fetch({'77550': (res, False), 'GALVESTON': (res, False)})
        self.assertEqual([r['inspection_date'] for r in recs], [_iso(10)])      # GAL_REREAD_DAYS back
        hold.assert_not_called()
        status.assert_not_called()

    def test_a_failed_search_holds_the_window(self):
        res = [_case('Seaside Grill', '5 HARBOR WAY', insps=[_insp(10, 93)])]
        recs, hold, status = self._fetch({'77550': (res, False), '77573': dp._GalError('HTTP 503')})
        self.assertEqual(len(recs), 1)
        hold.assert_called_once()
        self.assertEqual(status.call_args[0][1], 'error')

    def test_history_never_holds(self):
        res = [_case('Seaside Grill', '5 HARBOR WAY', insps=[_insp(1000, 93)])]
        recs, hold, status = self._fetch({'77550': (res, False), '77573': dp._GalError('HTTP 503')},
                                         since=_iso(2000))
        self.assertEqual(len(recs), 1)
        hold.assert_not_called()
        status.assert_not_called()

    def test_too_few_cases_raises(self):
        with self.assertRaises(RuntimeError):
            self._fetch({}, min_cases=600)


if __name__ == '__main__':
    unittest.main()
