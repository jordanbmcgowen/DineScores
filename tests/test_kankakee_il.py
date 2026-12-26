"""Kankakee County IL (Tyler healthinspections.us, the older site template):
letter browse, facility pages listing every report, reports that state the
county's P / PF / C on each cited provision. Fixtures captured 2026-12-06."""
import os
import sys
import unittest
from unittest import mock

sys.path.insert(0, os.path.join(os.path.dirname(__file__), '..'))

import dinescores_pipeline as dp  # noqa: E402
import jev_reader  # noqa: E402

FIX = os.path.join(os.path.dirname(__file__), 'fixtures', 'kankakee_il')


def _read(name):
    with open(os.path.join(FIX, name), encoding='utf-8') as f:
        return f.read()


class KankakeeCountyILTest(unittest.TestCase):

    def setUp(self):
        dp._FRESHNESS_HOLDS.pop(dp.KK_SOURCE, None)
        dp._GROUP_STATUS.pop(dp.KK_GROUP, None)

    tearDown = setUp

    def test_letter_pages(self):
        with mock.patch.object(dp, '_lake_get', return_value=_read('letter_Z.html')):
            self.assertEqual(len(dp._kk_letter('Z')), 2)
        with mock.patch.object(dp, '_lake_get', return_value=_read('letter_0.html')):
            self.assertEqual(dp._kk_letter('0'), {})          # nothing under '0'
        with mock.patch.object(dp, '_lake_get', return_value='<html>Server Error</html>'):
            with self.assertRaises(dp.requests.RequestException):
                dp._kk_letter('B')
        capped = _read('letter_Z.html').replace('2 Facilities matched', '100 Facilities matched')
        with mock.patch.object(dp, '_lake_get', return_value=capped):
            with self.assertRaises(RuntimeError):
                dp._kk_letter('Z')

    def test_facility_page_lists_every_report(self):
        fac = dp._kk_facility(_read('facility_2482.html'))
        self.assertEqual((fac['name'], fac['address'], fac['city'], fac['zip']),
                         ('3KS FOOD INC', '406 N SCHUYLER AVE', 'KANKAKEE', '60901'))
        self.assertEqual(fac['inspections'][:2], [('432252', '2025-06-17'), ('414284', '2025-01-28')])
        self.assertEqual(len(fac['inspections']), 13)
        self.assertIsNone(dp._kk_facility('<html>nothing</html>'))
        # a Dunkin' filed under its franchisee's commissary keeps the trade name
        page = _read('facility_2482.html').replace('<b>3KS FOOD INC</b>', '<b>CHICAGOLAND COMMISSARY DBA DUNKIN DONUTS</b>')
        self.assertEqual(dp._kk_facility(page)['name'], 'DUNKIN DONUTS')

    def test_report_states_the_tier_and_ships_the_inspectors_words(self):
        report, why = dp._kk_report(_read('report_432252_routine.html'))
        self.assertEqual(why, '')
        self.assertEqual((report['date'], report['purpose']), ('2025-06-17', 'ORIGINAL INSPECTION'))
        self.assertEqual(report['out'], {11, 15, 27, 55})
        self.assertEqual([(l[0], l[1], l[2]) for l in report['lines']],
                         [(11, 'priority_foundation', '3-201.11 (C)'), (15, 'priority', '3-302.11 (A) (2)'),
                          (27, 'priority', '3-202.12'), (55, 'core', '6-501.11')])
        fac = dp._kk_facility(_read('facility_2482.html'))
        rec, unknown = dp._kk_record(fac, '432252', report)
        self.assertEqual(unknown, 0)
        self.assertEqual((rec['name'], rec['address'], rec['city'], rec['state'], rec['zip']),
                         ('3Ks Food Inc', '406 N Schuyler Ave', 'Kankakee', 'IL', '60901'))
        self.assertEqual((rec['priority_violations'], rec['priority_foundation_violations'],
                          rec['core_violations'], rec['risk_score']), (2, 1, 1, 87))
        self.assertEqual((rec['source'], rec['source_id']), (dp.KK_SOURCE, 'kkil_432252'))
        self.assertIn('fssiID=432252', rec['source_url'])
        self.assertIsNone(rec['original_score'])
        # the inspector's words ship; the provision's text and 'COS' do not
        self.assertTrue(rec['violations'][1][2].startswith('Observed raw bacon above ready to eat foods'))
        self.assertFalse(any('shall be' in v[2] for v in rec['violations']))
        self.assertFalse(any(v[2].rstrip().endswith('COS') for v in rec['violations']))

    def test_header_count_is_not_checked_but_rows_must_match_the_grid(self):
        # the header says 1 risk factor violation over two OUT items (10, 15)
        page = _read('report_450241_routine.html')
        report, why = dp._kk_report(page)
        self.assertEqual(why, '')
        self.assertEqual(report['out'], {10, 15, 48, 49, 51, 53, 54, 55, 56})
        # a cited row the grid does not mark out: unread
        good = _read('report_432252_routine.html')
        i = good.index('OBSERVATIONS AND CORRECTIVE ACTIONS')
        broken = good[:i] + good[i:].replace('\t\t\t\t\t\t\t55\n', '\t\t\t\t\t\t\t57\n', 1)
        self.assertNotEqual(broken, good)
        self.assertEqual(dp._kk_report(broken), (None, 'the cited rows are not the items marked out'))

    def test_non_routine_visits_are_not_read(self):
        report, why = dp._kk_report(_read('report_450303_complaint.html'))
        self.assertEqual((why, report['purpose'], report['lines']), ('', 'COMPLAINT', []))
        for t in ('ORIGINAL INSPECTION', 'Routine'):
            self.assertTrue(dp.KK_ROUTINE_RE.match(t), t)
        for t in ('FOLLOW-UP', 'OTHER', 'PRE-OPENING', 'COMPLAINT'):
            self.assertFalse(dp.KK_ROUTINE_RE.match(t), t)

    def test_fetch_ships_routine_reports_and_holds_unread_ones(self):
        routine = _read('report_432252_routine.html')
        pages = {
            'srchLetter=B': _read('letter_Z.html'),
            'facilityID=': _read('facility_2482.html'),
            'fssiID=432252': routine,
            'fssiID=414284': '<html>Server busy</html>',
        }

        def fake_get(url, referer=None):
            if 'srchLetter=' in url and 'srchLetter=B' not in url:
                return _read('letter_0.html')
            for key, page in pages.items():
                if key in url:
                    return page
            return _read('report_450303_complaint.html')

        with mock.patch.object(dp, '_lake_get', side_effect=fake_get), \
                mock.patch.object(dp, 'KK_MIN_FACILITIES', 1):
            recs = dp.fetch_kankakee(since_date='2025-01-01')
        ids = sorted({r['source_id'] for r in recs})
        self.assertEqual(ids, ['kkil_432252'])
        self.assertIn(dp.KK_SOURCE, dp._FRESHNESS_HOLDS)

    def test_policy_and_schedule(self):
        self.assertIn(dp.KK_SOURCE, jev_reader.SOURCE_TIER_SOURCES)
        self.assertIn(dp.KK_SOURCE, jev_reader.SOURCE_TIER_SCORE_SOURCES)
        with open(os.path.join(os.path.dirname(__file__), '..', '.github', 'workflows',
                               'refresh-data.yml')) as f:
            lines = f.read().splitlines()
        sunday = next(l for l in lines if l.strip().startswith('SUNDAY='))
        thursday = next(l for l in lines if l.strip().startswith('THURSDAY='))
        # the county left this site at the end of November 2026: the portal
        # tenant is read on Thursdays, and this reader is kept for history
        self.assertNotIn('kankakee', sunday.replace('"', ' ').split())
        self.assertIn('kankakeeportal', thursday.replace('"', ' ').split())


if __name__ == '__main__':
    unittest.main()
