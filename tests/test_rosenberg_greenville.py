"""Tests for the Rosenberg and Greenville, TX fetchers (each city's score
table on its own website). No network: requests.get is mocked.

tests/fixtures/rosenberg_greenville/rosenberg.html and greenville.html are
each city's page as published on 2026-12-12, cut to the score table's header
and a sample of its rows (Greenville's page also keeps its grade-band table)."""
import os
import sys
import unittest
from unittest import mock

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
import dinescores_pipeline as dp  # noqa: E402

HERE = os.path.dirname(os.path.abspath(__file__))
FIX = os.path.join(HERE, 'fixtures', 'rosenberg_greenville')


def _read(name):
    with open(os.path.join(FIX, name), encoding='utf-8') as fh:
        return fh.read()


class _Resp:
    def __init__(self, text, status=200):
        self.content = text.encode('utf-8')
        self.status_code = status


def _fetch(fetcher, page, since='2020-01-01', **patches):
    calls = []

    def fake_get(url, headers=None, timeout=None):
        calls.append(url)
        return _Resp(page)
    with mock.patch.object(dp.requests, 'get', side_effect=fake_get), \
            mock.patch.multiple(dp, ROS_MIN_ROWS=5, GVL_MIN_ROWS=5, **patches), \
            mock.patch.object(dp, '_note_source_lag'):
        recs = fetcher(since_date=since)
    return recs, calls


class RosenbergTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.recs, cls.calls = _fetch(dp.fetch_rosenberg, _read('rosenberg.html'))
        cls.names = {r['name'] for r in cls.recs}

    def test_reads_the_city_page_once(self):
        self.assertEqual(self.calls, [dp.ROS_PAGE])

    def test_records(self):
        self.assertGreaterEqual(len(self.recs), 10)
        for r in self.recs:
            self.assertEqual((r['city'], r['state'], r['source'], r['source_url']),
                             ('Rosenberg', 'TX', dp.ROS_SOURCE, dp.ROS_PAGE))
            self.assertEqual(r['risk_score'], r['original_score'])
            self.assertTrue(30 <= r['risk_score'] <= 100)
            self.assertEqual(r['violations'], [])
            self.assertRegex(r['inspection_date'], r'^20\d\d-\d\d-\d\d$')
            self.assertRegex(r['address'], r'\d')
        self.assertEqual(len({r['source_id'] for r in self.recs}), len(self.recs))

    def test_store_counters_are_the_store(self):
        self.assertIn('Kroger #10', self.names)
        self.assertNotIn('Kroger #10 (Grocery)', self.names)
        self.assertIn('Fiesta Mart', self.names)
        # a brand's own counter inside a grocery keeps its name
        self.assertIn('Starbucks', self.names)
        # a company's trade name in brackets
        self.assertIn('NY Pizza & Gyro', self.names)
        self.assertFalse(any('(' in n for n in self.names), sorted(n for n in self.names if '(' in n))

    def test_left_out(self):
        for name in self.names:
            self.assertNotRegex(name, r'(?i)\bchurch\b|spec\'s|stadium|holiday inn|executive inn|\(mfe\)')

    def test_schools_ship_tagged(self):
        kinds = {r['name']: r.get('facility_kind') for r in self.recs}
        self.assertEqual(kinds.get('A.W. Jackson Elementary'), 'school')
        self.assertEqual(kinds.get('Bowie Elementary'), 'school')

    def test_unscored_and_mistyped_dates_skip(self):
        # 'New' places have no score yet; 'Mat 8, 2026' and a year 2089 are typing slips
        days = {r['inspection_date'] for r in self.recs}
        self.assertFalse(any(d.startswith('2089') for d in days))

    def test_too_few_rows_raises(self):
        with mock.patch.object(dp.requests, 'get', return_value=_Resp(_read('rosenberg.html'))), \
                mock.patch.object(dp, 'ROS_MIN_ROWS', 10_000):
            with self.assertRaises(RuntimeError):
                dp.fetch_rosenberg(since_date='2020-01-01')

    def test_no_table_raises(self):
        with mock.patch.object(dp.requests, 'get', return_value=_Resp('<html><table><tr><td>x</td></tr></table>')):
            with self.assertRaises(RuntimeError):
                dp.fetch_rosenberg(since_date='2020-01-01')

    def test_window(self):
        recs, _ = _fetch(dp.fetch_rosenberg, _read('rosenberg.html'), since='2026-06-01',
                         ROS_REREAD_DAYS=0)
        self.assertTrue(recs)
        self.assertTrue(all(r['inspection_date'] >= '2026-06-01' for r in recs))


class GreenvilleTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.recs, _ = _fetch(dp.fetch_greenville_tx, _read('greenville.html'))
        cls.names = {r['name'] for r in cls.recs}

    def test_records(self):
        self.assertGreater(len(self.recs), 8)
        for r in self.recs:
            self.assertEqual((r['city'], r['state'], r['source']), ('Greenville', 'TX', dp.GVL_SOURCE))
            self.assertEqual(r['source_url'], dp.GVL_PAGE)

    def test_departments_and_stands(self):
        self.assertIn('Super 1 Food', self.names)
        self.assertIn("Auntie Anne's", self.names)          # '(in Walmart)'
        self.assertNotIn('Greenville Sports Park', self.names)   # '(Concessions)'
        self.assertNotIn('Hunt County Jail', self.names)
        self.assertNotIn('Comfort Suites', self.names)

    def test_hospital_tagged(self):
        kinds = {r['name']: r.get('facility_kind') for r in self.recs}
        self.assertEqual(kinds.get('Hunt Regional Medical Center'), 'hospital')

    def test_same_day_departments_are_two_reports(self):
        ids = [r['source_id'] for r in self.recs]
        self.assertEqual(len(ids), len(set(ids)))

    def test_fail_is_an_f(self):
        self.assertEqual(dp._gvl_score('Fail'), (dp.VERDICT_FAIL_RISK_CAP, None, 'Fail'))
        self.assertEqual(dp._gvl_score('Closure'), (dp.VERDICT_FAIL_RISK_CAP, None, 'Closure'))
        self.assertEqual(dp._gvl_score('92'), (92, 92, ''))
        self.assertIsNone(dp._gvl_score(''))


class HelperTest(unittest.TestCase):
    def test_days(self):
        today = '2026-12-12'
        self.assertEqual(dp._citytbl_day('June 24, 2026', today), '2026-06-24')
        self.assertEqual(dp._citytbl_day('April16, 2026', today), '2026-04-16')
        self.assertEqual(dp._citytbl_day('Sept. 3, 2026', today), '2026-09-03')
        self.assertEqual(dp._citytbl_day('06/24/2026', today), '2026-06-24')
        self.assertIsNone(dp._citytbl_day('Mat 8, 2026', today))
        self.assertIsNone(dp._citytbl_day('June 4, 2089', today))
        self.assertIsNone(dp._citytbl_day('June 4, 2006', today))
        self.assertIsNone(dp._citytbl_day('February 30, 2026', today))
        self.assertIsNone(dp._citytbl_day('', today))

    def test_department_cut(self):
        cut = dp._citytbl_dept_cut
        self.assertEqual(cut('Kroger #10 (Bakery/Deli)'), 'Kroger #10')
        self.assertEqual(cut('Poco Loco Supermercado (2 Meat Market)'), 'Poco Loco Supermercado')
        self.assertEqual(cut('Super 1 Food (Grocery, Produce)'), 'Super 1 Food')
        self.assertEqual(cut('La Michoacana Meat Market (bakery'), 'La Michoacana Meat Market')
        self.assertEqual(cut('Circle K #2744508 - Deli'), 'Circle K #2744508')
        self.assertEqual(cut('Kroger #10 (Starbucks)'), 'Starbucks')
        self.assertEqual(cut('IT Systemworks Inc (NY Pizza & Gyro)'), 'NY Pizza & Gyro')
        self.assertEqual(cut("Mr. Tom's Wok (Inside Family Mart)"), "Mr. Tom's Wok")
        self.assertEqual(cut('The Boudin Company (2)'), 'The Boudin Company')
        self.assertEqual(cut('Hummingbird Bakery'), 'Hummingbird Bakery')

    def test_name_rules(self):
        ships = dp._citytbl_name_ships
        self.assertTrue(ships('Whitetail Court Hotel/Austin Street Creamery')[0])
        self.assertFalse(ships('Hampton Inn & Suites')[0])
        self.assertFalse(ships('First United Methodist Church')[0])
        self.assertTrue(ships("Church's Fried Chicken #1451")[0])
        self.assertFalse(ships('VFW Post #3903')[0])
        self.assertFalse(ships('Greenville Sports Park', 'Greenville Sports Park (Concessions)')[0])
        self.assertTrue(ships('Gilbert\'s Drive Inn')[0])


if __name__ == '__main__':
    unittest.main()
