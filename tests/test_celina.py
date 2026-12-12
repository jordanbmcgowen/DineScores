"""Tests for the Celina, TX fetcher (the city's score page on its inspection
vendor's site). No network: requests.get is mocked.

tests/fixtures/celina/page.html is the page as published on 2026-12-12: each
place's name, street, current and previous score and their dates (business
names and streets only)."""
import os
import sys
import unittest
from unittest import mock

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
import dinescores_pipeline as dp  # noqa: E402

HERE = os.path.dirname(os.path.abspath(__file__))
ROOT = os.path.dirname(HERE)
FIX = os.path.join(HERE, 'fixtures', 'celina')


def _page():
    with open(os.path.join(FIX, 'page.html'), encoding='utf-8') as fh:
        return fh.read()


class _Resp:
    def __init__(self, text, status=200):
        self.content = text.encode('utf-8')
        self.status_code = status


def _fetch(page, since='2020-01-01', **patches):
    calls = []

    def fake_get(url, headers=None, timeout=None):
        calls.append(url)
        return _Resp(page)
    patches.setdefault('CEL_MIN_ROWS', dp.CEL_MIN_ROWS)
    with mock.patch.object(dp.requests, 'get', side_effect=fake_get), \
            mock.patch.multiple(dp, **patches), \
            mock.patch.object(dp, '_note_source_lag'):
        recs = dp.fetch_celina(since_date=since)
    return recs, calls


class CelinaTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        # A since_date well back: the re-read window never starts later than
        # CEL_REREAD_DAYS ago, so an old date reads every visit on the page.
        cls.recs, cls.calls = _fetch(_page())
        cls.by_name = {}
        for r in cls.recs:
            cls.by_name.setdefault(r['name'], []).append(r)

    def test_reads_the_page_once(self):
        self.assertEqual(self.calls, [dp.CEL_PAGE])

    def test_records(self):
        # 53 places with a score, two of them shops; most show two visits.
        self.assertGreaterEqual(len(self.recs), 90)
        for r in self.recs:
            self.assertEqual((r['city'], r['state'], r['source'], r['source_url'], r['metro']),
                             ('Celina', 'TX', dp.CEL_SOURCE, dp.CEL_PAGE, 'DFW'))
            self.assertEqual(r['risk_score'], r['original_score'])
            self.assertTrue(30 <= r['risk_score'] <= 100)
            self.assertEqual(r['violations'], [])
            self.assertEqual(r['inspection_type'], 'Inspection')
            self.assertRegex(r['inspection_date'], r'^20\d\d-\d\d-\d\d$')
            self.assertRegex(r['address'], r'^\d')
        self.assertEqual(len({r['source_id'] for r in self.recs}), len(self.recs))

    def test_current_and_previous_visit(self):
        visits = {(r['inspection_date'], r['risk_score']) for r in self.by_name['Bobcat Kuntry']}
        self.assertEqual(visits, {('2026-07-01', 91), ('2025-12-11', 95)})
        # A place with no previous visit ships one.
        self.assertEqual([(r['inspection_date'], r['risk_score']) for r in self.by_name['Bojangles']],
                         [('2026-08-19', 100)])

    def test_unscored_places_ship_nothing(self):
        for name in ('Walmart Supercenter', 'Mai Sushi/Cut Fruit', 'Dunkin’ Donuts'):
            self.assertNotIn(name, self.by_name)

    def test_location_tail_cut_only_when_it_is_the_street(self):
        sevens = sorted(r['address'] for r in self.by_name['7-Eleven'])
        self.assertIn('1513 S Preston', sevens)
        self.assertIn('3608 S Dallas Pkwy', sevens)
        self.assertNotIn('7-Eleven - 1513 S Preston', self.by_name)
        self.assertIn('Starbucks', self.by_name)              # 'Starbucks - Preston' at 1255 S Preston
        self.assertIn('Starbucks - The Grove', self.by_name)  # The Grove is not the street
        self.assertIn("McDonald's - The Grove", self.by_name)

    def test_shops_left_out_institutions_tagged(self):
        self.assertNotIn('CVS', self.by_name)
        self.assertNotIn('Dollar General', self.by_name)
        self.assertEqual({r.get('facility_kind') for r in self.by_name['Anchored School']}, {'school'})
        self.assertEqual({r.get('facility_kind') for r in self.by_name['Goddard School of Celina']},
                         {'childcare'})
        self.assertNotIn('facility_kind', self.by_name['Bojangles'][0])

    def test_window(self):
        recs, _ = _fetch(_page(), since='2099-01-01')
        cutoff = (dp.datetime.now() - dp.timedelta(days=dp.CEL_REREAD_DAYS)).strftime('%Y-%m-%d')
        self.assertTrue(all(r['inspection_date'] >= cutoff for r in recs))
        self.assertLess(len(recs), len(self.recs))

    def test_too_few_rows_raises(self):
        with self.assertRaises(RuntimeError):
            _fetch(_page(), CEL_MIN_ROWS=500)

    def test_changed_header_raises(self):
        with self.assertRaises(RuntimeError):
            _fetch(_page().replace('<th>Previous Score</th>', '<th>Prior Grade</th>'))

    def test_score_cell(self):
        self.assertEqual(dp._cel_score('89 B'), 89)
        self.assertEqual(dp._cel_score('100'), 100)
        self.assertIsNone(dp._cel_score(''))
        self.assertIsNone(dp._cel_score('6 F'))

    def test_wiring(self):
        with open(os.path.join(ROOT, '.github', 'workflows', 'refresh-data.yml'), encoding='utf-8') as fh:
            self.assertIn(' celina', fh.read())
        with open(os.path.join(ROOT, 'dinescores_pipeline.py'), encoding='utf-8') as fh:
            self.assertIn("(('celina',), CEL_GROUP, fetch_celina)", fh.read())


if __name__ == '__main__':
    unittest.main()
