"""Tests for the Pearland, TX fetcher (the city's restaurant results list on
gis.pearlandtx.gov). No network: requests.get is mocked.

tests/fixtures/pearland/page1-3.html are the list as published on 2026-12-27
(newest first), cut to 22 of its 495 rows and re-paged three to the list
('Page N of 3'), the markup otherwise as served."""
import os
import re
import sys
import unittest
from unittest import mock

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
import dinescores_pipeline as dp  # noqa: E402

HERE = os.path.dirname(os.path.abspath(__file__))
FIX = os.path.join(HERE, 'fixtures', 'pearland')
PAGES = {}
for _n in (1, 2, 3):
    with open(os.path.join(FIX, f'page{_n}.html'), encoding='utf-8') as _fh:
        PAGES[_n] = _fh.read()

# (name, street, day, score, results, kind) of every record the fixture ships, oldest first
EXPECTED = [
    ('Handi Stop 99', '7218 Broadway St', '2025-01-08', 95, 'Grade A', None),
    ("Killen's Steakhouse", '6425 Broadway St', '2025-09-11', 95, 'Grade A', None),
    ('Yellow Tail Sushi', '1826 Country Place Pkwy', '2025-11-13', 95, 'Grade A', None),
    ('Charleys Cheesest', '1710 Broadway St', '2026-04-23', 95, 'Grade A', None),
    ('Encompass Health Rehabilitation Hospital', '2121 Business Center Dr', '2026-04-28', 95, 'Grade A',
     'hospital'),
    ('Kung Fu Tea', '11200 Broadway St', '2026-05-14', 95, 'Grade A', None),
    ('Okii Poke', '2800 Broadway St', '2026-06-16', 95, 'Grade A', None),
    ("Riley's Donuts", '12002 Shadow Creek Pkwy', '2026-06-24', 95, 'Grade A', None),
    ('Masala Street Ind', '11710 Broadway St', '2026-08-18', 85, 'Grade B', None),
    ('Restaurante y Pupuseria Olocuilta #4', '2326 Main St', '2026-08-24', 85, 'Grade B', None),
    ('Biryani King', '9415 Broadway St', '2026-08-26', 95, 'Grade A', None),
    ('Luce Avenue Coffee Roasters', '11625 Broadway St', '2026-08-27', 95, 'Grade A', None),
    ('Swadesi Pearland Halal Meat & Grocers', '10223 Broadway St', '2026-09-08', 75, 'Grade C', None),
    ('Biryani House', '10223 Broadway St', '2026-09-08', 75, 'Grade C', None),
    ('Takumi Asian Bistro', '1853 Pearland Pkwy', '2026-09-14', 85, 'Grade B', None),
    ('Brunch Junction', '3030 Business Center Dr', '2026-09-15', 75, 'Grade C', None),
    ('La Moreliana Meat Market #12', '6200 Broadway St', '2026-09-16', 85, 'Grade B', None),
    ('Corner Market #2', '3415 Veterans Dr', '2026-09-16', 85, 'Grade B', None),
    ('Snack and Sip', '11200 Broadway St', '2026-09-18', 95, 'Grade A', None),
    ("Mauricio's Hot Dogs", '11200 Broadway St', '2026-09-18', 95, 'Grade A', None),
]


class _Resp:
    def __init__(self, text, status=200):
        self.content = text.encode('utf-8')
        self.status_code = status


def _fetch(since='2020-01-01', pages=None, **patches):
    pages = PAGES if pages is None else pages
    calls = []

    def fake_get(url, headers=None, timeout=None):
        calls.append(url)
        n = int(re.search(r'[?&]page=(\d+)', url).group(1))
        return _Resp(pages[n]) if n in pages else _Resp('', 404)
    opts = dict(PRL_PAUSE=0, PRL_MIN_ROWS=5)
    opts.update(patches)
    with mock.patch.object(dp.requests, 'get', side_effect=fake_get), \
            mock.patch.multiple(dp, **opts), \
            mock.patch.object(dp, '_note_source_lag'):
        recs = dp.fetch_pearland(since_date=since)
    return recs, calls


class PearlandTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.recs, cls.calls = _fetch()

    def test_reads_every_page_newest_first(self):
        self.assertEqual(self.calls, [f'{dp.PRL_LIST}?page={n}&sortOrder=date_desc' for n in (1, 2, 3)])

    def test_every_record(self):
        got = [(r['name'], r['address'], r['inspection_date'], r['risk_score'], r['results'],
                r.get('facility_kind')) for r in self.recs]
        self.assertEqual(sorted(got, key=lambda x: (x[2], x[0])), sorted(EXPECTED, key=lambda x: (x[2], x[0])))

    def test_record_shape(self):
        for r in self.recs:
            self.assertEqual((r['city'], r['state'], r['source'], r['metro']),
                             ('Pearland', 'TX', dp.PRL_SOURCE, ''))
            self.assertIsNone(r['original_score'])          # the city's letter, not a score
            self.assertEqual(r['violations'], [])
            self.assertTrue(r['source_url'].startswith(dp.PRL_LIST + '?SearchString='))
            self.assertRegex(r['source_id'], r'^prl_[0-9a-f]{16}_20\d{6}$')
        killen = next(r for r in self.recs if r['name'] == "Killen's Steakhouse")
        self.assertEqual(killen['source_url'], dp.PRL_LIST + '?SearchString=KILLEN%27S%20STEAKHOUSE')

    def test_left_out_by_name(self):
        names = {r['name'] for r in self.recs}
        self.assertFalse({'Walgreens #07534', 'Sleep Inn & Suites Pearland'} & names)

    def test_letters_ship_at_the_middle_of_their_band(self):
        self.assertEqual(dp._prl_score('A'), (95, None, 'Grade A'))
        self.assertEqual(dp._prl_score('b'), (85, None, 'Grade B'))
        self.assertEqual(dp._prl_score('C'), (75, None, 'Grade C'))
        self.assertEqual(dp._prl_score('72'), (72, 72, ''))        # posted as a number at 75 or below
        self.assertEqual(dp._prl_score('Closed')[:2], (dp.VERDICT_FAIL_RISK_CAP, None))
        self.assertIsNone(dp._prl_score(''))
        with self.assertRaises(RuntimeError):
            dp._prl_score('D')                                   # never dropped quietly

    def test_names(self):
        self.assertEqual(dp._prl_name('HIKARIMONO 21 LLC - Yellow Tail Sushi'), 'Yellow Tail Sushi')
        self.assertEqual(dp._prl_name('HENRY POKE LLC OKII POKE DBA'), 'Okii Poke')
        self.assertEqual(dp._prl_name('Fusion Treats LLC (DBA Masala Street Ind'), 'Masala Street Ind')
        self.assertEqual(dp._prl_name('V&HCoffeeLLC/Luce Avenue Coffee Roasters'),
                         'Luce Avenue Coffee Roasters')
        self.assertEqual(dp._prl_name('Pearland2291 LLC d/b/a Charleys Cheesest'), 'Charleys Cheesest')
        self.assertEqual(dp._prl_name('BIRYANI KING12/3'), 'Biryani King')
        self.assertEqual(dp._prl_name("RILEY'S DONUTS01/01/"), "Riley's Donuts")
        self.assertEqual(dp._prl_name('Zinc Bar'), 'Zinc Bar')       # 'inc' inside a word stays
        self.assertEqual(dp._prl_name('EDO JAPAN/KAMI RAMEN BAR'), 'Edo Japan/Kami Ramen Bar')

    def test_window(self):
        recs, _ = _fetch(since='2026-09-14', PRL_REREAD_DAYS=0)
        self.assertEqual(sorted({r['inspection_date'] for r in recs}),
                         ['2026-09-14', '2026-09-15', '2026-09-16', '2026-09-18'])

    def test_a_short_list_raises(self):
        with self.assertRaises(RuntimeError):
            _fetch(PRL_MIN_ROWS=300)

    def test_a_missing_table_raises(self):
        with self.assertRaises(RuntimeError):
            _fetch(pages={1: '<html><body>Maintenance</body></html>'})

    def test_a_block_stops_the_run(self):
        with self.assertRaises(RuntimeError):
            _fetch(pages={})                                     # 404 on page 1

    def test_weekly_list(self):
        with open(os.path.join(os.path.dirname(HERE), '.github', 'workflows', 'refresh-data.yml'),
                  encoding='utf-8') as fh:
            wf = fh.read()
        sunday = re.search(r'SUNDAY="([^"]*)"', wf).group(1).split()
        self.assertIn('pearland', sunday)


if __name__ == '__main__':
    unittest.main()
