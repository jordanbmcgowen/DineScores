"""Tests for the Pearland, TX fetcher (the city's restaurant results list on
gis.pearlandtx.gov). No network: requests.get is mocked.

tests/fixtures/pearland/page1-3.html are the list as published on 2026-12-27
(newest first), cut to 22 of its 495 rows and re-paged three to the list
('Page N of 3'), the markup otherwise as served. report_<permit>.json are
five of the city's report PDFs as the reader returns them
(_oc_pdf_text_rows with simple_tounicode), cut before "IMMINENT HEALTH
HAZARDS" and without the rows that name the person in charge or the
inspector: Killen's Steakhouse (FP20-00147, a permit on the fixture list),
Jersey Mike's (written under items marked IN), Tiger Power (an item marked
COS on a 100), HEB (a 100 with no comments) and Jason's Deli (a 76)."""
import copy
import json
import os
import re
import sys
import unittest
from datetime import datetime
from unittest import mock

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
import dinescores_pipeline as dp  # noqa: E402

HERE = os.path.dirname(os.path.abspath(__file__))
FIX = os.path.join(HERE, 'fixtures', 'pearland')
PAGES = {}
for _n in (1, 2, 3):
    with open(os.path.join(FIX, f'page{_n}.html'), encoding='utf-8') as _fh:
        PAGES[_n] = _fh.read()
REPORTS = {}
for _p in ('FP20-00147', 'FP21-00031', 'FP20-00430', 'FP20-00644', 'FP20-00474'):
    with open(os.path.join(FIX, f'report_{_p}.json'), encoding='utf-8') as _fh:
        REPORTS[_p] = _fh.read()
KILLENS = {'name': "Killen's Steakhouse", 'address': '6425 Broadway St', 'city': 'Pearland', 'state': 'TX',
           'zip': '', 'source': dp.PRL_SOURCE, 'metro': ''}


def _report(permit):
    return dp._prl_report(json.loads(REPORTS[permit]))[0]


def _lines(rec):
    return [(v[1], v[2]) for v in rec['violations']]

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
    # Killen's report PDF (FP20-00147): an older visit, at the city's printed score
    ("Killen's Steakhouse", '6425 Broadway St', '2025-01-29', 89, '', None),
]


class _Resp:
    def __init__(self, text, status=200):
        self.content = text if isinstance(text, bytes) else text.encode('utf-8')
        self.status_code = status


def _fetch(since='2020-01-01', pages=None, reports=None, **patches):
    """reports: {permit: the report rows (JSON text) served as its PDF}; every
    other report answers 404. Default: Killen's own report."""
    pages = PAGES if pages is None else pages
    reports = {'FP20-00147': REPORTS['FP20-00147']} if reports is None else reports
    calls = []

    def fake_get(url, headers=None, timeout=None):
        calls.append(url)
        if url.startswith(dp.PRL_REPORTS):
            permit = url[len(dp.PRL_REPORTS):-len('.pdf')]
            return _Resp(b'%PDF-' + permit.encode()) if permit in reports else _Resp('', 404)
        n = int(re.search(r'[?&]page=(\d+)', url).group(1))
        return _Resp(pages[n]) if n in pages else _Resp('', 404)

    def fake_rows(data, **kw):
        return json.loads(reports[data[len(b'%PDF-'):].decode()])
    opts = dict(PRL_PAUSE=0, PRL_MIN_ROWS=5, PRL_REPORT_PAUSE=0)
    opts.update(patches)
    with mock.patch.object(dp.requests, 'get', side_effect=fake_get), \
            mock.patch.object(dp, '_oc_pdf_text_rows', side_effect=fake_rows), \
            mock.patch.multiple(dp, **opts), \
            mock.patch.object(dp, '_note_source_lag'):
        recs = dp.fetch_pearland(since_date=since)
    return recs, calls


class PearlandTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.recs, cls.calls = _fetch()

    def test_reads_every_page_newest_first(self):
        self.assertEqual([c for c in self.calls if c.startswith(dp.PRL_LIST)],
                         [f'{dp.PRL_LIST}?page={n}&sortOrder=date_desc' for n in (1, 2, 3)])

    def test_reads_each_shipped_places_report_once(self):
        got = [c for c in self.calls if c.startswith(dp.PRL_REPORTS)]
        self.assertEqual(len(got), len(set(got)))
        self.assertEqual(len(got), 20)                  # one a place shipped; no pharmacy, no hotel
        self.assertIn(dp.PRL_REPORTS + 'FP20-00147.pdf', got)
        self.assertNotIn(dp.PRL_REPORTS + 'FP20-00212.pdf', got)   # Walgreens, left out

    def test_every_record(self):
        got = [(r['name'], r['address'], r['inspection_date'], r['risk_score'], r['results'],
                r.get('facility_kind')) for r in self.recs]
        self.assertEqual(sorted(got, key=lambda x: (x[2], x[0])), sorted(EXPECTED, key=lambda x: (x[2], x[0])))

    def test_record_shape(self):
        for r in self.recs:
            if r['source_url'].startswith(dp.PRL_REPORTS):
                continue
            self.assertEqual((r['city'], r['state'], r['source'], r['metro']),
                             ('Pearland', 'TX', dp.PRL_SOURCE, ''))
            self.assertIsNone(r['original_score'])          # the city's letter, not a score
            self.assertEqual(r['violations'], [])
            self.assertTrue(r['source_url'].startswith(dp.PRL_LIST + '?SearchString='))
            self.assertRegex(r['source_id'], r'^prl_[0-9a-f]{16}_20\d{6}$')
        killen = next(r for r in self.recs if r['name'] == "Killen's Steakhouse"
                      and r['inspection_date'] == '2025-09-11')
        self.assertEqual(killen['source_url'], dp.PRL_LIST + '?SearchString=KILLEN%27S%20STEAKHOUSE')

    def test_the_report_visit(self):
        rep = next(r for r in self.recs if r['source_url'].startswith(dp.PRL_REPORTS))
        listed = next(r for r in self.recs if r['name'] == "Killen's Steakhouse"
                      and r['inspection_date'] == '2025-09-11')
        self.assertEqual(rep['source_url'], dp.PRL_REPORTS + 'FP20-00147.pdf')
        self.assertEqual((rep['inspection_date'], rep['original_score'], rep['risk_score']),
                         ('2025-01-29', 89, 89))
        # the same place: one restaurant id, two visits
        self.assertEqual(rep['source_id'], listed['source_id'][:-8] + '20250129')
        self.assertEqual((rep['priority_violations'], rep['priority_foundation_violations'],
                          rep['core_violations'], rep['total_violations']), (1, 2, 4, 7))
        self.assertEqual(_lines(rep), [
            ('core', '6: Please make sure all employee food/ drinks are in a clearly marked designated area'),
            ('priority', '15: Please do not store ready to eat food directly on rusted shelves. Please ensure '
                         'proper arrangement of all food in reach in fridge. Please make sure all food is covered.'),
            ('priority_foundation', '25: Consumer advisory provided for raw / undercooked food'),   # no words: title
            ('priority_foundation', '28: Please make sure all cleaning supplies/ chemicals are in one designated spot'),
            ('core', '36: Please provide thermometers for all refrigerators and freezers'),
            ('core', '41: Please make sure all wiping cloths are put in a sanitizer bucket when not in use'),
            ('core', '55: Please repair drainage to hand sink on the line. Please repair wobbly reach in fridge'),
        ])

    def test_marked_items_are_the_findings_and_other_words_notes(self):
        rep = _report('FP21-00031')                       # Jersey Mike's, 89
        self.assertEqual((rep['permit'], rep['date'], rep['score']), ('FP21-00031', '2025-02-17', 89))
        self.assertEqual(sorted((n for n, m in rep['marks'].items() if m == 'OUT'), key=int),
                         ['1', '28', '36', '39', '41', '49', '55'])
        self.assertEqual(len(rep['marks']), 56)
        self.assertEqual(rep['marks']['9'], 'IN')         # its mark a hair below the number's row
        rec, why = dp._prl_report_record(rep, KILLENS, 'u')
        self.assertEqual(why, '')                         # 100 - 11 points = 89
        self.assertEqual([t for tier, t in _lines(rec) if tier != dp.NOTE_TIER], [
            '1: Please make sure letter grade is posted',
            '28: Please make sure all spray bottles are labeled',
            '36: Please make sure every cooler and freezer has a thermometer inside',
            '39: Please make sure all employee food is in a designated spot that is labeled and separated '
            'from customer food',
            '41: Please make sure all wiping cloths are properly stored when not in use',
            '49: Please clean floor/ walls of walk in cooler and sweep beneath food counter',
            '55: Please clean vent hood. Please replace rusted equipment'])
        self.assertEqual([t for tier, t in _lines(rec) if tier == dp.NOTE_TIER], [
            '2: Please post food manager certification',
            '21: Please make sure all food is hot held to a minimum of 135',
            '22: Please make sure all food is held cold to 41 degrees or less',
            '48: Please address leak coming from hand wash sink'])

    def test_corrected_on_site_ships_at_no_cost(self):
        rep = _report('FP20-00430')                       # Tiger Power, 100
        self.assertEqual(rep['marks']['49'], 'COS')
        rec, why = dp._prl_report_record(rep, KILLENS, 'u')
        self.assertEqual((rec['risk_score'], why), (100, ''))
        self.assertEqual(_lines(rec), [('core', '49: CORRECTED ON SITE. Please make sure fan covers in walk-in '
                                                'cooler are free of dust. This prevents contamination of canned '
                                                'and bottled items in the cooler')])

    def test_a_clean_report_with_no_comments(self):
        rep = _report('FP20-00644')                       # HEB, 100, nothing written
        rec, why = dp._prl_report_record(rep, KILLENS, 'u')
        self.assertEqual((rec['inspection_date'], rec['risk_score'], rec['violations'], why),
                         ('2025-11-17', 100, [], ''))

    def test_a_low_report(self):
        rec, why = dp._prl_report_record(_report('FP20-00474'), KILLENS, 'u')   # Jason's Deli, 76
        self.assertEqual((rec['risk_score'], rec['priority_violations'], rec['priority_foundation_violations'],
                          rec['core_violations'], why), (76, 5, 1, 7, ''))
        self.assertIn(('core', '38: Gnats in various locations'), _lines(rec))

    def test_an_unread_mark_counts_only_when_it_is_the_missing_point(self):
        rep = _report('FP21-00031')
        self.assertEqual(rep['marks']['42'], '?')         # item 42's mark: a font the reader cannot decode
        rec, _ = dp._prl_report_record(rep, KILLENS, 'u')
        self.assertNotIn('42', [t.split(':')[0] for _tier, t in _lines(rec)])
        rep['score'] = 88                                 # one point more than the marks add up to
        rec, why = dp._prl_report_record(rep, KILLENS, 'u')
        self.assertIn(('core', '42: Washing fruits and vegetables'), _lines(rec))
        self.assertEqual(why, '')
        rep['score'] = 87                                 # two: no item fits, shipped on the city's score
        rec, why = dp._prl_report_record(rep, KILLENS, 'u')
        self.assertEqual((rec['risk_score'], why), (87, 'points do not add up'))

    def test_a_report_of_the_listed_day_replaces_the_row(self):
        same_day = REPORTS['FP20-00147'].replace('01/29/2025', '09/11/2025')
        recs, _ = _fetch(reports={'FP20-00147': same_day})
        killen = [r for r in recs if r['name'] == "Killen's Steakhouse"]
        self.assertEqual(len(killen), 1)
        self.assertEqual((killen[0]['inspection_date'], killen[0]['original_score'], killen[0]['results']),
                         ('2025-09-11', 89, ''))
        self.assertEqual(killen[0]['source_url'], dp.PRL_REPORTS + 'FP20-00147.pdf')

    def test_a_report_for_another_permit_is_left_out(self):
        recs, _ = _fetch(reports={'FP20-00069': REPORTS['FP20-00430']})   # Kung Fu Tea's link, another file
        self.assertEqual(len(recs), len(EXPECTED) - 1)
        self.assertNotIn('2025-11-07', {r['inspection_date'] for r in recs})

    def test_a_report_older_than_the_window_is_left_out(self):
        recs, _ = _fetch(since='2025-06-01', PRL_REREAD_DAYS=0)
        self.assertNotIn('2025-01-29', {r['inspection_date'] for r in recs})
        self.assertIn('2025-09-11', {r['inspection_date'] for r in recs})

    def test_unreadable_reports_stop_the_run(self):
        broken = {p: '[]' for p in ('FP20-00147', 'FP20-00069', 'FP20-00484', 'FP21-00174', 'FP22-00129',
                                    'FP22-00151')}
        with self.assertRaises(RuntimeError):
            _fetch(reports=broken)

    def test_when_the_reports_are_read(self):
        mid = datetime(2026, 12, 20)
        self.assertTrue(dp._prl_read_reports(None, None, now=mid))                # a full read
        self.assertTrue(dp._prl_read_reports('2022-01-01', None, now=mid))        # a backfill
        self.assertTrue(dp._prl_read_reports('2026-12-13', 5, now=mid))           # a test run
        self.assertFalse(dp._prl_read_reports('2026-12-13', None, now=mid))       # a weekly run
        self.assertTrue(dp._prl_read_reports('2027-01-03', None, now=datetime(2027, 1, 4)))  # first week
        recs, calls = _fetch(since=(datetime.now() - dp.timedelta(days=3)).strftime('%Y-%m-%d'),
                             PRL_REPORT_DAY_MAX=0)
        self.assertFalse([c for c in calls if c.startswith(dp.PRL_REPORTS)])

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
