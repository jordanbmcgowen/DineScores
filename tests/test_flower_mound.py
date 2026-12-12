"""Tests for the Flower Mound, TX fetcher (the town's monthly score report).
No network: requests.Session.get is mocked.

tests/fixtures/flower_mound/scores_2026-12.pdf is the live report as
published on 2026-12-01 ("December-2026-Food-Scores", 394 establishments,
SSRS output with Identity-H fonts), read by the pipeline's own PDF reader.
page.html is the Food Inspections page's content cell verbatim (the link's
text sits inside sixteen <strong> tags) plus another Document Center link
that is not the report."""
import logging
import os
import sys
import unittest
from collections import Counter
from unittest import mock

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
import dinescores_pipeline as dp  # noqa: E402

HERE = os.path.dirname(os.path.abspath(__file__))
FMD_DIR = os.path.join(HERE, 'fixtures', 'flower_mound')
REPORT_URL = 'https://www.flowermound.gov/DocumentCenter/View/54556'


def _read(name, mode='rb'):
    with open(os.path.join(FMD_DIR, name), mode) as fh:
        return fh.read()


PDF = _read('scores_2026-12.pdf')
PAGE = _read('page.html', 'r')


class _Resp:
    def __init__(self, content, status=200):
        self.content = content if isinstance(content, bytes) else content.encode('utf-8')
        self.text = content if isinstance(content, str) else content.decode('latin-1')
        self.status_code = status


def _run(routes=None, since=None, limit=None, **patches):
    """routes: {url: str | bytes | status int}. Returns (records, urls asked)."""
    routes = routes if routes is not None else {dp.FMD_PAGE: PAGE, REPORT_URL: PDF}
    asked = []

    def fake_get(self, url, timeout=None, **kw):
        asked.append(url)
        if url not in routes:
            raise AssertionError(f'unexpected GET {url}')
        answer = routes[url]
        return _Resp(b'', answer) if isinstance(answer, int) else _Resp(answer)

    with mock.patch.object(dp.requests.Session, 'get', fake_get), mock.patch.object(dp.time, 'sleep'), \
            mock.patch.multiple(dp, **patches) if patches else mock.patch.object(dp, 'log', dp.log):
        return dp.fetch_flower_mound(since_date=since, limit=limit), asked


class ReportTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.report_date, cls.blocks = dp._fmd_blocks(dp._oc_pdf_text_rows(PDF))
        cls.by_licence = {b['licence']: b for b in cls.blocks}

    def test_link_read_from_the_page(self):
        self.assertEqual(dp._fmd_report_url(PAGE), REPORT_URL)
        self.assertIsNone(dp._fmd_report_url('<p><a href="/DocumentCenter/View/1">Brochure</a></p>'))

    def test_every_block_reads(self):
        self.assertEqual(self.report_date, '2026-12-01')
        self.assertEqual(len(self.blocks), 394)
        for b in self.blocks:
            self.assertTrue(b['name'] and b['address'], b)
            self.assertRegex(b['licence'], dp.FMD_LICENCE_RE)
            self.assertTrue(1 <= len(b['visits']) <= 4, b)
            for v in b['visits']:
                self.assertRegex(v['date'], dp.FMD_DATE_RE)

    def test_block(self):
        b = self.by_licence['FE17-2908']
        self.assertEqual(b['name'], '151 COFFEE')
        self.assertEqual(b['address'], '3343 LONG PRAIRIE RD')
        self.assertEqual([(v['date'], v['result']) for v in b['visits']],
                         [('1/20/2026', '97'), ('7/7/2025', '90'), ('7/8/2024', '92'), ('1/3/2024', '94')])
        self.assertEqual(b['visits'][0]['type'], 'FE INSPECTION')

    def test_wrapped_name_keeps_its_breaking_space(self):
        self.assertEqual(self.by_licence['FE18-3012']['name'], "WORLD'S BEST TAQUERIA AND GRILL")
        self.assertEqual(self.by_licence['FE-01-0009']['name'], '7-ELEVEN #36315A')
        self.assertEqual(self.by_licence['FE25-0026']['name'], 'LONE STAR MARKETS AT THIRTY-ONE ELEVEN SUNSET')

    def test_wrapped_result_words_join(self):
        results = Counter(v['result'] for b in self.blocks for v in b['visits'] if not v['result'].isdigit())
        self.assertEqual(results['NEW FOOD ESTABLISHMENT'], 10)
        self.assertEqual(results['IMMINENT HEALTH HAZARD OBSERVED'], 1)
        self.assertEqual(results['IMMINET HEALTH HAZARD OBSERVED'], 1)
        self.assertNotIn('ESTABLISHMENT', results)
        for word in results:
            self.assertRegex(word, dp.FMD_UNSCORED_RE)

    def test_names(self):
        n = dp._fmd_name
        self.assertEqual(n('KROGER #456 - BAKERY'), 'Kroger #456')
        self.assertEqual(n('KROGER #585 - MEAT & SEAFOOD MARKET'), 'Kroger #585')
        self.assertEqual(n('TOM THUMB #1854 - GENERAL STORE'), 'Tom Thumb #1854')
        self.assertEqual(n('MARKET STREET- PRODUCE'), 'Market Street')
        self.assertEqual(n('KROGER #456 - STARBUCKS'), 'Kroger #456 - Starbucks')
        self.assertEqual(n('SONIC DRIVE - IN #3462'), 'Sonic Drive-In #3462')
        self.assertEqual(n('SONIC DRIVE- IN # 3967'), 'Sonic Drive-In #3967')
        self.assertEqual(n('PHAM EATERIES DBA MAHA THAI'), 'Maha Thai')
        self.assertEqual(n('Circle R RANCH - CHISHOLM KITCHEN'), 'Circle R Ranch - Chisholm Kitchen')
        self.assertEqual(n("MCDONALD'S # 17353"), "McDonald's #17353")
        self.assertEqual(n('HTeaO'), 'HTeaO')


class FetchTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        logging.disable(logging.CRITICAL)
        cls.records, cls.asked = _run()

    @classmethod
    def tearDownClass(cls):
        logging.disable(logging.NOTSET)

    def test_two_requests_page_then_report(self):
        self.assertEqual(self.asked, [dp.FMD_PAGE, REPORT_URL])

    def test_counts_and_grades(self):
        self.assertEqual(len(self.records), 1312)
        letters = Counter('A' if r['risk_score'] >= 90 else 'B' if r['risk_score'] >= 80
                          else 'C' if r['risk_score'] >= 70 else 'F' for r in self.records)
        self.assertEqual(letters, Counter({'A': 1225, 'B': 82, 'C': 5}))
        self.assertGreaterEqual(min(r['inspection_date'] for r in self.records), dp.FMD_HISTORY_START)
        self.assertEqual(max(r['inspection_date'] for r in self.records), '2026-11-30')

    def test_record(self):
        r = next(r for r in self.records if r['source_id'] == 'fmd_FE17-2908_20260120')
        self.assertEqual(r['name'], '151 Coffee')
        self.assertEqual(r['address'], '3343 Long Prairie Rd')
        self.assertEqual((r['city'], r['state'], r['zip'], r['metro']), ('Flower Mound', 'TX', '', 'DFW'))
        self.assertEqual((r['risk_score'], r['original_score'], r['results']), (97, 97, 'Score 97'))
        self.assertEqual(r['violations'], [])
        self.assertEqual(r['source'], dp.FMD_SOURCE)
        self.assertEqual(r['source_url'], dp.FMD_PAGE)
        self.assertNotIn('facility_kind', r)

    def test_unscored_visits_never_ship(self):
        ids = {r['source_id'] for r in self.records}
        self.assertNotIn('fmd_FE23-0008_20260318', ids)     # imminent health hazard observed
        self.assertIn('fmd_FE23-0008_20260319', ids)        # the next day's 95
        self.assertNotIn('fmd_FE24-0037_20241101', ids)     # new food establishment
        self.assertTrue(all(isinstance(r['risk_score'], int) for r in self.records))

    def test_departments_share_the_store(self):
        kroger = {r['name'] for r in self.records if r['name'].startswith('Kroger #456')}
        self.assertEqual(kroger, {'Kroger #456', 'Kroger #456 - Starbucks', 'Kroger #456 - Snowfruits'})
        ids = {dp.make_restaurant_id(r['name'], r['address'], r['city'])
               for r in self.records if r['name'] == 'Kroger #456'}
        self.assertEqual(len(ids), 1)
        same_day = [r['source_id'] for r in self.records if r['name'] == 'Kroger #456']
        self.assertEqual(len(same_day), len(set(same_day)))

    def test_left_out_by_name(self):
        names = {r['name'] for r in self.records}
        for left in ('Fmhs Ballfield Concession', 'Canteen @ Lowes #2516', 'Walgreens #04171',
                     'Cvs Pharmacy #1745', 'Payless Fuel Center Of Flower Mound', 'Valley Creek Church',
                     'St. Philip The Apostle Parish Hall', 'Tom Thumb #1854 - Fuel Station'):
            self.assertNotIn(left, names)

    def test_kinds(self):
        kinds = {r['name']: r.get('facility_kind') for r in self.records}
        self.assertEqual(kinds['Flower Mound High School Cafeteria'], 'school')
        self.assertEqual(kinds['The Goddard School'], 'childcare')
        self.assertEqual(kinds['Texas Health Presbyterian Hospital'], 'hospital')
        self.assertEqual(kinds['Flower Mound Senior Center'], 'senior')

    def test_window(self):
        recs, _ = _run(since='2026-11-01', FMD_REREAD_DAYS=0)
        self.assertTrue(recs)
        self.assertTrue(all('2026-11-01' <= r['inspection_date'] <= '2026-11-30' for r in recs))
        newest, _ = _run(since='2026-11-01', limit=3, FMD_REREAD_DAYS=0)
        self.assertEqual(newest, recs[-3:])

    def test_reread_floor(self):
        recs, _ = _run(since='2099-01-01', FMD_REREAD_DAYS=36500)
        self.assertEqual(len(recs), len(self.records))     # the window never starts before the history floor


class FailureTest(unittest.TestCase):
    def setUp(self):
        logging.disable(logging.CRITICAL)

    def tearDown(self):
        logging.disable(logging.NOTSET)

    def test_page_down(self):
        with self.assertRaisesRegex(RuntimeError, 'did not answer'):
            _run({dp.FMD_PAGE: 503})

    def test_no_link(self):
        with self.assertRaisesRegex(RuntimeError, 'no inspection scores link'):
            _run({dp.FMD_PAGE: '<p>Moved</p>'})

    def test_report_not_a_pdf(self):
        with self.assertRaisesRegex(RuntimeError, 'did not download'):
            _run({dp.FMD_PAGE: PAGE, REPORT_URL: '<html>error</html>'})

    def test_too_few_establishments(self):
        with self.assertRaisesRegex(RuntimeError, 'only 394 establishments'):
            _run(FMD_MIN_PLACES=1000)

    def test_unread_blocks(self):
        real = dp._fmd_blocks

        def blank_licences(pages):
            report_date, blocks = real(pages)
            for b in blocks[:dp.FMD_UNREAD_MAX + 1]:
                b['licence'] = ''
            return report_date, blocks

        with mock.patch.object(dp, '_fmd_blocks', blank_licences), \
                self.assertRaisesRegex(RuntimeError, 'blocks do not read'):
            _run()

    def test_visit_without_a_date(self):
        real = dp._fmd_blocks

        def no_date(pages):
            report_date, blocks = real(pages)
            blocks[5]['visits'][0]['date'] = ''
            return report_date, blocks

        with mock.patch.object(dp, '_fmd_blocks', no_date), \
                self.assertRaisesRegex(RuntimeError, 'no readable date'):
            _run()

    def test_unknown_result_is_counted_not_shipped(self):
        real = dp._fmd_blocks

        def odd(pages):
            report_date, blocks = real(pages)
            blocks[0]['visits'][0]['result'] = 'SEE NOTES'
            return report_date, blocks

        with mock.patch.object(dp, '_fmd_blocks', odd):
            recs, _ = _run()
        self.assertNotIn('fmd_FE17-2908_20260120', {r['source_id'] for r in recs})

    def test_no_block_header(self):
        with self.assertRaisesRegex(RuntimeError, 'no establishment block'):
            dp._fmd_blocks([[[(700.0, 30.0, True, 'SOMETHING ELSE')]]])


class WiringTest(unittest.TestCase):
    def test_dispatch_and_schedule(self):
        with open(os.path.join(os.path.dirname(HERE), 'dinescores_pipeline.py'), encoding='utf-8') as fh:
            self.assertIn("(('flowermound',), FMD_GROUP, fetch_flower_mound)", fh.read())
        with open(os.path.join(os.path.dirname(HERE), '.github', 'workflows', 'refresh-data.yml'),
                  encoding='utf-8') as fh:
            sunday = next(line for line in fh if 'SUNDAY="' in line)
        self.assertIn(' flowermound', sunday)


if __name__ == '__main__':
    unittest.main()
