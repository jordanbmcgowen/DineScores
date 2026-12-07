"""Florida's cited lines (2026-12-07): each inspection's own page on
myfloridalicense.com, checked against the extract's official counts. Captured
pages only, no network."""
import csv
import io
import os
import sys
import unittest
import zipfile
from unittest import mock

sys.path.insert(0, os.path.join(os.path.dirname(__file__), '..'))
import dinescores_pipeline as dp  # noqa: E402

FIX = os.path.join(os.path.dirname(__file__), 'fixtures', 'florida')


def _page(visit):
    with open(os.path.join(FIX, f'detail_{visit}.html'), encoding='utf-8') as f:
        return f.read()


def _records():
    with open(os.path.join(FIX, 'detail_rows.csv'), encoding='latin-1') as f:
        rows = list(csv.reader(f))
    return {r['_fl_ids'][1]: r for r in dp._parse_florida_rows(iter(rows), 'fixture')}


class PageTest(unittest.TestCase):
    def test_header_and_rows(self):
        page = dp._fl_detail_page(_page('13792052'))
        self.assertEqual(page['date'], '2026-12-04')
        self.assertEqual(page['counts'], (1, 3, 7))
        self.assertEqual([code for code, _, _ in page['rows']][:3], ['23-24-4', '36-34-5', '36-11-4'])
        self.assertEqual([item for _, item, _ in page['rows']][-4:], [3, 22, 53, 53])

    def test_lines_are_the_finding_in_plain_words(self):
        lines = [line for _, _, line in dp._fl_detail_page(_page('13792052'))['rows']]
        texts = [t for _, _, t in lines]
        self.assertIn('Time/temperature control for safety food cold held at greater than 41 degrees '
                      'Fahrenheit. Iced: American cheese 47F', texts[7])
        self.assertEqual(lines[7][1], 'priority')
        self.assertTrue(texts[7].endswith('Corrected during inspection.'))
        self.assertTrue(texts[8].endswith('Corrected during inspection. Repeat violation.'))
        self.assertEqual(texts[9], 'No currently certified food service manager on duty with four or more '
                                   'employees engaged in food preparation/handling. Observed 3 cooks and 4 servers.')
        self.assertEqual(texts[10], 'Required employee training expired for some employees.')
        self.assertEqual([t for _, t, _ in lines].count('core'), 7)
        for t in texts:
            self.assertNotRegex(t, r'https?://|www\.|\*|\d{3}-\d{4}|^(?:Basic|Intermediate|High Priority) -')

    def test_live_roaches_ship_as_written(self):
        lines = [line for _, _, line in dp._fl_detail_page(_page('13892474'))['rows']]
        self.assertEqual(lines[1][1], 'priority')
        self.assertTrue(lines[1][2].startswith('Roach activity present as evidenced by live roaches found. '
                                               'Observed 7 live roaches around the grease trap'))
        self.assertTrue(dp.has_active_pest_or_sewage(lines[1][2]))

    def test_follow_up_and_boilerplate(self):
        lines = [line for _, _, line in dp._fl_detail_page(_page('13928304'))['rows']]
        self.assertTrue(lines[2][2].startswith('No proof of required state approved employee training provided '
                                               'for any employees. - From follow-up inspection 2026-10-20:'))
        lines = [line for _, _, line in dp._fl_detail_page(_page('13878697'))['rows']]
        self.assertTrue(lines[1][2].startswith('No plan review submitted and approved - renovations were made or '
                                               'are in progress. Establishment does not match'))
        # 'Intermediate - Basic - <sentence>': the first tier word is the state's
        line = dp._fl_detail_page(_page('13786162'))['rows'][0][2]
        self.assertEqual(line[1], 'priority_foundation')
        self.assertTrue(line[2].startswith('Establishment charging operational charges'))

    def test_shell_page_is_no_inspection(self):
        self.assertIsNone(dp._fl_detail_page('<html><body>Licensee Details</body></html>'))


class CheckTest(unittest.TestCase):
    def test_every_fixture_page_matches_its_counts(self):
        recs = _records()
        self.assertEqual(len(recs), 5)
        for visit, rec in recs.items():
            self.assertIsNone(dp._fl_check(rec, dp._fl_detail_page(_page(visit))), visit)

    def test_mismatches(self):
        rec = _records()['13792052']
        page = dp._fl_detail_page(_page('13792052'))
        self.assertEqual(dp._fl_check(dict(rec, inspection_date='2026-12-05'), page),
                         'the page is another inspection')
        self.assertEqual(dp._fl_check(dict(rec, core_violations=6), page), 'the page is another inspection')
        items = dict(rec['_fl_items'])
        items[23] -= 1
        items[24] = 1
        self.assertEqual(dp._fl_check(dict(rec, _fl_items=items), page),
                         "cited rows do not match the extract's items")
        self.assertIsNone(dp._fl_check(dict(rec, _fl_items=None), page))   # a file without item columns
        broken = dict(page, rows=page['rows'][:-1])
        self.assertEqual(dp._fl_check(rec, broken), 'cited rows do not add up to the counts')
        self.assertEqual(dp._fl_check(rec, None), 'no inspection on the page')


class _Resp:
    def __init__(self, text, status=200):
        self.text, self.status_code = text, status


class _Session:
    """Answers each visit's page from the fixtures; visits in `down` fail."""
    down = set()

    def get(self, url, headers=None, timeout=None):
        visit = url.split('InspVisitID=')[1].split('&')[0]
        if visit in self.down:
            raise dp.requests.ConnectionError('down')
        return _Resp(_page(visit))


class DetailsTest(unittest.TestCase):
    def setUp(self):
        for p in (mock.patch.object(dp.requests, 'Session', _Session),
                  mock.patch.object(dp.time, 'sleep'),
                  mock.patch.object(dp, '_FRESHNESS', {'sources': {}, 'groups': {}}),
                  mock.patch.dict(dp._FRESHNESS_HOLDS, clear=True),
                  mock.patch.dict(dp._GROUP_NOTES, clear=True),
                  mock.patch.dict(dp._GROUP_STATUS, clear=True),
                  mock.patch.dict(os.environ, {'BACKFILL_UNTIL_DATE': ''})):
            p.start()
            self.addCleanup(p.stop)
        _Session.down = set()

    def test_lines_fill_and_the_page_is_the_record(self):
        recs = list(_records().values())
        out = dp._fl_details(recs)
        self.assertEqual(len(out), 5)
        for rec in out:
            self.assertEqual(len(rec['violations']), rec['total_violations'])
            self.assertIn('inspectionDetail.asp?InspVisitID=', rec['source_url'])
        self.assertEqual(dp._FRESHNESS_HOLDS, {})

    def test_an_unread_page_is_held_then_given_up_ships_the_counts(self):
        recs = list(_records().values())
        _Session.down = {'13892474'}
        out = dp._fl_details(recs)
        self.assertEqual(len(out), 4)
        self.assertNotIn('13892474', [r['source_url'].split('=')[1].split('&')[0] for r in out])
        held = dp._FRESHNESS_HOLDS['Florida DBPR']
        self.assertEqual(list(held), ['2026-08-27|fl_3770620_1'])
        self.assertTrue(held['2026-08-27|fl_3770620_1'][0])           # counted
        # the third failing run in a row: shipped with the official counts alone
        dp._FRESHNESS['sources']['Florida DBPR'] = {
            'hold': {'date': '2026-08-27', 'failures': {'2026-08-27|fl_3770620_1': 2}}}
        out = dp._fl_details(list(_records().values()))
        self.assertEqual(len(out), 5)
        bare = [r for r in out if 'InspVisitID=13892474' in r['source_url']][0]
        self.assertEqual(bare['violations'], [])
        self.assertEqual(bare['risk_score'], _records()['13892474']['risk_score'])   # the counts' score

    def test_a_backfill_never_holds(self):
        _Session.down = {'13892474'}
        with mock.patch.dict(os.environ, {'BACKFILL_UNTIL_DATE': '2026-09-30'}):
            out = dp._fl_details(list(_records().values()))
        self.assertEqual(len(out), 4)
        self.assertEqual(dp._FRESHNESS_HOLDS, {})

    def test_deadline_drops_without_counting(self):
        with mock.patch.object(dp, '_past_deadline', return_value=True):
            out = dp._fl_details(list(_records().values()))
        self.assertEqual(out, [])
        self.assertTrue(all(not v[0] for v in dp._FRESHNESS_HOLDS['Florida DBPR'].values()))
        self.assertEqual(dp._GROUP_STATUS['Florida'][0], 'skipped')


class ArchiveTest(unittest.TestCase):
    def test_workbook_header_and_sparse_cells(self):
        ns = 'http://schemas.openxmlformats.org/spreadsheetml/2006/main'
        out = io.BytesIO()
        with zipfile.ZipFile(out, 'w') as book:
            book.writestr('xl/sharedStrings.xml', f'<sst xmlns="{ns}"><si><t>LIC_ID</t></si><si><t>V_03</t></si></sst>')
            book.writestr('xl/worksheets/sheet1.xml',
                          f'<worksheet xmlns="{ns}"><sheetData><row><c r="A1" t="s"><v>0</v></c>'
                          f'<c r="C1" t="s"><v>1</v></c></row><row><c r="A2"><v>7</v></c>'
                          f'<c r="C2" t="inlineStr"><is><t>2</t></is></c></row></sheetData></worksheet>')
        response = mock.Mock(content=out.getvalue())
        response.raise_for_status = lambda: None
        with mock.patch.object(dp.requests, 'get', return_value=response) as get:
            rows = list(dp._fl_archive_rows(2025))
        self.assertTrue(get.call_args[0][0].endswith('/fdinspi_2526.xlsx'))
        self.assertEqual(rows, [['License ID', '', 'Violation 03'], ['7', '', '2']])

    def test_fiscal_year(self):
        from datetime import datetime
        self.assertEqual(dp._fl_fy_start(datetime(2026, 12, 7)), '2026-07-01')
        self.assertEqual(dp._fl_fy_start(datetime(2026, 6, 30)), '2025-07-01')


if __name__ == '__main__':
    unittest.main()
