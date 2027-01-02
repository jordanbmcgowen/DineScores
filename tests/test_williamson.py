"""Tests for the Williamson County (WCCHD) fetcher, which reads the district's
Quickbase inspections export. No network: the one GET is mocked.

tests/fixtures/williamson/inspections_export.csv holds 33 byte-verbatim rows
(CRLF, no BOM) of the export
(https://wcchd.quickbase.com/db/bv7giszuf?a=q&qid=1&dlta=xs~, captured
2026-12-27). businesses.csv and inspections.csv are byte-verbatim rows of the
district's old zip (19 permits of the 2026-10-29 copy, captured 2026-11-03,
and RR-0090-FFEC of the frozen 2026-11-23 copy): the tests build their permit
table from them with the function scripts/williamson_permit_table.py uses,
as the real data/williamson_permits.json was built. Edge rows the live
export does not have (a reshaped header, an unknown result, other permit
codes) are synthesised here."""
import json
import logging
import os
import re
import shutil
import sys
import tempfile
import time
import unittest
from datetime import date, timedelta
from unittest import mock

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
import dinescores_pipeline as dp  # noqa: E402
import jev_reader as jr  # noqa: E402

FIXTURES = os.path.join(os.path.dirname(os.path.abspath(__file__)), 'fixtures', 'williamson')
EXPORT_HDR = ('Project Number,Project Name,Address,Inspection Type,Inspection Date,Inspection Result,'
              '# of Demerits,Inspection Score %')
KEYS = {'name', 'address', 'city', 'state', 'zip', 'latitude', 'longitude', 'inspection_date',
        'original_score', 'risk_score', 'priority_violations', 'priority_foundation_violations',
        'core_violations', 'total_violations', 'violations', 'inspection_type', 'results',
        'source', 'source_url', 'source_id', 'metro'}
BUSH = ('RR-679', "BUSH'S CHICKEN", '1410 ROUND ROCK AVE ROUND ROCK TX 78681')
_TMP = None
TABLE = None


def _fixture(name):
    with open(os.path.join(FIXTURES, name), 'rb') as fh:
        return fh.read()


def _table_rows():
    businesses = dp._wm_rows(_fixture('businesses.csv'), dp.WM_BUSINESS_FIELDS, 'businesses.csv')
    inspections = dp._wm_rows(_fixture('inspections.csv'), dp.WM_INSPECTION_FIELDS, 'inspections.csv')
    return dp.wm_permit_table_rows(businesses, inspections)


def setUpModule():
    global _TMP, TABLE
    _TMP = tempfile.mkdtemp()
    TABLE = os.path.join(_TMP, 'permits.json')
    with open(TABLE, 'w', encoding='utf-8') as f:
        json.dump({'permits': _table_rows()}, f, ensure_ascii=False)


def tearDownModule():
    shutil.rmtree(_TMP, ignore_errors=True)


def _row(permit, name, address, day, score=90, result='Passed', kind='Routine Inspection', demerits=None):
    """One export row in the export's own shape: day 'YYYY-MM-DD' becomes
    MM-DD-YYYY, the score '90%' beside its demerits."""
    y, m, d = day.split('-')
    q = lambda s: f'"{s}"' if ',' in s else s  # noqa: E731
    return ','.join([permit, q(name), q(address), kind, f'{m}-{d}-{y}', result,
                     str(100 - score if demerits is None else demerits), f'{score}%'])


def _export(rows, header=EXPORT_HDR):
    return ('\r\n'.join([header] + list(rows)) + '\r\n').encode('utf-8')


def _plus(rows):
    """The fixture export with more rows after it."""
    return _fixture('inspections_export.csv') + ''.join(r + '\r\n' for r in rows).encode('utf-8')


class _Resp:
    def __init__(self, content=b'', status=200):
        self.content = content
        self.status_code = status
        self.headers = {}


def _fetch(since=None, limit=None, body=None, replies=None, guards=False, reread=0, table=None):
    """Run fetch_williamson against one export, or a scripted list of replies
    and exceptions. The fixture is far smaller than the real export and
    table, so their floors are lowered unless a test asks for them, and the
    weekly re-read margin is off (reread=0) unless a test sets it, so a
    since-date means exactly that date."""
    if replies is None:
        replies = [_Resp(_fixture('inspections_export.csv') if body is None else body)]
    rows_min, permits_min = (dp.WM_MIN_INSPECTION_ROWS, dp.WM_PERMITS_MIN) if guards else (1, 1)
    with mock.patch.object(dp.requests, 'get', side_effect=replies) as get, \
            mock.patch.object(dp.time, 'sleep') as sleep, \
            mock.patch.object(dp, 'WM_MIN_INSPECTION_ROWS', rows_min), \
            mock.patch.object(dp, 'WM_PERMITS_MIN', permits_min), \
            mock.patch.object(dp, 'WM_PERMITS_PATH', table or TABLE), \
            mock.patch.object(dp, 'WM_REREAD_DAYS', reread):
        records = dp.fetch_williamson(since_date=since, limit=limit)
    return records, get, sleep


def _by_id(records):
    return {r['source_id']: r for r in records}


def _rid(r):
    return dp.make_restaurant_id(r['name'], r['address'], r['city'])


class _Base(unittest.TestCase):
    """Save, clear and restore the pipeline globals the fetcher touches."""

    def setUp(self):
        self._saved = (dict(dp._GROUP_NOTES), dict(dp._GROUP_STATUS), dict(dp._FRESHNESS_HOLDS),
                       dp._FETCH_DEADLINE, dp.log.level)
        dp._GROUP_NOTES.clear()
        dp._GROUP_STATUS.clear()
        dp._FRESHNESS_HOLDS.clear()
        dp._FETCH_DEADLINE = None
        dp.log.setLevel(logging.WARNING)

    def tearDown(self):
        notes, status, holds, deadline, level = self._saved
        dp._GROUP_NOTES.clear(); dp._GROUP_NOTES.update(notes)
        dp._GROUP_STATUS.clear(); dp._GROUP_STATUS.update(status)
        dp._FRESHNESS_HOLDS.clear(); dp._FRESHNESS_HOLDS.update(holds)
        dp._FETCH_DEADLINE = deadline
        dp.log.setLevel(level)


# 33 rows: 3 school-kitchen rows, 2 mobile units, 1 district test permit and
# 1 exact duplicate go; 26 inspections of 21 food establishments ship.
FIXTURE_RECORDS = 26


class RequestShapeTests(_Base):
    def test_one_get_of_the_export_with_our_agent_and_timeout(self):
        records, get, sleep = _fetch()
        self.assertEqual(len(records), FIXTURE_RECORDS)
        self.assertEqual(get.call_count, 1)          # the export is the whole dataset: no paging
        self.assertEqual(get.call_args.args[0], dp.WM_CSV_URL)
        self.assertEqual(get.call_args.kwargs['headers']['User-Agent'], dp.NOMINATIM_USER_AGENT)
        self.assertIn('text/csv', get.call_args.kwargs['headers']['Accept'])
        self.assertEqual(get.call_args.kwargs['timeout'], dp.WM_TIMEOUT)
        sleep.assert_not_called()

    def test_transient_failures_retry_with_backoff_then_succeed(self):
        replies = [dp.requests.ConnectionError('reset'), _Resp(b'', 503),
                   _Resp(_fixture('inspections_export.csv'))]
        records, get, sleep = _fetch(replies=replies)
        self.assertEqual(len(records), FIXTURE_RECORDS)
        self.assertEqual(get.call_count, 3)
        self.assertEqual([c.args[0] for c in sleep.call_args_list],
                         [dp.WM_RETRY_DELAY, dp.WM_RETRY_DELAY * 2])

    def test_429_is_retried_like_a_5xx(self):
        records, get, _ = _fetch(replies=[_Resp(b'slow down', 429), _Resp(_fixture('inspections_export.csv'))])
        self.assertEqual(len(records), FIXTURE_RECORDS)
        self.assertEqual(get.call_count, 2)

    def test_exhausted_retries_raise_instead_of_shipping_a_partial_window(self):
        replies = [dp.requests.ConnectionError('reset')] * dp.WM_RETRIES
        with self.assertRaises(RuntimeError):
            _fetch(replies=replies)
        # Nothing shipped, nothing reported as read: the merge keeps last
        # week's records and _record_group marks the group 'error'.
        self.assertNotIn(dp.WM_GROUP, dp._GROUP_NOTES)
        self.assertNotIn(dp.WM_GROUP, dp._GROUP_STATUS)
        self.assertEqual(dp._FRESHNESS_HOLDS, {})

    def test_a_moved_or_private_export_fails_at_once(self):
        for status in (401, 403, 404):
            with self.subTest(status=status):
                with self.assertRaises(RuntimeError) as ctx:
                    _fetch(replies=[_Resp(b'<qdbapi><errcode>4</errcode></qdbapi>', status)])
                self.assertIn(str(status), str(ctx.exception))

    def test_deadline_before_the_download_reports_skipped_and_ships_nothing(self):
        dp._FETCH_DEADLINE = time.time() - 1
        records, get, _ = _fetch()
        self.assertEqual(records, [])
        get.assert_not_called()
        self.assertEqual(dp._GROUP_STATUS[dp.WM_GROUP][0], 'skipped')

    def test_deadline_during_retries_reports_skipped(self):
        with mock.patch.object(dp, '_past_deadline', side_effect=[False, True]):
            records, get, sleep = _fetch(replies=[dp.requests.ConnectionError('reset')])
        self.assertEqual(records, [])
        self.assertEqual(get.call_count, 1)
        sleep.assert_not_called()
        status, detail = dp._GROUP_STATUS[dp.WM_GROUP]
        self.assertEqual(status, 'skipped')
        self.assertIn('deadline', detail)


class ExportGuardTests(_Base):
    def test_a_fixture_sized_export_is_refused_with_the_real_row_minimum(self):
        with mock.patch.object(dp, 'WM_PERMITS_MIN', 1), \
                mock.patch.object(dp, 'WM_PERMITS_PATH', TABLE), \
                mock.patch.object(dp.requests, 'get', return_value=_Resp(_fixture('inspections_export.csv'))), \
                self.assertRaises(RuntimeError) as ctx:
            dp.fetch_williamson()
        self.assertIn('truncated', str(ctx.exception))

    def test_a_missing_or_short_permit_table_stops_the_run_before_the_download(self):
        for path, why in ((os.path.join(_TMP, 'nowhere.json'), 'unreadable'), (TABLE, 'expected')):
            with self.subTest(why=why):
                with mock.patch.object(dp, 'WM_PERMITS_PATH', path), \
                        mock.patch.object(dp.requests, 'get') as get, \
                        self.assertRaises(RuntimeError) as ctx:
                    dp.fetch_williamson()
                self.assertIn(why, str(ctx.exception))
                get.assert_not_called()

    def test_an_html_answer_is_refused_as_a_reshaped_export(self):
        with self.assertRaises(RuntimeError) as ctx:
            _fetch(body=b'<html><body>Sign in to Quickbase</body></html>')
        self.assertIn('lacks column', str(ctx.exception))

    def test_a_reshaped_header_is_refused(self):
        rows = _fixture('inspections_export.csv').decode().split('\r\n')
        rows[0] = rows[0].replace('Inspection Date', 'Date of Inspection')
        with self.assertRaises(RuntimeError) as ctx:
            _fetch(body='\r\n'.join(rows).encode())
        self.assertIn("'inspection date'", str(ctx.exception))

    def test_more_than_one_percent_unparseable_rows_is_refused(self):
        with self.assertRaises(RuntimeError) as ctx:
            _fetch(body=_plus([_row(*BUSH, '2026-13-45')]))         # 1 of 34
        self.assertIn('unparseable', str(ctx.exception))

    def test_a_score_that_disagrees_with_its_demerits_is_unparseable(self):
        good = [_row(*BUSH, f'{date(2025, 1, 1) + timedelta(days=i):%Y-%m-%d}') for i in range(200)]
        odd = _row(*BUSH, '2026-01-05', score=88, demerits=40)
        records, _, _ = _fetch(body=_export(good + [odd]))
        self.assertEqual(len(records), 200)
        self.assertNotIn('wcchd_RR-679_20260105', _by_id(records))
        self.assertEqual(dp._wm_export_rows(_export([odd]))[0][0]['score'], '')

    def test_more_than_one_percent_unknown_results_is_refused(self):
        # The export's vocabulary is Passed / Failure (Unsatisfactory) /
        # Imminent Health Hazard / Compliance; a renamed closure must stop the
        # run, not ship as a scored Pass.
        good = [_row(*BUSH, f'{date(2025, 1, 1) + timedelta(days=i):%Y-%m-%d}') for i in range(200)]
        closed = [_row(*BUSH, f'2026-01-0{i + 1}', score=100, result='Closed') for i in range(3)]
        with self.assertRaises(RuntimeError) as ctx:
            _fetch(body=_export(good + closed))
        self.assertIn("'Closed': 3", str(ctx.exception))

    def test_an_address_column_with_no_town_is_refused(self):
        # New permits are placed by splitting the Address at a known town;
        # when most of them have none the column changed shape.
        rows = [_row(f'2027-{n}-FFE', f'New Cafe {n}', f'{n} MAIN ST', '2026-12-01') for n in range(12)]
        with self.assertRaises(RuntimeError) as ctx:
            _fetch(body=_plus(rows))
        self.assertIn('no known town', str(ctx.exception))


class RecordTests(_Base):
    @classmethod
    def setUpClass(cls):
        saved, level = dict(dp._GROUP_NOTES), dp.log.level
        dp.log.setLevel(logging.WARNING)
        try:
            cls.records, _, _ = _fetch()
        finally:
            dp._GROUP_NOTES.clear()
            dp._GROUP_NOTES.update(saved)
            dp.log.setLevel(level)
        cls.by_id = _by_id(cls.records)

    def test_scope_and_count(self):
        self.assertEqual(len(self.records), FIXTURE_RECORDS)
        permits = {re.fullmatch(r'wcchd_(.+)_\d{8}(?:_\d+)?', r['source_id']).group(1) for r in self.records}
        for permit in ('GES-1-ISD', 'THS-2-ISD', '2025-864-FFES-ISD', '2025-1435-MF', '2025-322-MF',
                       '2025-1412-FFE'):
            self.assertNotIn(permit, permits)
        self.assertEqual(len(permits), 21)

    def test_official_score_record_shape(self):
        r = self.by_id['wcchd_RR-679_20250806']
        self.assertEqual(r, {
            'name': "Bush's Chicken",
            'address': '1410 Round Rock Ave',
            'city': 'Round Rock',
            'state': 'TX',
            'zip': '',
            'latitude': None,
            'longitude': None,
            'inspection_date': '2025-08-06',
            'original_score': 80,
            'risk_score': 80,
            'priority_violations': 0,
            'priority_foundation_violations': 0,
            'core_violations': 0,
            'total_violations': 0,
            'violations': [],
            'inspection_type': 'Routine',
            'results': 'Pass',
            'source': 'Williamson County and Cities Health District',
            'source_url': 'https://www.wcchd.org/healthy_spaces/inspection_scores.php',
            'source_id': 'wcchd_RR-679_20250806',
            'metro': '',
        })
        self.assertEqual(dp.calculate_vetted_grade(r['risk_score']), 'B')
        for rec in self.records:
            self.assertEqual(set(rec), KEYS)
            self.assertIsNone(rec['latitude'])        # no coordinates in the export: main() geocodes
            self.assertIsNone(rec['longitude'])
            self.assertEqual((rec['zip'], rec['state'], rec['metro']), ('', 'TX', ''))
            self.assertEqual(rec['violations'], [])
            self.assertTrue(0 <= rec['risk_score'] <= 100)

    def test_a_permit_the_zip_listed_keeps_the_zips_spelling_and_restaurant_id(self):
        # The export prints '119 E MAIN ST 117A, B, 119 ROUND ROCK TX 78664'
        # and 'DONUT CROWN (Out of Business)'; the place stays the stored one.
        self.assertEqual(_rid(self.by_id['wcchd_RR-679_20250806']), '1197a7af02b04f5c')
        cases = {
            'wcchd_RR-1410_20250606': ('Alcove Cantina', '119 E Main St', 'Round Rock'),
            'wcchd_CP-1032_20260813': ('Donut Crown', '1201 N Lakeline Blvd, Ste 750', 'Cedar Park'),
            'wcchd_2026-1214-FFE_20261028': ('Sangam Chettinad Indian Cuisine and Bar', '14300 Ronald Reagan, 106',
                                             'Cedar Park'),
            'wcchd_2025-2186-FFE_20260317': ('Highway 79 Gas Station', '2207 W 2nd St, 100', 'Taylor'),
            'wcchd_CP-0118_20260724': ('Cava Grill', '905 E Whitestone Blvd', 'Cedar Park'),
            'wcchd_2022-340-FFE_20250227': ('Aparicio’s', '11880 Hero Way West, 201', 'Leander'),
            'wcchd_CP-733_20251117': ("Bush's Chicken", '12336 N FM 620 Rd', 'Austin'),
            'wcchd_2024-790-FFE_20251013': ('H-E-B', '10110 RM 2338', 'Georgetown'),
            'wcchd_GE-681_20250902': ('600 Degrees Pizzeria & Drafthouse', '124 E 8th St', 'Georgetown'),
            'wcchd_CP-0077_20260129': ('Here And There Hospitality, LLC', '200 Buttercup Creek Blvd', 'Cedar Park'),
            'wcchd_RR-0005_20251015': ('Ros Niyom Thai', '2000 S IH 35', 'Round Rock'),
            'wcchd_LE-0002_20260728': ('Whipped', '15609 Ronald W Reagan Blvd', 'Leander'),
        }
        for sid, (name, address, city) in cases.items():
            r = self.by_id[sid]
            self.assertEqual((r['name'], r['address'], r['city']), (name, address, city), sid)
        self.assertEqual(self.by_id['wcchd_CP-733_20251117']['metro'], '')   # Austin rows: no metro chip

    def test_a_renumbered_permit_keeps_the_zips_number(self):
        # The export files the zip's RR-0090-FFEC visit under RR-0090-FFE.
        r = self.by_id['wcchd_RR-0090-FFEC_20251022']
        self.assertEqual((r['name'], r['address'], r['city'], r['original_score']),
                         ("Round Rock Jelly & Co. @Lil' Mama's", '2013 N Mays St', 'Round Rock', 100))
        self.assertFalse(any('RR-0090-FFE_' in s for s in self.by_id))

    def test_a_permit_the_zip_never_listed_is_placed_from_the_export(self):
        cases = {
            # status notes off the name, the street split at the town
            'wcchd_CP-0194_20261120': ('Kung Fu Tea', '905 E Whitestone Blvd', 'Cedar Park'),
            'wcchd_2026-1343-FFE_20261216': ('Froyo Lux', '900 N Austin Ave 605', 'Georgetown'),
            'wcchd_LE-253_20261218': ('Super Valle Meat Market', '207 SONNY DR Suite 101', 'Leander'),
            'wcchd_GE-0188_20261215': ("McALISTER'S DELI #1204", '1013 W University Ave', 'Georgetown'),
            'wcchd_2026-1304-FFE_20260805': ('Samsung EXECUTIVE DINING - Compass Group', '1530 FM 973', 'Taylor'),
            'wcchd_2025-1970-UNP_20251022': ('Fresh Donuts', '3906 Gattis School RD', 'Round Rock'),
        }
        for sid, (name, address, city) in cases.items():
            r = self.by_id[sid]
            self.assertEqual((r['name'], r['address'], r['city']), (name, address, city), sid)

    def test_place_split_helper(self):
        towns = sorted(dp.WM_TOWNS, key=lambda t: (-len(t), t))
        place = lambda name, address: dp._wm_export_place('X', name, address, towns)  # noqa: E731
        self.assertEqual(place('AFC SUSHI @RANDALLS #1896 - Out of Business', '1400 CYPRESS CREEK RD CEDAR PARK TX 78613'),
                         {'business_id': 'X', 'name': 'AFC SUSHI @RANDALLS #1896', 'address': '1400 CYPRESS CREEK RD',
                          'city': 'CEDAR PARK', 'state': 'TX'})
        self.assertEqual(place('DAYLIGHT DONUTS (CHOW) (OUT OF BUSINESS)', '531 TOWN CENTER LOOP JARRELL TX')['name'],
                         'DAYLIGHT DONUTS')
        self.assertEqual(place("DOMINO'S PIZZA #6496( OUT OF BUSINESS)", '651 N US 183 Suite 190 LEANDER TX 78641'),
                         {'business_id': 'X', 'name': "DOMINO'S PIZZA #6496", 'address': '651 N US 183 Suite 190',
                          'city': 'LEANDER', 'state': 'TX'})
        self.assertEqual(place('Bar-B-Q Boutique - Revocation',
                               '13920 Ronald Reagan Blvd Ste 203/204 Cedar Park TX 78641')['name'], 'Bar-B-Q Boutique')
        # A town inside the street ('Georgetown St' in Round Rock) is not the town.
        self.assertEqual(place('Cafe', '100 GEORGETOWN ST ROUND ROCK, Texas 78664 United States')['address'],
                         '100 GEORGETOWN ST')
        self.assertEqual(place('Cafe', '1 LIBERTY HILL PKWY Liberty Hill TX 78642')['city'], 'Liberty Hill')
        self.assertEqual(place('Cafe', '12 MAIN ST TX 78664')['city'], '')
        self.assertEqual(place('Cafe', 'ROUND ROCK TX 78664')['city'], '')       # a town with no street
        # A real name that merely contains a word of a note is kept.
        self.assertEqual(place('Closed Loop Coffee', '1 MAIN ST HUTTO TX')['name'], 'Closed Loop Coffee')

    def test_export_type_and_result_words(self):
        for raw, want in (('Routine Inspection', 'Routine'), ('Routine Inspection (OLD)', 'Routine'),
                          ('First Routine Inspection', 'Routine'), ('First Routine Inspection (OLD)', 'Routine'),
                          ('Mobile Inspection (Routine)', 'Routine'), ('Compliance Inspection', 'Followup'),
                          ('Compliance Inspection (OLD)', 'Followup'),
                          ('Complaint Inspection', 'Complaint Inspection')):
            self.assertEqual(dp._wm_export_type(raw), want, raw)
        self.assertEqual(self.by_id['wcchd_LE-253_20261218']['inspection_type'], 'Follow-up')
        self.assertEqual(self.by_id['wcchd_2026-1343-FFE_20261216']['inspection_type'], 'Routine')
        self.assertEqual({r['inspection_type'] for r in self.records}, {'Routine', 'Follow-up'})
        # 'Compliance' was the zip's 'Pass' on all ten visits both held.
        self.assertEqual(self.by_id['wcchd_2025-1970-UNP_20251022']['results'], 'Pass')
        self.assertEqual({r['results'] for r in self.records},
                         {'Pass', 'Fail', 'Imminent Health Hazard - closed'})

    def test_newest_first(self):
        self.assertEqual(self.records[0]['source_id'], 'wcchd_LE-253_20261218')
        dates = [r['inspection_date'] for r in self.records]
        self.assertEqual(dates, sorted(dates, reverse=True))

    def test_fail_result_grades_f_on_the_official_score(self):
        r = self.by_id['wcchd_2026-1214-FFE_20261014']
        self.assertEqual((r['original_score'], r['risk_score'], r['results'], r['inspection_type']),
                         (39, 39, 'Fail', 'Routine'))
        self.assertEqual(dp.calculate_vetted_grade(r['risk_score']), 'F')

    def test_ihh_closure_caps_risk_to_f_and_keeps_the_published_score(self):
        closed = self.by_id['wcchd_GE-0188_20261215']       # score 86, closed anyway
        self.assertEqual((closed['original_score'], closed['risk_score']), (86, dp.WM_IHH_RISK_CAP))
        self.assertEqual(closed['results'], 'Imminent Health Hazard - closed')
        self.assertEqual(dp.calculate_vetted_grade(closed['risk_score']), 'F')
        # A cap never raises a lower score.
        r = self.by_id['wcchd_CP-1032_20260813']
        self.assertEqual((r['original_score'], r['risk_score']), (58, min(58, dp.WM_IHH_RISK_CAP)))
        self.assertEqual(sum(1 for r in self.records if r['results'].startswith('Imminent')), 2)

    def test_same_day_pair_ships_worst_first_with_distinct_ids(self):
        fail = self.by_id['wcchd_RR-1410_20250606']
        passed = self.by_id['wcchd_RR-1410_20250606_2']
        self.assertEqual((fail['original_score'], fail['results'], fail['inspection_type']),
                         (65, 'Fail', 'Routine'))
        self.assertEqual((passed['original_score'], passed['results'], passed['inspection_type']),
                         (84, 'Pass', 'Follow-up'))
        self.assertLess(self.records.index(fail), self.records.index(passed))
        ids = [r['source_id'] for r in self.records]
        self.assertEqual(len(ids), len(set(ids)))
        self.assertEqual(_rid(fail), _rid(passed))

    def test_an_exact_duplicate_row_is_emitted_once(self):
        same_day = [s for s in self.by_id if s.startswith('wcchd_LE-0002_20260714')]
        self.assertEqual(same_day, ['wcchd_LE-0002_20260714'])
        self.assertEqual(self.by_id['wcchd_LE-0002_20260714']['original_score'], 66)

    def test_title_city_and_address_helpers(self):
        self.assertEqual(dp._wm_title("LIL'  MAMA'S KITCHEN"), "Lil' Mama's Kitchen")
        self.assertEqual(dp._wm_title("SMOKEY MO'S BBQ"), "Smokey Mo's BBQ")
        self.assertEqual(dp._wm_title('TOYS R US'), 'Toys R Us')                 # name codes only
        self.assertEqual(dp._wm_title('McDonald’s Restaurant# 39672'), 'McDonald’s Restaurant# 39672')
        self.assertEqual(dp._wm_address('216 E US 79'), '216 E US 79')
        self.assertEqual(dp._wm_address('4701 TX 183A TOLL RD'), '4701 TX 183A Toll Rd')
        self.assertEqual(dp._wm_address('3333 CR 119, STE 45'), '3333 CR 119, Ste 45')
        self.assertEqual(dp._wm_address('1 NE INNER LOOP'), '1 NE Inner Loop')
        self.assertEqual(dp._wm_address('445 E Morrow St,'), '445 E Morrow St')
        self.assertEqual(dp._wm_address('2800 S IH 35, #300'), '2800 S IH 35, #300')   # suites as published
        for raw, want in (('TAYLOR,', 'Taylor'), ('Round rock', 'Round Rock'), ('round rock', 'Round Rock'),
                          ('Leander 78641', 'Leander'), ('Liberty Hill78642', 'Liberty Hill'),
                          (', Georgetown', 'Georgetown'), ('Round Rock`', 'Round Rock'),
                          ('Cedar park', 'Cedar Park'), ('301 w bagdad ave', ''), ('', '')):
            self.assertEqual(dp._wm_city(raw), want, raw)

    def test_make_restaurant_id_is_stable_across_runs(self):
        again, _, _ = _fetch()
        self.assertEqual([(r['source_id'], _rid(r)) for r in again],
                         [(r['source_id'], _rid(r)) for r in self.records])
        for permit in ('LE-0002', 'CP-1032', 'CP-0194'):
            self.assertEqual(len({_rid(x) for x in self.records if x['source_id'].startswith(f'wcchd_{permit}_')}),
                             1, permit)

    def test_jev_policy_is_official_and_no_relay_is_needed(self):
        # No violation lines: nothing for Jev to re-tier, the score is the
        # county's and stays frozen. The label must not read as an MHD county.
        self.assertEqual(jr.score_policy(dp.WM_SOURCE, 90), 'official')
        self.assertEqual(jr.tier_policy(dp.WM_SOURCE), 'free')
        self.assertFalse(dp.WM_SOURCE.endswith(jr.MHD_SOURCE_SUFFIX))
        self.assertFalse(dp._wants_portal_sources(['williamson']))

    def test_a_complete_read_leaves_no_hold_and_no_partial_status(self):
        _fetch()
        self.assertEqual(dp._FRESHNESS_HOLDS, {})
        self.assertNotIn(dp.WM_GROUP, dp._GROUP_STATUS)


class PermitTableTests(unittest.TestCase):
    def test_the_builder_keeps_inspected_food_permits_with_a_name(self):
        permits = _table_rows()
        self.assertEqual(permits['RR-679'], ["BUSH'S CHICKEN", '1410 ROUND ROCK AVE', 'ROUND ROCK', 'TX'])
        self.assertEqual(permits['2025-2186-FFE'], ['Highway 79 Gas Station', '2207 W 2ND ST, 100', 'TAYLOR,', 'TX'])
        for gone in ('GES-1-ISD', 'THS-2-ISD', '2025-322-MF'):      # out of scope
            self.assertNotIn(gone, permits)
        # A listed permit with no inspection in the zip never had a record.
        businesses = dp._wm_rows(_fixture('businesses.csv'), dp.WM_BUSINESS_FIELDS, 'businesses.csv')
        self.assertEqual(dp.wm_permit_table_rows(businesses, []), {})

    def test_the_committed_table_keeps_the_stored_restaurant_ids(self):
        table = dp._wm_permit_table()
        self.assertGreaterEqual(len(table), dp.WM_PERMITS_MIN)
        rid = lambda b: dp.make_restaurant_id(dp._wm_title(b['name']), dp._wm_address(b['address']),  # noqa: E731
                                              dp._wm_city(b['city']))
        self.assertEqual(rid(table['RR-679']), '1197a7af02b04f5c')
        # A permit the frozen zip no longer listed carries the spelling the
        # first load stored, which the reader's normalising leaves as it is.
        self.assertEqual(table['CP-0168']['name'], "Smokey Mo's BBQ")
        self.assertEqual(dp._wm_title(table['CP-0168']['name']), table['CP-0168']['name'])
        self.assertEqual(dp._wm_address(table['CP-0168']['address']), table['CP-0168']['address'])
        self.assertTrue(all(dp._wm_out_of_scope(p) is None for p in table))


class WindowTests(_Base):
    def test_since_date_in_both_formats_is_inclusive(self):
        for since in ('2026-12-15', '2026-12-15T00:00:00'):
            records, _, _ = _fetch(since=since)
            self.assertEqual(sorted(_by_id(records)),
                             ['wcchd_2026-1343-FFE_20261216', 'wcchd_GE-0188_20261215', 'wcchd_LE-253_20261218'],
                             since)
        records, _, _ = _fetch(since='2026-12-16')
        self.assertEqual(len(records), 2)

    def test_no_since_means_the_whole_export(self):
        records, _, _ = _fetch()
        self.assertEqual(len(records), FIXTURE_RECORDS)
        self.assertEqual(min(r['inspection_date'] for r in records), '2025-01-08')

    def test_an_empty_window_is_an_empty_list_not_an_error(self):
        records, get, _ = _fetch(since='2027-01-01')
        self.assertEqual(records, [])
        self.assertEqual(get.call_count, 1)

    def test_limit_keeps_the_newest_records(self):
        records, _, _ = _fetch(limit=2)
        self.assertEqual([r['source_id'] for r in records],
                         ['wcchd_LE-253_20261218', 'wcchd_2026-1343-FFE_20261216'])

    def test_weekly_window_never_starts_later_than_the_reread_margin(self):
        # A row the district enters late is older than the newest shipped
        # one: the window is widened so a later run still ships it.
        today = date.today()
        ago = lambda n: f'{today - timedelta(days=n):%Y-%m-%d}'  # noqa: E731
        body = _export([_row(*BUSH, ago(5), 88), _row(*BUSH, ago(40), 70), _row(*BUSH, ago(100), 95),
                        _row(*BUSH, ago(400), 60, 'Failure (Unsatisfactory)')])
        weekly = f'{today - timedelta(days=8):%Y-%m-%dT00:00:00}'       # the weekly default window
        with self.assertLogs('dinescores', level='INFO') as logs:
            records, get, _ = _fetch(since=weekly, body=body, reread=90)
        self.assertEqual([r['inspection_date'] for r in records], [ago(5), ago(40)])
        self.assertEqual(get.call_count, 1)
        self.assertTrue(any('re-read margin' in line for line in logs.output))
        self.assertEqual(dp._FRESHNESS_HOLDS, {})
        self.assertNotIn(dp.WM_GROUP, dp._GROUP_STATUS)
        records, _, _ = _fetch(since=ago(200), body=body, reread=90)
        self.assertEqual(len(records), 3)
        records, _, _ = _fetch(body=body, reread=90)
        self.assertEqual(len(records), 4)
        records, _, _ = _fetch(since=weekly, body=body, reread=0)
        self.assertEqual(len(records), 1)

    def test_lag_note_names_the_exports_newest_row_and_a_bounded_read_leaves_none(self):
        # The newest row overall is a school's (skipped): the note still
        # reports the export's newest date, since that is what the source holds.
        body = _export([_row(*BUSH, '2026-01-10', 88),
                        _row(*BUSH, '2026-01-05', 70, kind='Compliance Inspection'),
                        _row('GES-1-ISD', 'GEORGETOWN HIGH SCHOOL', '2211 N AUSTIN AVE GEORGETOWN TX 78626',
                             '2026-01-15', 91)])
        records, _, _ = _fetch(since='2026-01-01', body=body)
        self.assertEqual(len(records), 2)
        self.assertIn('2026-01-15', dp._GROUP_NOTES[dp.WM_GROUP])
        dp._GROUP_NOTES.clear()
        records, _, _ = _fetch(since='2026-01-01', limit=1, body=body)
        self.assertEqual(len(records), 1)
        self.assertNotIn(dp.WM_GROUP, dp._GROUP_NOTES)      # a bounded read leaves no note
        records, _, _ = _fetch(since='2026-02-01', body=body)
        self.assertEqual(records, [])
        self.assertIn('2026-01-15', dp._GROUP_NOTES.get(dp.WM_GROUP, ''))


class CsvEdgeTests(_Base):
    def test_bom_and_lf_variants_parse_the_same(self):
        variant = b'\xef\xbb\xbf' + _fixture('inspections_export.csv').replace(b'\r\n', b'\n')
        records, _, _ = _fetch(body=variant)
        base, _, _ = _fetch()
        self.assertEqual(records, base)

    def test_unknown_result_is_dropped_with_a_warning_never_shipped_on_its_score(self):
        good = [_row(*BUSH, f'{date(2025, 1, 1) + timedelta(days=i):%Y-%m-%d}') for i in range(200)]
        odd = [_row(*BUSH, '2026-01-01', 100, 'Closed'), _row(*BUSH, '2026-01-02', 88, 'Reinspection Required')]
        with self.assertLogs('dinescores', level='WARNING') as logs:
            records, _, _ = _fetch(body=_export(good + odd))
        self.assertEqual(len(records), 200)
        self.assertNotIn('wcchd_RR-679_20260101', _by_id(records))
        text = '\n'.join(logs.output)
        self.assertIn("'Closed': 1", text)
        self.assertIn("'Reinspection Required': 1", text)
        # An unknown TYPE carries no grade meaning and passes through.
        records, _, _ = _fetch(body=_export(good + [_row(*BUSH, '2026-01-03', 88, kind='Complaint Inspection')]))
        self.assertEqual(_by_id(records)['wcchd_RR-679_20260103']['inspection_type'], 'Complaint Inspection')

    def test_results_are_matched_case_insensitively(self):
        body = _export([_row(*BUSH, '2026-01-04', 88, 'PASSED'),
                        _row(*BUSH, '2026-01-05', 95, 'imminent health hazard')])
        by_id = _by_id(_fetch(body=body)[0])
        self.assertEqual(by_id['wcchd_RR-679_20260104']['results'], 'Pass')
        closed = by_id['wcchd_RR-679_20260105']
        self.assertEqual((closed['results'], closed['original_score'], closed['risk_score']),
                         ('Imminent Health Hazard - closed', 95, dp.WM_IHH_RISK_CAP))

    def test_a_score_of_zero_or_below_is_dropped(self):
        body = _export([_row(*BUSH, '2026-01-04', 0), _row(*BUSH, '2026-01-05', 90)])
        with self.assertLogs('dinescores', level='WARNING') as logs:
            records, _, _ = _fetch(body=body)
        self.assertEqual([r['source_id'] for r in records], ['wcchd_RR-679_20260105'])
        self.assertIn('1 score <= 0', '\n'.join(logs.output))

    def test_a_cp1252_re_export_decodes_to_the_same_restaurants(self):
        # 'APARICIO’S' is E2 80 99 in UTF-8 and 0x92 in cp1252: the same
        # character, so the same restaurant id; a lossy decode would not be.
        utf8 = _fixture('inspections_export.csv')
        cp1252 = utf8.decode('utf-8').encode('cp1252')
        self.assertIn(b'\x92', cp1252)
        with self.assertLogs('dinescores', level='WARNING') as logs:
            records, _, _ = _fetch(body=cp1252)
        base, _, _ = _fetch()
        self.assertEqual(records, base)
        self.assertTrue(any('cp1252' in line for line in logs.output))

    def test_bytes_that_decode_as_neither_refuse_the_export(self):
        garbled = _fixture('inspections_export.csv').replace(b'APARICIO', b'APARICIO\x81')   # undefined in cp1252
        with self.assertRaises(RuntimeError) as ctx:
            _fetch(body=garbled)
        self.assertIn('neither UTF-8 nor cp1252', str(ctx.exception))

    def test_permit_codes_decide_the_scope(self):
        rows = [
            ('2026-1-TFP', 'Fair Funnel Cakes', '100 FAIRGROUND RD TAYLOR TX 76574'),
            ('2026-2-SAN', 'Septic Job', '200 RANCH RD GEORGETOWN TX 78626'),
            ('2026-3-FFEC', 'Shared Kitchen Bakery', '300 MAIN ST HUTTO TX 78634'),
            ('2026-4-FFES-ISD', 'Hill Elementary', '400 SCHOOL RD LEANDER TX 78641'),
            ('RRS-9', 'PINE ELEMENTARY-Aramark', '500 PINE DR ROUND ROCK TX 78664'),
            ('LES-3-ISD', 'OAK MIDDLE SCHOOL', '600 OAK DR LEANDER TX 78641'),
            ('HUS-6-SFEC', 'COTTONWOOD ELEMENTARY-SFE', '700 LIMMER LOOP HUTTO TX 78634'),
            ('2026-5-MF', 'Taco Truck LLC', '800 COMMISSARY LN ROUND ROCK TX 78664'),
            ('2024-1328-UNP', 'Fresh Donuts', '900 DONUT DR JARRELL TX 76537'),
            ('CP-00170-FFEC', "CHASHNEE N' CREAM AT CASPERS KITCHEN", '2051 CYPRESS CREEK RD CEDAR PARK TX 78613'),
        ]
        records, _, _ = _fetch(body=_export([_row(p, n, a, '2026-06-01') for p, n, a in rows]))
        self.assertEqual(sorted(r['source_id'] for r in records),
                         ['wcchd_2024-1328-UNP_20260601', 'wcchd_2026-3-FFEC_20260601',
                          'wcchd_CP-00170-FFEC_20260601'])
        self.assertIsNone(dp._wm_out_of_scope('RR-1410'))
        self.assertEqual(dp._wm_out_of_scope('2025-322-MF'), 'mobile unit')
        self.assertEqual(dp._wm_out_of_scope('2026-1210-TFP'), 'temporary event booth')
        self.assertEqual(dp._wm_out_of_scope('TAS-11-ISD'), 'school kitchen')
        self.assertEqual(dp._wm_out_of_scope('2025-864-FFES-ISD'), 'school kitchen')

    def test_test_permits_nameless_rows_and_unplaceable_towns_are_dropped(self):
        rows = [
            ('2021-2578-FFER', 'Test Project Name', '355 TEXAS AVE Apt 1232 ROUND ROCK TX 78664'),
            ('2026-296-FFE', 'TEST Preopen Assignment', '355 Texas Ave Entrance C Round Rock TX 78664'),
            ('2025-332-FFE', 'ABC Food', '355 Texas Ave Round Rock TX 78664'),
            ('2026-7-FFE', "Testa's Pizza", '1 MAIN ST ROUND ROCK TX 78664'),
            ('2026-8-FFE', '', '2 MAIN ST ROUND ROCK TX 78664'),
            ('2026-9-FFE', 'Bagdad Grill', '3 MAIN ST TX 78641'),
            ('2026-10-FFE', 'TEST KITCHEN AUSTIN', '4 MAIN ST ROUND ROCK TX 78664'),
            ('2026-20-FFE', 'Texas Ave Diner', '3550 TEXAS AVE ROUND ROCK TX 78664'),
        ]
        with self.assertLogs('dinescores', level='WARNING') as logs:
            records, _, _ = _fetch(body=_export([_row(p, n, a, '2026-06-01') for p, n, a in rows]))
        self.assertEqual(sorted(r['name'] for r in records),
                         ['Test Kitchen Austin', "Testa's Pizza", 'Texas Ave Diner'])
        text = '\n'.join(logs.output)
        self.assertIn('1 no name', text)
        self.assertIn('1 no usable city', text)
        for address in ('355 TEXAS AVE', '355 Texas', '355 Texas Avenue', '355 Texas Ave, Entrance C'):
            self.assertTrue(dp.WM_TEST_ADDRESS_RE.match(dp._wm_address(address)), address)
        for address in ('3550 Texas Ave', '1355 Texas Ave', '355 Texan Trl', '355 N Texas Ave'):
            self.assertFalse(dp.WM_TEST_ADDRESS_RE.match(dp._wm_address(address)), address)


if __name__ == '__main__':
    unittest.main()
