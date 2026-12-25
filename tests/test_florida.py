"""Offline tests using public District 6 rows captured 2026-11-09."""
import csv
from datetime import datetime, timedelta
import io
import importlib.util
from pathlib import Path
import unittest
from unittest import mock
import zipfile
import tempfile
import sqlite3
import dinescores_pipeline as dp
ROOT = Path(__file__).resolve().parents[1]
FIXTURE = ROOT / 'tests/fixtures/florida/district6.csv'
spec = importlib.util.spec_from_file_location('backfill', ROOT / 'scripts/backfill_emerald_coast.py')
bf = importlib.util.module_from_spec(spec)
spec.loader.exec_module(bf)

class FloridaTests(unittest.TestCase):
    def setUp(self):
        self.rows = list(csv.reader(io.StringIO(FIXTURE.read_text())))
        self.header = [c.strip() for c in self.rows[0]]
        # the inspection pages have their own tests (test_florida_findings)
        patcher = mock.patch.dict(dp.os.environ, {'FL_DETAILS': '0'})
        patcher.start()
        self.addCleanup(patcher.stop)
    def parse(self, rows=None, **kwargs):
        out = dp._parse_florida_rows(iter(self.rows if rows is None else rows), 'fixture', **kwargs)
        for r in out:
            r.pop('_fl_ids', None); r.pop('_fl_items', None)
        return out
    def test_county_scope_and_score_identity(self):
        coast = self.parse(counties=bf.COUNTIES)
        self.assertGreater(len(self.parse()), len(coast))
        self.assertEqual(len(coast), 1)
        d = dict(zip(self.header, self.rows[1])); r = coast[0]
        self.assertEqual(r['source_id'], 'fl_'+d['Inspection Number']+'_'+d['Visit Number'])
        self.assertEqual(r['risk_score'], 100-5*int(d['Number of High Priority Violations'])-2*int(d['Number of Intermediate Violations'])-int(d['Number of Basic Violations']))
        self.assertIsNone(r['latitude']); self.assertEqual(r['violations'], [])
        self.assertEqual(r['license_number'], d['License Number'])
        self.assertEqual(r['license_type'], d['License Type Code'])
        self.assertEqual(r['county'], d['County Name'])
        rows = [self.rows[0], self.rows[1].copy()]
        rows[1][self.header.index('County Name')] = 'Walton'
        rows[1][self.header.index('Location City')] = 'SANTA ROSA BEACH'
        self.assertEqual(self.parse(rows, counties=bf.COUNTIES)[0]['source_id'], r['source_id'])
    def test_bad_counts_fail_or_are_explicitly_quarantined(self):
        for value in ('', '-1', 'unknown', '0.5', '9'):
            with self.subTest(value=value):
                rows = [self.rows[0], self.rows[1].copy()]
                rows[1][self.header.index('Number of High Priority Violations')] = value
                with self.assertRaises(RuntimeError): self.parse(rows)
                rejected = []
                self.assertEqual(self.parse(rows, rejected=rejected), [])
                self.assertEqual(len(rejected), 1)
                self.assertEqual(rejected[0]['source_id'], self.parse(counties=bf.COUNTIES)[0]['source_id'])
    def test_empty_schema_and_short_rows_fail(self):
        for rows in ([], [['error page']], [self.rows[0], ['D6', '13', 'Bay', '2001']]):
            with self.assertRaises((ValueError, RuntimeError)): self.parse(rows)
    def test_window_and_limit(self):
        self.assertEqual(self.parse(since_date='2099-01-01'), [])
        self.assertEqual(len(self.parse(limit=1)), 1)
    def test_download_failure_never_returns_partial_state(self):
        response = mock.Mock(content=FIXTURE.read_bytes())
        with mock.patch.object(dp.requests, 'get', side_effect=[response] + [dp.requests.ConnectionError('down')] * dp.FL_DOWNLOAD_ATTEMPTS), \
             mock.patch.object(dp.time, 'sleep'):
            with self.assertRaisesRegex(RuntimeError, 'partial extract'):
                dp.fetch_florida(district_files=['6fdinspi.csv', '7fdinspi.csv'])
    def test_transient_download_recovers_without_duplicate_district_rows(self):
        response = mock.Mock(content=FIXTURE.read_bytes())
        with mock.patch.object(dp.requests, 'get', side_effect=[
                dp.requests.Timeout('temporary'), response]) as get, \
             mock.patch.object(dp.time, 'sleep') as sleep:
            records = dp.fetch_florida(district_files=['6fdinspi.csv'])
        self.assertEqual(records, self.parse())
        self.assertEqual(get.call_count, 2)
        sleep.assert_called_once_with(dp.FL_DOWNLOAD_BACKOFF)

    def test_permanent_http_and_tls_failures_do_not_retry(self):
        requests_response = mock.Mock(status_code=404)
        for failure in (dp.requests.HTTPError('not found', response=requests_response),
                        dp.requests.exceptions.SSLError('bad certificate')):
            with mock.patch.object(dp.requests, 'get', side_effect=failure) as get, \
                 mock.patch.object(dp.time, 'sleep') as sleep:
                with self.assertRaisesRegex(RuntimeError, 'partial extract'):
                    dp.fetch_florida(district_files=['6fdinspi.csv'])
            self.assertEqual(get.call_count, 1)
            sleep.assert_not_called()

    def test_retryable_http_status_recovers_and_deadline_stops_retries(self):
        response = mock.Mock(content=FIXTURE.read_bytes())
        failure = dp.requests.HTTPError('unavailable', response=mock.Mock(status_code=503))
        with mock.patch.object(dp.requests, 'get', side_effect=[failure, response]), \
             mock.patch.object(dp.time, 'sleep'):
            self.assertEqual(dp.fetch_florida(district_files=['6fdinspi.csv']), self.parse())
        with mock.patch.object(dp.requests, 'get', side_effect=dp.requests.Timeout('slow')) as get, \
             mock.patch.object(dp, '_past_deadline', return_value=True), \
             mock.patch.object(dp.time, 'sleep') as sleep:
            with self.assertRaisesRegex(RuntimeError, 'Timeout: slow'):
                dp.fetch_florida(district_files=['6fdinspi.csv'])
            self.assertEqual(get.call_count, 1)
            sleep.assert_not_called()

    def _extract(self, bad=True):
        rows = [self.rows[0], self.rows[1].copy(), self.rows[2].copy()]
        if bad:
            rows[1][self.header.index('Number of High Priority Violations')] = ''
        stream = io.StringIO()
        csv.writer(stream).writerows(rows)
        return mock.Mock(content=stream.getvalue().encode('latin-1'))

    def test_the_extract_is_read_as_utf8_and_an_older_one_as_latin1(self):
        # the state's file changed in July 2026: "Caf\u00e9" came in garbled and
        # was filed as a second restaurant
        for encoding in ('utf-8', 'utf-8-sig', 'latin-1'):
            self.assertEqual(dp._fl_text('BENTO CAF\u00c9,1 A ST'.encode(encoding)), 'BENTO CAF\u00c9,1 A ST', encoding)

    def test_unknown_current_counts_are_never_shipped_and_a_new_one_is_red(self):
        rejected = []
        freshness = {'groups': {}, 'sources': {}}
        with mock.patch.object(dp.requests, 'get', return_value=self._extract()), \
             mock.patch.object(dp, '_FRESHNESS', freshness), \
             mock.patch.dict(dp._FRESHNESS_HOLDS, {}, clear=True), \
             mock.patch.dict(dp._GROUP_NOTES, {}, clear=True), \
             mock.patch.dict(dp._GROUP_STATUS, {}, clear=True):
            records = dp.fetch_florida(district_files=['6fdinspi.csv'], rejected=rejected)
            self.assertEqual(len(records), 1)
            self.assertEqual(len(rejected), 1)
            # queued for a re-check, not a window hold
            self.assertNotIn('Florida DBPR', dp._FRESHNESS_HOLDS)
            self.assertEqual(freshness['sources']['Florida DBPR']['pending_rejected'],
                             {rejected[0]['source_id']: {'date': rejected[0]['inspection_date'],
                                                         'extract': '6fdinspi.csv'}})
            self.assertEqual(dp._GROUP_STATUS['Florida'][0], 'error')

    def test_a_known_bad_row_stays_queued_without_pinning_freshness_or_failing_every_run(self):
        # 2026-11: one row with blank counts held Florida at 2026-11-09 with
        # no give-up and turned every Sunday red.
        freshness = {'groups': {}, 'sources': {'Florida DBPR': {'group': 'Florida', 'latest': '2000-01-01'}}}
        with mock.patch.object(dp, '_FRESHNESS', freshness), \
             mock.patch.dict(dp._FRESHNESS_HOLDS, {}, clear=True), \
             mock.patch.dict(dp._GROUP_STATUS, {}, clear=True), \
             mock.patch.dict(dp._RUN_GROUPS, {}, clear=True), \
             mock.patch.dict(dp._GROUP_NOTES, {}, clear=True):
            statuses = []
            for _ in range(4):
                rejected = []
                with mock.patch.object(dp.requests, 'get', return_value=self._extract()):
                    records = dp.fetch_florida(district_files=['6fdinspi.csv'], rejected=rejected)
                dp._record_group('Florida', records)
                statuses.append(freshness['groups']['Florida']['last_run']['status'])
            source = freshness['sources']['Florida DBPR']
            self.assertEqual(statuses, ['error', 'ok', 'ok', 'ok'])
            self.assertIn('re-checked every run', freshness['groups']['Florida']['last_run']['detail'])
            self.assertNotIn('hold', source)
            self.assertEqual(source['latest'], max(r['inspection_date'] for r in records))
            bad_id = rejected[0]['source_id']
            bad_date = rejected[0]['inspection_date']
            self.assertIn(bad_id, source['pending_rejected'])
            # the state fixes the row: it ships even from before the window, and leaves the queue
            since = (datetime.strptime(bad_date, '%Y-%m-%d') + timedelta(days=1)).strftime('%Y-%m-%d')
            with mock.patch.object(dp.requests, 'get', return_value=self._extract(bad=False)):
                records = dp.fetch_florida(since_date=since, district_files=['6fdinspi.csv'], rejected=[])
            self.assertIn(bad_id, {r['source_id'] for r in records})
            self.assertNotIn('pending_rejected', source)

    def test_geocoding_reuses_exact_ids_and_deduplicates_addresses(self):
        original = self.parse(counties=bf.COUNTIES)[0]
        records = [dict(original), dict(original, name='New Name', address='20 Example St'),
                   dict(original, name='Another Name', address='20 Example St')]
        identity = dp.make_restaurant_id(original['name'], original['address'], original['city'])
        existing = [{'i': identity, 'lt': 30.2, 'ln': -85.8}]
        def locate(rows, nominatim_fallback_cap):
            self.assertEqual(len(rows), 1)
            self.assertEqual(nominatim_fallback_cap, 42)
            rows[0].update(latitude=30.3, longitude=-85.9)
        with mock.patch.object(dp, 'geocode_missing_coords', side_effect=locate):
            report = bf.geocode_candidates(records, existing, fallback_cap=42)
        self.assertEqual((records[0]['latitude'], records[0]['longitude']), (30.2, -85.8))
        self.assertEqual(records[1]['latitude'], records[2]['latitude'])
        self.assertEqual(report, {'reused_coordinate_inspections': 1,
                                 'geocoded_addresses_attempted': 1, 'unresolved_addresses': 0})

    def test_out_of_region_geocodes_stay_unpinned(self):
        record = self.parse(counties=bf.COUNTIES)[0]
        def locate(rows, nominatim_fallback_cap):
            rows[0].update(latitude=27.5, longitude=-82.5)
        with mock.patch.object(dp, 'geocode_missing_coords', side_effect=locate):
            report = bf.geocode_candidates([record])
        self.assertIsNone(record['latitude'])
        self.assertIsNone(record['longitude'])
        self.assertEqual(report['unresolved_addresses'], 1)

    def test_historical_sql_keeps_newer_live_state_and_is_idempotent(self):
        record = self.parse(counties=bf.COUNTIES)[0]
        newer = dict(record, inspection_date='2026-10-27', risk_score=77,
                     latitude=30.2, longitude=-85.8)
        historical = dict(record, inspection_date='2025-07-02', risk_score=100)
        database = sqlite3.connect(':memory:')
        with tempfile.TemporaryDirectory() as directory:
            path = str(Path(directory) / 'review.sql')
            dp.write_d1_sql([newer], path)
            database.executescript(Path(path).read_text())
            dp.write_d1_sql([historical], path)
            sql = Path(path).read_text()
            database.executescript(sql)
            database.executescript(sql)
        self.assertEqual(database.execute('SELECT inspection_date,risk_score,lat,lng FROM restaurants').fetchone(),
                         ('2026-10-27', 77, 30.2, -85.8))
        self.assertEqual(database.execute('SELECT COUNT(*) FROM inspections').fetchone()[0], 2)
        database.close()

    def test_sparse_workbook_cells_keep_positions(self):
        out = io.BytesIO()
        with zipfile.ZipFile(out, 'w') as book:
            book.writestr('xl/sharedStrings.xml', '<sst xmlns="'+bf.NS['m']+'"><si><t>District</t></si></sst>')
            book.writestr('xl/worksheets/sheet1.xml', '<worksheet xmlns="'+bf.NS['m']+'"><sheetData><row><c r="A1" t="s"><v>0</v></c><c r="R1"><v>4</v></c><c r="U1" t="inlineStr"><is><t>Basic</t></is></c></row></sheetData></worksheet>')
        row = list(bf.workbook_rows(out.getvalue()))[0]
        self.assertEqual(row[0], 'District'); self.assertEqual(row[15:18], ['', '', '4']); self.assertEqual(row[20], 'Basic')
    def test_deduplication_and_conflicting_inspections(self):
        record = self.parse(counties=bf.COUNTIES)[0]
        response = mock.Mock(content=b'workbook')
        for current, conflict in ((record, False), (dict(record, risk_score=1), True)):
            with mock.patch.object(dp.requests, 'get', return_value=response), mock.patch.object(bf, 'workbook_rows', return_value=iter(self.rows)), mock.patch.object(dp, 'fetch_florida', return_value=[current]):
                if conflict:
                    with self.assertRaisesRegex(ValueError, 'Conflicting'): bf.fetch_records()
                else: self.assertEqual(bf.fetch_records(), [record])

if __name__ == '__main__': unittest.main()
