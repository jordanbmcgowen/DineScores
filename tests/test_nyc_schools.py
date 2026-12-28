"""Tests for the New York City school cafeteria fetcher (the Health
Department's "DOHMH School Cafeteria Inspections" file on
data.cityofnewyork.us: one row per cited item of an inspection, or one row
with no item for an inspection that cited nothing). No network: requests.get
is mocked with rows shaped like the live file's of 2026-12-28 (field names,
dates as 'YYYY-MM-DDT00:00:00.000', a null field left out of the row). The
finding texts are the code's standard sentences; every school name is made
up."""
import json
import logging
import os
import re
import sys
import unittest
from datetime import datetime
from unittest import mock

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
import dinescores_pipeline as dp  # noqa: E402
import jev_reader  # noqa: E402

COLD = 'Cold TCS food item held above 41 °F; smoked or processed fish held above 38 °F.'
FPC = 'Food Protection Certificate (FPC) not held by manager or supervisor of food operations.'
MICE = "Evidence of mice or live mice in establishment's food or non-food areas."
BACKFLOW = ('Anti-siphonage or back-flow prevention device not provided where required; equipment or floor '
            'not properly drained; sewage disposal system in disrepair or not functioning properly.')
LIGHT = ('Lighting fixture located over, by or within food storage, preparation, service or display '
         'facility, and facility where utensils and equipment are cleaned and stored, not shielded.')
SURFACE = ('Non-food contact surface or equipment made of unacceptable material, not kept clean, or not '
           'properly sealed, raised, spaced or movable to allow accessibility for cleaning on all sides.')
PUBLIC = 'FSE (Public School Cafeteria)'


def _row(entity, name, number, street, day, level=None, code=None, text=None, zip_code='11201',
         lat='40.69', lon='-73.99', site=PUBLIC, **extra):
    r = {'entityid': entity, 'schoolname': name, 'number': number, 'street': street, 'borough': 'Brooklyn',
         'inspectiondate': f'{day}T00:00:00.000', 'site_type': site,
         # the column the reader must never ask for
         'permittee': 'NOT TO BE READ'}
    if zip_code:
        r['zipcode'] = zip_code
    if lat is not None:
        r['latitude'], r['longitude'] = lat, lon
    if level is not None:
        r['level'] = level
    if code is not None:
        r['code'] = code
    if text is not None:
        r['violationdescription'] = text
    r.update(extra)
    return r


ROWS = [
    # an inspection that cited nothing: one row with no item
    _row('40000001', 'P.S. 999 EXAMPLE SCHOOL', '10', 'SAMPLE STREET', '2026-12-01'),
    # the same cafeteria earlier: a hazard, two critical items, a general and an administrative one;
    # one row twice
    _row('40000001', 'P.S. 999 EXAMPLE SCHOOL', '10', 'SAMPLE STREET', '2026-10-06', 'CH', '02G', COLD),
    _row('40000001', 'P.S. 999 EXAMPLE SCHOOL', '10', 'SAMPLE STREET', '2026-10-06', 'C', '04A', FPC),
    _row('40000001', 'P.S. 999 EXAMPLE SCHOOL', '10', 'SAMPLE STREET', '2026-10-06', 'C', '04L', MICE),
    _row('40000001', 'P.S. 999 EXAMPLE SCHOOL', '10', 'SAMPLE STREET', '2026-10-06', 'G', '10B', BACKFLOW),
    _row('40000001', 'P.S. 999 EXAMPLE SCHOOL', '10', 'SAMPLE STREET', '2026-10-06', 'AV', '28-03', LIGHT),
    _row('40000001', 'P.S. 999 EXAMPLE SCHOOL', '10', 'SAMPLE STREET', '2026-10-06', 'AV', '28-03', LIGHT),
    # a day with a no-item row beside a cited one: the cited line ships, once
    _row('50000002', 'SAMPLE ACADEMY CHARTER SCHOOL', '98-11', '44 AVENUE', '2026-11-12'),
    _row('50000002', 'SAMPLE ACADEMY CHARTER SCHOOL', '98-11', '44 AVENUE', '2026-11-12', 'G', '10F', SURFACE,
         site='FSE (Private School Cafeteria - Not-For-Profit)'),
    # a point of 0, 0, no ZIP, a level off the list
    _row('DM17970000000000001', 'EXAMPLE PRE-K CENTER', '5', 'MADE UP AVENUE', '2026-09-09', 'ZZ', '99X',
         'A sentence the code does not have yet, long enough to be a finding.', zip_code=None, lat='0.0', lon='0.0'),
    # a point outside the city
    _row('41000003', 'SAMPLE HIGH SCHOOL', '77', 'EXAMPLE BOULEVARD', '2026-08-20', lat='42.65', lon='-73.75'),
    # nothing ships: no street number, a blank name, a kitchen that stays out by name, an id with odd characters
    _row('41000004', 'EXAMPLE SCHOOL ANNEX', '', 'SAMPLE ROAD', '2026-08-21'),
    _row('41000005', '', '3', 'SAMPLE ROAD', '2026-08-21'),
    _row('41000006', 'SAMPLE JUVENILE DETENTION SCHOOL', '4', 'SAMPLE ROAD', '2026-08-21'),
    _row('41 000/07', 'EXAMPLE SCHOOL', '6', 'SAMPLE ROAD', '2026-08-21'),
    # an older visit, outside a weekly window
    _row('41000003', 'SAMPLE HIGH SCHOOL', '77', 'EXAMPLE BOULEVARD', '2025-03-03', 'C', '04L', MICE),
]


class _Resp:
    def __init__(self, payload, status=200):
        self._payload = payload
        self.status_code = status
        self.text = json.dumps(payload)

    def json(self):
        return self._payload

    def raise_for_status(self):
        if self.status_code >= 400:
            raise dp.requests.HTTPError(f'HTTP {self.status_code}')


def run_fetch(rows=ROWS, since=None, limit=None, whole=None, short_by=0, min_rows=5, today='2026-12-28',
              until=None, calls=None, status=200):
    def in_window(r, where):
        lo, hi = re.findall(r"'(\d{4}-\d{2}-\d{2})T", where)
        return lo <= r['inspectiondate'][:10] <= hi

    def fake_get(url, params=None, headers=None, timeout=None, **kw):
        params = dict(params or {})
        if calls is not None:
            calls.append((url, params, dict(headers or {})))
        assert url == dp.NYCS_URL
        if status != 200:
            return _Resp({'error': True}, status)
        select = params.get('$select', '')
        if select == 'count(*) as n':
            if '$where' not in params:
                return _Resp([{'n': str(len(rows) if whole is None else whole)}])
            return _Resp([{'n': str(sum(1 for r in rows if in_window(r, params['$where'])) + short_by)}])
        got = [r for r in rows if in_window(r, params['$where'])]
        got = [{k: v for k, v in r.items() if k in select.split(',')} for r in got]
        off = int(params.get('$offset', 0))
        return _Resp(got[off:off + int(params['$limit'])])

    class _Now(datetime):
        @classmethod
        def now(cls, tz=None):
            return datetime.fromisoformat(today + 'T12:00:00')

    env = {'BACKFILL_UNTIL_DATE': until} if until else {}
    with mock.patch.object(dp.requests, 'get', side_effect=fake_get), \
            mock.patch.object(dp, 'NYCS_MIN_ROWS', min_rows), \
            mock.patch.object(dp, 'datetime', _Now), \
            mock.patch.object(dp.time, 'sleep', lambda *_: None), \
            mock.patch.object(dp, '_note_source_lag', lambda *a, **k: None), \
            mock.patch.dict(os.environ, env):
        if not until:
            os.environ.pop('BACKFILL_UNTIL_DATE', None)
        return dp.fetch_nyc_schools(since_date=since, limit=limit)


class FetchTest(unittest.TestCase):
    def setUp(self):
        logging.disable(logging.CRITICAL)

    def tearDown(self):
        logging.disable(logging.NOTSET)

    def by_id(self, recs):
        return {r['source_id']: r for r in recs}

    def test_full_read(self):
        recs = run_fetch()
        by = self.by_id(recs)
        self.assertEqual(sorted(by), sorted([
            'nycsch_40000001_20261201', 'nycsch_40000001_20261006', 'nycsch_50000002_20261112',
            'nycsch_DM17970000000000001_20260909', 'nycsch_41000003_20260820', 'nycsch_41000003_20250303']))
        self.assertEqual([r['inspection_date'] for r in recs], sorted(r['inspection_date'] for r in recs))

        clean = by['nycsch_40000001_20261201']
        self.assertEqual(clean['name'], 'P.S. 999 Example School')
        self.assertEqual(clean['address'], '10 Sample Street')
        self.assertEqual((clean['city'], clean['state'], clean['zip']), ('New York', 'NY', '11201'))
        self.assertEqual((clean['latitude'], clean['longitude']), (40.69, -73.99))
        self.assertEqual((clean['risk_score'], clean['violations'], clean['total_violations']), (100, [], 0))
        self.assertIsNone(clean['original_score'])
        self.assertEqual((clean['results'], clean['inspection_type']), ('', 'Inspection'))
        self.assertEqual(clean['source'], 'NYC Health Department (school cafeterias)')
        self.assertEqual((clean['facility_kind'], clean['facility_type']), ('school', PUBLIC))
        self.assertEqual(dp.record_facility_kind(clean), 'school')
        self.assertEqual(clean['source_url'],
                         dp.NYCS_URL + '?entityid=40000001&inspectiondate=2026-12-01T00%3A00%3A00.000')

        cited = by['nycsch_40000001_20261006']
        tiers = {v[2]: v[1] for v in cited['violations']}
        self.assertEqual(len(cited['violations']), 5)                    # the repeated row once
        self.assertEqual(tiers[COLD], 'priority')                        # a hazard the words also call priority
        self.assertEqual(tiers[FPC], 'priority_foundation')
        self.assertEqual(tiers[MICE], 'priority_foundation')             # critical: never core
        self.assertEqual(tiers[BACKFLOW], 'core')                        # general, whatever the keyword says
        self.assertEqual(tiers[LIGHT], 'core')                           # administrative
        self.assertEqual(dp.classify_violation(BACKFLOW)[1], 'priority')  # the keyword reading the level overrides
        self.assertEqual((cited['priority_violations'], cited['priority_foundation_violations'],
                          cited['core_violations']), (1, 2, 2))
        self.assertEqual(cited['risk_score'], 100 - 5 - 2 - 2 - 1 - 1)
        # the pest rule reads the standard sentence as it does in the restaurant file
        self.assertEqual(dp.regex_text_cap('|||'.join(v[2] for v in cited['violations'])), 'F')

        mixed = by['nycsch_50000002_20261112']
        self.assertEqual([v[1:] for v in mixed['violations']], [['core', SURFACE]])
        self.assertEqual(mixed['address'], '98-11 44 Avenue')
        self.assertEqual(mixed['facility_type'], PUBLIC)                 # the day's first row names the place

        odd = by['nycsch_DM17970000000000001_20260909']
        self.assertEqual((odd['latitude'], odd['longitude'], odd['zip']), (None, None, ''))
        self.assertEqual([v[1] for v in odd['violations']], ['core'])    # a level off the list: general

        away = by['nycsch_41000003_20260820']
        self.assertEqual((away['latitude'], away['longitude']), (None, None))

    def test_permit_holder_never_requested(self):
        calls = []
        recs = run_fetch(calls=calls)
        self.assertTrue(calls)
        for url, params, headers in calls:
            self.assertIn('$select', params)                             # never the whole row
            self.assertNotIn('permittee', params['$select'])
            self.assertNotIn('*', params['$select'].replace('count(*)', ''))
            self.assertEqual(headers.get('User-Agent'), 'DineScores/1.0 (+https://dinescores.com)')
        self.assertNotIn('permittee', dp.NYCS_FIELDS)
        self.assertNotIn('NOT TO BE READ', json.dumps(recs))

    def test_weekly_window_reaches_back(self):
        calls = []
        recs = run_fetch(since='2026-12-20', calls=calls)
        where = [p['$where'] for _, p, _ in calls if '$where' in p][0]
        self.assertIn("inspectiondate >= '2026-10-29T00:00:00'", where)   # 60 days before 2026-12-28
        self.assertIn("inspectiondate <= '2026-12-28T23:59:59'", where)
        self.assertEqual(sorted(r['source_id'] for r in recs),
                         ['nycsch_40000001_20261201', 'nycsch_50000002_20261112'])

    def test_history_chunk_reads_exactly_its_days(self):
        calls = []
        recs = run_fetch(since='2025-03-01', until='2025-03-31', calls=calls)
        where = [p['$where'] for _, p, _ in calls if '$where' in p][0]
        self.assertIn("inspectiondate >= '2025-03-01T00:00:00'", where)
        self.assertIn("inspectiondate <= '2025-03-31T23:59:59'", where)
        self.assertEqual([r['source_id'] for r in recs], ['nycsch_41000003_20250303'])

    def test_never_before_the_history_start(self):
        calls = []
        run_fetch(since='2019-01-01', until='2024-01-31', calls=calls)
        where = [p['$where'] for _, p, _ in calls if '$where' in p][0]
        self.assertIn(f"inspectiondate >= '{dp.NYCS_HISTORY_START}T00:00:00'", where)

    def test_limit_keeps_the_newest(self):
        # a test run with a limit reads the last fourteen days
        recs = run_fetch(limit=1, today='2026-12-10')
        self.assertEqual([r['source_id'] for r in recs], ['nycsch_40000001_20261201'])
        self.assertEqual(len(run_fetch(since='2026-01-01', limit=2)), 2)

    def test_short_file_raises(self):
        with self.assertRaisesRegex(RuntimeError, 'only 3 rows'):
            run_fetch(whole=3)

    def test_partial_read_raises(self):
        with self.assertRaisesRegex(RuntimeError, 'not shipping a partial file'):
            run_fetch(short_by=2)

    def test_changed_file_raises(self):
        rows = [{'id': '1', 'inspectiondate': '2026-12-01T00:00:00.000', 'school': 'X'}]
        with self.assertRaisesRegex(RuntimeError, "lack the file's columns"):
            run_fetch(rows=rows, min_rows=1)

    def test_unreadable_file_raises(self):
        with self.assertRaisesRegex(RuntimeError, 'unreadable'):
            run_fetch(status=503)


class WiringTest(unittest.TestCase):
    def test_registry_and_weekly_list(self):
        root = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
        with open(os.path.join(root, 'dinescores_pipeline.py'), encoding='utf-8') as fh:
            src = fh.read()
        self.assertIn("(('nycschools', 'nycschoolcafeterias', 'nycs'), NYCS_GROUP, fetch_nyc_schools)", src)
        with open(os.path.join(root, '.github', 'workflows', 'refresh-data.yml'), encoding='utf-8') as fh:
            wf = fh.read()
        self.assertRegex(wf, r'SUNDAY="[^"\n]*\bnycschools\b')

    def test_findings_reader_policies(self):
        # the restaurant file's policy: the score follows the tiers, a critical line never drops to core
        self.assertEqual(jev_reader.score_policy(dp.NYCS_SOURCE), 'computed')
        self.assertEqual(jev_reader.tier_policy(dp.NYCS_SOURCE), 'bounded')
        self.assertEqual(jev_reader.bounded_tier('core', 'priority'), 'core')
        self.assertEqual(jev_reader.bounded_tier('priority_foundation', 'core'), 'priority_foundation')

    def test_levels(self):
        self.assertEqual(dp.NYCS_CRITICAL_LEVELS, {'C', 'CH', 'CP'})
        self.assertFalse(dp.NYCS_CRITICAL_LEVELS & dp.NYCS_OTHER_LEVELS)


if __name__ == '__main__':
    unittest.main()
