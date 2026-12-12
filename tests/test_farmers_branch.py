"""Tests for the Farmers Branch, TX fetcher (the city's public Power BI score
report). No network: requests.get answers the report's modelsAndExploration
reduced to its visuals' queries (tests/fixtures/farmers_branch/
exploration.json) and requests.post the querydata answer captured on
2026-12-12, verbatim (querydata.json: all 512 rows, routine visits,
follow-ups, complaint visits and three 'Scheduled' rows). The rows cover a
company filed with and without its DBA at one address (McDonald's), a
second permit '- BAR', a name re-spelled at one address (Guerro / Guerrero
Foods), an owner in brackets, caterers, a church, motel breakfast rooms, a
hospital and schools."""
import copy
import json
import logging
import os
import sys
import unittest
from collections import Counter
from datetime import datetime, timedelta
from unittest import mock

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
import dinescores_pipeline as dp  # noqa: E402

FIXTURES = os.path.join(os.path.dirname(os.path.abspath(__file__)), 'fixtures', 'farmers_branch')


def _load(name):
    with open(os.path.join(FIXTURES, name)) as fh:
        return json.load(fh)


class _Resp:
    def __init__(self, payload, status=200):
        self._payload = payload
        self.status_code = status
        self.text = json.dumps(payload)

    def json(self):
        return self._payload


def run_fetch(since=None, limit=None, exploration=None, answer=None, status=200, min_rows=None):
    exploration = exploration if exploration is not None else _load('exploration.json')
    answer = answer if answer is not None else _load('querydata.json')
    calls = []

    def fake_get(url, headers=None, timeout=None, **kw):
        calls.append(('GET', url, None, headers))
        return _Resp(exploration, status)

    def fake_post(url, data=None, headers=None, timeout=None, **kw):
        calls.append(('POST', url, json.loads(data), headers))
        return _Resp(answer, status)

    patches = [mock.patch.object(dp.requests, 'get', side_effect=fake_get),
               mock.patch.object(dp.requests, 'post', side_effect=fake_post),
               mock.patch.object(dp.time, 'sleep')]
    if min_rows is not None:
        patches.append(mock.patch.object(dp, 'FBR_MIN_ROWS', min_rows))
    for p in patches:
        p.start()
    try:
        records = dp.fetch_farmers_branch(since_date=since, limit=limit)
    finally:
        for p in patches:
            p.stop()
    return records, calls


def _by_name(records):
    out = {}
    for r in records:
        out.setdefault(r['name'], []).append(r)
    return out


def _grade(score):
    return 'A' if score >= 90 else 'B' if score >= 80 else 'C' if score >= 70 else 'F'


class FarmersBranchBase(unittest.TestCase):
    def setUp(self):
        self._saved = (dict(dp._GROUP_NOTES), dict(dp._GROUP_STATUS), dp._FETCH_DEADLINE, dp.log.level)
        dp._GROUP_NOTES.clear()
        dp._GROUP_STATUS.clear()
        dp._FETCH_DEADLINE = None
        dp.log.setLevel(logging.CRITICAL)

    def tearDown(self):
        notes, status, deadline, level = self._saved
        dp._GROUP_NOTES.clear()
        dp._GROUP_NOTES.update(notes)
        dp._GROUP_STATUS.clear()
        dp._GROUP_STATUS.update(status)
        dp._FETCH_DEADLINE = deadline
        dp.log.setLevel(level)


class DsrTest(unittest.TestCase):
    def test_the_capture_decodes_whole(self):
        rows = dp._pbi_dsr_rows(_load('querydata.json')['results'][0]['result']['data']['dsr'])
        self.assertEqual(len(rows), 512)
        self.assertTrue(all(len(r) == 7 for r in rows))
        self.assertEqual(rows[0][:3], ['11MAX INDOOR FUN PARK', '4355 LBJ FWY 120', 'IHLTH-011012-2026'])
        self.assertEqual(rows[0][4:], ['HLTH: Health Inspection', 'Passed', 89])
        # a row that repeats the name and address of the row before
        self.assertEqual(rows[2][:3], ['19 DEGREES SPORTS BAR & GRILL', '12700 N STEMMONS FWY',
                                       'IHLTH-015730-2026'])
        self.assertEqual(len({r[2] for r in rows}), 512)

    def test_repeat_null_and_literal_cells(self):
        dsr = {'DS': [{'IC': True, 'ValueDicts': {'D0': ['A', 'B']},
                       'PH': [{'DM0': [
                           {'S': [{'N': 'G0', 'DN': 'D0'}, {'N': 'G1'}, {'N': 'M0'}], 'C': [0, 'x', 5]},
                           {'C': [1, 6], 'R': 2},           # G1 repeats
                           {'C': ['C'], 'Ø': 4, 'R': 2},    # G0 a literal, G1 repeats, M0 null
                       ]}]}]}
        self.assertEqual(dp._pbi_dsr_rows(dsr), [['A', 'x', 5], ['B', 'x', 6], ['C', 'x', None]])

    def test_an_incomplete_answer_raises(self):
        for ds in ({'IC': False, 'PH': []}, {'IC': True, 'RT': [['x']], 'PH': []}):
            with self.assertRaises(ValueError):
                dp._pbi_dsr_rows({'DS': [ds]})


class FetchTest(FarmersBranchBase):
    @classmethod
    def setUpClass(cls):
        level = dp.log.level
        dp.log.setLevel(logging.CRITICAL)
        try:
            cls.records, cls.calls = run_fetch()
        finally:
            dp.log.setLevel(level)
        cls.by_name = _by_name(cls.records)

    def test_routine_inspections_ship_once(self):
        self.assertEqual(len(self.records), 451)
        self.assertEqual(len({r['source_id'] for r in self.records}), len(self.records))
        self.assertEqual(Counter(_grade(r['risk_score']) for r in self.records),
                         {'A': 268, 'B': 154, 'C': 26, 'F': 3})
        self.assertEqual(Counter(r['results'] for r in self.records),
                         {'Passed': 436, 'Re-inspection required (with fee)': 11,
                          'Re-inspection required': 2, 'Partial Pass': 2})
        self.assertEqual(min(r['inspection_date'] for r in self.records), '2025-02-12')
        self.assertEqual(max(r['inspection_date'] for r in self.records), '2026-12-10')

    def test_follow_ups_complaints_and_open_visits_never_ship(self):
        ids = {r['source_id'].split('_')[1] for r in self.records}
        for number in ('IHLTH-017508-2025',     # El Refran follow-up, 94
                       'ICOMP-016152-2025',     # Bankhead Brewing complaint visit
                       'IHLTH-012925-2025'):    # Cuquita's, 'Scheduled'
            self.assertNotIn(number, ids)
        self.assertNotIn('2025-08-05', [r['inspection_date'] for r in self.by_name["Cuquita's Restaurant"]])

    def test_record_shape(self):
        r = self.by_name['11Max Indoor Fun Park'][-1]
        self.assertEqual((r['address'], r['city'], r['state'], r['zip'], r['metro']),
                         ('4355 LBJ Fwy 120', 'Farmers Branch', 'TX', '', 'DFW'))
        self.assertEqual((r['inspection_date'], r['risk_score'], r['original_score']), ('2026-06-03', 89, 89))
        self.assertEqual(r['source_id'], 'fbr_IHLTH-011012-2026')
        self.assertEqual(r['source'], 'City of Farmers Branch Environmental Health')
        self.assertEqual(r['source_url'], dp.FBR_REPORT_URL)
        self.assertEqual((r['inspection_type'], r['violations'], r['total_violations']), ('Routine', [], 0))
        self.assertIsNone(r['latitude'])

    def test_the_status_ships_without_a_cap(self):
        low = [r for r in self.by_name['Plaza Del Sol'] if r['inspection_date'] == '2026-11-30'][0]
        self.assertEqual((low['risk_score'], low['results']), (68, 'Re-inspection required (with fee)'))
        dewey = [r for r in self.by_name["Dewey's Feedum & Howe"] if r['inspection_date'] == '2026-01-08'][0]
        self.assertEqual((dewey['risk_score'], dewey['results']), (100, 'Partial Pass'))

    def test_a_company_permit_takes_its_dba(self):
        mcd = self.by_name["McDonald's"]
        self.assertEqual({r['address'] for r in mcd}, {'13950 Midway Rd'})
        self.assertEqual(len(mcd), 3)
        self.assertNotIn('Arch Fellow', self.by_name)
        self.assertIn('The Chop Shop Kitchen', self.by_name)
        self.assertNotIn('Hightower S&J', self.by_name)

    def test_one_place_one_name(self):
        self.assertNotIn('19 Degrees Sports Bar & Grill - Bar', self.by_name)
        self.assertEqual(len(self.by_name['19 Degrees Sports Bar & Grill']), 3)
        self.assertNotIn('Guerrero Foods', self.by_name)
        self.assertEqual(len(self.by_name['Guerro Foods']), 7)
        self.assertNotIn('El Refran', self.by_name)
        self.assertEqual(len(self.by_name['El Refran Mexican Buffet']), 4)
        # a place's second permit inspected the same day: two reports, distinct ids
        days = Counter(r['inspection_date'] for r in self.by_name['19 Degrees Sports Bar & Grill'])
        self.assertEqual(days['2026-02-20'], 2)

    def test_names(self):
        for name in ('7-Eleven #613', '24 Seven Mart #5', "McDonald's #7362", '4801 LBJ Dallas',
                     "Marshall's BBQ & Catering", 'Perfect 85 Degrees C'):
            self.assertIn(name, self.by_name, name)
        for gone in ('Texas Catering', 'Azumma Catering', 'Mary Immaculate Church', 'Hampton Inn And Suites',
                     'Holiday Inn Express', 'Super 8', 'Comfort Inn And Suites Dallas Addison'):
            self.assertNotIn(gone, self.by_name, gone)

    def test_kitchens_ship_tagged(self):
        self.assertEqual({r.get('facility_kind') for r in self.by_name['Dallas Medical Center']}, {'hospital'})
        self.assertEqual({r.get('facility_kind') for r in self.by_name['Blair Elementary']}, {'school'})

    def test_the_query_asks_the_report_table(self):
        method, url, body, headers = self.calls[0]
        self.assertEqual(method, 'GET')
        self.assertIn('/86890843-38c7-4335-a326-a200e55a470e/modelsAndExploration', url)
        self.assertEqual(headers['X-PowerBI-ResourceKey'], dp.FBR_RESOURCE_KEY)
        method, url, body, headers = self.calls[1]
        self.assertEqual(method, 'POST')
        self.assertTrue(url.endswith('/querydata?synchronous=true'))
        self.assertEqual(body['modelId'], 1939046)
        q = body['queries'][0]
        self.assertEqual(q['ApplicationContext'], {
            'DatasetId': '80714264-dfdb-4749-8289-24e23cac146f',
            'Sources': [{'ReportId': '11dc3b72-73b9-48ab-88c2-22af8cdae561', 'VisualId': 'fca5af10a0530b0e2053'}]})
        cmd = q['Query']['Commands'][0]['SemanticQueryDataShapeCommand']
        self.assertEqual(cmd['Query']['From'][0]['Entity'], 'Public Health Scores')
        self.assertEqual(len(cmd['Query']['Select']), 7)
        self.assertEqual(cmd['Binding']['DataReduction']['Primary']['Window']['Count'], dp.FBR_WINDOW)
        self.assertEqual(len(self.calls), 2)


class WindowTest(FarmersBranchBase):
    def test_a_weekly_window_reaches_back_the_re_read_margin(self):
        today = datetime.now().strftime('%Y-%m-%d')
        records, _ = run_fetch(since=today)
        floor = (datetime.now() - timedelta(days=dp.FBR_REREAD_DAYS)).strftime('%Y-%m-%d')
        everything, _ = run_fetch()
        self.assertEqual(len(records), sum(1 for r in everything if r['inspection_date'] >= floor))
        self.assertTrue(all(r['inspection_date'] >= floor for r in records))

    def test_an_old_since_date_reads_from_it(self):
        records, _ = run_fetch(since='2026-06-01')
        everything, _ = run_fetch()
        self.assertEqual(len(records), sum(1 for r in everything if r['inspection_date'] >= '2026-06-01'))
        self.assertEqual(min(r['inspection_date'] for r in records), '2026-06-03')

    def test_limit_keeps_the_newest(self):
        records, _ = run_fetch(since='2020-01-01', limit=5)
        self.assertEqual(len(records), 5)
        self.assertEqual(records[-1]['inspection_date'], '2026-12-10')


class FailureTest(FarmersBranchBase):
    def test_a_short_table_raises(self):
        with self.assertRaisesRegex(RuntimeError, 'under'):
            run_fetch(min_rows=600)

    def test_a_report_without_the_table_raises(self):
        ex = _load('exploration.json')
        for sec in ex['exploration']['sections']:
            sec['visualContainers'] = [vc for vc in sec['visualContainers'] if 'tableEx' not in vc['config']]
        with self.assertRaisesRegex(RuntimeError, 'report changed'):
            run_fetch(exploration=ex)

    def test_a_refused_report_raises(self):
        with self.assertRaisesRegex(RuntimeError, 'did not answer'):
            run_fetch(status=403)

    def test_an_incomplete_answer_raises(self):
        answer = _load('querydata.json')
        answer['results'][0]['result']['data']['dsr']['DS'][0]['IC'] = False
        with self.assertRaisesRegex(RuntimeError, 'does not read'):
            run_fetch(answer=answer)

    def test_an_unknown_status_ships_nothing_and_turns_the_group_red(self):
        answer = _load('querydata.json')
        d4 = answer['results'][0]['result']['data']['dsr']['DS'][0]['ValueDicts']['D4']
        d4[d4.index('Partial Pass')] = 'Closed'
        records, _ = run_fetch(answer=copy.deepcopy(answer))
        self.assertEqual(len(records), 449)
        self.assertNotIn('Closed', {r['results'] for r in records})
        status, detail = dp._GROUP_STATUS[dp.FBR_GROUP]
        self.assertEqual(status, 'error')
        self.assertIn("'closed': 2", detail)


class WiringTest(unittest.TestCase):
    def test_dispatch_and_schedule(self):
        root = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
        with open(os.path.join(root, 'dinescores_pipeline.py')) as fh:
            src = fh.read()
        self.assertIn("(('farmersbranch',), FBR_GROUP, fetch_farmers_branch)", src)
        with open(os.path.join(root, '.github', 'workflows', 'refresh-data.yml')) as fh:
            wf = fh.read()
        self.assertRegex(wf, r'SUNDAY=.*\bfarmersbranch\b')


if __name__ == '__main__':
    unittest.main()
