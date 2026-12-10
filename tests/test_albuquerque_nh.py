"""Albuquerque NM (the city's EnerGov inspections through its Info Connect
site) and New Hampshire (DHHS Food Protection's Salesforce portal).
Fixtures captured 2026-12-07."""
import csv
import json
import os
import sys
import unittest
from unittest import mock

sys.path.insert(0, os.path.join(os.path.dirname(__file__), '..'))

import dinescores_pipeline as dp  # noqa: E402

FIX = os.path.join(os.path.dirname(__file__), 'fixtures')


def _abq_rows():
    with open(os.path.join(FIX, 'albuquerque', 'inspections_sample.csv'), encoding='utf-8') as f:
        return list(csv.DictReader(f))


def _nh(key):
    with open(os.path.join(FIX, 'new_hampshire', 'details.json'), encoding='utf-8') as f:
        return json.load(f)[key]


class AlbuquerqueTest(unittest.TestCase):

    def _by_name(self, name):
        return next(r for r in _abq_rows() if r['companyname'] == name)

    def test_scored_routine_inspection(self):
        rec, why = dp._abq_build(self._by_name('Starbucks Corporation'))
        self.assertIsNone(why)
        self.assertEqual(rec['name'], 'Starbucks Coffee #70457')      # the dba wins
        self.assertEqual((rec['state'], rec['inspection_date'], rec['risk_score']), ('NM', '2026-01-22', 100))
        self.assertEqual(rec['city'], 'Albuquerque')
        self.assertTrue(rec['latitude'] and rec['longitude'])
        self.assertEqual(rec['violations'], [])

    def test_verdicts_cap_the_score(self):
        conditional, _ = dp._abq_build(self._by_name('SUBWAY 48841'))
        self.assertLessEqual(conditional['risk_score'], 79)
        self.assertEqual(conditional['address'], '933 San Mateo Blvd Ne #103')
        closure, _ = dp._abq_build(self._by_name('WHICH WICH 219'))
        self.assertLessEqual(closure['risk_score'], 65)
        unsat, _ = dp._abq_build(self._by_name('SONIC DRIVE IN'))
        self.assertLessEqual(unsat['risk_score'], 65)
        row = dict(self._by_name('SONIC DRIVE IN'), violationscore='92')
        self.assertEqual(dp._abq_build(row)[0]['risk_score'], 65)      # the verdict wins over the score

    def test_not_shipped(self):
        for name, why in (('MAYBERRY SENIOR SERVICES LLC', 'not a finished inspection'),
                          ('THREE FOUNTAINS CASA LIMITED', 'not a routine food establishment inspection'),
                          ("SMITH'S FOOD & DRUG CNTRS INC", 'not a routine food establishment inspection')):
            self.assertEqual(dp._abq_build(self._by_name(name)), (None, why), name)
        child_care, _ = dp._abq_build(self._by_name('PRECIOUS MOMENTS CHILDCARE CTR'))   # ships since 2026-12-09
        self.assertEqual(dp.record_facility_kind(child_care), 'childcare')
        row = dict(self._by_name('SUBWAY 48841'), violationscore='')
        self.assertEqual(dp._abq_build(row), (None, 'no score'))

    def test_file_checks(self):
        class Resp:
            status_code = 200
            headers = {'content-type': 'text/csv; charset=utf-8'}

            def __init__(self, body):
                self.content = body.encode()
        with open(os.path.join(FIX, 'albuquerque', 'inspections_sample.csv'), encoding='utf-8') as f:
            body = f.read()
        with mock.patch.object(dp.requests, 'get', return_value=Resp(body)):
            with self.assertRaises(RuntimeError):                     # far too few rows
                dp._abq_rows()
        with mock.patch.object(dp, 'ABQ_MIN_ROWS', 1), \
                mock.patch.object(dp.requests, 'get', return_value=Resp(body)):
            self.assertEqual(len(dp._abq_rows()), 8)
        broken = body.replace('violationscore', 'score', 1)
        with mock.patch.object(dp, 'ABQ_MIN_ROWS', 1), \
                mock.patch.object(dp.requests, 'get', return_value=Resp(broken)):
            with self.assertRaises(RuntimeError):
                dp._abq_rows()

    def test_fetch_window(self):
        rows = [dict(r) for r in _abq_rows()]
        with mock.patch.object(dp, '_abq_rows', return_value=rows):
            recs = dp.fetch_albuquerque(since_date='2026-06-01')
        self.assertEqual(sorted(r['name'] for r in recs), ['Sonic Drive In', 'Which Wich 219'])


class NewHampshireTest(unittest.TestCase):

    def test_full_inspection_scored_on_priority_items(self):
        recs, skipped, unread = dp._nh_records(_nh('five'), '2025-12-01', '2026-12-07')
        self.assertEqual(unread, 0)
        self.assertEqual(len(recs), 1)                                 # the follow-up is not shipped
        rec = recs[0]
        self.assertEqual((rec['inspection_date'], rec['priority_violations'], rec['risk_score']),
                         ('2026-07-29', 5, 75))
        self.assertEqual(rec['state'], 'NH')
        texts = [v[2] for v in rec['violations']]
        self.assertIn('Sanitizer at the wrong concentration (Food Code 4-501.114)', texts)
        self.assertTrue(all(v[1] == 'priority' for v in rec['violations']))
        self.assertEqual(skipped['not a full inspection'], 1)

    def test_clean_visit_and_inactive_prefix(self):
        recs, _, _ = dp._nh_records(_nh('clean'), '2025-12-01', '2026-12-07')
        self.assertEqual(len(recs), 1)
        self.assertEqual(recs[0]['risk_score'], 100)
        self.assertEqual(recs[0]['name'], 'Punks Burgers And Wings')

    def test_future_dated_visit_skipped(self):
        recs, skipped, _ = dp._nh_records(_nh('future'), '2025-12-01', '2026-12-07')
        self.assertTrue(all(r['inspection_date'] <= '2026-12-07' for r in recs))
        self.assertEqual(skipped['dated after today (a typing slip)'], 1)

    def test_count_mismatch_is_unread(self):
        lic = json.loads(json.dumps(_nh('five')))
        for v in lic['visits']:
            if v['inspectionType'] == 'Full Inspection':
                v['numPriorityViolations'] = 6
        recs, _, unread = dp._nh_records(lic, '2025-12-01', '2026-12-07')
        self.assertEqual((recs, unread), ([], 1))

    def test_not_restaurants(self):
        _, skipped, _ = dp._nh_records(_nh('dfa'), '2025-12-01', '2026-12-07')
        self.assertEqual(skipped['not a restaurant by name'], 1)
        lic = dict(_nh('five'), state='X')
        self.assertEqual(dp._nh_records(lic, '2025-12-01', '2026-12-07')[1]['not in New Hampshire'], 1)

    def test_no_pest_or_sewage_words_in_titles(self):
        for title in dp.NH_SECTION_TITLES.values():
            self.assertFalse(dp.has_active_pest_or_sewage(title), title)

    def test_search_cap_raises(self):
        full = {'records': [{'id': str(i)} for i in range(dp.NH_PAGE_SIZE)]}
        with mock.patch.object(dp, '_nh_apex', return_value=full):
            with self.assertRaises(dp._NhError):
                dp._nh_search_prefix('0303')


if __name__ == '__main__':
    unittest.main()
