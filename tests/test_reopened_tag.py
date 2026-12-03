"""The "Reopened" tag in data.js (`ro`): display only, never a grade."""
import json
import os
import tempfile
import unittest

import dinescores_pipeline as dp


def insp(day, score=61, **extra):
    rec = {'name': 'Grill', 'address': '1 Main St', 'city': 'Orange', 'state': 'TX',
           'zip': '77630', 'latitude': 30.09, 'longitude': -93.76,
           'inspection_date': day, 'original_score': score, 'risk_score': score,
           'violations': [], 'source': 'Orange County TX', 'source_url': '', 'metro': ''}
    rec.update(extra)
    return rec


def clearance(day):
    return insp(day, score=None, followup_status='cleared_to_reopen', risk_score=None)


class ReopenedTagTests(unittest.TestCase):
    def write(self, records, merge_from=None):
        fd, path = tempfile.mkstemp(suffix='.js')
        os.close(fd)
        self.addCleanup(os.remove, path)
        dp.write_data_js(records, path, merge_from=merge_from)
        text = open(path).read()
        return path, json.loads(text[text.index('['):text.rstrip().rindex(';')])

    def test_clearance_after_scored_visit_tags_without_regrading(self):
        _, out = self.write([insp('2026-11-10'), clearance('2026-11-16')])
        self.assertEqual(len(out), 1)
        self.assertEqual(out[0]['ro'], '2026-11-16')
        self.assertEqual(out[0]['d'], '2026-11-10')
        self.assertEqual(out[0]['vg'], 'F')

    def test_clearance_reaches_kept_record_and_newer_visit_clears_it(self):
        base, _ = self.write([insp('2026-11-10')])
        tagged, out = self.write([clearance('2026-11-16')], merge_from=base)
        self.assertEqual(out[0]['ro'], '2026-11-16')
        # kept across a run that does not see the clearance
        _, out = self.write([], merge_from=tagged)
        self.assertEqual(out[0]['ro'], '2026-11-16')
        # a scored visit after it supersedes the tag
        _, out = self.write([insp('2026-12-01', score=95)], merge_from=tagged)
        self.assertNotIn('ro', out[0])

    def test_older_clearance_is_not_a_tag(self):
        _, out = self.write([insp('2026-11-20'), clearance('2026-11-16')])
        self.assertNotIn('ro', out[0])


if __name__ == '__main__':
    unittest.main()


class CincinnatiOutOfBusinessTests(unittest.TestCase):
    def test_out_of_business_case_is_skipped(self):
        from unittest import mock

        def row(insp, status):
            return {'recordnum_insp': insp, 'business_name': 'HABANERO', 'address': '358 LUDLOW AV',
                    'city': 'CINCINNATI', 'postal_code': '45220', 'action_date': '2024-12-20T00:00:00.000',
                    'action_status': status, 'insp_type': 'ROUTINE',
                    'violation_description': '3.2(C)(8) - Protection from Contamination',
                    'violation_comments': 'Uncovered food.'}
        rows = [row('A-24IN1', 'Closed - Out of Business'), row('B-24IN1', 'Approved - Minor Violations')]
        with mock.patch.object(dp, '_socrata_fetch_pages', return_value=rows):
            out = dp.fetch_cincinnati(since_date='2024-01-01')
        self.assertEqual([r['source_id'] for r in out], ['cin_B-24IN1'])

    def test_late_posting_groups_reread_a_margin(self):
        self.assertGreaterEqual(dp.LATE_POSTING_REREAD_DAYS, 30)
        self.assertTrue({'Chicago', 'NYC', 'SF', 'Boston', 'Cincinnati'} | {'Montgomery County'} <= dp.LATE_POSTING_GROUPS)


class ArlingtonReopeningTests(unittest.TestCase):
    def rows(self):
        def row(oid, attempt, score, day, typ='Food Establishment Follow-Up'):
            return {'attributes': {'OBJECTID': oid, 'FacilityName': 'Gyro and wings ',
                                   'PropertyAddress': '3811 S COOPER ST  SUITE 2142',
                                   'Inspection': typ, 'Attempt': attempt,
                                   'InspectionScore': score, 'InspectionDateText': day},
                    'geometry': {'x': -97.13, 'y': 32.68}}
        return [row(1, 'Closed by COA', '76', '3/30/2026', 'Food Establishment Inspection'),
                row(2, 'Reopened by COA', ' ', '4/1/2026'),
                row(3, 'Non Scored Followup', ' ', '4/8/2026')]

    def fetch(self):
        from unittest import mock
        resp = mock.Mock()
        resp.json.return_value = {'features': self.rows()}
        resp.raise_for_status.return_value = None
        with mock.patch.object(dp.requests, 'get', return_value=resp), \
                mock.patch.object(dp.time, 'sleep'):
            return dp.fetch_arlington()

    def test_reopened_row_ships_ungraded_and_other_unscored_rows_do_not(self):
        out = self.fetch()
        self.assertEqual([(r['inspection_date'], r.get('followup_status')) for r in out],
                         [('2026-03-30', None), ('2026-04-01', 'cleared_to_reopen')])
        self.assertIsNone(out[1]['risk_score'])

    def test_d1_followup_row_keys_dataset_rows_by_date(self):
        out = self.fetch()
        rid = dp.make_restaurant_id(out[1]['name'], out[1]['address'], out[1]['city'])
        a = dp._d1_followup_row(rid, out[1])
        b = dp._d1_followup_row(rid, dict(out[1], inspection_date='2026-05-01'))
        self.assertIsNotNone(a)
        self.assertNotEqual(a.split(',')[0], b.split(',')[0])
        self.assertIsNone(dp._d1_followup_row(rid, dict(out[1], source_url='https://example.com/x')))
        self.assertIn('Arlington', dp.LATE_POSTING_GROUPS)
