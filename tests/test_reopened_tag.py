"""Reopenings: an unscored clearance after a closure counts as an inspection,
one letter above the grade before it (owner decision 2026-12-10), and keeps
its "Reopened" tag (`ro`)."""
import json
import os
import sqlite3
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


def clearance(day, url='https://example.org/reopen'):
    return insp(day, score=None, followup_status='cleared_to_reopen', risk_score=None, source_url=url)


class ReopeningScoreTests(unittest.TestCase):
    def test_one_letter_up_from_the_grade_before(self):
        self.assertEqual(dp.reopening_score([['2026-11-10', 61]]), 70)           # F -> C
        self.assertEqual(dp.reopening_score([]), 70)                             # after a closure we never saw
        self.assertEqual(dp.reopening_score([['2026-11-10', 75], ['2026-01-01', 78]]), 80)  # C -> B
        self.assertEqual(dp.reopening_score([['2026-11-10', 85]]), 90)           # B -> A
        self.assertEqual(dp.reopening_score([['2026-11-10', 97]]), 90)           # an A stays an A
        # a latest visit below 70 is an F whatever the blend
        self.assertEqual(dp.reopening_score([['2026-11-10', 65], ['2026-06-01', 100], ['2026-01-01', 100]]), 70)

    def test_grade_while_newest_is_the_letter_held_in_its_band(self):
        self.assertEqual(dp.reopening_grade([['2026-11-16', 70, 'r'], ['2026-11-10', 40], ['2026-01-01', 90]]),
                         (70, 'C'))
        self.assertEqual(dp.reopening_grade([['2026-11-16', 90, 'r'], ['2026-11-10', 70], ['2026-01-01', 10]]),
                         (90, 'A'))


class ReopenedDataJsTests(unittest.TestCase):
    def write(self, records, merge_from=None):
        fd, path = tempfile.mkstemp(suffix='.js')
        os.close(fd)
        self.addCleanup(os.remove, path)
        dp.write_data_js(records, path, merge_from=merge_from)
        text = open(path).read()
        return path, json.loads(text[text.index('['):text.rstrip().rindex(';')])

    def test_clearance_after_an_f_counts_as_a_c(self):
        _, out = self.write([insp('2026-11-10', violations=[('pests', 'priority', 'Live roaches in the kitchen')]),
                             clearance('2026-11-16')])
        self.assertEqual(len(out), 1)
        rec = out[0]
        self.assertEqual(rec['ro'], '2026-11-16')                 # the tag still says when
        self.assertEqual((rec['d'], rec['rs'], rec['vg'], rec['ws']), ('2026-11-16', 70, 'C', 70))
        self.assertEqual(rec['h'], [['2026-11-16', 70, 'r'], ['2026-11-10', 61]])
        self.assertEqual((rec['inf'], rec['vs']), ([], []))
        self.assertIsNone(rec['os'])
        self.assertEqual(rec['url'], 'https://example.org/reopen')

    def test_kept_across_runs_and_counts_in_the_next_blend(self):
        base, _ = self.write([insp('2026-06-01', 88), insp('2026-11-10', 61)])
        tagged, out = self.write([clearance('2026-11-16')], merge_from=base)
        self.assertEqual((out[0]['vg'], out[0]['ro']), ('C', '2026-11-16'))
        # a run that does not see the clearance keeps it, unchanged (no second bump)
        again, out = self.write([], merge_from=tagged)
        self.assertEqual((out[0]['vg'], out[0]['rs'], out[0]['h'][0]), ('C', 70, ['2026-11-16', 70, 'r']))
        # the same clearance read again scores the same
        _, out = self.write([clearance('2026-11-16'), insp('2026-11-10', 61)], merge_from=again)
        self.assertEqual(out[0]['h'][:2], [['2026-11-16', 70, 'r'], ['2026-11-10', 61]])
        self.assertEqual(out[0]['vg'], 'C')
        # a scored visit after it: the reopening is one of the three blended
        _, out = self.write([insp('2026-12-01', 95)], merge_from=again)
        rec = out[0]
        self.assertNotIn('ro', rec)
        self.assertEqual(rec['h'][:3], [['2026-12-01', 95], ['2026-11-16', 70, 'r'], ['2026-11-10', 61]])
        self.assertEqual((rec['ws'], rec['vg']), (round(0.6 * 95 + 0.3 * 70 + 0.1 * 61), 'B'))

    def test_older_clearance_is_history_not_the_latest(self):
        _, out = self.write([insp('2026-11-10', 61), insp('2026-11-20', 92), clearance('2026-11-16')])
        rec = out[0]
        self.assertNotIn('ro', rec)
        self.assertEqual(rec['d'], '2026-11-20')
        self.assertEqual(rec['h'], [['2026-11-20', 92], ['2026-11-16', 70, 'r'], ['2026-11-10', 61]])

    def test_same_day_reopening_follows_the_closure(self):
        _, out = self.write([insp('2026-01-05', 90), insp('2026-10-13', 65), clearance('2026-10-13')])
        rec = out[0]
        self.assertEqual(rec['h'], [['2026-10-13', 70, 'r'], ['2026-10-13', 65], ['2026-01-05', 90]])
        self.assertEqual((rec['vg'], rec['d']), ('C', '2026-10-13'))

    def test_b_before_becomes_an_a(self):
        _, out = self.write([insp('2026-06-23', 81), clearance('2026-11-05')])
        self.assertEqual((out[0]['rs'], out[0]['vg']), (90, 'A'))

    def test_record_tagged_before_the_rule_is_counted(self):
        base, _ = self.write([insp('2026-11-10', 61)])
        with open(base) as f:
            text = f.read()
        with open(base, 'w') as f:
            f.write(text.replace('"d":"2026-11-10"', '"d":"2026-11-10","ro":"2026-11-16"', 1))
        _, out = self.write([], merge_from=base)
        self.assertEqual((out[0]['d'], out[0]['vg'], out[0]['ro']), ('2026-11-16', 'C', '2026-11-16'))


class ReopenedD1Tests(unittest.TestCase):
    """The SQL rule over everything D1 holds, in SQLite."""

    def setUp(self):
        self.db = sqlite3.connect(':memory:')
        self.addCleanup(self.db.close)
        self.rid = dp.make_restaurant_id('Grill', '1 Main St', 'Orange')

    def run_sql(self, records):
        fd, path = tempfile.mkstemp(suffix='.sql')
        os.close(fd)
        self.addCleanup(os.remove, path)
        dp.write_d1_sql(records, path)
        with open(path) as f:
            self.db.executescript(f.read())

    def place(self):
        return self.db.execute('SELECT inspection_date, risk_score, weighted_score, vetted_grade, '
                               'inspection_count, summaries, original_score FROM restaurants WHERE id = ?',
                               (self.rid,)).fetchone()

    def history(self):
        return self.db.execute('SELECT inspection_date, risk_score, inspection_type FROM inspections '
                               'WHERE restaurant_id = ? ORDER BY inspection_date DESC, inspection_type',
                               (self.rid,)).fetchall()

    def test_reopening_in_a_later_run_reads_the_stored_closure(self):
        self.run_sql([insp('2026-01-05', 90), insp('2026-06-01', 88)])
        self.run_sql([insp('2026-09-09', 60)])
        self.assertEqual(self.place()[3], 'F')
        self.run_sql([clearance('2026-09-11')])
        self.assertEqual(self.place(), ('2026-09-11', 70, 70, 'C', 4, '[]', None))
        self.assertEqual(self.history()[0], ('2026-09-11', 70, 'Reopening'))
        # read again with the closure: nothing moves, no second bump
        self.run_sql([insp('2026-09-09', 60), clearance('2026-09-11')])
        self.assertEqual(self.place(), ('2026-09-11', 70, 70, 'C', 4, '[]', None))
        # a newer scored visit takes over
        self.run_sql([insp('2026-11-01', 95)])
        self.assertEqual(self.place()[:2], ('2026-11-01', 95))
        self.assertEqual(self.place()[3], 'A')

    def test_same_day_closure_and_reopening_in_one_new_place(self):
        self.run_sql([insp('2026-01-05', 90), insp('2026-10-13', 65), clearance('2026-10-13')])
        self.assertEqual(self.place()[:4], ('2026-10-13', 70, 71, 'C'))
        self.run_sql([insp('2026-10-13', 65), clearance('2026-10-13')])
        self.assertEqual(self.place()[:4], ('2026-10-13', 70, 71, 'C'))

    def test_c_before_becomes_a_b(self):
        self.run_sql([insp('2026-01-05', 75), insp('2026-06-23', 74)])
        self.run_sql([clearance('2026-11-05')])
        self.assertEqual(self.place()[:4], ('2026-11-05', 80, 80, 'B'))

    def test_no_place_no_row(self):
        self.run_sql([clearance('2026-11-05')])
        self.assertIsNone(self.place())
        self.assertEqual(self.history(), [])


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

    def test_reopened_row_ships_as_a_reopening_and_other_unscored_rows_do_not(self):
        out = self.fetch()
        self.assertEqual([(r['inspection_date'], r.get('followup_status')) for r in out],
                         [('2026-03-30', None), ('2026-04-01', 'cleared_to_reopen')])
        self.assertIsNone(out[1]['risk_score'])

    def test_closure_is_capped_like_every_agency_verdict(self):
        out = self.fetch()
        self.assertEqual((out[0]['original_score'], out[0]['risk_score']), (76, dp.VERDICT_FAIL_RISK_CAP))
        self.assertTrue(dp.ARLINGTON_VERDICT_F_RE.match('Fail'))
        self.assertFalse(dp.ARLINGTON_VERDICT_F_RE.match('Pass with Followup'))

    def test_d1_followup_row_keys_dataset_rows_by_date(self):
        out = self.fetch()
        rid = dp.make_restaurant_id(out[1]['name'], out[1]['address'], out[1]['city'])
        a = dp._d1_followup_row(rid, out[1])
        b = dp._d1_followup_row(rid, dict(out[1], inspection_date='2026-05-01'))
        self.assertIsNotNone(a)
        self.assertNotEqual(a.split(',')[0], b.split(',')[0])
        self.assertIsNone(dp._d1_followup_row(rid, dict(out[1], source_url='https://example.com/x')))
        self.assertIn('Arlington', dp.LATE_POSTING_GROUPS)


class CorrectedFollowupTests(unittest.TestCase):
    """Michigan follow-ups whose every line says corrected: the "Corrected"
    tag (`fx`), never a grade (owner decision 2026-12-03)."""

    ROW = {'HeaderID': '9001', 'Name': 'DULLA SPOT', 'Address': '1 MAIN ST', 'City': 'DEARBORN',
           'ZipCode': '48126', 'IncidentDate': '2026-11-24 00:00:00', 'County': '33',
           'IncidentType': 'Follow-up', 'Latitude': '42.3', 'Longitude': '-83.2'}

    def line(self, words, field='Comments'):
        return {'Violation': '4-501.114', 'PfcFlag': 'P', 'ViolationCategory': '4-501.114 - Sanitizer',
                field: words}

    def test_corrected_lines(self):
        ok = [self.line('Chlorine test kit was observed in facility. VIOLATION CORRECTED.'),
              self.line('Corrected: backflow devices installed.'),
              self.line('FOLLOW UP SITE VISIT 11/17/26: MOP SINK NOW CAULKED. ITEM CORRECTED.')]
        self.assertTrue(dp._mi_all_corrected(ok))
        for bad in ('Item not corrected at follow up.', 'Violation NOT CORRECTED.',
                    'Must be corrected by 12/1.', 'Partially corrected; cooler still at 50F.',
                    'Measured 0ppm chlorine at the dish machine.', 'Uncorrected.'):
            self.assertFalse(dp._mi_all_corrected(ok + [self.line(bad)]), bad)
        self.assertFalse(dp._mi_all_corrected([]))          # a follow-up listing nothing proves nothing

    def test_followup_record_is_ungraded_and_tags_the_place(self):
        self.assertTrue(dp._mi_followup_ships(self.ROW))
        self.assertFalse(dp._mi_followup_ships(dict(self.ROW, IncidentType='Routine')))
        rec = dp._mi_followup_record(self.ROW, [self.line('Violation Corrected.')], 33)
        self.assertEqual(rec['followup_status'], 'violations_corrected')
        self.assertIsNone(rec['risk_score'])
        self.assertIsNone(dp._mi_followup_record(self.ROW, [self.line('Still no sanitizer.')], 33))
        routine = dp._mi_record(dict(self.ROW, IncidentType='Routine', HeaderID='9000',
                                     IncidentDate='2026-11-10 00:00:00'),
                                [self.line('Measured 0ppm chlorine.')] * 7, 33)[0]
        fd, path = tempfile.mkstemp(suffix='.js')
        os.close(fd)
        self.addCleanup(os.remove, path)
        dp.write_data_js([routine, rec], path)
        text = open(path).read()
        out = json.loads(text[text.index('['):text.rstrip().rindex(';')])
        self.assertEqual(len(out), 1)
        self.assertEqual(out[0]['fx'], '2026-11-24')
        self.assertNotIn('ro', out[0])
        self.assertEqual(out[0]['d'], '2026-11-10')
        self.assertEqual(out[0]['vg'], 'F')                 # 100 - 35 = 65: the grade stands
        rid = dp.make_restaurant_id(rec['name'], rec['address'], rec['city'])
        row = dp._d1_followup_row(rid, rec)
        self.assertIn("'violations_corrected'", row)
        self.assertIn("'https://swordsolutions.com/inspections/'", row)
        self.assertIn("'violations_corrected'", dp.D1_FOLLOWUP_SCHEMA_SQL)


class LakeCorrectedFollowupTests(unittest.TestCase):
    def test_lake_report_url_is_an_official_followup_link(self):
        rec = insp('2026-11-20', score=None, risk_score=None, followup_status='violations_corrected',
                   source_url=dp.LAKE_REPORT_URL.format(123456))
        row = dp._d1_followup_row('ab' * 8, rec)
        self.assertIsNotNone(row)
        self.assertIsNone(dp._d1_followup_row('ab' * 8, dict(rec, source_url=dp.LAKE_REPORT_URL.format('1 OR 1'))))
        self.assertTrue(dp.LAKE_FOLLOWUP_RE.search('Follow-up'))
        self.assertTrue(dp.LAKE_FOLLOWUP_RE.search('Re-Inspection'))
        self.assertFalse(dp.LAKE_FOLLOWUP_RE.search('Routine'))
