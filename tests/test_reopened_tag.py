"""Reopenings: an unscored clearance after a closure counts as an inspection,
a C, when the visit before it is an F (owner decisions 2026-12-10); after
anything else (a renovation, a new owner) it changes no grade. Either way it
keeps its "Reopened" tag (`ro`)."""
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
    def test_a_c_after_an_f_and_nothing_otherwise(self):
        self.assertEqual(dp.reopening_score([['2026-11-10', 61]]), 70)           # F -> C
        # a latest visit below 70 is the closure whatever the blend
        self.assertEqual(dp.reopening_score([['2026-11-10', 65], ['2026-06-01', 100], ['2026-01-01', 100]]), 70)
        # no closure on record (a renovation, a new owner, one we never saw): no grade
        self.assertIsNone(dp.reopening_score([]))
        self.assertIsNone(dp.reopening_score([['2026-11-10', 75], ['2026-01-01', 78]]))
        self.assertIsNone(dp.reopening_score([['2026-11-10', 85]]))
        self.assertIsNone(dp.reopening_score([['2026-11-10', 97]]))
        # a blend below 70 with a passing latest visit is not a closure either
        self.assertIsNone(dp.reopening_score([['2026-11-10', 72], ['2026-06-01', 40], ['2026-01-01', 30]]))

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
        # a routine visit after it: the reopening is one of the three blended
        # (a visit with no type this soon after would read as a follow-up)
        _, out = self.write([insp('2026-12-01', 95, inspection_type='Routine')], merge_from=again)
        rec = out[0]
        self.assertNotIn('ro', rec)
        self.assertEqual(rec['h'][:3], [['2026-12-01', 95], ['2026-11-16', 70, 'r'], ['2026-11-10', 61]])
        self.assertEqual((rec['ws'], rec['vg']), (round(0.6 * 95 + 0.3 * 70 + 0.1 * 61), 'B'))

    def test_older_clearance_is_history_not_the_latest(self):
        _, out = self.write([insp('2026-11-10', 61), insp('2026-11-20', 92, inspection_type='Routine'),
                             clearance('2026-11-16')])
        rec = out[0]
        self.assertNotIn('ro', rec)
        self.assertEqual(rec['d'], '2026-11-20')
        self.assertEqual(rec['h'], [['2026-11-20', 92], ['2026-11-16', 70, 'r'], ['2026-11-10', 61]])

    def test_same_day_reopening_follows_the_closure(self):
        _, out = self.write([insp('2026-01-05', 90), insp('2026-10-13', 65), clearance('2026-10-13')])
        rec = out[0]
        self.assertEqual(rec['h'], [['2026-10-13', 70, 'r'], ['2026-10-13', 65], ['2026-01-05', 90]])
        self.assertEqual((rec['vg'], rec['d']), ('C', '2026-10-13'))

    def test_reopening_with_no_closure_on_record_changes_nothing(self):
        _, out = self.write([insp('2026-06-23', 81), clearance('2026-11-05')])
        rec = out[0]
        self.assertEqual((rec['d'], rec['rs'], rec['vg'], rec['ro']), ('2026-06-23', 81, 'B', '2026-11-05'))
        self.assertEqual(rec['h'], [['2026-06-23', 81]])

    def test_counted_under_the_old_rule_is_taken_back(self):
        base, _ = self.write([insp('2026-06-23', 81)])
        with open(base) as f:
            text = f.read()
        old = text.replace('"d":"2026-06-23"', '"d":"2026-11-05","ro":"2026-11-05"', 1).replace(
            '"h":[["2026-06-23",81]]', '"h":[["2026-11-05",90,"r"],["2026-06-23",81]]', 1).replace(
            '"rs":81', '"rs":90', 1)
        self.assertIn('"r"]', old)
        with open(base, 'w') as f:
            f.write(old)
        _, out = self.write([], merge_from=base)
        rec = out[0]
        self.assertEqual((rec['d'], rec['rs'], rec['vg'], rec['ro']), ('2026-06-23', 81, 'B', '2026-11-05'))
        self.assertEqual(rec['h'], [['2026-06-23', 81]])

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
        # a newer scored visit takes over, blended with the reopening and the
        # closure D1 holds (95, 70, 60: 84), as data.js blends its history;
        # until 2026-12-14 the row kept the run's 95 alone, an A
        self.run_sql([insp('2026-11-01', 95)])
        self.assertEqual(self.place()[:4], ('2026-11-01', 95, 84, 'B'))

    def test_same_day_closure_and_reopening_in_one_new_place(self):
        self.run_sql([insp('2026-01-05', 90), insp('2026-10-13', 65), clearance('2026-10-13')])
        self.assertEqual(self.place()[:4], ('2026-10-13', 70, 71, 'C'))
        self.run_sql([insp('2026-10-13', 65), clearance('2026-10-13')])
        self.assertEqual(self.place()[:4], ('2026-10-13', 70, 71, 'C'))

    def test_no_closure_on_record_no_reopening_row(self):
        self.run_sql([insp('2026-01-05', 75), insp('2026-06-23', 74)])
        before = self.place()
        self.run_sql([clearance('2026-11-05')])
        self.assertEqual(self.place()[:4], before[:4])
        self.assertNotIn('Reopening', [t for _, _, t in self.history()])
        # a row an earlier rule stored is removed when the clearance is read again
        self.db.execute("INSERT INTO inspections (id, restaurant_id, inspection_date, risk_score, "
                        "inspection_type) VALUES (?, ?, '2026-11-05', 80, 'Reopening')",
                        (f"{dp.make_inspection_id(self.rid, '2026-11-05')}_reopen", self.rid))
        self.run_sql([clearance('2026-11-05')])
        self.assertNotIn('Reopening', [t for _, _, t in self.history()])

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

    def test_unscored_closure_ships_as_an_f_and_the_reopening_follows_it(self):
        # Dunkin / Baskin, 2026-11-05: closed and reopened on unscored
        # follow-ups the same day, after an 81. Skipped, the closure left the
        # reopening following a B (an A); shipped, it follows an F (a C).
        def row(oid, attempt, score, day, typ='Food Establishment Follow-Up'):
            return {'attributes': {'OBJECTID': oid, 'FacilityName': 'Dunkin / Baskin',
                                   'PropertyAddress': '5801  OFFICE PARK DR    ',
                                   'Inspection': typ, 'Attempt': attempt,
                                   'InspectionScore': score, 'InspectionDateText': day},
                    'geometry': {'x': -97.19, 'y': 32.67}}
        self.rows = lambda: [row(1, 'Pass with Followup', '81', '6/23/2026', 'Food Establishment Inspection'),
                             row(2, 'Non Scored Followup', '  ', '10/29/2026'),
                             row(3, 'Closed by COA', '  ', '11/5/2026'),
                             row(4, 'Reopened by COA', '  ', '11/5/2026')]
        out = self.fetch()
        self.assertEqual([(r['inspection_date'], r['risk_score'], r['original_score'], r.get('followup_status'))
                          for r in out],
                         [('2026-06-23', 81, 81, None), ('2026-11-05', dp.VERDICT_FAIL_RISK_CAP, None, None),
                          ('2026-11-05', None, None, 'cleared_to_reopen')])
        self.assertEqual(out[1]['results'], 'Closed by COA')
        scored = [[r['inspection_date'], r['risk_score']] for r in out if not r.get('followup_status')]
        h = dp.score_reopenings(scored, {'2026-11-05'})
        self.assertEqual(h[0], ['2026-11-05', 70, dp.REOPENING_FLAG])
        self.assertEqual(dp.reopening_grade(h)[1], 'C')
        # Keyed as the migration seed keys it, so a re-read updates that row.
        import importlib.util, os
        spec = importlib.util.spec_from_file_location(
            'arl_mig', os.path.join(os.path.dirname(__file__), '..', 'scripts', 'arlington_closures_migration.py'))
        mig = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(mig)
        rid = dp.make_restaurant_id(out[1]['name'], out[1]['address'], out[1]['city'])
        self.assertEqual(rid, '06d227ef5bc5ffea')
        self.assertEqual(dp._d1_report_identity(rid, out[1])[0],
                         dp._d1_report_identity(rid, mig.closure_record(rid, '2026-11-05'))[0])

    def test_zero_score_closure_is_an_unscored_closure(self):
        # Song Huong, 2026-09-15: the city wrote 0 on the closure (only
        # closures carry a 0 there; the lowest real score is 49).
        def row(oid, attempt, score, day, typ='Food Establishment Inspection'):
            return {'attributes': {'OBJECTID': oid, 'FacilityName': 'SONG HUONG RESTAURANT',
                                   'PropertyAddress': '703 E PIONEER PWY   ',
                                   'Inspection': typ, 'Attempt': attempt,
                                   'InspectionScore': score, 'InspectionDateText': day},
                    'geometry': {'x': -97.10, 'y': 32.69}}
        self.rows = lambda: [row(1, 'Pass without Followup', '84', '2/27/2026'),
                             row(2, 'Closed by COA', '0', '9/15/2026'),
                             row(3, 'Reopened by COA', ' ', '9/23/2026', 'Food Establishment Follow-Up'),
                             row(4, 'Pass without Followup', '0', '10/1/2026')]
        out = self.fetch()
        self.assertEqual([(r['inspection_date'], r['risk_score'], r['original_score'], r.get('followup_status'))
                          for r in out],
                         [('2026-02-27', 84, 84, None), ('2026-09-15', dp.VERDICT_FAIL_RISK_CAP, None, None),
                          ('2026-09-23', None, None, 'cleared_to_reopen'), ('2026-10-01', 0, 0, None)])

    def test_closures_migration_seed_regrades_and_is_idempotent(self):
        import importlib.util, os, sqlite3
        spec = importlib.util.spec_from_file_location(
            'arl_mig', os.path.join(os.path.dirname(__file__), '..', 'scripts', 'arlington_closures_migration.py'))
        mig = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(mig)
        db = sqlite3.connect(':memory:')
        db.executescript(dp.D1_SCHEMA_SQL)
        url = dp.ARLINGTON_SOURCE_URL
        # As D1 held two of the places on 2026-12-10 (A from the reopening).
        for rid, day in (('06d227ef5bc5ffea', '2026-11-05'), ('690d91288d702ae7', '2026-09-25')):
            db.execute("INSERT INTO restaurants (id,name,address,city,state,inspection_date,risk_score,"
                       "weighted_score,vetted_grade,inspection_count,source,source_url) "
                       "VALUES (?,'x','y','Arlington','TX',?,90,90,'A',2,'Arlington Open Data',?)", (rid, day, url))
        # Pearl's Cherokee: its newest visit a closure the city scored 0.
        db.execute("INSERT INTO restaurants (id,name,address,city,state,inspection_date,risk_score,"
                   "weighted_score,vetted_grade,inspection_count,source,source_url) "
                   "VALUES ('008db947e5255683','x','y','Arlington','TX','2026-10-30',0,0,'F',2,'Arlington Open Data',?)",
                   (url,))
        for row in (('008db947e5255683_20261030', '008db947e5255683', '2026-10-30', 0, 0, 'Food Establishment Inspection'),
                    ('008db947e5255683_20251021', '008db947e5255683', '2025-10-21', 92, 92, 'Food Establishment Inspection')):
            db.execute("INSERT INTO inspections (id,restaurant_id,inspection_date,risk_score,original_score,"
                       "inspection_type,results,violations,source_id,source_url) VALUES (?,?,?,?,?,?,?,'[]','',?)",
                       (*row, 'Closed by COA' if row[3] == 0 else 'Pass without Followup', url))
        for row in (('06d227ef5bc5ffea_20261105_reopen', '06d227ef5bc5ffea', '2026-11-05', 90, None, 'Reopening'),
                    ('06d227ef5bc5ffea_20260623', '06d227ef5bc5ffea', '2026-06-23', 81, 81, 'Food Establishment Inspection'),
                    ('690d91288d702ae7_20260925_reopen', '690d91288d702ae7', '2026-09-25', 90, None, 'Reopening'),
                    ('690d91288d702ae7_20260916', '690d91288d702ae7', '2026-09-16', 91, 91, 'Food Establishment Inspection'),
                    ('690d91288d702ae7_20251216', '690d91288d702ae7', '2025-12-16', 90, 90, 'Food Establishment Inspection')):
            db.execute("INSERT INTO inspections (id,restaurant_id,inspection_date,risk_score,original_score,"
                       "inspection_type,results,violations,source_id,source_url) VALUES (?,?,?,?,?,?,'','[]','',?)",
                       (*row, url))
        sql = mig.seed_sql('2026-12-10T00:00:00+00:00')
        db.executescript(sql)
        first = list(db.execute("SELECT id, risk_score, weighted_score, vetted_grade, inspection_count "
                                "FROM restaurants ORDER BY id"))
        self.assertEqual(first, [('008db947e5255683', 65, 74, 'F', 2),
                                 ('06d227ef5bc5ffea', 70, 70, 'C', 3), ('690d91288d702ae7', 70, 71, 'C', 4)])
        self.assertEqual(db.execute("SELECT risk_score, original_score FROM inspections "
                                    "WHERE id = '008db947e5255683_20261030'").fetchone(), (65, None))
        db.executescript(sql)
        self.assertEqual(list(db.execute("SELECT id, risk_score, weighted_score, vetted_grade, inspection_count "
                                         "FROM restaurants ORDER BY id")), first)
        self.assertEqual(db.execute("SELECT COUNT(*) FROM inspections WHERE results = 'Closed by COA'").fetchone()[0], 3)   # the other places are not in this copy

    def test_closure_the_city_says_was_not_a_hazard_changes_no_grade(self):
        # Cafe Bali, 2026-08-24: "closed" because nobody was on site for its
        # scheduled follow-up (the city's spokesperson, Star-Telegram
        # 2026-09-09). The closure ships nothing and the reopening after it
        # follows the 83, so it is the tag alone.
        def row(oid, attempt, score, day, typ='Food Establishment Follow-Up'):
            return {'attributes': {'OBJECTID': oid, 'FacilityName': 'CAFE BALI',
                                   'PropertyAddress': '2525 E ARKANSAS LN  SUITE 231',
                                   'Inspection': typ, 'Attempt': attempt,
                                   'InspectionScore': score, 'InspectionDateText': day},
                    'geometry': {'x': -97.07, 'y': 32.70}}
        self.rows = lambda: [row(1, 'Pass without Followup', '80', '4/23/2026', 'Food Establishment Inspection'),
                             row(2, 'Pass with Followup', '83', '8/13/2026', 'Food Establishment Inspection'),
                             row(3, 'Closed by COA', ' ', '8/24/2026'),
                             row(4, 'Reopened by COA', ' ', '8/24/2026')]
        out = self.fetch()
        self.assertEqual([(r['inspection_date'], r['risk_score'], r.get('followup_status')) for r in out],
                         [('2026-04-23', 80, None), ('2026-08-13', 83, None),
                          ('2026-08-24', None, 'cleared_to_reopen')])
        rid = dp.make_restaurant_id(out[0]['name'], out[0]['address'], out[0]['city'])
        self.assertIn((rid, '2026-08-24'), dp.ARLINGTON_NOT_HEALTH_CLOSURES)
        scored = [[r['inspection_date'], r['risk_score']] for r in out if not r.get('followup_status')]
        h = dp.score_reopenings(scored, {'2026-08-24'})
        self.assertFalse(any(dp._h_is_reopening(e) for e in h))
        # A scored closure on the list keeps its score, without the cap.
        self.rows = lambda: [row(1, 'Closed by COA', '83', '8/24/2026', 'Food Establishment Inspection')]
        self.assertEqual(self.fetch()[0]['risk_score'], 83)

    def test_not_health_closures_seed_regrades_and_is_idempotent(self):
        import importlib.util, os, sqlite3
        spec = importlib.util.spec_from_file_location(
            'arl_nh', os.path.join(os.path.dirname(__file__), '..', 'scripts', 'arlington_not_health_closures.py'))
        mig = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(mig)
        db = sqlite3.connect(':memory:')
        db.executescript(dp.D1_SCHEMA_SQL)
        url = dp.ARLINGTON_SOURCE_URL
        # As D1 held Cafe Bali on 2026-12-10, plus Pizza Hut, whose closure stands.
        for rid, day in (('529133399a985efc', '2026-08-24'), ('690d91288d702ae7', '2026-09-25')):
            db.execute("INSERT INTO restaurants (id,name,address,city,state,inspection_date,risk_score,"
                       "original_score,weighted_score,vetted_grade,inspection_count,source,source_url) "
                       "VALUES (?,'x','y','Arlington','TX',?,70,70,70,'C',4,'Arlington Open Data',?)",
                       (rid, day, url))
        rows = [('529133399a985efc_20260824_reopen', '529133399a985efc', '2026-08-24', 70, None,
                 dp.REOPENING_TYPE, dp.REOPENING_RESULT),
                ('529133399a985efc_20260824_1ce60a51e1e0b2079640', '529133399a985efc', '2026-08-24', 65, None,
                 'Food Establishment Follow-Up', 'Closed by COA'),
                ('529133399a985efc_20260813', '529133399a985efc', '2026-08-13', 83, 83,
                 'Food Establishment Inspection', 'Pass with Followup'),
                ('529133399a985efc_20260423', '529133399a985efc', '2026-04-23', 80, 80,
                 'Food Establishment Inspection', 'Pass without Followup'),
                ('690d91288d702ae7_20260925_reopen', '690d91288d702ae7', '2026-09-25', 70, None,
                 dp.REOPENING_TYPE, dp.REOPENING_RESULT),
                ('690d91288d702ae7_20260924_x', '690d91288d702ae7', '2026-09-24', 65, None,
                 'Food Establishment Follow-Up', 'Closed by COA')]
        for r in rows:
            db.execute("INSERT INTO inspections (id,restaurant_id,inspection_date,risk_score,original_score,"
                       "inspection_type,results,violations,source_id,source_url) VALUES (?,?,?,?,?,?,?,'[]','',?)",
                       (*r, url))
        sql = mig.seed_sql('2026-12-10T19:00:00+00:00')
        db.executescript(sql)
        first = list(db.execute("SELECT id, inspection_date, risk_score, original_score, weighted_score, "
                                "vetted_grade, inspection_count FROM restaurants ORDER BY id"))
        self.assertEqual(first, [('529133399a985efc', '2026-08-13', 83, 83, 82, 'B', 2),
                                 ('690d91288d702ae7', '2026-09-25', 70, 70, 70, 'C', 4)])
        self.assertEqual(db.execute("SELECT COUNT(*) FROM inspections WHERE restaurant_id = '529133399a985efc' "
                                    "AND inspection_date = '2026-08-24'").fetchone()[0], 0)
        db.executescript(sql)
        self.assertEqual(list(db.execute("SELECT id, inspection_date, risk_score, original_score, weighted_score, "
                                         "vetted_grade, inspection_count FROM restaurants ORDER BY id")), first)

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
