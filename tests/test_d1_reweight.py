"""The D1 restaurant row is graded from every inspection D1 holds, not only
the ones a run read (write_d1_sql, _d1_reweight_sql). In SQLite, no network.

Until 2026-12-14 the row kept the blend of the run's own records: a weekly run
that read only the newest visit stored that visit's score as the weighted
score, and a backfill of older visits never changed the row."""
import json
import os
import random
import sqlite3
import sys
import tempfile
import unittest

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, os.path.dirname(HERE))

import dinescores_pipeline as dp  # noqa: E402

ROACHES = 'Live cockroaches observed in the kitchen.'
DEAD_ROACH = 'One dead cockroach observed on a glue trap.'


def insp(day, score, name='Grill', lines=(), url='', **extra):
    rec = {'name': name, 'address': '1 Main St', 'city': 'Orange', 'state': 'TX',
           'zip': '77630', 'latitude': 30.09, 'longitude': -93.76,
           'inspection_date': day, 'original_score': score, 'risk_score': score,
           'violations': [('pest_control', 'priority', t) for t in lines],
           'source': 'Test County', 'source_url': url, 'metro': '', 'source_id': f'{name}-{day}-{url}'}
    rec.update(extra)
    return rec


def exact_blend(scores):
    """60/30/10 of the newest three, exact, rounded half up (the SQL's)."""
    w = [6, 3, 1][:len(scores)]
    n, d = sum(s * k for s, k in zip(scores, w)), sum(w)
    return (2 * n + d) // (2 * d)


class ReweightTests(unittest.TestCase):
    def setUp(self):
        self.db = sqlite3.connect(':memory:')
        self.addCleanup(self.db.close)

    def run_sql(self, records):
        fd, path = tempfile.mkstemp(suffix='.sql')
        os.close(fd)
        self.addCleanup(os.remove, path)
        dp.write_d1_sql(records, path)
        with open(path) as f:
            self.db.executescript(f.read())

    def place(self, name='Grill'):
        rid = dp.make_restaurant_id(name, '1 Main St', 'Orange')
        return self.db.execute('SELECT inspection_date, risk_score, weighted_score, vetted_grade '
                               'FROM restaurants WHERE id = ?', (rid,)).fetchone()

    def test_a_weekly_run_that_reads_only_the_newest_visit_blends_the_stored_ones(self):
        self.run_sql([insp('2026-01-05', 95), insp('2026-06-01', 92)])
        self.assertEqual(self.place(), ('2026-06-01', 92, 93, 'A'))
        self.run_sql([insp('2026-11-02', 72)])
        # 72, 92, 95 -> 80.3: a B, not the 72 (a C) the run read alone
        self.assertEqual(self.place(), ('2026-11-02', 72, 80, 'B'))
        self.assertEqual(self.place()[2], dp._weighted_from_history([['', 72], ['', 92], ['', 95]]))

    def test_a_backfill_of_older_visits_reweights_the_row(self):
        self.run_sql([insp('2026-11-02', 72)])
        self.assertEqual(self.place(), ('2026-11-02', 72, 72, 'C'))
        self.run_sql([insp('2026-06-01', 92), insp('2026-01-05', 95)])
        self.assertEqual(self.place(), ('2026-11-02', 72, 80, 'B'))
        # and a fourth, older visit changes nothing: only the newest three count
        self.run_sql([insp('2025-06-01', 20)])
        self.assertEqual(self.place(), ('2026-11-02', 72, 80, 'B'))

    def test_the_newest_visit_under_70_is_an_f_whatever_the_blend(self):
        self.run_sql([insp('2026-01-05', 95), insp('2026-06-01', 95)])
        self.run_sql([insp('2026-11-02', 65)])
        self.assertEqual(self.place(), ('2026-11-02', 65, 77, 'F'))

    def test_a_blend_under_70_is_an_f(self):
        self.run_sql([insp('2026-01-05', 40), insp('2026-06-01', 40)])
        self.run_sql([insp('2026-11-02', 85)])
        self.assertEqual(self.place(), ('2026-11-02', 85, 67, 'F'))

    def test_the_newest_visits_text_f_holds_and_is_kept_by_a_later_backfill(self):
        self.run_sql([insp('2026-01-05', 95), insp('2026-06-01', 95)])
        self.run_sql([insp('2026-11-02', 92, lines=[ROACHES])])
        self.assertEqual(self.place(), ('2026-11-02', 92, 93, 'F'))
        self.run_sql([insp('2025-06-01', 100)])
        self.assertEqual(self.place()[3], 'F')

    def test_a_text_f_from_an_older_run_is_not_lifted_by_a_backfill(self):
        self.run_sql([insp('2026-11-02', 75, lines=[ROACHES])])
        self.assertEqual(self.place(), ('2026-11-02', 75, 75, 'F'))
        self.run_sql([insp('2026-06-01', 50)])          # 75, 50: 67
        self.run_sql([insp('2026-01-05', 100)])         # 75, 50, 100: 70
        self.assertEqual(self.place(), ('2026-11-02', 75, 70, 'F'))

    def test_a_c_cap_holds_over_a_good_blend(self):
        self.run_sql([insp('2026-01-05', 95), insp('2026-06-01', 95)])
        self.run_sql([insp('2026-11-02', 95, lines=[DEAD_ROACH])])
        self.assertEqual(self.place(), ('2026-11-02', 95, 95, 'C'))
        self.run_sql([insp('2025-06-01', 100)])          # a row this file did not write
        self.assertEqual(self.place(), ('2026-11-02', 95, 95, 'C'))

    def test_a_newer_clean_visit_lifts_an_f(self):
        self.run_sql([insp('2026-06-01', 92, lines=[ROACHES])])
        self.assertEqual(self.place()[3], 'F')
        self.run_sql([insp('2026-11-02', 96)])
        self.assertEqual(self.place(), ('2026-11-02', 96, 95, 'A'))

    def test_the_days_worst_report_is_the_newest_score(self):
        self.run_sql([insp('2026-06-01', 95)])
        self.run_sql([insp('2026-11-02', 85, url='https://example.org/a'),
                      insp('2026-11-02', 75, url='https://example.org/b')])
        # 75 (the worse report of the day), 95: 81.7
        self.assertEqual(self.place(), ('2026-11-02', 75, 82, 'B'))
        # a later run with only the better report changes nothing
        self.run_sql([insp('2026-11-02', 85, url='https://example.org/a')])
        self.assertEqual(self.place(), ('2026-11-02', 75, 82, 'B'))

    def test_a_row_whose_newest_stored_day_is_not_its_own_is_left_alone(self):
        self.run_sql([insp('2026-06-01', 72)])
        rid = dp.make_restaurant_id('Grill', '1 Main St', 'Orange')
        self.db.execute("INSERT INTO inspections (id, restaurant_id, inspection_date, risk_score) "
                        "VALUES ('stray', ?, '2026-12-01', 100)", (rid,))
        self.run_sql([insp('2026-01-05', 100)])
        self.assertEqual(self.place(), ('2026-06-01', 72, 72, 'C'))

    def test_inspections_with_no_score_do_not_count(self):
        self.run_sql([insp('2026-06-01', 90)])
        rid = dp.make_restaurant_id('Grill', '1 Main St', 'Orange')
        self.db.execute("INSERT INTO inspections (id, restaurant_id, inspection_date, risk_score) "
                        "VALUES ('unscored', ?, '2026-03-01', NULL)", (rid,))
        self.run_sql([insp('2026-11-02', 80)])
        self.assertEqual(self.place(), ('2026-11-02', 80, 83, 'B'))

    def test_only_moved_rows_are_written(self):
        self.run_sql([insp('2026-01-05', 95), insp('2026-06-01', 92)])
        fd, path = tempfile.mkstemp(suffix='.sql')
        os.close(fd)
        self.addCleanup(os.remove, path)
        dp.write_d1_sql([insp('2026-06-01', 92)], path)
        with open(path) as f:
            sql = f.read()
        stmt = [s for s in sql.split(';\n') if 'weighted_score = t.ws' in s]
        self.assertEqual(len(stmt), 1)
        self.db.executescript(sql.split(stmt[0])[0])     # everything before the re-weight
        before = self.db.total_changes
        self.db.execute(stmt[0])
        self.assertEqual(self.db.total_changes, before + 1)  # the run's 92 alone -> 93
        self.db.execute(stmt[0])
        self.assertEqual(self.db.total_changes, before + 1)  # nothing moves twice

    def test_statements_stay_under_d1s_limit(self):
        ids = [dp.make_restaurant_id(f'Place {n}', '1 Main St', 'Orange') for n in range(1200)]
        caps = {r: 'F' for r in ids}
        stmts = dp._d1_reweight_sql(ids, caps, '2026-12-14T00:00:00+00:00')
        self.assertEqual(len(stmts), 3)
        self.assertLess(max(len(s.encode()) for s in stmts), 100_000)

    def test_any_order_of_runs_ends_on_the_full_history_blend(self):
        """Visits two weeks apart, with no type, some of them labeled
        follow-ups: whatever the order of the runs, D1 ends on the grade
        data.js gives the whole history (mark_followups, history_grade)."""
        rnd = random.Random(20261214)
        days = [f'2026-{m:02d}-{d:02d}' for m in range(1, 13) for d in (3, 17)]
        types = ['', '', 'Routine', 'Follow-up', 'Re-inspection']
        for case in range(80):
            self.setUp()
            name = f'Place {case}'
            visits = {day: rnd.choice([55, 62, 68, 71, 75, 79, 80, 84, 88, 89, 90, 93, 97, 100])
                      for day in rnd.sample(days, rnd.randint(1, 6))}
            kinds = {day: rnd.choice(types) for day in visits}
            order = list(visits)
            rnd.shuffle(order)
            # The newest visit comes in the last run, as a weekly refresh
            # brings it: an F stored from an earlier state is never lifted by
            # a backfill of older visits alone (a stored F stays an F).
            order.remove(max(visits))
            order.append(max(visits))
            while order:                       # runs of one to three visits, any order
                batch = order[:rnd.randint(1, 3)]
                order = order[len(batch):]
                self.run_sql([insp(d, visits[d], name=name, inspection_type=kinds[d]) for d in batch])
            newest = sorted(visits, reverse=True)
            history = dp.mark_followups([[d, visits[d]] for d in newest],
                                        {d: dp.followup_type_class(kinds[d]) for d in newest}, 'Test County')
            ws, vg, _ = dp.history_grade(history)
            got = self.place(name)
            self.assertEqual(got[:2], (newest[0], visits[newest[0]]), (visits, kinds))
            self.assertEqual(got[3], vg, (visits, kinds, history))
            self.assertLessEqual(abs(got[2] - ws), 1, (visits, kinds, history))
            self.assertEqual(vg, dp.score_history_grade(history), 'the letter data.js gives')

if __name__ == '__main__':
    unittest.main()
