"""recent_lows, the closures pages' table of recent C and F visits
(write_d1_sql, _d1_recent_lows_sql). In SQLite, no network."""
import os
import sqlite3
import sys
import tempfile
import unittest
from datetime import date, timedelta

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, os.path.dirname(HERE))

import dinescores_pipeline as dp  # noqa: E402


def ago(days):
    return (date.today() - timedelta(days=days)).isoformat()


def insp(day, score, name='Grill', lines=(), city='Orange', **extra):
    rec = {'name': name, 'address': '1 Main St', 'city': city, 'state': 'TX',
           'zip': '77630', 'latitude': 30.09, 'longitude': -93.76,
           'inspection_date': day, 'original_score': score, 'risk_score': score,
           'violations': [('pest_control', 'priority', t) for t in lines],
           'source': 'Test County', 'source_url': '', 'metro': '',
           'source_id': f'{name}-{day}'}
    rec.update(extra)
    return rec


class RecentLowsTests(unittest.TestCase):
    def setUp(self):
        self.db = sqlite3.connect(':memory:')
        self.addCleanup(self.db.close)

    def run_sql(self, records):
        fd, path = tempfile.mkstemp(suffix='.sql')
        os.close(fd)
        self.addCleanup(os.remove, path)
        dp.write_d1_sql(records, path)
        with open(path) as f:
            sql = f.read()
        self.db.executescript(sql)
        return sql

    def lows(self):
        return sorted(self.db.execute(
            'SELECT r.name, l.inspection_date, l.city, l.state FROM recent_lows l '
            'JOIN restaurants r ON r.id = l.restaurant_id').fetchall())

    def test_c_and_f_visits_of_the_window_are_listed_by_town(self):
        self.run_sql([insp(ago(3), 65, name='Grill'), insp(ago(4), 75, name='Cafe'),
                      insp(ago(5), 95, name='Diner'), insp(ago(6), 80, name='Deli')])
        self.assertEqual(self.lows(), [('Cafe', ago(4), 'Orange', 'TX'), ('Grill', ago(3), 'Orange', 'TX')])

    def test_old_visits_stay_out_and_the_window_is_pruned(self):
        self.run_sql([insp(ago(100), 50, name='Old'), insp(ago(10), 50, name='New')])
        self.assertEqual([r[0] for r in self.lows()], ['New'])
        # a row the window has left is dropped by the next file
        self.db.execute("UPDATE recent_lows SET inspection_date = ?", (ago(90),))
        self.run_sql([insp(ago(1), 95, name='Other')])
        self.assertEqual(self.lows(), [])

    def test_the_newest_visit_capped_by_the_text_rule_is_listed(self):
        # a 92 with live roaches is an F (the record's text cap): a low visit
        self.run_sql([insp(ago(5), 92, name='Roach', lines=['Live cockroaches observed on the prep table.'])])
        grade = self.db.execute('SELECT vetted_grade FROM restaurants').fetchone()[0]
        self.assertEqual(grade, 'F')
        self.assertEqual([r[0] for r in self.lows()], ['Roach'])

    def test_a_high_newest_visit_after_bad_ones_is_not_low(self):
        # blend under 70 makes the place an F, but the 85 visit itself is a B
        self.run_sql([insp(ago(50), 40), insp(ago(30), 45), insp(ago(5), 85)])
        days = [r[1] for r in self.lows()]
        self.assertEqual(sorted(days), [ago(50), ago(30)])

    def test_first_seen_time_is_kept_across_re_reads(self):
        self.run_sql([insp(ago(3), 65)])
        first = self.db.execute('SELECT added_at FROM recent_lows').fetchone()[0]
        self.db.execute("UPDATE recent_lows SET added_at = '2000-01-01T00:00:00+00:00'")
        self.run_sql([insp(ago(3), 65)])
        self.assertEqual(self.db.execute('SELECT added_at FROM recent_lows').fetchone()[0],
                         '2000-01-01T00:00:00+00:00')
        self.assertTrue(first > '2026')

    def test_a_regraded_visit_drops_out(self):
        self.run_sql([insp(ago(3), 65)])
        self.assertEqual(len(self.lows()), 1)
        # the same report re-read at a better score
        self.run_sql([insp(ago(3), 96)])
        self.assertEqual(self.lows(), [])

    def test_the_file_runs_twice_to_the_same_rows(self):
        sql = self.run_sql([insp(ago(3), 65, name='A1'), insp(ago(9), 72, name='B2')])
        before = self.lows()
        self.db.executescript(sql)
        self.assertEqual(self.lows(), before)

    def test_the_seed_fills_the_same_rows_the_refresh_keeps(self):
        import gzip
        recs = [insp(ago(3), 65, name='Grill'), insp(ago(4), 75, name='Cafe'), insp(ago(5), 95, name='Diner'),
                insp(ago(5), 92, name='Roach', lines=['Live cockroaches observed on the prep table.']),
                insp(ago(80), 50, name='Old')]
        self.run_sql(recs)
        kept = self.db.execute('SELECT inspection_id, restaurant_id, city, state, inspection_date '
                               'FROM recent_lows ORDER BY 1').fetchall()
        self.db.execute('DELETE FROM recent_lows')
        seed = os.path.join(os.path.dirname(HERE), 'data', 'd1_seed_2026-12-22_recent_lows_and_alerts.sql.gz')
        with gzip.open(seed, 'rt') as f:
            sql = f.read()
        self.db.executescript(sql)
        self.db.executescript(sql)  # twice: the same rows
        filled = self.db.execute('SELECT inspection_id, restaurant_id, city, state, inspection_date '
                                 'FROM recent_lows ORDER BY 1').fetchall()
        self.assertEqual(filled, kept)
        self.assertEqual(len(filled), 3)
        added = {r[0] for r in self.db.execute('SELECT added_at FROM recent_lows')}
        self.assertEqual(added, {ago(3), ago(4), ago(5)}, 'the seed dates each visit by its own day')
        tables = {r[0] for r in self.db.execute("SELECT name FROM sqlite_master WHERE type = 'table'")}
        self.assertTrue({'alert_addresses', 'alert_follows', 'alert_sends'} <= tables)

    def test_a_town_shows_under_its_one_spelling(self):
        self.run_sql([insp(ago(3), 65, city='Saint Petersburg', state='FL')])
        city = self.db.execute('SELECT city FROM recent_lows').fetchone()[0]
        self.assertEqual(city, dp.canonical_city('Saint Petersburg', 'FL'))


if __name__ == '__main__':
    unittest.main()
