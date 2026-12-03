import os
import sqlite3
import sys
import unittest

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, os.path.join(os.path.dirname(HERE), 'scripts'))
sys.path.insert(0, os.path.dirname(HERE))

import dinescores_pipeline as dp  # noqa: E402
import nyc_dedupe as nd           # noqa: E402


def insp(rid, day, rs, camis, results='ok'):
    return {'id': f"{rid}_{day.replace('-', '')}", 'inspection_date': day, 'risk_score': rs,
            'original_score': None, 'inspection_type': 'Cycle', 'results': results,
            'violations': '[]', 'source_id': f'{camis}_{day}'}


def row(rid, name, day, rs, ws, vg, inspections, updated='2026-12-01'):
    return {'id': rid, 'name': name, 'city': 'New York', 'state': 'NY', 'inspection_date': day,
            'risk_score': rs, 'weighted_score': ws, 'vetted_grade': vg, 'updated_at': updated,
            'inspections': inspections}


OLD, NEW, HALL = 'aaaaaaaaaaaaaaaa', 'bbbbbbbbbbbbbbbb', 'cccccccccccccccc'


class NycDedupeTest(unittest.TestCase):
    def rows(self):
        old = row(OLD, 'Lukes Lobster', '2026-03-01', 50, 50, 'F',
                  [insp(OLD, '2026-03-01', 50, '111', 'Establishment Closed by DOHMH')], '2026-03-05')
        new = row(NEW, "Luke's Lobster", '2026-09-01', 95, 95, 'A', [insp(NEW, '2026-09-01', 95, '111')])
        # one name+address, two permits: never merged
        hall = row(HALL, 'Food Hall', '2026-08-01', 90, 90, 'A',
                   [insp(HALL, '2026-08-01', 90, '222'), insp(HALL, '2026-07-01', 90, '333')])
        hall2 = row('dddddddddddddddd', 'Food Hall Stand', '2026-08-02', 90, 90, 'A',
                    [insp('dddddddddddddddd', '2026-08-02', 90, '222')])
        return [old, new, hall, hall2]

    def test_plan_keeps_newest_and_skips_shared_permits(self):
        merges, stats = nd.plan(self.rows())
        self.assertEqual(len(merges), 1)
        self.assertEqual(merges[0]['keep']['id'], NEW)
        self.assertEqual([o['id'] for o in merges[0]['olds']], [OLD])
        self.assertEqual(stats['CAMIS skipped: a record holds several permits'], 1)
        # merged history 95, 50 -> (0.6*95+0.3*50)/0.9 = 80, a B
        self.assertEqual(merges[0]['regrade'], {'weighted_score': 80, 'vetted_grade': 'B'})

    def test_seed_runs_and_is_idempotent(self):
        rows = self.rows()
        merges, _ = nd.plan(rows)
        db = sqlite3.connect(':memory:')
        db.executescript(dp.D1_SCHEMA_SQL)
        db.executescript(dp.D1_FOLLOWUP_SCHEMA_SQL)
        for r in rows:
            db.execute('INSERT INTO restaurants (id, name, city, inspection_date, risk_score, '
                       'weighted_score, vetted_grade) VALUES (?,?,?,?,?,?,?)',
                       (r['id'], r['name'], r['city'], r['inspection_date'], r['risk_score'],
                        r['weighted_score'], r['vetted_grade']))
            for i in r['inspections']:
                db.execute('INSERT INTO inspections (id, restaurant_id, inspection_date, risk_score, '
                           'results, source_id) VALUES (?,?,?,?,?,?)',
                           (i['id'], r['id'], i['inspection_date'], i['risk_score'], i['results'],
                            i['source_id']))
        sql = nd.seed_sql(merges)
        for _ in range(2):
            db.executescript(sql)
        ids = {x[0] for x in db.execute('SELECT id FROM restaurants')}
        self.assertNotIn(OLD, ids)
        self.assertIn(HALL, ids)
        got = db.execute('SELECT id, results FROM inspections WHERE restaurant_id = ? '
                         'ORDER BY inspection_date', (NEW,)).fetchall()
        self.assertEqual(got, [(f'{NEW}_20260301', 'Establishment Closed by DOHMH'),
                               (f'{NEW}_20260901', 'ok')])
        self.assertEqual(db.execute('SELECT inspection_count, weighted_score, vetted_grade FROM '
                                    'restaurants WHERE id = ?', (NEW,)).fetchone(), (2, 80, 'B'))


if __name__ == '__main__':
    unittest.main()
