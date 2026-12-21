"""scripts/austin_fold.py: a place stored under the id the old address parse
gave folds into the id it had before, only when nothing would be lost."""
import gzip
import json
import os
import sqlite3
import sys
import tempfile
import unittest

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, os.path.join(os.path.dirname(HERE), 'scripts'))

import austin_fold as af   # noqa: E402
import dinescores_pipeline as dp   # noqa: E402


def ds_row(fid, name, address, date):
    return {'restaurant_name': name, 'address': address, 'zip_code': '78726', 'inspection_date': date + 'T00:00:00.000',
            'score': '98', 'facility_id': fid, 'inspectionid': fid + date, 'process_description': 'Routine Inspection'}


def rid(name, street, city='Austin'):
    return dp.make_restaurant_id(name, street, city)


class AustinFoldTest(unittest.TestCase):
    def setUp(self):
        self.rows = [ds_row('11', 'Whataburger #1022', '8300 N FM 620 Rd Austin, TX 78726-4007', d)
                     for d in ('2025-07-23', '2026-02-03', '2026-08-19')]
        self.keep = rid('Whataburger #1022', '8300 N Fm 620 Rd')
        self.old = rid('Whataburger #1022', '8300 N Fm 620 Rd Austin, Tx 78726-4007')
        insp = lambda d: {'inspection_date': d, 'source_id': f'atx_11_{d}'}
        self.stored = [
            {'id': self.keep, 'source': af.SOURCE, 'inspections': [insp(d) for d in ('2025-07-23', '2026-02-03', '2026-08-19')]},
            {'id': self.old, 'source': af.SOURCE, 'inspections': [insp('2026-08-19')]},
        ]

    def test_the_old_record_folds_into_the_keeper(self):
        folds, stats = af.plan(self.stored, af.keepers(self.rows))
        self.assertEqual(folds, [(self.old, self.keep)])
        self.assertEqual(stats['already the keeper'], 1)

    def test_nothing_folds_when_the_keeper_lacks_a_date(self):
        self.stored[0]['inspections'] = self.stored[0]['inspections'][:1]
        folds, stats = af.plan(self.stored, af.keepers(self.rows))
        self.assertEqual(folds, [])
        self.assertEqual(stats['keeper lacks a date (left alone)'], 1)

    def test_the_seed_is_guarded_and_loads_twice(self):
        db = sqlite3.connect(':memory:')
        db.executescript("""CREATE TABLE restaurants (id TEXT PRIMARY KEY);
            CREATE TABLE inspections (id TEXT PRIMARY KEY, restaurant_id TEXT, inspection_date TEXT);
            CREATE TABLE inspection_followups (id TEXT PRIMARY KEY, restaurant_id TEXT);""")
        db.executemany('INSERT INTO restaurants VALUES (?)', [(self.keep,), (self.old,), ('lonely',)])
        db.executemany('INSERT INTO inspections VALUES (?, ?, ?)', [
            ('k1', self.keep, '2026-08-19'), ('o1', self.old, '2026-08-19'),
            ('o2', 'lonely', '2026-08-19')])
        sql = af.seed_sql([(self.old, self.keep), ('lonely', 'missing-keeper')])
        db.executescript(sql)
        db.executescript(sql)
        self.assertEqual({r[0] for r in db.execute('SELECT id FROM restaurants')}, {self.keep, 'lonely'})
        self.assertEqual(db.execute('SELECT new_id FROM restaurant_redirects WHERE old_id = ?', (self.old,)).fetchone()[0], self.keep)
        self.assertEqual(db.execute("SELECT COUNT(*) FROM inspections WHERE restaurant_id = 'lonely'").fetchone()[0], 1,
                         'a keeper that does not exist folds nothing')

    def test_data_js_loses_the_folded_records(self):
        content = 'x\nwindow.DATA = ' + json.dumps([{'i': self.keep}, {'i': self.old}]) + ';\n'
        new, removed = af.patch_data_js(content, [(self.old, self.keep)])
        self.assertEqual(removed, 1)
        self.assertIn(self.keep, new)
        self.assertNotIn(self.old, new)


if __name__ == '__main__':
    unittest.main()
