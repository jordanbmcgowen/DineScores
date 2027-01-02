"""scripts/non_kitchen_cleanup.py: tattoo, campground, hotel and pool visits
stored as kitchen visits leave D1 and data.js."""
import json
import os
import sqlite3
import sys
import unittest

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, os.path.join(os.path.dirname(HERE), 'scripts'))
sys.path.insert(0, os.path.dirname(HERE))

import dinescores_pipeline as dp   # noqa: E402
import non_kitchen_cleanup as nk   # noqa: E402

NOW = '2026-12-28T00:00:00+00:00'


def row(rid, visits, source='Utah County Health Dept', grade='A'):
    return {'id': rid, 'name': rid, 'source': source, 'vetted_grade': grade,
            'visits': [[d, s, t] for d, s, t in visits]}


ROWS = [
    row('tattoo', [('2026-10-30', 100, 'Body Art Inspection (2025 Code)'),
                   ('2026-10-29', 98, 'Body Art Inspection (2025 Code)')]),
    row('camp', [('2026-09-08', 100, 'Organized Campgrounds Inspection')], 'Tennessee DOH (Memphis) Health Dept'),
    row('resort', [('2025-01-13', 100, 'Complaint Full'), ('2024-05-16', 100, 'Routine - Lodging')], 'Florida DBPR'),
    row('motel_kitchen', [('2026-11-01', 100, 'Hotels Motels Inspection'), ('2026-06-01', 85, 'Food Service Establishment')],
        'Tennessee DOH (statewide) Health Dept'),
    row('hotel_food', [('2026-11-02', 90, 'Hotel Food Service Routine')]),
    row('diner', [('2026-11-03', 95, 'Routine')]),
]


class PlanTests(unittest.TestCase):
    def test_who_goes(self):
        p = nk.plan(ROWS)
        self.assertEqual(sorted(r['id'] for r in p['places']), ['camp', 'tattoo'])
        self.assertEqual([(r['id'], odd) for r, odd in p['visits']], [('resort', [('2024-05-16', 'Routine - Lodging')])])
        self.assertEqual([r['id'] for r in p['skipped']], ['motel_kitchen'])

    def test_a_food_word_keeps_a_hotel_kitchen(self):
        self.assertFalse(nk.non_kitchen('Hotel Food Service Routine'))
        self.assertTrue(nk.non_kitchen('Tourist/Lodging Pool'))
        self.assertTrue(nk.non_kitchen('HotelReport'))


class SeedTests(unittest.TestCase):
    def setUp(self):
        self.db = sqlite3.connect(':memory:')
        for schema in (dp.D1_SCHEMA_SQL, dp.D1_FOLLOWUP_SCHEMA_SQL, dp.D1_RECENT_LOWS_SCHEMA_SQL):
            self.db.executescript(schema)
        for r in ROWS:
            newest = r['visits'][0]
            self.db.execute('INSERT INTO restaurants (id, name, city, source, inspection_date, risk_score, weighted_score,'
                            ' vetted_grade, inspection_count, updated_at) VALUES (?,?,?,?,?,?,?,?,?,?)',
                            (r['id'], r['name'], 'Provo', r['source'], newest[0], newest[1], newest[1], r['vetted_grade'],
                             len(r['visits']), '2026-12-01T00:00:00+00:00'))
            for d, s, t in r['visits']:
                self.db.execute('INSERT INTO inspections (id, restaurant_id, inspection_date, risk_score,'
                                ' inspection_type) VALUES (?,?,?,?,?)', (f"{r['id']}_{d}", r['id'], d, s, t))
        self.sql = ''.join(nk.seed_statements(nk.plan(ROWS), NOW))

    def ids(self, table='restaurants', col='id'):
        return sorted({x[0] for x in self.db.execute(f'SELECT {col} FROM {table}')})

    def test_the_seed_removes_them_and_loading_twice_changes_nothing_more(self):
        self.db.executescript(self.sql)
        self.assertEqual(self.ids(), ['diner', 'hotel_food', 'motel_kitchen', 'resort'])
        self.assertEqual(self.ids('inspections', 'restaurant_id'), ['diner', 'hotel_food', 'motel_kitchen', 'resort'])
        self.assertEqual(self.ids('inspections'), ['diner_2026-11-03', 'hotel_food_2026-11-02',
                                                   'motel_kitchen_2026-06-01', 'motel_kitchen_2026-11-01',
                                                   'resort_2025-01-13'])
        resort = self.db.execute("SELECT inspection_date, risk_score, vetted_grade FROM restaurants WHERE id='resort'")
        self.assertEqual(resort.fetchone(), ('2025-01-13', 100, 'A'))
        before = self.db.execute('SELECT * FROM restaurants ORDER BY id').fetchall()
        self.db.executescript(self.sql)
        self.assertEqual(self.db.execute('SELECT * FROM restaurants ORDER BY id').fetchall(), before)

    def test_a_place_that_gained_a_kitchen_visit_stays(self):
        self.db.execute("INSERT INTO inspections (id, restaurant_id, inspection_date, risk_score, inspection_type)"
                        " VALUES ('tattoo_x', 'tattoo', '2026-12-20', 97, 'Food Service Routine')")
        self.db.executescript(self.sql)
        self.assertIn('tattoo', self.ids())
        self.assertEqual(len(self.db.execute("SELECT 1 FROM inspections WHERE restaurant_id='tattoo'").fetchall()), 3)


class DataJsTests(unittest.TestCase):
    def test_records_leave_data_js(self):
        recs = [{'i': 'tattoo', 'n': 'Ink'}, {'i': 'diner', 'n': 'Diner'},
                {'i': 'resort', 'n': 'Resort', 'h': [['2025-01-13', 100], ['2024-05-16', 100]]}]
        content = '// head\nwindow.DATA = ' + json.dumps(recs) + ';\n'
        out, removed, changed = nk.clean_data_js(content, nk.plan(ROWS))
        kept = json.loads(out.split('window.DATA = ', 1)[1].rstrip().rstrip(';'))
        self.assertEqual((removed, changed), (1, 1))
        self.assertEqual([r['i'] for r in kept], ['diner', 'resort'])
        self.assertEqual(kept[1]['h'], [['2025-01-13', 100]])


if __name__ == '__main__':
    unittest.main()
