"""The precomputed city index /api/cities reads (D1_CITY_INDEX_SQL)."""
import sqlite3
import tempfile
import unittest
from pathlib import Path

import dinescores_pipeline as dp


def record(name, city, lat, score, date='2026-11-01', lng=-96.8):
    return {
        'name': name, 'address': f'{len(name)} Main St', 'city': city, 'state': 'TX',
        'zip': '75201', 'latitude': lat, 'longitude': lng if lat else None,
        'inspection_date': date, 'original_score': score, 'risk_score': score,
        'violations': [], 'inspection_type': 'Routine', 'results': '',
        'source': 'Test', 'source_url': '', 'source_id': f'{name}-{date}', 'metro': '',
    }


class CityIndexTest(unittest.TestCase):
    def build(self, records):
        db = sqlite3.connect(':memory:')
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / 'out.sql'
            dp.write_d1_sql(records, str(path))
            sql = path.read_text()
        db.executescript(sql)
        return db, sql

    def test_every_sql_file_rebuilds_the_index(self):
        rows = [record(f'Place {i}', 'Dallas', 32.7 + i / 1000, 95) for i in range(30)]
        rows += [record(f'Town {i}', 'Tiny', 33.0, 95) for i in range(3)]
        rows.append(record('No Pin', 'Dallas', None, 60))
        db, sql = self.build(rows)
        self.assertTrue(sql.rstrip().endswith(dp.D1_CITY_INDEX_SQL.rstrip()))
        self.assertEqual(db.execute('SELECT total FROM city_index_meta').fetchone()[0], 34)
        # cities under 25 pinned restaurants stay out, unpinned rows are not counted
        self.assertEqual(db.execute('SELECT city, restaurant_count FROM city_index').fetchall(),
                         [('Dallas', 30)])
        # the state index counts every restaurant, small towns and unpinned rows too
        self.assertEqual(db.execute('SELECT state, restaurants, cities FROM state_index').fetchall(),
                         [('TX', 34, 2)])

    def test_rebuild_replaces_not_appends(self):
        rows = [record(f'Place {i}', 'Dallas', 32.7, 95) for i in range(30)]
        db, sql = self.build(rows)
        db.executescript(sql)
        self.assertEqual(db.execute('SELECT COUNT(*) FROM city_index').fetchone()[0], 1)
        self.assertEqual(db.execute('SELECT COUNT(*) FROM city_index_meta').fetchone()[0], 1)
        self.assertEqual(db.execute('SELECT COUNT(*) FROM state_index').fetchone()[0], 1)

    def test_map_cells_count_every_restaurant_by_grade(self):
        rows = [record(f'Place {i}', 'Dallas', 32.71 + i / 1000, 95, lng=-96.79) for i in range(5)]
        rows += [record(f'Low {i}', 'Dallas', 32.72, 60, lng=-96.79) for i in range(2)]
        rows += [record('Far', 'Austin', 30.27, 82, lng=-97.74)]
        rows.append(record('No Pin', 'Dallas', None, 60))
        rows.append(record('Stray', 'Dallas', 13.8, 90, lng=-103.76))  # in the Pacific
        db, _ = self.build(rows)
        cells = db.execute('SELECT gy, gx, n, a, b, c, f FROM map_cells ORDER BY gy').fetchall()
        # 0.2-degree cells, floored: -96.79 is in cell -484 (CAST alone gives -483).
        # The unpinned Dallas place counts at Dallas's mean point; the stray pin
        # in the Pacific counts nowhere.
        self.assertEqual(cells, [(151, -489, 1, 0, 1, 0, 0), (163, -484, 8, 5, 0, 0, 3)])
        pinned = [32.71 + i / 1000 for i in range(5)] + [32.72, 32.72]
        town = sum(pinned) / len(pinned)
        lat, lng = db.execute('SELECT lat, lng FROM map_cells WHERE gy = 163').fetchone()
        self.assertAlmostEqual(lat, (sum(pinned) + town) / 8, places=3)
        self.assertAlmostEqual(lng, -96.79)
        self.assertEqual(1 / dp.MAP_CELL_DEG, 5)  # the SQL's '* 5'

    def test_map_cells_unpinned_town_in_its_own_cell(self):
        rows = [record('Pin', 'Waco', 31.55, 95, lng=-97.15), record('No Pin', 'Waco', None, 95),
                record('No Pin 2', 'Waco', None, 50)]
        db, _ = self.build(rows)
        self.assertEqual(db.execute('SELECT n, a, b, c, f FROM map_cells').fetchall(), [(3, 2, 0, 0, 1)])
        # every location counts once every town has a pin
        self.assertEqual(db.execute('SELECT SUM(n) FROM map_cells').fetchone()[0],
                         db.execute('SELECT total FROM city_index_meta').fetchone()[0])

    def test_map_cells_leave_out_a_town_with_no_pin(self):
        rows = [record('Here', 'Dallas', 32.71, 95, lng=-96.79), record('Nowhere', 'Tiny', None, 95)]
        db, _ = self.build(rows)
        self.assertEqual(db.execute('SELECT SUM(n), COUNT(*) FROM map_cells').fetchone(), (1, 1))

    def test_map_cells_keep_hawaii_and_alaska(self):
        rows = [record('Poke', 'Honolulu', 21.3, 95, lng=-157.85), record('Moose', 'Anchorage', 61.2, 95, lng=-149.9)]
        db, _ = self.build(rows)
        self.assertEqual(db.execute('SELECT SUM(n), COUNT(*) FROM map_cells').fetchone(), (2, 2))

    def test_map_cells_rebuild_replaces_not_appends(self):
        rows = [record(f'Place {i}', 'Dallas', 32.7, 95) for i in range(3)]
        db, sql = self.build(rows)
        db.executescript(sql)
        self.assertEqual(db.execute('SELECT COUNT(*), SUM(n) FROM map_cells').fetchone(), (1, 3))

    def test_statements_stay_under_the_d1_cap(self):
        for statement in dp.D1_CITY_INDEX_SQL.split(';'):
            self.assertLess(len(statement.encode()), 100_000)


if __name__ == '__main__':
    unittest.main()
