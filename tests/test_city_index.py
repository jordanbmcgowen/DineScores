"""The precomputed city index /api/cities reads (D1_CITY_INDEX_SQL)."""
import json
import math
import sqlite3
import tempfile
import os
import unittest
from unittest import mock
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

    def test_backfill_chunk_leaves_the_rebuild_to_the_scheduled_runs(self):
        rows = [record(f'Place {i}', 'Dallas', 32.7 + i / 1000, 95) for i in range(3)]
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / 'out.sql'
            with mock.patch.dict(os.environ, {'BACKFILL_UNTIL_DATE': '2025-06-30',
                                              'D1_REBUILD_INDEXES': ''}):
                dp.write_d1_sql(rows, str(path))
            sql = path.read_text()
            self.assertNotIn('DELETE FROM city_index;', sql)
            self.assertNotIn('map_cell_tiles', sql.split('INSERT INTO inspections')[-1])
            self.assertIn('INSERT INTO restaurants', sql)
            with mock.patch.dict(os.environ, {'BACKFILL_UNTIL_DATE': '2025-06-30',
                                              'D1_REBUILD_INDEXES': '1'}):
                dp.write_d1_sql(rows, str(path))
            self.assertTrue(path.read_text().rstrip().endswith(dp.D1_CITY_INDEX_SQL.rstrip()))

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

    def test_site_totals_count_every_stored_inspection(self):
        rows = [record(f'Place {i}', 'Dallas', 32.7, 95) for i in range(3)]
        rows.append(record('Place 0', 'Dallas', 32.7, 80, date='2026-10-01'))
        db, sql = self.build(rows)
        self.assertEqual(db.execute('SELECT restaurants, inspections FROM site_totals').fetchall(),
                         [(3, 4)])
        # one row a day: a second file the same day replaces it
        db.executescript(sql)
        self.assertEqual(db.execute('SELECT COUNT(*) FROM site_totals').fetchone()[0], 1)
        day = db.execute("SELECT day, restaurants, inspections FROM site_totals_daily").fetchall()
        self.assertEqual(day, [(db.execute("SELECT date('now')").fetchone()[0], 3, 4)])
        # a row older than the year it keeps goes
        db.execute("INSERT INTO site_totals_daily VALUES (date('now', '-401 days'), 1, 1)")
        db.execute("INSERT INTO site_totals_daily VALUES (date('now', '-7 days'), 2, 2)")
        db.executescript(dp.D1_SITE_TOTALS_SQL)
        self.assertEqual(db.execute('SELECT COUNT(*) FROM site_totals_daily').fetchone()[0], 2)

    def test_site_totals_seed_matches_the_pipeline(self):
        seed = Path(__file__).resolve().parent.parent / 'data' / 'd1_seed_2026-12-15_site_totals.sql.gz'
        import gzip
        self.assertEqual(gzip.decompress(seed.read_bytes()).decode(), dp.D1_SITE_TOTALS_SQL)

    @staticmethod
    def cells(db, level):
        """Every cell of a level, [lat, lng, n, a, b, c, f, gy, gx], with its tile."""
        out = []
        for ty, tx, text in db.execute(
                'SELECT ty, tx, cells FROM map_cell_tiles WHERE level = ? ORDER BY ty, tx',
                (level,)):
            out += [(ty, tx, cell) for cell in json.loads(text)]
        return sorted(out, key=lambda t: (t[2][7], t[2][8]))

    def test_map_cells_count_every_restaurant_by_grade(self):
        rows = [record(f'Place {i}', 'Dallas', 32.71 + i / 1000, 95, lng=-96.79) for i in range(5)]
        rows += [record(f'Low {i}', 'Dallas', 32.72, 60, lng=-96.79) for i in range(2)]
        rows += [record('Far', 'Austin', 30.27, 82, lng=-97.74)]
        rows.append(record('No Pin', 'Dallas', None, 60))
        rows.append(record('Stray', 'Dallas', 13.8, 90, lng=-103.76))  # in the Pacific
        db, _ = self.build(rows)
        top = self.cells(db, 0)
        # level 0 is one row holding the whole country
        self.assertEqual({(ty, tx) for ty, tx, _ in top}, {(0, 0)})
        # 0.2-degree cells, floored: -96.79 is in cell -484 (CAST alone gives -483).
        # The unpinned Dallas place counts at Dallas's mean point; the stray pin
        # in the Pacific counts nowhere.
        self.assertEqual([tuple(c[7:9]) + tuple(c[2:7]) for _, _, c in top],
                         [(151, -489, 1, 0, 1, 0, 0), (163, -484, 8, 5, 0, 0, 3)])
        pinned = [32.71 + i / 1000 for i in range(5)] + [32.72, 32.72]
        town = sum(pinned) / len(pinned)
        lat, lng = top[1][2][:2]
        self.assertAlmostEqual(lat, (sum(pinned) + town) / 8, places=3)
        self.assertAlmostEqual(lng, -96.79)
        self.assertEqual([deg for deg, _ in dp.MAP_CELL_LEVELS], [0.2, 0.05, 0.0125])
        self.assertEqual(dp.MAP_CELL_LEVELS[0][0], dp.MAP_CELL_DEG)

    def test_map_cells_finer_levels_hold_the_same_places(self):
        rows = [record(f'Place {i}', 'Dallas', 32.70 + i / 100, 95, lng=-96.79 - i / 50)
                for i in range(12)]
        rows += [record(f'Low {i}', 'Dallas', 32.74, 60, lng=-96.80) for i in range(3)]
        rows += [record('Far', 'Austin', 30.27, 82, lng=-97.74)]
        rows.append(record('No Pin', 'Dallas', None, 60))
        db, _ = self.build(rows)
        levels = [self.cells(db, level) for level in range(3)]
        for cells in levels:
            self.assertEqual(sum(c[2] for _, _, c in cells), 17)
            self.assertEqual(sum(c[6] for _, _, c in cells), 4)
            self.assertEqual(sum(c[2] for _, _, c in cells), sum(sum(c[3:7]) for _, _, c in cells))
        # each level is finer than the one above
        self.assertLess(len(levels[0]), len(levels[1]))
        self.assertLess(len(levels[1]), len(levels[2]))
        # a cell's index is its floored position at its size, and it sits in
        # the tile its index says (2-degree tiles at level 1, 1-degree at 2)
        for level, per_tile in ((1, 40), (2, 80)):
            per_degree = round(1 / dp.MAP_CELL_LEVELS[level][0])
            for ty, tx, c in levels[level]:
                self.assertEqual((ty, tx), (c[7] // per_tile, c[8] // per_tile))
                self.assertEqual(c[7], math.floor(c[0] * per_degree))
        # 1-degree tiles: Dallas at -96.79 to -97.01 spans two of them
        self.assertEqual({(ty, tx) for ty, tx, _ in levels[2]}, {(32, -97), (32, -98), (30, -98)})
        self.assertEqual({(ty, tx) for ty, tx, _ in levels[1]}, {(16, -49), (15, -49)})

    def test_map_cells_unpinned_town_in_its_own_cell(self):
        rows = [record('Pin', 'Waco', 31.55, 95, lng=-97.15), record('No Pin', 'Waco', None, 95),
                record('No Pin 2', 'Waco', None, 50)]
        db, _ = self.build(rows)
        for level in range(3):
            self.assertEqual([tuple(c[2:7]) for _, _, c in self.cells(db, level)], [(3, 2, 0, 0, 1)])
        # every location counts once every town has a pin
        self.assertEqual(sum(c[2] for _, _, c in self.cells(db, 0)),
                         db.execute('SELECT total FROM city_index_meta').fetchone()[0])

    def test_map_cells_leave_out_a_town_with_no_pin(self):
        rows = [record('Here', 'Dallas', 32.71, 95, lng=-96.79), record('Nowhere', 'Tiny', None, 95)]
        db, _ = self.build(rows)
        top = self.cells(db, 0)
        self.assertEqual((sum(c[2] for _, _, c in top), len(top)), (1, 1))

    def test_map_cells_keep_hawaii_and_alaska(self):
        rows = [record('Poke', 'Honolulu', 21.3, 95, lng=-157.85), record('Moose', 'Anchorage', 61.2, 95, lng=-149.9)]
        db, _ = self.build(rows)
        top = self.cells(db, 0)
        self.assertEqual((sum(c[2] for _, _, c in top), len(top)), (2, 2))

    def test_map_cells_rebuild_replaces_not_appends(self):
        rows = [record(f'Place {i}', 'Dallas', 32.7, 95) for i in range(3)]
        db, sql = self.build(rows)
        db.executescript(sql)
        self.assertEqual(db.execute('SELECT COUNT(*) FROM map_cell_tiles').fetchone()[0], 3)
        self.assertEqual([tuple(c[2:3]) for _, _, c in self.cells(db, 0)], [(3,)])

    def test_map_cells_retire_the_old_table(self):
        db = sqlite3.connect(':memory:')
        db.executescript('CREATE TABLE restaurants (lat REAL, lng REAL, vetted_grade TEXT, city TEXT,'
                         ' state TEXT); CREATE INDEX idx_restaurants_geo ON restaurants(lat, lng);'
                         ' CREATE TABLE map_cells (gy INTEGER);')
        db.executescript(dp.D1_MAP_CELLS_SQL)
        names = {r[0] for r in db.execute("SELECT name FROM sqlite_master WHERE type = 'table'")}
        self.assertNotIn('map_cells', names)
        self.assertIn('map_cell_tiles', names)
        # the one-off seed builds the tiles and leaves map_cells to the deploy
        self.assertNotIn('map_cells', dp.D1_MAP_CELL_TILES_SQL)

    def test_statements_stay_under_the_d1_cap(self):
        for statement in dp.D1_CITY_INDEX_SQL.split(';'):
            self.assertLess(len(statement.encode()), 100_000)


if __name__ == '__main__':
    unittest.main()
