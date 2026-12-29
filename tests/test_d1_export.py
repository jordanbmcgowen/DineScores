"""scripts/d1_export.py against an in-memory SQLite copy of the D1 schema
(no network): paging, the latest-inspection join, and the row format."""
import gzip
import json
import os
import sqlite3
import sys
import tempfile
import unittest
from unittest import mock

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, os.path.dirname(HERE))
sys.path.insert(0, os.path.join(os.path.dirname(HERE), 'scripts'))

import dinescores_pipeline as dp  # noqa: E402
import d1_export  # noqa: E402


class ExportTests(unittest.TestCase):
    def setUp(self):
        self.db = sqlite3.connect(':memory:')
        self.db.row_factory = sqlite3.Row
        self.db.executescript(dp.D1_SCHEMA_SQL)
        for n in range(7):
            rid = f'r{n:02d}'
            self.db.execute(
                'INSERT INTO restaurants (id, name, city, source, inspection_date, risk_score, weighted_score,'
                ' vetted_grade, infractions, summaries, updated_at) VALUES (?,?,?,?,?,?,?,?,?,?,?)',
                (rid, f'Place {n}', 'Town', 'Test Source', '2026-10-02', 95, 93, 'A', '["pests"]', '[]',
                 '2026-10-03T00:00:00+00:00'))
            if n == 3:
                continue                      # a restaurant whose latest row is missing
            for date, text in (('2026-10-02', f'Line {n}'), ('2026-04-01', 'Older line')):
                self.db.execute(
                    'INSERT INTO inspections (id, restaurant_id, inspection_date, risk_score, violations)'
                    ' VALUES (?,?,?,?,?)',
                    (dp.make_inspection_id(rid, date), rid, date, 95, json.dumps([['pest_control', 'core', text]])))

    def fake_query(self, url, token, sql, params, tries=6):
        return [dict(r) for r in self.db.execute(sql, params).fetchall()]

    def test_pages_join_the_latest_inspection_and_keep_every_restaurant(self):
        with tempfile.TemporaryDirectory() as tmp:
            out = os.path.join(tmp, 'export.jsonl.gz')
            env = {'CLOUDFLARE_API_TOKEN': 'x', 'CLOUDFLARE_ACCOUNT_ID': 'y'}
            with mock.patch.dict(os.environ, env), mock.patch.object(d1_export, 'query', self.fake_query), \
                    mock.patch('builtins.print'):
                stats = d1_export.export(out, page_size=3)
            with gzip.open(out, 'rt') as f:
                header, *rows = [json.loads(line) for line in f]
        self.assertIn('exported_at', header)
        self.assertEqual([r['id'] for r in rows], [f'r{n:02d}' for n in range(7)])
        self.assertEqual(stats['restaurants'], 7)
        self.assertEqual(stats['no_latest_inspection'], 1)
        self.assertIsNone(rows[3]['latest'])
        latest = rows[0]['latest']
        self.assertEqual(latest['id'], 'r00_20261002')
        self.assertEqual(json.loads(latest['violations']), [['pest_control', 'core', 'Line 0']])
        self.assertEqual((rows[0]['vetted_grade'], rows[0]['infractions'], rows[0]['updated_at']),
                         ('A', '["pests"]', '2026-10-03T00:00:00+00:00'))

    def test_latest_only_export_does_not_duplicate_a_restaurant_with_two_visits(self):
        self.db.execute(
            "INSERT INTO inspections (id, restaurant_id, inspection_date, risk_score, violations)"
            " VALUES ('r00_20261002_followup','r00','2026-10-02',99,'[]')")
        rows = self.db.execute(d1_export.PAGE_SQL, ('', 3)).fetchall()
        self.assertEqual([r['id'] for r in rows], ['r00', 'r01', 'r02'])
        self.assertEqual(rows[0]['insp_id'], 'r00_20261002')

    def test_history_mode_exports_every_inspection_of_the_named_sources(self):
        self.db.execute("UPDATE restaurants SET source = 'Other Source' WHERE id IN ('r01', 'r05')")
        self.db.execute("UPDATE restaurants SET source = 'Second Source' WHERE id = 'r06'")
        self.db.execute("UPDATE inspections SET results = 'Closed', inspection_type = 'Routine', "
                        "original_score = 112, source_id = 'ABC' WHERE id = 'r00_20261002'")
        with tempfile.TemporaryDirectory() as tmp:
            out = os.path.join(tmp, 'export.jsonl.gz')
            env = {'CLOUDFLARE_API_TOKEN': 'x', 'CLOUDFLARE_ACCOUNT_ID': 'y'}
            with mock.patch.dict(os.environ, env), mock.patch.object(d1_export, 'query', self.fake_query), \
                    mock.patch('builtins.print'):
                stats = d1_export.export_history(out, ['Test Source', 'Second Source'], page_size=2)
            with gzip.open(out, 'rt') as f:
                header, *rows = [json.loads(line) for line in f]
        self.assertEqual((header['history'], header['sources']), (True, ['Test Source', 'Second Source']))
        self.assertEqual([r['id'] for r in rows], ['r00', 'r02', 'r03', 'r04', 'r06'])
        self.assertEqual((stats['restaurants'], stats['inspections'], stats['no_inspection_rows']), (5, 8, 1))
        self.assertNotIn('latest', rows[0])
        first = rows[0]['inspections']
        self.assertEqual([i['inspection_date'] for i in first], ['2026-10-02', '2026-04-01'], 'newest first')
        self.assertEqual((first[0]['results'], first[0]['inspection_type'], first[0]['original_score'],
                          first[0]['source_id']), ('Closed', 'Routine', 112, 'ABC'))
        self.assertEqual(json.loads(first[1]['violations']), [['pest_control', 'core', 'Older line']])
        self.assertEqual(rows[2]['inspections'], [], 'a restaurant with no inspection rows is still exported')

    def test_history_mode_is_chosen_by_the_sources_argument(self):
        with mock.patch.object(d1_export, 'export') as plain, mock.patch.object(d1_export, 'export_history') as hist:
            d1_export.main(['--out', 'x.gz', '--sources', ' A County | B County |'])
            hist.assert_called_once_with('x.gz', ['A County', 'B County'], 500, None)
            plain.assert_not_called()
            d1_export.main(['--out', 'y.gz', '--sources', ''])
            plain.assert_called_once_with('y.gz', 1000, None)
        with mock.patch.dict(os.environ, {'CLOUDFLARE_API_TOKEN': 'x', 'CLOUDFLARE_ACCOUNT_ID': 'y'}):
            with self.assertRaises(SystemExit):
                d1_export.export_history(os.devnull, [])

    def grades(self, **more):
        with tempfile.TemporaryDirectory() as tmp:
            out = os.path.join(tmp, 'export.jsonl.gz')
            env = {'CLOUDFLARE_API_TOKEN': 'x', 'CLOUDFLARE_ACCOUNT_ID': 'y'}
            with mock.patch.dict(os.environ, env), mock.patch.object(d1_export, 'query', self.fake_query), \
                    mock.patch('builtins.print'):
                d1_export.export_grades(out, page_size=3, pause=0, **more)
            with gzip.open(out, 'rt') as f:
                header, *rows = [json.loads(line) for line in f]
        return header, {r['id']: r for r in rows}

    def test_grades_mode_can_look_back_to_a_closed_period(self):
        self.db.execute("UPDATE restaurants SET kind = 'school' WHERE id = 'r01'")
        header, now = self.grades()
        self.assertNotIn('until', header)
        self.assertEqual((now['r00']['kind'], now['r01']['kind']), (None, 'school'))
        self.assertEqual([json.loads(x['violations'])[0][2] for x in now['r00']['latest']], ['Line 0'])
        header, then = self.grades(until='2026-06-30')
        self.assertEqual(header['until'], '2026-06-30')
        self.assertEqual(sorted(then), sorted(now))
        self.assertEqual([json.loads(x['violations'])[0][2] for x in then['r00']['latest']], ['Older line'])
        self.assertEqual({**then['r00'], 'latest': 0}, {**now['r00'], 'latest': 0}, 'only the findings change')
        self.assertEqual(then['r03']['latest'], [])
        self.assertEqual(self.grades(until='2026-10-02')[1], now)
        self.assertEqual(self.grades(until='2026-01-01')[1]['r00']['latest'], [], 'nothing that early')
        plan = ' '.join(r['detail'] for r in self.db.execute(
            'EXPLAIN QUERY PLAN ' + d1_export.GRADES_UNTIL_SQL, ('', 3, '2026-06-30')))
        self.assertIn('SEARCH day USING COVERING INDEX idx_inspections_restaurant', plan)
        self.assertNotIn('SCAN i', plan)

    def test_until_needs_the_grades_export_and_a_day(self):
        for args in (['--until', '2026-12-31'], ['--grades', '--until', 'x']):
            with self.assertRaises(SystemExit):
                d1_export.main(args)

    def test_places_mode_exports_the_address_and_each_inspection_day_once(self):
        self.db.execute("UPDATE restaurants SET address = '7927 Forest Ln Ste B', zip = '75230' WHERE id = 'r00'")
        self.db.execute("INSERT INTO inspections (id, restaurant_id, inspection_date, risk_score) "
                        "VALUES ('r00_20261002_b','r00','2026-10-02',99)")
        with tempfile.TemporaryDirectory() as tmp:
            out = os.path.join(tmp, 'export.jsonl.gz')
            env = {'CLOUDFLARE_API_TOKEN': 'x', 'CLOUDFLARE_ACCOUNT_ID': 'y'}
            with mock.patch.dict(os.environ, env), mock.patch.object(d1_export, 'query', self.fake_query), \
                    mock.patch('builtins.print'):
                stats = d1_export.export_places(out, page_size=3, pause=0)
            with gzip.open(out, 'rt') as f:
                header, *rows = [json.loads(line) for line in f]
        self.assertTrue(header['places'])
        self.assertEqual([r['id'] for r in rows], [f'r{n:02d}' for n in range(7)])
        self.assertEqual((rows[0]['address'], rows[0]['zip']), ('7927 Forest Ln Ste B', '75230'))
        self.assertEqual(rows[0]['days'], ['2026-10-02', '2026-04-01'], 'newest first, a day once')
        self.assertEqual(rows[3]['days'], [])
        self.assertEqual((stats['restaurants'], stats['no_address'], stats['no_inspection_stored']), (7, 6, 1))
        self.assertNotIn('summaries', rows[0], 'no finding text')
        plan = ' '.join(r['detail'] for r in self.db.execute(
            'EXPLAIN QUERY PLAN ' + d1_export.PLACES_SQL, ('', 3)).fetchall())
        self.assertIn('COVERING INDEX idx_inspections_restaurant', plan, 'the days come from the index alone')
        self.assertNotIn('SCAN r', plan)

    def test_grades_mode_exports_every_visit_and_only_the_latest_days_text(self):
        self.db.execute("INSERT INTO inspections (id, restaurant_id, inspection_date, risk_score, "
                        "inspection_type, violations) VALUES ('r00_20261002_reopen','r00','2026-10-02',70,"
                        "'Reopening','[]')")
        with tempfile.TemporaryDirectory() as tmp:
            out = os.path.join(tmp, 'export.jsonl.gz')
            env = {'CLOUDFLARE_API_TOKEN': 'x', 'CLOUDFLARE_ACCOUNT_ID': 'y'}
            with mock.patch.dict(os.environ, env), mock.patch.object(d1_export, 'query', self.fake_query), \
                    mock.patch.object(d1_export.time, 'sleep'), mock.patch('builtins.print'):
                stats = d1_export.export_grades(out, page_size=3)
            with gzip.open(out, 'rt') as f:
                header, *rows = [json.loads(line) for line in f]
        self.assertTrue(header['grades'])
        self.assertEqual([r['id'] for r in rows], [f'r{n:02d}' for n in range(7)])
        self.assertEqual((stats['restaurants'], stats['inspections'], stats['no_row_on_latest_day']), (7, 13, 1))
        first = rows[0]
        self.assertEqual(sorted(first['visits'], key=lambda v: (v[0], v[2] or '')),
                         [['2026-04-01', 95, None], ['2026-10-02', 95, None], ['2026-10-02', 70, 'Reopening']])
        self.assertEqual(len(first['latest']), 2)
        texts = [json.loads(x['violations']) for x in first['latest']]
        self.assertIn([['pest_control', 'core', 'Line 0']], texts)
        self.assertNotIn('Older line', json.dumps(first), 'older days carry no text')
        self.assertEqual((first['weighted_score'], first['vetted_grade'], first['updated_at']),
                         (93, 'A', '2026-10-03T00:00:00+00:00'))
        self.assertEqual((rows[3]['visits'], rows[3]['latest']), ([], []))

    def test_grades_mode_is_chosen_by_its_flag(self):
        with mock.patch.object(d1_export, 'export_grades') as grades, mock.patch.object(d1_export, 'export') as plain:
            d1_export.main(['--out', 'g.gz', '--grades'])
            grades.assert_called_once_with('g.gz', 1000, None)
            plain.assert_not_called()
            with self.assertRaises(SystemExit):
                d1_export.main(['--out', 'g.gz', '--grades', '--sources', 'A'])

    def test_needs_both_credentials(self):
        with mock.patch.dict(os.environ, {'CLOUDFLARE_API_TOKEN': '', 'CLOUDFLARE_ACCOUNT_ID': ''}):
            with self.assertRaises(SystemExit):
                d1_export.export(os.devnull)


if __name__ == '__main__':
    unittest.main()
