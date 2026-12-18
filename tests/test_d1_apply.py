"""scripts/d1_apply.py: a SQL file applied to D1 in small requests.

No network: the requests go to a fake that answers like D1's query API.
"""
import json
import os
import sys
import tempfile
import unittest

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, os.path.dirname(HERE))
sys.path.insert(0, os.path.join(os.path.dirname(HERE), 'scripts'))

import d1_apply as da  # noqa: E402
import dinescores_pipeline as dp  # noqa: E402


def ok(n, ms=1.0):
    return 200, {'success': True, 'errors': [], 'result': [
        {'success': True, 'results': [],
         'meta': {'duration': ms, 'rows_read': 2, 'rows_written': 1}}
        for _ in range(n)]}, None


class FakeD1:
    """Answers requests; `plan` maps a call number to an answer, `bad`
    names a statement D1 refuses, `ms` is the database time a statement."""

    def __init__(self, plan=None, bad=None, ms=1.0, too_big_over=None):
        self.plan = dict(plan or {})
        self.bad = bad
        self.ms = ms
        self.too_big_over = too_big_over
        self.bodies = []

    def __call__(self, body):
        self.bodies.append(body)
        call = len(self.bodies)
        if call in self.plan:
            return self.plan[call]
        sql = json.loads(body)['sql']
        if self.too_big_over and len(body) > self.too_big_over:
            return 400, {'success': False, 'errors': [
                {'code': 7500, 'message': 'statement too long: SQLITE_TOOBIG'}]}, None
        stmts = [s for s in sql.split(';\n')]
        if self.bad and self.bad in sql:
            return 400, {'success': False, 'errors': [
                {'code': 7500, 'message': 'near "BOGUS": syntax error: SQLITE_ERROR'}]}, None
        return ok(len(stmts), self.ms)

    def statements(self):
        return [json.loads(b)['sql'] for b in self.bodies]


def applier(fake, clock_step=0.0):
    sleeps = []
    t = [0.0]

    def clock():
        t[0] += clock_step
        return t[0]
    a = da.Applier(fake, sleep=sleeps.append, clock=clock, log=lambda *_: None)
    return a, sleeps


def units(sql):
    return da.plan_units(da.split_statements(sql))


class SplitTest(unittest.TestCase):
    def test_semicolons_in_strings_and_names_are_not_ends(self):
        sts = da.split_statements(
            "INSERT INTO t VALUES ('a;b', 'it''s; fine');\n"
            'UPDATE "odd;name" SET x = 1;  -- trailing; comment\n'
            "/* a; block */ DELETE FROM t WHERE x = '--not a comment';\n;\n")
        self.assertEqual([s.sql for s in sts], [
            "INSERT INTO t VALUES ('a;b', 'it''s; fine')",
            'UPDATE "odd;name" SET x = 1',
            "DELETE FROM t WHERE x = '--not a comment'",
        ])
        self.assertEqual(sts[0].shape, "INSERT INTO T VALUES ('', '')")

    def test_last_statement_without_semicolon(self):
        self.assertEqual([s.sql for s in da.split_statements('SELECT 1;\nSELECT 2')],
                         ['SELECT 1', 'SELECT 2'])

    def test_unclosed_string_or_comment_raises(self):
        for sql in ("INSERT INTO t VALUES ('cut off", 'SELECT 1; /* never closed'):
            with self.assertRaises(ValueError):
                da.split_statements(sql)


class WholeFileTest(unittest.TestCase):
    def test_table_swaps_triggers_and_transactions_land_whole(self):
        for sql in ('DROP TABLE inspection_followups;',
                    'ALTER TABLE x_new RENAME TO x;',
                    'CREATE TEMP TABLE ids (id TEXT);',
                    'CREATE TRIGGER t AFTER INSERT ON x BEGIN SELECT 1; END;',
                    'BEGIN TRANSACTION;'):
            self.assertIsNotNone(da.whole_file_reason(da.split_statements(sql)), sql)

    def test_ordinary_files_and_words_in_strings_do_not(self):
        sql = ("DROP TABLE IF EXISTS map_cells;\n"
               "ALTER TABLE restaurants ADD COLUMN kind TEXT;\n"
               "CREATE TABLE IF NOT EXISTS a (b TEXT);\n"
               "INSERT INTO a VALUES ('DROP TABLE x; CREATE TEMPORARY FOOD PERMIT');\n")
        self.assertIsNone(da.whole_file_reason(da.split_statements(sql)))


class PlanTest(unittest.TestCase):
    def test_index_rebuilds_run_alone_and_a_delete_travels_with_its_insert(self):
        plan = units(dp.D1_CITY_INDEX_SQL)
        heavy = [[s.shape[:30] for s in stmts] for stmts, h in plan if h]
        self.assertIn(['DELETE FROM CITY_INDEX', 'INSERT INTO CITY_INDEX SELECT '], heavy)
        self.assertIn(['DELETE FROM STATE_INDEX', 'INSERT INTO STATE_INDEX SELECT'], heavy)
        tiles = [stmts for stmts, h in plan if h and stmts[0].shape == 'DELETE FROM MAP_CELL_TILES']
        self.assertEqual(len(tiles), 1)
        self.assertEqual(len(tiles[0]), 2)
        self.assertTrue(tiles[0][1].shape.startswith('INSERT INTO MAP_CELL_TILES'))
        # The table counts read whole tables: alone too.
        self.assertTrue(any(h and 'CITY_INDEX_META' in stmts[0].shape for stmts, h in plan))
        self.assertTrue(any(h and stmts[0].shape.startswith('INSERT OR REPLACE INTO SITE_TOTALS ')
                            for stmts, h in plan))
        # Light statements stay one to a unit, in file order.
        flat = [s.sql for stmts, _ in plan for s in stmts]
        self.assertEqual(flat, [s.sql for s in da.split_statements(dp.D1_CITY_INDEX_SQL)])
        self.assertFalse(any(h for stmts, h in plan if stmts[0].shape.startswith('CREATE TABLE')))
        self.assertTrue(any(not h and stmts[0].shape == 'DROP TABLE IF EXISTS MAP_CELLS'
                            for stmts, h in plan))

    def test_a_scoped_delete_is_not_glued(self):
        plan = units("DELETE FROM t WHERE id = 'x';\nINSERT INTO t VALUES ('x');")
        self.assertEqual([len(s) for s, _ in plan], [1, 1])
        self.assertEqual([h for _, h in plan], [False, False])


class ApplyTest(unittest.TestCase):
    def test_light_statements_share_requests_and_rebuilds_go_alone(self):
        sql = ''.join(f"INSERT INTO t VALUES ({i});\n" for i in range(50)) + dp.D1_CITY_INDEX_SQL
        fake = FakeD1()
        a, sleeps = applier(fake)
        a.run(units(sql))
        sent = fake.statements()
        self.assertEqual(sent[0].count(';'), da.START_STATEMENTS)
        joined = ';\n'.join(sent)
        for stmt in da.split_statements(sql):
            self.assertIn(stmt.sql, joined)
        self.assertEqual(a.statements, len(da.split_statements(sql)))
        rebuild = next(b for b in sent if b.startswith('DELETE FROM city_index'))
        self.assertEqual(rebuild.count(';'), 2)
        self.assertTrue(all(s >= da.MIN_PAUSE for s in sleeps))
        self.assertEqual(len(sleeps), len(sent))

    def test_requests_grow_while_fast_and_shrink_when_slow(self):
        sql = ''.join(f"INSERT INTO t VALUES ({i});\n" for i in range(400))
        fast = FakeD1(ms=1.0)
        a, _ = applier(fast)
        a.run(units(sql))
        sizes = [b.count(';') for b in fast.statements()]
        self.assertEqual(sizes[:3], [20, 40, 80])
        slow = FakeD1(ms=200.0)   # 20 statements = 4 s: next request 20 * 700 / 4000 = 3
        a, _ = applier(slow)
        a.run(units(sql))
        sizes = [b.count(';') for b in slow.statements()]
        self.assertEqual(sizes[0], 20)
        self.assertEqual(max(sizes[1:]), 3)

    def test_byte_cap(self):
        row = "INSERT INTO t VALUES ('" + 'x' * 1000 + "');\n"
        fake = FakeD1()
        a, _ = applier(fake)
        a.max_bytes = 5000
        a.run(units(row * 20))
        self.assertTrue(all(len(b) <= 5200 for b in fake.statements()))
        self.assertEqual(a.statements, 20)

    def test_busy_d1_is_waited_out(self):
        busy = (503, {'success': False, 'errors': [
            {'code': 7429, 'message': 'D1 DB is overloaded. Requests queued for too long.'}]}, None)
        limited = (429, {'success': False, 'errors': []}, 7.0)
        fake = FakeD1(plan={1: busy, 2: limited, 3: (0, {'errors': [{'message': 'no answer (TimeoutError)'}]}, None)})
        a, sleeps = applier(fake)
        a.run(units("INSERT INTO t VALUES (1);"))
        self.assertEqual(len(fake.bodies), 4)
        self.assertEqual(sleeps[:3], [2, 7.0, 8])
        self.assertEqual(a.retries, 3)
        self.assertEqual(a.statements, 1)

    def test_busy_through_every_try_fails(self):
        busy = (503, {'success': False, 'errors': [{'message': 'overloaded'}]}, None)
        fake = FakeD1(plan={i: busy for i in range(1, da.TRIES + 1)})
        a, _ = applier(fake)
        with self.assertRaises(da.Failed):
            a.run(units("INSERT INTO t VALUES (1);"))

    def test_a_refused_statement_is_found_by_halves_then_stops(self):
        sql = ''.join(f"INSERT INTO t VALUES ({i});\n" for i in range(8)) + 'BOGUS 1;\n'
        sql += ''.join(f"INSERT INTO t VALUES ({i});\n" for i in range(8, 12))
        fake = FakeD1(bad='BOGUS')
        a, _ = applier(fake)
        with self.assertRaises(da.Refused):
            a.run(units(sql))
        self.assertEqual(fake.statements()[-1], 'BOGUS 1;')
        self.assertEqual(a.statements, 8)   # everything before it went in

    def test_too_big_halves_the_byte_cap(self):
        row = "INSERT INTO t VALUES ('" + 'x' * 1000 + "');\n"
        fake = FakeD1(too_big_over=6000)
        a, _ = applier(fake)
        a.run(units(row * 20))
        self.assertEqual(a.statements, 20)
        self.assertLess(a.max_bytes, da.MAX_BYTES)

    def test_no_access_stops_at_once(self):
        fake = FakeD1(plan={1: (403, {'success': False, 'errors': [
            {'code': 10000, 'message': 'Authentication error'}]}, None)})
        a, _ = applier(fake)
        with self.assertRaises(da.Failed):
            a.run(units("INSERT INTO t VALUES (1);\nINSERT INTO t VALUES (2);"))
        self.assertEqual(len(fake.bodies), 1)

    def test_a_refused_rebuild_is_not_split(self):
        fake = FakeD1(bad='city_index SELECT')
        a, _ = applier(fake)
        with self.assertRaises(da.Refused):
            a.run(units(dp.D1_CITY_INDEX_SQL))
        self.assertTrue(fake.statements()[-1].startswith('DELETE FROM city_index'))

    def test_durations_and_rows_are_summed(self):
        fake = FakeD1(ms=3.0)
        a, _ = applier(fake)
        a.run(units("INSERT INTO t VALUES (1);\nINSERT INTO t VALUES (2);"))
        self.assertEqual(a.d1_ms, 6.0)
        self.assertEqual((a.rows_read, a.rows_written), (4, 2))
        self.assertIn('2 statements in 1 requests', a.summary(1.0))


class MainTest(unittest.TestCase):
    def setUp(self):
        self.dir = tempfile.TemporaryDirectory()
        self.addCleanup(self.dir.cleanup)
        self.env = {k: os.environ.pop(k) for k in ('CLOUDFLARE_API_TOKEN', 'CLOUDFLARE_ACCOUNT_ID')
                    if k in os.environ}
        self.addCleanup(os.environ.update, self.env)

    def write(self, sql):
        path = os.path.join(self.dir.name, 'f.sql')
        with open(path, 'w', encoding='utf-8') as fh:
            fh.write(sql)
        return path

    def test_exit_codes(self):
        self.assertEqual(da.main(['dinescores', self.write('INSERT INTO t VALUES (1);')]), 1)
        self.assertEqual(da.main(['dinescores', self.write('DROP TABLE t;')]), da.EXIT_IMPORT_WHOLE)
        self.assertEqual(da.main(['dinescores', self.write("SELECT 'cut")]), da.EXIT_IMPORT_WHOLE)
        self.assertEqual(da.main(['dinescores', self.write(dp.D1_CITY_INDEX_SQL), '--dry-run']), 0)


if __name__ == '__main__':
    unittest.main()
