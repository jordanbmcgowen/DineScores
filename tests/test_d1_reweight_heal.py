"""scripts/d1_reweight.py: the one-time heal of D1 rows graded from a run's
own records (before 2026-12-14), on an in-memory SQLite copy of the schema
read through scripts/d1_export.py's grades export. No network."""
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
import d1_reweight as rw  # noqa: E402

ROACHES = 'Live cockroaches observed in the kitchen.'
DEAD_ROACH = 'One dead cockroach observed on a glue trap.'
CLEAN_LINE = 'Wiping cloths not stored in sanitizer.'
STAMP = '2026-12-01T10:00:00+00:00'
ROACH_SUMMARY = json.dumps([{'text': 'Roaches found', 'severity': 'CRITICAL', 'verbatim': 'x'}])


class HealTests(unittest.TestCase):
    def setUp(self):
        self.db = sqlite3.connect(':memory:')
        self.db.row_factory = sqlite3.Row
        self.db.executescript(dp.D1_SCHEMA_SQL)
        self.addCleanup(self.db.close)

    def put(self, rid, rs, ws, vg, visits, source='Test County', summaries='[]', day=None):
        """A stored row as the old upsert left it, and its stored inspections:
        visits are (day, score, type, lines), newest first."""
        day = day or visits[0][0]
        self.db.execute(
            'INSERT INTO restaurants (id, name, city, state, source, inspection_date, risk_score, weighted_score,'
            ' vetted_grade, infractions, summaries, updated_at) VALUES (?,?,?,?,?,?,?,?,?,?,?,?)',
            (rid, 'Place ' + rid, 'Town', 'TX', source, day, rs, ws, vg, '[]', summaries, STAMP))
        for n, (d, score, kind, lines) in enumerate(visits):
            iid = dp.make_inspection_id(rid, d) + (f'_{n}' if kind else '')
            self.db.execute(
                'INSERT INTO inspections (id, restaurant_id, inspection_date, risk_score, inspection_type, violations)'
                ' VALUES (?,?,?,?,?,?)',
                (iid, rid, d, score, kind, json.dumps([['pest_control', 'priority', t] for t in lines])))

    def fake_query(self, url, token, sql, params, tries=6):
        return [dict(r) for r in self.db.execute(sql, params).fetchall()]

    def export(self):
        with tempfile.TemporaryDirectory() as tmp:
            out = os.path.join(tmp, 'export.jsonl.gz')
            env = {'CLOUDFLARE_API_TOKEN': 'x', 'CLOUDFLARE_ACCOUNT_ID': 'y'}
            with mock.patch.dict(os.environ, env), mock.patch.object(d1_export, 'query', self.fake_query), \
                    mock.patch.object(d1_export.time, 'sleep'), mock.patch('builtins.print'):
                d1_export.export_grades(out, page_size=4)
            return rw.load_export(out)

    def heal(self):
        header, rows = self.export()
        results = [rw.reweight_row(r, {}) for r in rows]
        sql, counts = rw.seed_sql(results)
        self.db.executescript(sql)
        return {r['id']: r for r in results}, counts, sql

    def row(self, rid):
        return tuple(self.db.execute('SELECT weighted_score, vetted_grade FROM restaurants WHERE id = ?',
                                     (rid,)).fetchone())

    def test_a_newest_only_row_takes_the_blend_of_every_stored_visit(self):
        self.put('a', 72, 72, 'C', [('2026-11-02', 72, None, [CLEAN_LINE]), ('2026-06-01', 92, None, []),
                                    ('2026-01-05', 95, None, [])])
        results, counts, _ = self.heal()
        self.assertEqual(self.row('a'), (80, 'B'))
        self.assertEqual(results['a']['cap_how'], 'text')
        self.assertEqual(counts['restaurants'], 1)

    def test_a_text_f_over_good_scores_stays_an_f_with_the_new_blend(self):
        self.put('b', 85, 85, 'F', [('2026-11-02', 85, None, [ROACHES]), ('2026-06-01', 95, None, []),
                                    ('2026-01-05', 95, None, [])])
        results, _, _ = self.heal()
        self.assertEqual(self.row('b'), (89, 'F'))
        self.assertEqual(results['b']['cap_how'], 'certain_f')

    def test_an_f_the_blend_explained_is_read_from_the_newest_text(self):
        visits = [('2026-11-02', 75, None, [CLEAN_LINE]), ('2026-06-01', 90, None, []), ('2026-01-05', 50, None, [])]
        self.put('c', 75, 68, 'F', visits)
        self.put('d', 75, 68, 'F', [(visits[0][0], 75, None, [ROACHES])] + visits[1:])
        self.heal()
        self.assertEqual(self.row('c'), (77, 'C'), 'no pest on the newest visit: the blend decides')
        self.assertEqual(self.row('d'), (77, 'F'), 'roaches on the newest visit keep the F')

    def test_cut_text_falls_back_on_the_stored_summaries(self):
        cut = ['Line %d ' % n + 'x' * 30 for n in range(20)]          # 20 lines: may hide a 21st
        visits = [('2026-11-02', 75, None, cut), ('2026-06-01', 90, None, []), ('2026-01-05', 50, None, [])]
        self.put('e', 75, 68, 'F', visits, summaries=ROACH_SUMMARY)
        self.put('f', 75, 68, 'F', visits, summaries='[]')
        self.put('g', 75, 68, 'F', visits, summaries='not json')
        results, _, _ = self.heal()
        self.assertEqual(self.row('e'), (77, 'F'))
        self.assertEqual(self.row('f'), (77, 'C'))
        self.assertEqual(self.row('g'), (77, 'F'), 'unreadable summaries keep the stored letter')
        self.assertEqual([results[k]['cap_how'] for k in 'efg'], ['summary', 'summary', 'kept'])

    def test_a_minor_pest_c_stays_a_c(self):
        self.put('h', 85, 85, 'C', [('2026-11-02', 85, None, [DEAD_ROACH]), ('2026-06-01', 95, None, []),
                                    ('2026-01-05', 95, None, [])])
        self.put('i', 78, 78, 'C', [('2026-11-02', 78, None, [DEAD_ROACH]), ('2026-06-01', 95, None, []),
                                    ('2026-01-05', 95, None, [])])
        self.heal()
        self.assertEqual(self.row('h'), (89, 'C'))
        self.assertEqual(self.row('i'), (85, 'C'), 'the C the old blend explained is read from the text')

    def test_a_c_is_never_raised_to_an_f_by_a_reread(self):
        self.put('j', 78, 78, 'C', [('2026-11-02', 78, None, [ROACHES]), ('2026-06-01', 95, None, [])])
        self.heal()
        self.assertEqual(self.row('j'), (84, 'C'))

    def test_a_reopening_on_top_is_a_c_held_in_the_band(self):
        self.put('k', 70, 69, 'C', [('2026-11-10', 70, dp.REOPENING_TYPE, []), ('2026-11-01', 60, None, [ROACHES]),
                                    ('2026-06-01', 95, None, [])], day='2026-11-10')
        self.put('l', 70, 70, 'C', [('2026-11-10', 70, dp.REOPENING_TYPE, []), ('2026-11-01', 60, None, []),
                                    ('2026-06-01', 40, None, [])], day='2026-11-10')
        results, _, _ = self.heal()
        self.assertEqual(self.row('k'), (70, 'C'))      # 69.5 rounds half up
        self.assertEqual(self.row('l'), (70, 'C'))      # 64 held at the band's floor
        self.assertEqual(results['k']['cap_how'], 'reopening')

    def test_rows_that_do_not_match_their_history_are_left_alone(self):
        self.put('m', 90, 90, 'A', [('2026-11-02', 90, None, []), ('2026-06-01', 50, None, [])],
                 day='2026-10-01')
        self.put('n', 90, 90, 'A', [('2026-11-02', None, None, [])])
        results, counts, _ = self.heal()
        self.assertEqual(results['m']['skip'], 'newest_day_not_row_date')
        self.assertEqual(results['n']['skip'], 'no_scored_visit')
        self.assertEqual((self.row('m'), self.row('n')), ((90, 'A'), (90, 'A')))
        self.assertEqual(counts['restaurants'], 0)

    def test_the_seed_is_guarded_and_loads_twice_safely(self):
        self.put('o', 72, 72, 'C', [('2026-11-02', 72, None, []), ('2026-06-01', 92, None, []),
                                    ('2026-01-05', 95, None, [])])
        self.put('p', 72, 72, 'C', [('2026-11-02', 72, None, []), ('2026-06-01', 92, None, []),
                                    ('2026-01-05', 95, None, [])])
        header, rows = self.export()
        sql, _ = rw.seed_sql([rw.reweight_row(r, {}) for r in rows])
        # a refresh rewrote 'p' after the export
        self.db.execute("UPDATE restaurants SET weighted_score = 99, vetted_grade = 'A', "
                        "updated_at = '2026-12-14T00:00:00+00:00' WHERE id = 'p'")
        self.db.executescript(sql)
        self.assertEqual((self.row('o'), self.row('p')), ((80, 'B'), (99, 'A')))
        before = self.db.total_changes
        self.db.executescript(sql[:sql.index('CREATE TABLE IF NOT EXISTS city_index')])
        self.assertEqual(self.db.total_changes, before, 'a second load changes nothing')
        self.assertNotIn('updated_at =', sql.split(') AS v')[0])

    def test_the_refresh_agrees_with_the_heal(self):
        """After the heal, the refresh's own re-weight of the same rows moves
        nothing: both read the same rules."""
        self.put('q', 72, 72, 'C', [('2026-11-02', 72, None, [CLEAN_LINE]), ('2026-06-01', 92, None, []),
                                    ('2026-01-05', 95, None, [])])
        self.put('r', 85, 85, 'F', [('2026-11-02', 85, None, [ROACHES]), ('2026-06-01', 95, None, [])])
        self.put('s', 75, 68, 'F', [('2026-11-02', 75, None, [ROACHES]), ('2026-06-01', 90, None, []),
                                    ('2026-01-05', 50, None, [])])
        self.put('t', 78, 78, 'C', [('2026-11-02', 78, None, [DEAD_ROACH]), ('2026-06-01', 95, None, [])])
        self.put('u', 75, 68, 'F', [('2026-11-02', 75, None, [CLEAN_LINE]), ('2026-06-01', 90, None, []),
                                    ('2026-01-05', 50, None, [])])
        self.heal()
        healed = {k: self.row(k) for k in 'qrstu'}
        before = self.db.total_changes
        for stmt in dp._d1_reweight_sql(list('qrstu'), {}, '2026-12-20T00:00:00+00:00'):
            self.db.executescript(stmt)
        self.assertEqual(self.db.total_changes, before)
        self.assertEqual({k: self.row(k) for k in 'qrstu'}, healed)

    def test_the_report_counts_moves_and_data_js_agreement(self):
        self.put('v', 72, 72, 'C', [('2026-11-02', 72, None, []), ('2026-06-01', 92, None, []),
                                    ('2026-01-05', 95, None, [])])
        self.put('w', 95, 95, 'A', [('2026-11-02', 95, None, [])])
        header, rows = self.export()
        results = [rw.reweight_row(r, {}) for r in rows]
        s = rw.summarize(results, {'v': 'B', 'w': 'A'})
        self.assertEqual((s['changed'], s['letters_moved'], s['transitions'][('C', 'B')]), (1, 1, 1))
        self.assertEqual((s['data_js']['before'], s['data_js']['after'], s['data_js']['embedded']), (1, 2, 2))
        md = rw.report_md(s, header)
        self.assertIn('| C | ', md)
        self.assertIn('Test County', md)

    def test_main_writes_the_report_and_the_seed(self):
        self.put('x', 72, 72, 'C', [('2026-11-02', 72, None, []), ('2026-06-01', 92, None, []),
                                    ('2026-01-05', 95, None, [])])
        with tempfile.TemporaryDirectory() as tmp:
            out = os.path.join(tmp, 'export.jsonl.gz')
            env = {'CLOUDFLARE_API_TOKEN': 'x', 'CLOUDFLARE_ACCOUNT_ID': 'y'}
            with mock.patch.dict(os.environ, env), mock.patch.object(d1_export, 'query', self.fake_query), \
                    mock.patch.object(d1_export.time, 'sleep'), mock.patch('builtins.print'):
                d1_export.export_grades(out)
            seed = os.path.join(tmp, 'seed.sql.gz')
            with mock.patch('builtins.print'):
                rw.main(['--export', out, '--report-dir', tmp, '--seed', seed, '--jev-cache', tmp])
            with gzip.open(seed, 'rt') as f:
                sql = f.read()
            with gzip.open(os.path.join(tmp, 'changes.jsonl.gz'), 'rt') as f:
                changes = [json.loads(line) for line in f]
        self.assertIn("('x','2026-11-02','2026-12-01T10:00:00+00:00',72,'C',80,'B')", sql)
        self.assertEqual([c['id'] for c in changes], ['x'])

    def test_the_blend_is_the_sqls(self):
        for scores in ([84, 85], [85, 84, 90], [70], [69, 72, 75], [100, 0, 0]):
            n = sum(s * w for s, w in zip(scores, (6, 3, 1)))
            d = sum((6, 3, 1)[:len(scores)])
            got = self.db.execute('SELECT CAST(ROUND(? * 1.0 / ?) AS INTEGER)', (n, d)).fetchone()[0]
            self.assertEqual(rw.blend(scores), got, scores)


if __name__ == '__main__':
    unittest.main()
