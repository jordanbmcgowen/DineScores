"""scripts/sacramento_followups.py: Sacramento's stored follow-up visits out of
the grade. No network; made-up places."""
import json
import os
import sqlite3
import sys
import unittest

sys.path.insert(0, os.path.join(os.path.dirname(__file__), '..'))
sys.path.insert(0, os.path.join(os.path.dirname(__file__), '..', 'scripts'))

import dinescores_pipeline as dp  # noqa: E402
import sacramento_followups as sf  # noqa: E402

NOW = '2026-12-24T23:00:00+00:00'
OLD = '2026-12-20T15:00:00+00:00'
SCORES = dict(dp.SACRAMENTO_RESULT_RISK)


def _insp(rid, day, kind, result, fid='FA1'):
    """A visit as fetch_sacramento stored it."""
    return {'id': f'{rid}_{day.replace("-", "")}', 'inspection_date': day,
            'risk_score': SCORES.get(result.upper(), 70), 'original_score': None, 'inspection_type': kind,
            'results': result, 'violations': '[]', 'source_id': f'sac_{fid}_{day}'}


def _row(rid, insps, grade, ws):
    newest = max(insps, key=lambda i: i['inspection_date'])
    return {'id': rid, 'name': f'Sample Cafe {rid[:4]}', 'city': 'Sacramento', 'state': 'CA', 'metro': 'Sacramento',
            'source': sf.SOURCE, 'inspection_date': newest['inspection_date'], 'original_score': None,
            'risk_score': newest['risk_score'], 'weighted_score': ws, 'vetted_grade': grade,
            'infractions': '[]', 'summaries': '[]', 'inspection_count': len(insps), 'updated_at': OLD,
            'inspections': insps}


A, B, C, D, E, F, G = (c * 4 + '00000000000' + str(n) for n, c in enumerate('abcdefg', 1))


class Base(unittest.TestCase):

    def setUp(self):
        # a conditional pass, then the follow-up that read PASS two days later
        self.a = _row(A, [_insp(A, '2026-03-02', 'ROUTINE', 'Pass'),
                          _insp(A, '2026-10-05', 'ROUTINE', 'Conditional Pass'),
                          _insp(A, '2026-10-07', 'FOLLOW-UP', 'Pass')], 'A', 91)
        # routine visits only: untouched
        self.b = _row(B, [_insp(B, '2026-10-01', 'ROUTINE', 'Pass')], 'A', 100)
        # closed, still closed the next day, reopened the day after
        self.c = _row(C, [_insp(C, '2026-05-04', 'ROUTINE', 'Pass'),
                          _insp(C, '2026-11-02', 'ROUTINE', 'Closed'),
                          _insp(C, '2026-11-03', 'FOLLOW-UP', 'Closed'),
                          _insp(C, '2026-11-04', 'FOLLOW-UP', 'Pass'),
                          _insp(C, '2026-11-20', 'FOLLOW-UP', 'Pass')], 'A', 94)
        # a follow-up that closed the place stays; the permit is reinstated by phone
        self.d = _row(D, [_insp(D, '2026-09-01', 'ROUTINE', 'Conditional Pass'),
                          _insp(D, '2026-09-03', 'FOLLOW-UP', 'Suspension Of Permit To Operate'),
                          _insp(D, '2026-09-08', '/GFCI Phone Approval',
                                'Reinstatement Of Permit Following Suspension')], 'C', 70)
        # a food truck: its yearly permit visit and that visit's follow-up are left as stored
        self.e = _row(E, [_insp(E, '2024-05-16', 'ROUTINE', 'Pass'),
                          _insp(E, '2026-01-15', 'INITIAL/PERMIT (EH)', 'Critical Violations'),
                          _insp(E, '2026-01-27', 'FOLLOW-UP', 'In Compliance')], 'B', 88)
        # only a follow-up stored (its routine visit is older than the history): left alone
        self.f = _row(F, [_insp(F, '2024-01-04', 'FOLLOW-UP', 'Pass')], 'A', 100)
        # a visit already read from the county's reports closes the place; the layer's follow-up reopens it
        portal = dict(_insp(G, '2026-12-01', 'Routine', 'Closed'), risk_score=65,
                      source_id='00000000-0000-0000-0000-00000000000a')
        self.g = _row(G, [portal, _insp(G, '2026-12-03', 'FOLLOW-UP', 'Pass')], 'A', 86)
        self.rows = [self.a, self.b, self.c, self.d, self.e, self.f, self.g]


class PlanTests(Base):

    def test_plan(self):
        p = sf.plan(self.rows)
        by = {m['row']['id']: m for m in p['items']}
        self.assertEqual(sorted(by), sorted([A, C, D, G]))
        a = by[A]
        self.assertEqual([i['inspection_date'] for i in a['remove']], ['2026-10-07'])
        self.assertEqual(a['events'], [])
        self.assertEqual(a['rebuild']['inspection_date'], '2026-10-05')
        self.assertEqual(a['history'], [['2026-10-05', 70], ['2026-03-02', 100]])
        c = by[C]
        self.assertEqual([i['inspection_date'] for i in c['remove']], ['2026-11-03', '2026-11-04', '2026-11-20'])
        self.assertEqual([(i['inspection_date'], s) for i, s in c['events']], [('2026-11-04', dp.REOPENING_STATUS)])
        d = by[D]
        self.assertEqual([i['inspection_date'] for i in d['remove']], ['2026-09-08'])
        self.assertEqual([i['inspection_date'] for i, _ in d['events']], ['2026-09-08'])
        self.assertEqual([i['inspection_date'] for i in d['kept']], ['2026-09-03', '2026-09-01'])
        g = by[G]
        self.assertEqual([i['inspection_date'] for i, _ in g['events']], ['2026-12-03'])
        self.assertEqual(p['stats']['left alone: no graded visit stored'], 1)
        self.assertEqual(p['stats']['visits deleted'], 6)
        self.assertEqual(p['stats']['reopenings written'], 3)

    def test_letters(self):
        got = sf.letters(sf.plan(self.rows))
        # A: 70 newest, then 100 -> 80 B. C: reopened after the closure -> C. D: the suspension the layer
        # scored 70 stays the newest visit -> C (unchanged). G: reopened after the portal's closure -> C.
        self.assertEqual(dict(got), {'A to B': 1, 'A to C': 2, 'letter unchanged': 1})

    def test_only_the_layers_places(self):
        other = dict(self.a, source='Sacramento County Health Dept')
        self.assertEqual(sf.plan([other])['items'], [])


class SeedTests(Base):

    def load(self):
        p = sf.plan(self.rows)
        sql, _ = sf.seed_sql(p, NOW)
        db = sqlite3.connect(':memory:')
        self.addCleanup(db.close)
        db.executescript(dp.D1_SCHEMA_SQL)
        db.executescript(dp.D1_FOLLOWUP_SCHEMA_SQL)
        for row in self.rows:
            db.execute('INSERT INTO restaurants (id,name,city,state,inspection_date,risk_score,weighted_score,'
                       'vetted_grade,infractions,summaries,inspection_count,source,updated_at) '
                       'VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?)',
                       (row['id'], row['name'], 'Sacramento', 'CA', row['inspection_date'], row['risk_score'],
                        row['weighted_score'], row['vetted_grade'], '[]', '[]', row['inspection_count'],
                        row['source'], OLD))
            for i in row['inspections']:
                db.execute('INSERT INTO inspections (id,restaurant_id,inspection_date,risk_score,original_score,'
                           'inspection_type,results,violations,source_id,source_url) VALUES (?,?,?,?,?,?,?,?,?,?)',
                           (i['id'], row['id'], i['inspection_date'], i['risk_score'], None, i['inspection_type'],
                            i['results'], i['violations'], i['source_id'], ''))
        return db, sql

    def test_seed_in_sqlite(self):
        db, sql = self.load()
        for _ in range(2):          # loads twice safely
            db.executescript(sql)
        got = dict((r[0], r[1:]) for r in db.execute(
            'SELECT id, inspection_date, risk_score, weighted_score, vetted_grade, inspection_count FROM restaurants'))
        self.assertEqual(got[A], ('2026-10-05', 70, 80, 'B', 2))
        self.assertEqual(got[B], ('2026-10-01', 100, 100, 'A', 1), 'untouched')
        # the closure is an F, the reopening after it a C that counts as a visit
        self.assertEqual((got[C][0], got[C][1], got[C][3]), ('2026-11-04', 70, 'C'))
        # the layer scored a suspended permit 70, so the reinstatement after it is the tag alone
        # (the county's own report of the suspension is an F once it is read again)
        self.assertEqual((got[D][0], got[D][1], got[D][3]), ('2026-09-03', 70, 'C'))
        self.assertEqual(got[E], ('2026-01-27', 100, 88, 'B', 3), 'a permit visit and its follow-up are left as stored')
        self.assertEqual(got[F], ('2024-01-04', 100, 100, 'A', 1), 'left alone')
        self.assertEqual((got[G][0], got[G][3]), ('2026-12-03', 'C'))
        fus = sorted(db.execute('SELECT restaurant_id, inspection_date, status, source_url FROM inspection_followups'))
        self.assertEqual(fus, [(C, '2026-11-04', 'cleared_to_reopen', dp.SACP_PAGE),
                               (D, '2026-09-08', 'cleared_to_reopen', dp.SACP_PAGE),
                               (G, '2026-12-03', 'cleared_to_reopen', dp.SACP_PAGE)])
        left = sorted(r[0] for r in db.execute('SELECT inspection_date || inspection_type FROM inspections '
                                               'WHERE restaurant_id = ?', (C,)))
        self.assertEqual(left, ['2026-05-04ROUTINE', '2026-11-02ROUTINE', f'2026-11-04{dp.REOPENING_TYPE}'])

    def test_a_row_rewritten_since_the_export_is_left_alone(self):
        db, sql = self.load()
        self.assertIn(f"updated_at = '{OLD}'", sql)
        db.execute("UPDATE restaurants SET updated_at = '2026-12-24T20:00:00+00:00', inspection_date = '2026-12-22', "
                   "risk_score = 93 WHERE id = ?", (A,))
        db.executescript(sql)
        self.assertEqual(db.execute('SELECT inspection_date, risk_score FROM restaurants WHERE id = ?',
                                    (A,)).fetchone(), ('2026-12-22', 93))

    def test_statements_stay_under_the_d1_limit_and_name_no_whole_table(self):
        _db, sql = self.load()
        for stmt in sql.split(';\n'):
            self.assertLess(len(stmt.encode()), 100_000)
            if 'AND source_id =' in stmt:           # a follow-up's delete: its id, its place and its source id
                self.assertRegex(stmt.strip(), r"^DELETE FROM inspections WHERE id = '[^']+' AND restaurant_id = ")


class DataJsTests(Base):

    def test_data_js(self):
        p = sf.plan(self.rows)
        recs = [{'i': A, 'n': 'Sample Cafe', 'c': 'Sacramento', 's': 'CA', 'd': '2026-10-07', 'rs': 100,
                 'h': [['2026-10-07', 100], ['2026-10-05', 70], ['2026-03-02', 100]], 'ws': 91, 'vg': 'A',
                 'inf': [], 'vs': [], 'ic': 3, 'src': sf.SOURCE, 'url': 'https://example.invalid/layer?FA1'},
                {'i': C, 'n': 'Sample Closed', 'c': 'Sacramento', 's': 'CA', 'd': '2026-11-20', 'rs': 100,
                 'h': [['2026-11-20', 100], ['2026-11-04', 100], ['2026-11-03', 40], ['2026-11-02', 40],
                       ['2026-05-04', 100]], 'ws': 94, 'vg': 'A', 'inf': [], 'ic': 5},
                {'i': 'zzzz', 'n': 'Other', 'd': '2026-10-01', 'rs': 90, 'h': [['2026-10-01', 90]], 'vg': 'A'}]
        content = 'window.DATA = ' + json.dumps(recs) + ';\n'
        new, stats = sf.clean_data_js(content, p)
        out = {r['i']: r for r in json.loads(new.split('window.DATA = ', 1)[1].rstrip().rstrip(';'))}
        a = out[A]
        self.assertEqual((a['d'], a['rs'], a['ws'], a['vg'], a['h'], a['ic']),
                         ('2026-10-05', 70, 80, 'B', [['2026-10-05', 70], ['2026-03-02', 100]], 2))
        self.assertEqual(a['url'], 'https://example.invalid/layer?FA1', "the place's own layer page")
        c = out[C]
        self.assertEqual((c['d'], c['rs'], c['vg'], c['ro']), ('2026-11-04', 70, 'C', '2026-11-04'))
        self.assertEqual(c['h'][:2], [['2026-11-04', 70, 'r'], ['2026-11-02', 40]])
        self.assertEqual(out['zzzz']['vg'], 'A')
        self.assertEqual(stats['records changed'], 2)
        self.assertEqual((stats['letter A to B'], stats['letter A to C']), (1, 1))


if __name__ == '__main__':
    unittest.main()
