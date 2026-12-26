"""scripts/hawaii_followups.py: Hawaii's stored rechecks out of the grade.
No network; made-up places."""
import json
import os
import sqlite3
import sys
import unittest

sys.path.insert(0, os.path.join(os.path.dirname(__file__), '..'))
sys.path.insert(0, os.path.join(os.path.dirname(__file__), '..', 'scripts'))

import dinescores_pipeline as dp  # noqa: E402
import hawaii_followups as hf  # noqa: E402

NOW = '2026-12-22T06:00:00+00:00'


def G(tag):
    """An inspection id shaped like the portal's."""
    return f'00000000-0000-0000-0000-0000000000{tag}'
OLD = '2026-12-16T10:00:00+00:00'


def _insp(rid, day, iid, color, score, ftype=False, lines=1):
    vio = [['temperature_control', 'priority', f'22: 11-50-34(f) Cold holding at 50F, cooler {n}.']
           for n in range(lines)]
    return {'id': f'{rid}_{day.replace("-", "")}_{iid}', 'inspection_date': day, 'risk_score': score,
            'original_score': None,
            'inspection_type': 'SoH Food Inspection (NEW)' + (' (Follow-up)' if ftype else ''),
            'results': f'{color} placard' if color else '', 'violations': json.dumps(vio),
            'source_id': iid}


def _row(rid, insps, grade, ws):
    newest = max(insps, key=lambda i: i['inspection_date'])
    return {'id': rid, 'name': f'Cafe {rid}', 'city': 'Honolulu', 'state': 'HI', 'metro': '',
            'source': hf.SOURCE, 'inspection_date': newest['inspection_date'],
            'original_score': None, 'risk_score': newest['risk_score'], 'weighted_score': ws,
            'vetted_grade': grade, 'infractions': '[]', 'summaries': '[]',
            'inspection_count': len(insps), 'updated_at': OLD, 'inspections': insps}


class PlanTests(unittest.TestCase):
    def setUp(self):
        # yellow routine, yellow recheck (type says so), green recheck (the probe says so)
        self.a = _row('aaaa000000000001', [
            _insp('aaaa000000000001', '2026-10-01', G('a1'), 'Yellow', 79, lines=3),
            _insp('aaaa000000000001', '2026-10-03', G('f1'), 'Yellow', 79, ftype=True, lines=3),
            _insp('aaaa000000000001', '2026-10-05', G('f2'), 'Green', 100, lines=0)], 'A', 93)
        # a routine visit only: untouched
        self.b = _row('bbbb000000000002', [_insp('bbbb000000000002', '2026-10-01', G('a2'), 'Green', 95)], 'A', 95)
        # only a recheck stored: left for after the history load
        self.c = _row('cccc000000000003', [_insp('cccc000000000003', '2026-09-02', G('f3'), 'Green', 100)], 'A', 100)
        # a green recheck that still lists findings (Hideaway By Aloha Prime, Kihei)
        self.e = _row('eeee000000000005', [
            _insp('eeee000000000005', '2026-10-27', G('a5'), 'Yellow', 76, lines=6),
            _insp('eeee000000000005', '2026-10-28', G('f6'), 'Green', 89, lines=4)], 'B', 85)
        # red recheck then green: closure graded, reopening counted
        self.d = _row('dddd000000000004', [
            _insp('dddd000000000004', '2026-11-01', G('a4'), 'Yellow', 79),
            _insp('dddd000000000004', '2026-11-03', G('f4'), 'Red', 65),
            _insp('dddd000000000004', '2026-11-04', G('f5'), 'Green', 100)], 'B', 88)
        self.purposes = {G(t).upper(): 'Follow-up' for t in ('f2', 'f3', 'f4', 'f5', 'f6')}
        self.purposes.update({G(t).upper(): 'Routine' for t in ('a1', 'a2', 'a4', 'a5')})

    def test_plan(self):
        p = hf.plan([self.a, self.b, self.c, self.d], self.purposes)
        by = {m['row']['id']: m for m in p['items']}
        self.assertEqual(sorted(by), ['aaaa000000000001', 'dddd000000000004'])
        a = by['aaaa000000000001']
        self.assertEqual([i['source_id'] for i in a['remove']], [G('f1'), G('f2')])
        self.assertEqual([(i['source_id'], s) for i, s in a['events']], [(G('f2'), 'violations_corrected')])
        self.assertEqual(a['rebuild']['inspection_date'], '2026-10-01')
        self.assertEqual(a['history'], [['2026-10-01', 79]])
        d = by['dddd000000000004']
        self.assertEqual([i['source_id'] for i in d['remove']], [G('f5')])
        self.assertEqual([(i['source_id'], s) for i, s in d['events']], [(G('f5'), dp.REOPENING_STATUS)])
        self.assertEqual(p['stats']['left alone: no full visit stored'], 1)

    def test_a_recheck_that_still_lists_findings_gets_no_event(self):
        p = hf.plan([self.e], self.purposes)
        (item,) = p['items']
        self.assertEqual([i['source_id'] for i in item['remove']], [G('f6')])
        self.assertEqual(item['events'], [])
        self.assertEqual(item['history'], [['2026-10-27', 76]])

    def test_retract_the_first_seeds_wrong_events(self):
        wrong = hf.retract_plan([self.a, self.b, self.c, self.d, self.e], self.purposes)
        self.assertEqual([(rid, i['source_id']) for rid, i in wrong], [('eeee000000000005', G('f6'))],
                         'only a green recheck that still listed findings, at a place that kept a full visit')
        sql = hf.retract_sql(wrong, ('2026-04-01', '2026-08-31'))
        self.assertNotIn('LIKE', sql, 'D1 refuses a LIKE pattern over 50 bytes')
        db = sqlite3.connect(':memory:')
        db.executescript(dp.D1_FOLLOWUP_SCHEMA_SQL)
        rows = [('eeee000000000005', '2026-10-28', G('f6')), ('aaaa000000000001', '2026-10-05', G('f2')),
                ('aaaa000000000001', '2026-05-02', G('f7')), ('aaaa000000000001', '2026-03-30', G('f8'))]
        for rid, day, iid in rows:
            v = dp._d1_followup_row(rid, {'followup_status': 'violations_corrected', 'inspection_date': day,
                                          'source_url': hf.URL.format(iid)})
            db.execute('INSERT INTO inspection_followups VALUES ' + v)
        for _ in range(2):
            db.executescript(sql)
        left = sorted(r[0] for r in db.execute('SELECT inspection_date FROM inspection_followups'))
        self.assertEqual(left, ['2026-03-30', '2026-10-05'],
                         'the wrong event and the chunk window go; a true event and older ones stay')
        content = 'window.DATA = ' + json.dumps([
            {'i': 'eeee000000000005', 's': 'HI', 'd': '2026-10-27', 'fx': '2026-10-28'},
            {'i': 'aaaa000000000001', 's': 'HI', 'd': '2026-10-01', 'fx': '2026-10-05'},
            {'i': 'ffff000000000006', 's': 'HI', 'd': '2026-05-01', 'fx': '2026-05-02'}]) + ';\n'
        new, n = hf.retract_data_js(content, wrong, ('2026-04-01', '2026-08-31'))
        out = {r['i']: r for r in json.loads(new.split('window.DATA = ', 1)[1].rstrip().rstrip(';'))}
        self.assertEqual(n, 2)
        self.assertNotIn('fx', out['eeee000000000005'])
        self.assertNotIn('fx', out['ffff000000000006'])
        self.assertEqual(out['aaaa000000000001']['fx'], '2026-10-05')

    def test_another_tenant(self):
        try:
            hf.set_source('Placer County Health Dept', 'pchd')
            self.assertIn('/pchd/inspection/?inspectionID=', hf.URL)
            rows = [dict(self.a, source='Placer County Health Dept'), self.b]
            p = hf.plan(rows, self.purposes)
            self.assertEqual([m['row']['id'] for m in p['items']], ['aaaa000000000001'],
                             "only the named source's places")
        finally:
            hf.set_source('Hawaii Health Dept', 'soh')

    def test_seed_in_sqlite(self):
        p = hf.plan([self.a, self.b, self.d], self.purposes)
        sql, _ = hf.seed_sql(p, NOW)
        db = sqlite3.connect(':memory:')
        db.executescript(dp.D1_SCHEMA_SQL)
        db.executescript(dp.D1_FOLLOWUP_SCHEMA_SQL)
        for row in (self.a, self.b, self.d):
            db.execute('INSERT INTO restaurants (id,name,city,state,inspection_date,risk_score,weighted_score,'
                       'vetted_grade,infractions,summaries,inspection_count,source,updated_at) '
                       'VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?)',
                       (row['id'], row['name'], 'Honolulu', 'HI', row['inspection_date'], row['risk_score'],
                        row['weighted_score'], row['vetted_grade'], '[]', '[]', row['inspection_count'],
                        hf.SOURCE, OLD))
            for i in row['inspections']:
                db.execute('INSERT INTO inspections (id,restaurant_id,inspection_date,risk_score,original_score,'
                           'inspection_type,results,violations,source_id,source_url) VALUES (?,?,?,?,?,?,?,?,?,?)',
                           (i['id'], row['id'], i['inspection_date'], i['risk_score'], None,
                            i['inspection_type'], i['results'], i['violations'], i['source_id'],
                            hf.URL.format(i['source_id'])))
        for _ in range(2):          # loads twice safely
            db.executescript(sql)
        got = dict((r[0], r[1:]) for r in db.execute(
            'SELECT id, inspection_date, risk_score, weighted_score, vetted_grade, inspection_count FROM restaurants'))
        self.assertEqual(got['aaaa000000000001'], ('2026-10-01', 79, 79, 'C', 1))
        self.assertEqual(got['bbbb000000000002'][3], 'A', 'untouched')
        self.assertEqual(got['dddd000000000004'][0], '2026-11-04')
        self.assertEqual(got['dddd000000000004'][3], 'C', 'reopened after a closure: a C')
        fus = sorted(db.execute('SELECT restaurant_id, inspection_date, status FROM inspection_followups'))
        self.assertEqual(fus, [('aaaa000000000001', '2026-10-05', 'violations_corrected'),
                               ('dddd000000000004', '2026-11-04', 'cleared_to_reopen')])
        left = sorted(r[0] for r in db.execute(
            "SELECT source_id FROM inspections WHERE restaurant_id = 'aaaa000000000001'"))
        self.assertEqual(left, [G('a1')])

    def test_rewritten_rows_are_left_alone(self):
        p = hf.plan([self.a], self.purposes)
        sql, _ = hf.seed_sql(p, NOW)
        self.assertIn(f"updated_at = '{OLD}'", sql)

    def test_data_js(self):
        p = hf.plan([self.a, self.d], self.purposes)
        recs = [{'i': 'aaaa000000000001', 'n': 'Cafe', 'c': 'Honolulu', 's': 'HI', 'd': '2026-10-05', 'rs': 98,
                 'h': [['2026-10-05', 98], ['2026-10-03', 79], ['2026-10-01', 79]], 'ws': 89, 'vg': 'B',
                 'inf': [], 'vs': [], 'ic': 3},
                {'i': 'zzzz', 'n': 'Other', 'd': '2026-10-01', 'rs': 90, 'h': [['2026-10-01', 90]], 'vg': 'A'}]
        content = 'window.DATA = ' + json.dumps(recs) + ';\n'
        new, stats = hf.clean_data_js(content, p)
        out = {r['i']: r for r in json.loads(new.split('window.DATA = ', 1)[1].rstrip().rstrip(';'))}
        a = out['aaaa000000000001']
        self.assertEqual((a['d'], a['rs'], a['vg'], a['fx'], a['h']), ('2026-10-01', 79, 'C', '2026-10-05',
                                                                      [['2026-10-01', 79]]))
        self.assertEqual(out['zzzz']['vg'], 'A')
        self.assertEqual(stats['records changed'], 1)


if __name__ == '__main__':
    unittest.main()
