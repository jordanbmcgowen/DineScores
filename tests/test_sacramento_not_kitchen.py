"""scripts/sacramento_not_kitchen.py: Sacramento's stormwater and pool reports
leave the stored kitchen inspections, a kitchen visit gets its own report's
result back, and the places are re-graded (no network, made-up places)."""
import json
import os
import sys
import tempfile
import unittest

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, os.path.dirname(HERE))
sys.path.insert(0, os.path.join(os.path.dirname(HERE), 'scripts'))

import dinescores_pipeline as dp  # noqa: E402
import sacramento_not_kitchen as nk  # noqa: E402

LAYER, PORTAL = nk.LAYER_SOURCE, nk.PORTAL_SOURCE
DAY_MS = 86_400_000


def ms(day):
    from datetime import datetime, timezone
    return int(datetime.strptime(day, '%Y-%m-%d').replace(tzinfo=timezone.utc).timestamp() * 1000) + 8 * 3_600_000


KINDS = {'FA1': 'RESTAURANT', 'FA2': 'FOOD PREP ESTAB', 'FA3': 'SATELLITE FOOD DISTRIBUTION FACILITY',
         'FA4': 'RESTAURANT', 'FA5': 'RESTAURANT', 'FA6': 'RESTAURANT WITH BAR', 'FA7': 'RESTAURANT',
         'FA8': 'FOOD PREP ESTAB', 'FA9': 'RESTAURANT', 'FA10': 'RETAIL MARKET (LESS THAN 6000 SQ FT)',
         'FA11': 'RESTAURANT'}


def layer(fid, day, kind, result, guid, said=None):
    return {'Facility_ID': fid, 'Description': KINDS[fid] + ' ', 'Inspection_Date': ms(day),
            'Inspection_Type': kind, 'Inspection_Result': result, 'Violation_Description': said,
            'Inspection_Report': f'https://inspections.myhealthdepartment.com/sacramento/print/'
                                 f'?task=getPrintable&path=sacramento&pKey={guid}'}


G = {k: f'{n:08X}-AAAA-BBBB-CCCC-{n:012X}' for n, k in enumerate('ABCDEFGHJKLMN', 1)}

LAYER_ROWS = [
    # a restaurant's routine and its stormwater report the same day
    layer('FA1', '2025-03-04', 'ROUTINE', 'PASS', G['A']),
    layer('FA1', '2025-03-04', 'ROUTINE', 'IN COMPLIANCE', G['B']),
    # a gym's pool inspection, nothing else that day (the portal lists it)
    layer('FA2', '2025-03-04', 'ROUTINE', 'MINOR VIOLATIONS', G['C']),
    # a church food closet: no placard, its own food report
    layer('FA3', '2025-03-04', 'ROUTINE', 'MINOR VIOLATIONS', G['D']),
    # a food follow-up beside a stormwater routine
    layer('FA4', '2025-03-05', 'FOLLOW-UP', 'PASS', G['E']),
    layer('FA4', '2025-03-05', 'ROUTINE', 'IN COMPLIANCE', G['F']),
    # a restaurant's stormwater report alone, not on the portal list
    layer('FA5', '2025-03-06', 'ROUTINE', 'CRITICAL VIOLATIONS', G['G']),
    # a restaurant report that names a food violation is the kitchen's
    layer('FA6', '2025-03-06', 'ROUTINE', 'MINOR VIOLATIONS', G['H'], said='COOLING METHODS'),
    # a complaint visit is left alone
    layer('FA7', '2025-03-07', 'COMPLAINT', 'MINOR VIOLATIONS', G['J']),
    # a hotel's pool suspension
    layer('FA8', '2025-03-05', 'ROUTINE', 'SUSPENSION OF PERMIT TO OPERATE', G['K']),
    # a restaurant report on the portal's food list despite its words
    layer('FA9', '2025-03-08', 'ROUTINE', 'IN COMPLIANCE', G['L']),
    # a routine the county left with no result, beside a stormwater report
    layer('FA11', '2025-03-09', 'ROUTINE', 'NOT APPLICABLE', G['M']),
    layer('FA11', '2025-03-09', 'ROUTINE', 'IN COMPLIANCE', G['N']),
]
PORTAL_ROWS = [[G['A'], '2025-03-04', 'Routine', 'FOOD PROTECTION', 'RESTAURANT'],
               [G['C'], '2025-03-04', 'Routine', 'RECREATIONAL HEALTH', 'SPA'],
               [G['D'], '2025-03-04', 'Routine', 'FOOD PROTECTION', 'SATELLITE FOOD'],
               [G['E'], '2025-03-05', 'Follow Up', 'FOOD PROTECTION', 'RESTAURANT'],
               [G['L'], '2025-03-08', 'Routine', 'FOOD PROTECTION', 'RESTAURANT']]
PORTAL_DAYS = {'2025-03-04', '2025-03-05', '2025-03-06'}


def table():
    t, _ = nk.classify(LAYER_ROWS, PORTAL_ROWS, PORTAL_DAYS)
    return t


class ClassifyTests(unittest.TestCase):
    def test_days(self):
        t = table()
        self.assertEqual(t['not_kitchen'], {
            'FA2_2025-03-04': ['MINOR VIOLATIONS', 'pool or stormwater (portal)'],
            'FA5_2025-03-06': ['CRITICAL VIOLATIONS'],
            'FA8_2025-03-05': ['SUSPENSION OF PERMIT TO OPERATE']})
        self.assertEqual(t['placard'], {'FA1_2025-03-04': ['ROUTINE', 'PASS'],
                                        'FA4_2025-03-05': ['FOLLOW-UP', 'PASS']})
        # the follow-up the stormwater routine led in the portal reader
        self.assertEqual(t['own'], {G['E']: ['FOLLOW-UP', 'PASS']})

    def test_kept(self):
        t = table()
        # a satellite facility, a named food violation, a complaint, a report
        # on the food list, a routine with no result
        for key in ('FA3_2025-03-04', 'FA6_2025-03-06', 'FA7_2025-03-07', 'FA9_2025-03-08', 'FA11_2025-03-09'):
            self.assertNotIn(key, t['not_kitchen'])


def insp(iid, day, rs, kind, result, sid, lines=()):
    return {'id': iid, 'inspection_date': day, 'risk_score': rs, 'original_score': None,
            'inspection_type': kind, 'results': result,
            'violations': json.dumps([list(v) for v in lines]) if lines else None, 'source_id': sid,
            'source_url': None}


def rec(rid, source, insps, ws, vg, follows=()):
    newest = max(insps, key=lambda i: i['inspection_date'])
    day = [i for i in insps if i['inspection_date'] == newest['inspection_date']]
    worst = min(day, key=lambda i: i['risk_score'])
    return {'row': {'id': rid, 'name': rid.title(), 'city': 'Sacramento', 'state': 'CA', 'source': source,
                    'inspection_date': newest['inspection_date'], 'original_score': None,
                    'risk_score': worst['risk_score'], 'weighted_score': ws, 'vetted_grade': vg,
                    'infractions': None, 'summaries': None, 'source_url': None,
                    'inspection_count': len(insps), 'updated_at': '2026-12-01T00:00:00+00:00'},
            'inspections': insps,
            'follows': [{'id': f'{rid}-f{n}', 'status': s, 'last_grade': g} for n, (s, g) in enumerate(follows)]}


def recs():
    return [
        # a gym: only its pool reports were stored
        rec('gym', LAYER, [insp('gym_1', '2025-03-04', 85, 'ROUTINE', 'Minor Violations', 'sac_FA2_2025-03-04')],
            85, 'B', follows=[('active', 'B')]),
        # a restaurant whose newest stored visit is its stormwater report
        rec('pho', LAYER, [insp('pho_1', '2025-03-04', 60, 'ROUTINE', 'Critical Violations', 'sac_FA2_2025-03-04'),
                           insp('pho_2', '2024-09-01', 100, 'ROUTINE', 'Pass', 'sac_FA9_2024-09-01'),
                           insp('pho_3', '2024-03-01', 100, 'ROUTINE', 'Pass', 'sac_FA9_2024-03-01')],
            76, 'F', follows=[('active', 'F'), ('pending', None)]),
        # a stormwater day's 60 in the blend made the F; the newest visit is a clean kitchen one
        rec('thai', PORTAL, [insp('thai_1', '2025-06-01', 75, 'Routine', 'Pass', 'Z7'),
                             insp('thai_2', '2025-03-04', 60, 'ROUTINE', 'Critical Violations', 'sac_FA2_2025-03-04'),
                             insp('thai_3', '2024-11-01', 60, 'Routine', 'Pass', 'Z8'),
                             insp('thai_4', '2024-06-01', 100, 'ROUTINE', 'Pass', 'sac_FA10_2024-06-01')],
            69, 'F'),
        # a kitchen visit stored with its stormwater report's words
        rec('deli', LAYER, [insp('deli_1', '2025-03-04', 100, 'ROUTINE', 'In Compliance', 'sac_FA1_2025-03-04')],
            100, 'A'),
        # the portal's food follow-up graded as the stormwater routine of its day
        rec('cafe', PORTAL, [insp('cafe_1', '2025-03-05', 98, 'Routine', 'In Compliance', G['E'].lower(),
                                  [('x', 'core', '33: Clean the floor under the fryer.')]),
                             insp('cafe_2', '2025-03-03', 72, 'Routine', 'Conditional Pass', 'Z1',
                                  [('x', 'priority', '6: MAJOR VIOLATION: No soap at the handwashing sink.')])],
            83, 'B', follows=[('active', 'B')]),
        # untouched: its words are its own
        rec('bar', LAYER, [insp('bar_1', '2025-03-04', 100, 'ROUTINE', 'Pass', 'sac_FA1_2025-03-04')], 100, 'A'),
    ]


class VerdictTests(unittest.TestCase):
    def test_each_kind(self):
        t = table()
        r = {x['row']['id']: x for x in recs()}
        self.assertEqual(nk.verdict(r['gym']['inspections'][0], t), ('remove', None))
        self.assertEqual(nk.verdict(r['deli']['inspections'][0], t),
                         ('fix', {'type': 'ROUTINE', 'result': 'PASS', 'score': 100}))
        self.assertEqual(nk.verdict(r['cafe']['inspections'][0], t),
                         ('own', {'type': 'FOLLOW-UP', 'result': 'PASS'}))
        self.assertEqual(nk.verdict(r['cafe']['inspections'][1], t), (None, None))
        self.assertEqual(nk.verdict(r['bar']['inspections'][0], t), (None, None))

    def test_changed_rows(self):
        t = table()
        i = recs()[4]['inspections'][0]
        kind, to = nk.verdict(i, t)
        out = nk.changed_inspection(i, kind, to)
        self.assertEqual((out['inspection_type'], out['results'], out['risk_score']), ('Follow-Up', 'Pass', 98))
        self.assertEqual(dp.followup_type_class(out['inspection_type']), 'f')


class LoadTests(unittest.TestCase):
    def run_plan(self, tell=False):
        p = nk.plan(recs(), table())
        statements = nk.seed_statements(p, '2026-12-27T00:00:00+00:00', tell)
        with tempfile.TemporaryDirectory() as d:
            res = nk.check(recs(), statements, d)
            db = nk.build_sqlite(recs(), os.path.join(d, 'x.sqlite'))
            for s in statements:
                db.execute(s)
            grades = {r[0]: r[1:] for r in db.execute(
                'SELECT id, vetted_grade, weighted_score, inspection_date, inspection_count FROM restaurants')}
            insps = {r[0]: r[1:] for r in db.execute(
                'SELECT id, inspection_type, results, risk_score FROM inspections')}
            follows = {r[0]: r[1] for r in db.execute('SELECT id, last_grade FROM alert_follows')}
            db.close()
        return p, res, grades, insps, follows

    def test_load(self):
        p, res, grades, insps, follows = self.run_plan()
        self.assertEqual(res['second'], 0)
        # the gym had no kitchen visit
        self.assertNotIn('gym', grades)
        self.assertNotIn('gym_1', insps)
        # Pho stood on its stormwater report: rebuilt from its kitchen visits
        self.assertNotIn('pho_1', insps)
        self.assertEqual(grades['pho'][:3], ('A', 100, '2024-09-01'))
        self.assertEqual(grades['pho'][3], 2)
        # Thai's F was the blend with the stormwater 60 in it (75, 60, 60: 69);
        # its newest visit's text forces nothing, so the blend decides (75, 60, 100)
        self.assertNotIn('thai_2', insps)
        self.assertEqual(grades['thai'][:2], ('C', 73))
        self.assertEqual(p['stats']['blend F read again: no text F'], 1)
        # the deli's kitchen visit keeps its score under its own words
        self.assertEqual(insps['deli_1'], ('ROUTINE', 'Pass', 100))
        # the cafe's follow-up is one again and no longer lifts the grade
        self.assertEqual(insps['cafe_1'], ('Follow-Up', 'Pass', 98))
        self.assertEqual(grades['cafe'][0], 'C')
        self.assertEqual(grades['bar'][0], 'A')
        # nobody is e-mailed for these letters
        self.assertEqual(follows['pho-f0'], 'A')
        self.assertEqual(follows['cafe-f0'], 'C')
        self.assertIsNone(follows['pho-f1'])

    def test_followers_told_when_asked(self):
        _p, res, grades, _i, follows = self.run_plan(tell=True)
        self.assertEqual(follows['pho-f0'], 'F')
        self.assertEqual(follows['cafe-f0'], 'B')
        self.assertEqual(res['follows']['  e-mailed the new letter by the next alert run'], 2)

    def test_report(self):
        p, res, *_ = self.run_plan()
        text = nk.report(p, res, {'read_at': 'now'}, False)
        self.assertIn('Places deleted (no kitchen visit stored): 1', text)
        self.assertIn('F to A: 1', text)


class DataJsTests(unittest.TestCase):
    def test_records(self):
        p = nk.plan(recs(), table())
        records = [
            {'i': 'gym', 'd': '2025-03-04', 'rs': 85, 'vg': 'B', 'h': [['2025-03-04', 85]]},
            {'i': 'pho', 'd': '2025-03-04', 'rs': 60, 'vg': 'F',
             'h': [['2025-03-04', 60], ['2024-09-01', 100], ['2024-03-01', 100]]},
            {'i': 'cafe', 'd': '2025-03-05', 'rs': 98, 'vg': 'B', 'h': [['2025-03-05', 98], ['2025-03-03', 72]]},
            {'i': 'other', 'd': '2025-01-01', 'rs': 90, 'vg': 'A', 'h': [['2025-01-01', 90]]},
        ]
        out, stats = nk.clean_data_js(records, p)
        by = {r['i']: r for r in out}
        self.assertNotIn('gym', by)
        self.assertEqual(by['pho']['d'], '2024-09-01')
        self.assertEqual(by['pho']['h'], [['2024-09-01', 100], ['2024-03-01', 100]])
        # its F was the stormwater report's: not kept as a text cap
        self.assertEqual(by['pho']['vg'], 'A')
        self.assertEqual(by['cafe']['h'][0], ['2025-03-05', 98, dp.FOLLOWUP_FLAG])
        self.assertEqual(by['other']['h'], [['2025-01-01', 90]])
        self.assertEqual(stats['records removed'], 1)


class UndoTests(unittest.TestCase):
    def test_undo_puts_back(self):
        p = nk.plan(recs(), table())
        now = '2026-12-27T00:00:00+00:00'
        with tempfile.TemporaryDirectory() as d:
            db = nk.build_sqlite(recs(), os.path.join(d, 'x.sqlite'))
            before = sorted(db.execute('SELECT id, risk_score, results FROM inspections'))
            for s in nk.seed_statements(p, now):
                db.execute(s)
            for s in nk.undo_statements(recs(), now):
                db.execute(s)
            after = sorted(db.execute('SELECT id, risk_score, results FROM inspections'))
            gym = db.execute("SELECT vetted_grade FROM restaurants WHERE id = 'gym'").fetchone()
            db.close()
        self.assertEqual(before, after)
        self.assertEqual(gym, ('B',))


if __name__ == '__main__':
    unittest.main()
