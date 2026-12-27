"""scripts/pest_denial_regrade.py: only a stored F that rests on a denied
live-pest word moves, only on whole text, and the undo puts it back. No
network."""
import gzip
import json
import os
import sys
import tempfile
import unittest

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, ROOT)
sys.path.insert(0, os.path.join(ROOT, 'scripts'))

import dinescores_pipeline as dp     # noqa: E402
import pest_denial_regrade as pdr    # noqa: E402

DENIED = 'Observed 2 dead cockroaches on a glue board. No live activity observed at the time of inspection.'
LIVE = 'Observed two live cockroaches under the prep sink and dead cockroaches on a glue board.'
DEAD = 'Observed a dead cockroach under the storage shelves'


def row(rid, lines, vg='F', rs=96, ws=95, reports=None):
    reports = reports or [lines]
    return {'id': rid, 'name': 'Place ' + rid, 'city': 'Napa', 'state': 'CA', 'source': 'Test County',
            'inspection_date': '2026-11-02', 'risk_score': rs, 'weighted_score': ws, 'vetted_grade': vg,
            'updated_at': '2026-11-03T00:00:00+00:00',
            'latest': [{'risk_score': rs, 'inspection_type': 'Routine',
                        'violations': json.dumps([['pest_control', 'core', t] for t in rep])} for rep in reports]}


class RegradeRowTests(unittest.TestCase):

    def one(self, r):
        return pdr.regrade_row(r, {})

    def test_the_old_rule_is_the_rule_this_change_replaced(self):
        self.assertFalse(pdr.old_minor(DENIED))
        self.assertTrue(dp.pest_finding_is_minor(DENIED))
        for line in (LIVE, DEAD, 'Observed ants by the sink', 'sewage backs up from the floor drain'):
            self.assertEqual(pdr.old_minor(line), dp.pest_finding_is_minor(line), line)

    def test_a_denied_live_word_moves_the_f_to_a_c(self):
        out = self.one(row('a', [DENIED, 'Floors dirty']))
        self.assertTrue(out['changed'])
        self.assertEqual((out['old_vg'], out['new_vg'], out['new_ws']), ('F', 'C', 95))
        # a blend in the C band is a C as well, never better
        self.assertEqual(self.one(row('b', [DENIED], rs=74, ws=72))['new_vg'], 'C')

    def test_a_real_live_finding_keeps_the_f(self):
        self.assertEqual(self.one(row('a', [LIVE]))['why'], 'still_an_f')
        # one live line beside a denied one: the day's worst reading wins
        self.assertEqual(self.one(row('b', [DENIED, LIVE]))['why'], 'still_an_f')
        self.assertEqual(self.one(row('c', [DENIED], reports=[[DENIED], [LIVE]]))['why'], 'still_an_f')

    def test_an_f_the_stored_text_does_not_explain_is_left(self):
        # the old rule already read this line as minor: the F came from somewhere else
        self.assertEqual(self.one(row('a', [DEAD]))['why'], 'stored_f_not_reproduced')
        self.assertEqual(self.one(row('b', ['Floors dirty']))['why'], 'stored_f_not_reproduced')
        self.assertEqual(self.one(dict(row('c', [DENIED]), latest=[]))['why'], 'no_stored_lines')

    def test_text_that_may_be_cut_is_left(self):
        twenty = [DENIED] + ['Floors dirty %d' % i for i in range(19)]
        self.assertEqual(self.one(row('a', twenty))['why'], 'text_may_be_cut')
        cut = ('Walls dirty. ' * 40)[:400]
        self.assertEqual(len(cut), 400)
        self.assertEqual(self.one(row('b', [DENIED, cut]))['why'], 'text_may_be_cut')
        # 21 lines, or a line longer than the old cut, were stored whole
        self.assertTrue(self.one(row('c', twenty + ['Ceiling dirty']))['changed'])
        self.assertTrue(self.one(row('d', [DENIED, 'Walls dirty. ' * 40]))['changed'])

    def test_only_an_f_on_the_words_is_a_candidate(self):
        self.assertTrue(pdr.text_f(row('a', [DENIED])))
        self.assertFalse(pdr.text_f(row('b', [DENIED], rs=65)))          # the newest visit is under 70
        self.assertFalse(pdr.text_f(row('c', [DENIED], ws=69)))          # the blend is
        self.assertFalse(pdr.text_f(row('d', [DENIED], vg='C')))
        self.assertFalse(pdr.text_f(row('e', [DENIED], rs=None)))


class SeedTests(unittest.TestCase):

    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.export = os.path.join(self.tmp.name, 'export.jsonl.gz')
        rows = [row('aaaa', [DENIED]), row('bbbb', [LIVE]), row('cccc', [DENIED], vg='C'),
                row('dddd', [DENIED], rs=60), row("ee'ee", [DENIED], ws=83)]
        with gzip.open(self.export, 'wt', encoding='utf-8') as f:
            f.write(json.dumps({'exported_at': '2026-12-27T00:00:00Z', 'grades': True}) + '\n')
            for r in rows:
                f.write(json.dumps(r, separators=(',', ':')) + '\n')

    def run_main(self, *extra):
        out = os.path.join(self.tmp.name, 'out')
        seed = os.path.join(self.tmp.name, 'seed.sql.gz')
        with open(os.devnull, 'w') as devnull:
            stdout, sys.stdout = sys.stdout, devnull
            try:
                pdr.main(['--export', self.export, '--report-dir', out, '--seed', seed,
                          '--cache-dir', os.path.join(self.tmp.name, 'no-cache')] + list(extra))
            finally:
                sys.stdout = stdout
        return out, seed

    def test_seed_moves_only_the_denied_rows_and_is_guarded(self):
        out, seed = self.run_main()
        with gzip.open(seed, 'rt', encoding='utf-8') as f:
            sql = f.read()
        self.assertIn("'aaaa'", sql)
        self.assertIn("'ee''ee'", sql)
        for other in ('bbbb', 'cccc', 'dddd'):
            self.assertNotIn(other, sql)
        self.assertIn('restaurants.updated_at IS v.column3', sql)
        self.assertIn('restaurants.vetted_grade IS v.column5', sql)
        self.assertIn("('aaaa','2026-11-02','2026-11-03T00:00:00+00:00',95,'F',95,'C')", sql)
        self.assertIn('city_index', sql)                                  # map cells count letters
        with open(os.path.join(out, 'moved.csv'), encoding='utf-8') as f:
            moved = f.read().splitlines()
        self.assertEqual(len(moved), 3)
        self.assertIn('aaaa,Place aaaa,Napa,CA,Test County,2026-11-02,96,95,F,C', moved)

    def test_undo_is_the_same_rows_the_other_way_round(self):
        out, _ = self.run_main()
        with gzip.open(os.path.join(out, 'undo.sql.gz'), 'rt', encoding='utf-8') as f:
            undo = f.read()
        self.assertIn("('aaaa','2026-11-02','2026-11-03T00:00:00+00:00',95,'C',95,'F')", undo)
        self.assertNotIn('bbbb', undo)

    def test_data_js_record_of_the_same_inspection_takes_the_c(self):
        recs = [{'i': 'aaaa', 'd': '2026-11-02', 'rs': 96, 'ws': 95, 'vg': 'F'},
                {'i': "ee'ee", 'd': '2026-10-01', 'rs': 96, 'ws': 83, 'vg': 'F'},     # an older inspection
                {'i': 'bbbb', 'd': '2026-11-02', 'rs': 96, 'ws': 95, 'vg': 'F'}]
        path = os.path.join(self.tmp.name, 'data.js')
        with open(path, 'w', encoding='utf-8') as f:
            f.write('window.DATA = ' + json.dumps(recs) + ';\n')
        self.run_main('--data-js', path, '--write-data-js')
        with open(path, encoding='utf-8') as f:
            after = json.loads(f.read().split('window.DATA = ', 1)[1].rstrip(';\n'))
        self.assertEqual([(r['vg'], r.get('tc')) for r in after], [('C', 1), ('F', None), ('F', None)])


if __name__ == '__main__':
    unittest.main()
