"""The heal of Austin's standard "sewage" sentences (scripts/aph_sewage_heal.py).

Made-up places. A cached Jev answer is written to a temporary cache folder in
the cache's own record shape, so the stored reading is the one the weekly run
made."""
import gzip
import json
import os
import sqlite3
import sys
import tempfile
import unittest

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, os.path.dirname(HERE))
sys.path.insert(0, os.path.join(os.path.dirname(HERE), 'scripts'))

import dinescores_pipeline as dp   # noqa: E402
import jev_reader as jr            # noqa: E402
import aph_sewage_heal as heal     # noqa: E402

SOURCE = heal.SOURCE
LEAK = ('52: 5-402.13 Observed sewage that was not disposed through an approved facility, leak at '
        '3-compartment sink plumbing Corrective Actions: Repair affected plumbing fixture so that it '
        'drains properly.')
SHORT = ('52: 5-402.13 Observed sewage that was not conveyed to the point of disposal; observed pipe of hand '
         'sink half outside the drain. Corrective Actions: Repair affected plumbing fixture so that it drains '
         'properly.')
BACKUP = ('52: 5-402.13 Observed sewage that was not disposed through an approved facility. Sewage backing up '
          'from the floor drain onto the kitchen floor. Corrective Actions: Repair affected plumbing fixture '
          'so that it drains properly.')
SCOOP = '43: 3-304.12 Observed ice scoops being stored in ice bin Corrective Actions: Store scoops properly.'


def answer(text, hazard, summary, p=0.9):
    return {'k': jr.judgment_key(jr.normalize_text(text)), 'm': jr.JEV_MODEL, 'q': jr.QUESTION_SET_VERSION,
            't': jr.normalize_text(text), 'n': ['hazard', 'summary'],
            'a': {'hazard': {'c': hazard, 'p': p, 'pr': {hazard: p}},
                  'summary': {'c': summary, 'p': p, 'pr': {summary: p}}}}


def cache_dir(records):
    d = tempfile.mkdtemp()
    with gzip.open(os.path.join(d, 'jev_test.jsonl.gz'), 'wt', encoding='utf-8') as f:
        for rec in records:
            f.write(json.dumps(rec, separators=(',', ':')) + '\n')
    return d


def inspection(rid, day, lines, score=88):
    return {'id': f'{rid}_{day.replace("-", "")}_x', 'inspection_date': day, 'risk_score': str(score),
            'original_score': str(score), 'inspection_type': '2017 FDA Food Inspection', 'results': '',
            'violations': json.dumps([['water_sewage', 'priority_foundation', t] for t in lines]),
            'source_id': 'S-' + rid + day}


def stored_row(rid, name, inspections, judgments, ws=88, grade=None):
    """A restaurant row as the weekly run would have stored it."""
    newest = inspections[0]
    cap, chips, summaries = heal.reading(SOURCE, newest, json.loads(newest['violations']), judgments)
    vg = grade or dp.cap_grade(dp.calculate_vetted_grade(ws), cap)
    return {'id': rid, 'name': name, 'city': 'Austin', 'state': 'TX', 'source': SOURCE,
            'inspection_date': newest['inspection_date'], 'risk_score': int(newest['risk_score']),
            'original_score': int(newest['risk_score']), 'weighted_score': ws, 'vetted_grade': vg,
            'infractions': json.dumps(chips), 'summaries': json.dumps(summaries),
            'updated_at': '2026-12-25T12:20:00+00:00', 'inspections': inspections}


class HealTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.cache = cache_dir([
            answer(LEAK, 'sewage_observed', 'Sewage backup/issue', 0.8),
            answer(SHORT, 'sewage_observed', 'Sewage backup/issue', 0.83),
            answer(BACKUP, 'sewage_observed', 'Sewage backup/issue', 0.97),
            answer(SCOOP, 'none', 'Utensils stored improperly', 0.9),
        ])
        cls.judgments = heal.load_judgments(cls.cache, [LEAK, SHORT, BACKUP, SCOOP])

    def results(self, rows):
        plans = heal.plan(rows)
        return heal.heal(plans, self.judgments)

    def test_the_cache_is_read_by_key_without_loading_it_whole(self):
        self.assertEqual(len(self.judgments), 4)
        self.assertEqual(heal.load_judgments(self.cache, ['a line nobody asked about']), {})

    def test_an_f_the_sentence_alone_made_goes_to_its_scores_letter(self):
        row = stored_row('r1', 'Made Up Burrito', [inspection('r1', '2026-05-12', [LEAK, SCOOP])], self.judgments)
        self.assertEqual(row['vetted_grade'], 'F')          # as stored: Jev read sewage
        self.assertIn('Sewage backup/issue', row['summaries'])
        (r,) = self.results([row])
        self.assertEqual((r['old_vg'], r['new_vg']), ('F', 'B'))
        self.assertTrue(r['changed'])
        self.assertNotIn('Sewage backup/issue', json.dumps(r['new_sum']))
        self.assertNotIn('sewage', json.dumps(r['new_sum']).lower())
        new_line = r['inspections'][0]['new'][0][2]
        self.assertTrue(new_line.startswith('52: 5-402.13 Observed waste water that was not disposed through'))
        self.assertEqual(r['inspections'][0]['new'][1][2], SCOOP)

    def test_the_short_form_of_the_other_sentence_is_healed_too(self):
        row = stored_row('r2', 'Made Up Garden', [inspection('r2', '2026-10-16', [SHORT], 96)], self.judgments, ws=97)
        (r,) = self.results([row])
        self.assertEqual((r['old_vg'], r['new_vg']), ('F', 'A'))

    def test_sewage_an_inspector_wrote_keeps_the_f(self):
        row = stored_row('r3', 'Made Up Diner', [inspection('r3', '2026-06-01', [BACKUP])], self.judgments)
        self.assertEqual(row['vetted_grade'], 'F')
        (r,) = self.results([row])
        self.assertEqual(r['new_vg'], 'F')
        self.assertIn('Sewage backing up from the floor drain', r['inspections'][0]['new'][0][2])
        self.assertIn('Observed waste water that was not disposed', r['inspections'][0]['new'][0][2])

    def test_an_older_visit_is_reworded_and_the_row_left_alone(self):
        row = stored_row('r4', 'Made Up Pub', [inspection('r4', '2026-11-05', [SCOOP], 97),
                                               inspection('r4', '2026-04-09', [LEAK], 90)], self.judgments, ws=95)
        (r,) = self.results([row])
        self.assertFalse(r['changed'])
        self.assertEqual(r['why'], 'row_built_from_another_visit')
        self.assertEqual([c['insp']['inspection_date'] for c in r['inspections']], ['2026-04-09'])

    def test_a_grade_the_stored_text_does_not_explain_stays(self):
        # stored F although neither score nor text makes one (a closure, a
        # reopening: not this heal's to judge)
        row = stored_row('r5', 'Made Up Cafe', [inspection('r5', '2026-07-01', [SCOOP, SHORT.replace(
            'sewage that was not conveyed', 'Sewage That Was Not Conveyed')])], self.judgments, grade='F')
        (r,) = self.results([row])
        self.assertEqual(r['new_vg'], 'F')
        self.assertEqual(r['why'], 'grade_not_explained_by_stored_text')
        # a sentence typed in other capitals cannot be taken out by replace(): the whole JSON is written
        self.assertFalse(r['inspections'][0]['sql_ok'])

    def test_a_place_with_no_sentence_and_another_sources_place_are_not_planned(self):
        clean = stored_row('r6', 'Made Up Bar', [inspection('r6', '2026-08-01', [SCOOP])], self.judgments)
        other = stored_row('r7', 'Made Up Elsewhere', [inspection('r7', '2026-08-01', [LEAK])], self.judgments)
        other['source'] = 'Another Health Dept'
        self.assertEqual(heal.plan([clean, other]), [])

    def test_two_reports_of_the_rows_day_heal_only_the_one_with_its_score(self):
        row = stored_row('r8', 'Made Up Hall', [inspection('r8', '2026-09-01', [LEAK], 88)], self.judgments)
        second = inspection('r8', '2026-09-01', [SCOOP], 99)
        second['id'] += '2'
        row['inspections'].append(second)
        (r,) = self.results([row])
        self.assertEqual((r['old_vg'], r['new_vg']), ('F', 'B'))


class SeedTests(unittest.TestCase):
    def setUp(self):
        cache = cache_dir([answer(LEAK, 'sewage_observed', 'Sewage backup/issue', 0.8),
                           answer(SCOOP, 'none', 'Utensils stored improperly', 0.9)])
        self.judgments = heal.load_judgments(cache, [LEAK, SCOOP])
        odd = SHORT.replace('sewage that was not conveyed', 'Sewage That Was Not Conveyed')
        self.rows = [
            stored_row('r1', 'Made Up Burrito', [inspection('r1', '2026-05-12', [LEAK, SCOOP])], self.judgments),
            stored_row('r4', 'Made Up Pub', [inspection('r4', '2026-11-05', [SCOOP], 97),
                                             inspection('r4', '2026-04-09', [LEAK], 90)], self.judgments, ws=95),
            stored_row('r5', 'Made Up Cafe', [inspection('r5', '2026-07-01', [odd], 90)], self.judgments, ws=90),
        ]
        self.results = heal.heal(heal.plan(self.rows), self.judgments)
        self.db = sqlite3.connect(':memory:')
        self.db.execute('CREATE TABLE restaurants (id TEXT PRIMARY KEY, inspection_date TEXT, vetted_grade TEXT, '
                        'infractions TEXT, summaries TEXT, updated_at TEXT)')
        self.db.execute('CREATE TABLE inspections (id TEXT PRIMARY KEY, violations TEXT)')
        for row in self.rows:
            self.db.execute('INSERT INTO restaurants VALUES (?,?,?,?,?,?)',
                            (row['id'], row['inspection_date'], row['vetted_grade'], row['infractions'],
                             row['summaries'], row['updated_at']))
            for insp in row['inspections']:
                self.db.execute('INSERT INTO inspections VALUES (?,?)', (insp['id'], insp['violations']))

    def tearDown(self):
        self.db.close()

    def state(self):
        return (self.db.execute('SELECT id, vetted_grade, summaries FROM restaurants ORDER BY id').fetchall(),
                self.db.execute('SELECT id, violations FROM inspections ORDER BY id').fetchall())

    def test_the_seed_rewords_the_lines_moves_the_grade_and_loads_twice(self):
        sql, n_insp, n_rows = heal.seed_sql(self.results)
        self.assertEqual((n_insp, n_rows), (3, 2))
        for stmt in sql.split(';\n'):
            self.assertLess(len(stmt.encode('utf-8')), 100_000)
        self.db.executescript(sql)
        rows, insps = self.state()
        self.assertEqual({r[0]: r[1] for r in rows}, {'r1': 'B', 'r4': 'A', 'r5': 'A'})
        self.assertFalse(any(heal.GUARD in v.lower() for _, v in insps))
        self.assertTrue(any('Observed waste water that was not disposed through an approved facility, leak at '
                            '3-compartment sink plumbing' in v for _, v in insps))
        self.assertIn(SCOOP.replace('"', '\\"'), dict(insps)[self.rows[0]['inspections'][0]['id']])
        once = self.state()
        self.db.executescript(sql)
        self.assertEqual(self.state(), once)

    def test_a_row_a_refresh_rewrote_since_the_export_is_skipped(self):
        self.db.execute("UPDATE restaurants SET updated_at = '2026-12-27T10:00:00+00:00', vetted_grade = 'F' "
                        "WHERE id = 'r1'")
        sql, _, _ = heal.seed_sql(self.results)
        self.db.executescript(sql)
        self.assertEqual(self.db.execute("SELECT vetted_grade FROM restaurants WHERE id = 'r1'").fetchone()[0], 'F')

    def test_an_embedded_record_of_the_same_inspection_takes_the_new_grade(self):
        r1 = self.rows[0]
        recs = [{'i': 'r1', 'n': 'Made Up Burrito', 'd': '2026-05-12', 'rs': 88, 'ws': 88, 'vg': 'F',
                 'inf': json.loads(r1['infractions']), 'vs': json.loads(r1['summaries'])},
                {'i': 'r1b', 'n': 'Made Up Other', 'd': '2026-05-12', 'rs': 60, 'ws': 60, 'vg': 'F'},
                {'i': 'r5', 'n': 'Made Up Cafe', 'd': '2026-01-01', 'rs': 90, 'ws': 90, 'vg': 'F'}]
        content = 'window.DATA = ' + json.dumps(recs, separators=(',', ':')) + ';\n'
        new, stats = heal.heal_data_js(content, self.results)
        out = json.loads(new.split('window.DATA = ', 1)[1].rstrip(';\n'))
        self.assertEqual([r['vg'] for r in out], ['B', 'F', 'F'])     # another inspection of r5 is left alone
        self.assertNotIn('Sewage', json.dumps(out[0]['vs']))
        self.assertEqual(stats['grade F->B'], 1)
        self.assertEqual(stats['other_inspection'], 1)


if __name__ == '__main__':
    unittest.main()
