"""Food safety insights (scripts/food_safety_insights.py and the two lists it
reads). No network: python3 -m unittest tests.test_food_safety_insights"""
import json
import os
import re
import sqlite3
import sys
import tempfile
import unittest
from datetime import date

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, os.path.join(ROOT, 'scripts'))
sys.path.insert(0, ROOT)

import food_safety_chains as fsc            # noqa: E402
import food_safety_insights as fsi          # noqa: E402
import food_safety_problems as fsp          # noqa: E402

TODAY = date(2026, 12, 28)


def rec(i, name='Joes', source='Dept A', day='2026-12-01', grade='A', score=95, lines=(), kind=None,
        visit='Routine', city='Dallas', state='TX'):
    return {'id': f'{i:016x}', 'name': name, 'city': city, 'state': state, 'source': source,
            'inspection_date': day, 'risk_score': score, 'vetted_grade': grade, 'kind': kind,
            'latest': [{'inspection_type': visit, 'violations': json.dumps(list(lines))}]}


def places(recs):
    return [p for p in (fsi.compact(r, '2025-12-28') for r in recs) if p]


class Problems(unittest.TestCase):
    def test_the_public_words_cover_the_same_codes(self):
        js = open(os.path.join(ROOT, 'functions/_lib/insight_problems.js'), encoding='utf-8').read()
        self.assertEqual(dict(re.findall(r"^  (\w+): P\('(\w+)'", js, re.M)), fsp.PROBLEMS)
        self.assertEqual(tuple(re.findall(r"^  (\w+): \{ label:", js, re.M)), fsp.AREAS)

    def test_lines(self):
        for text, want in {
            '3-501.16(A)(2) Cut tomatoes at 48F in the prep cooler': 'holding_temps',
            '4-601.11(A) Slicer soiled': 'food_contact_surfaces',
            '4-601.11(C) Shelves soiled with dust': 'nonfood_surfaces',
            'Observed two live roaches under the dish machine': 'roaches',
            'Insects, rodents and animals not present: mouse droppings on shelf': 'rodents',
            'No live roaches seen. Floor under fryer has grease': 'floors_walls',
            'Raw chicken stored over lettuce in the walk-in': 'food_protection',
            'Hand sink blocked by a trash can': 'hand_sinks',
            'No paper towels at the hand sink': 'hand_sinks',
            'Employee did not wash hands before putting on gloves': 'handwashing',
            'Torn gasket on the reach-in cooler': 'equipment_repair',
            'Leaking faucet at the prep sink': 'plumbing',
            'Dumpster lids left open': 'garbage',
            'Operating with an expired license': 'permits_signs',
            'Wet mop not hung to dry': 'premises',
            'All equipment and utensils not maintained in good repair': 'equipment_repair',
            'CalCode 114192': 'other', '': 'other',
        }.items():
            self.assertEqual(fsp.problem_of(text), want, text)
        self.assertEqual(fsp.holding_side('Cold holding: ham at 48F in cooler'), 'cold')
        self.assertEqual(fsp.holding_side('Hot holding: rice at 110F, below 135'), 'hot')

    def test_every_section_and_rule_names_a_known_code(self):
        self.assertLessEqual(set(fsp.SECTIONS.values()) | {r[0] for r in fsp.RULES}, set(fsp.PROBLEMS))
        self.assertLessEqual(set(fsp.PROBLEMS.values()), set(fsp.AREAS))


class Chains(unittest.TestCase):
    def test_names(self):
        for name, want in {
            "McDonald's #12345": 'mcdonalds', 'MC DONALDS OF FRISCO LLC': 'mcdonalds', 'McDonald House': None,
            'Subway 1234': 'subway', '0123 Subway': 'subway', 'Subway Cafe & Grill': None,
            "Wendy's": 'wendys', 'Wendys Diner': None, 'Swig & Swine': None, 'Applebee Montessori Academy': None,
            "McDonald's Test Kitchen": None, 'P.F. Chang\u2019s': 'pf-changs', "Jack's": None, '7-Eleven #33': '7-eleven',
        }.items():
            self.assertEqual(fsc.chain_of(name), want, name)

    def test_the_macomb_introduction_is_dropped(self):
        name = ('Macomb County Health Department The following is a listing of the "priority" violations. An expanded '
                'description may be viewed by selecting the reference number. Little Caesars Pizza')
        self.assertEqual(fsi.clean_name(name), 'Little Caesars Pizza')


class Quotes(unittest.TestCase):
    def test_item_numbers_and_cites_are_dropped(self):
        for text, want in {
            '19: Food debris observed under equipment': 'Food debris observed under equipment',
            '4-501.11 VIOLATION OF SECTION 4-501.11 Equipment is worn': 'Equipment is worn',
            '4-601.11(C) Shelves soiled': 'Shelves soiled',
            '3 live roaches': '3 live roaches', '48F ham in cooler': '48F ham in cooler', '16.5': '16.5',
            '1. DUST ON FANS': 'DUST ON FANS',
        }.items():
            self.assertEqual(fsi._short(text), want)


class Counting(unittest.TestCase):
    def test_what_counts(self):
        line = ['x', 'priority', 'Ham at 50F in the cooler, cold holding']
        self.assertEqual(places([rec(1, kind='school', lines=[line])]), [])
        self.assertEqual(places([rec(1, day='2025-01-01', lines=[line])]), [])
        self.assertEqual(places([rec(1, visit='Follow-up', lines=[line])]), [])
        self.assertEqual(places([rec(1, grade=None, lines=[line])]), [])
        p = places([rec(1, lines=[line, line, ['x', 'note', 'Discussed roaches'],
                                  ['x', 'priority', 'Milk at 51F'], ['x', 'priority', 'Eggs at 60F']])])[0]
        self.assertEqual(p['points'], {'holding_temps': fsi.POINTS_CAP})
        self.assertEqual((p['lines'], p['count']['holding_temps']), (3, 3))

    def test_a_department_with_no_findings_is_left_out(self):
        got = places([rec(i, source='Scores only', score=90) for i in range(20)]
                     + [rec(100 + i, source='Tells', score=90, lines=[['x', 'core', 'Dirty floor']]) for i in range(20)])
        self.assertEqual(fsi.silent_sources(got), {'Scores only'})

    def build(self):
        recs, i = [], 0
        for source, state, share in (('Strict', 'TX', 0.8), ('Easy', 'OK', 0.2)):
            for k in range(400):
                i += 1
                recs.append(rec(i, source=source, state=state, score=90, grade='F' if k % 40 == 0 else 'A',
                                lines=[['x', 'core', 'Dirty floor']] if k < 400 * share else [['x', 'core', 'No labels on food']]))
        # a chain with stores under the strict department alone, cited as often as its neighbors
        for k in range(100):
            i += 1
            recs.append(rec(i, name=f"McDonald's #{k}", source='Strict', score=90,
                            lines=[['x', 'core', 'Dirty floor']] if k < 80 else [['x', 'core', 'No labels on food']]))
        # and one cited far more often than its neighbors under the easy one
        for k in range(100):
            i += 1
            recs.append(rec(i, name=f'Taco Bell {k}', source='Easy', state='OK', city='Tulsa', score=90,
                            lines=[['x', 'core', 'Dirty floor']]))
        return fsi.build(places(recs), TODAY)

    def test_a_chain_is_judged_against_its_own_departments(self):
        rows = self.build()
        mc = next(p for p in rows['chain', 'mcdonalds|90']['problems'] if p['problem'] == 'floors_walls')
        taco = next(p for p in rows['chain', 'taco-bell|90']['problems'] if p['problem'] == 'floors_walls')
        self.assertAlmostEqual(mc['ratio'], 1.0, delta=0.05)
        self.assertGreater(taco['low'], 1.5)
        self.assertEqual([r['chain'] for r in rows['chains', 'maintenance|90']['list']], ['taco-bell', 'mcdonalds'])

    def test_overviews_and_lists(self):
        rows = self.build()
        us = rows['overview', 'us|90']
        self.assertEqual((us['places'], us['departments'], us['states']), (1000, 2, 2))
        self.assertEqual(us['problems'][0]['problem'], 'floors_walls')
        self.assertAlmostEqual(sum(p['points_share'] for p in us['problems']), 1, delta=0.01)
        self.assertIn(('overview', 'ok/tulsa|365'), rows)
        lst = rows['worst', 'maintenance|us|90']['list']
        self.assertLessEqual(len(lst), 2 * fsi.WORST_PER_SOURCE)
        self.assertEqual(lst[0]['found'], ['Dirty floor'])
        self.assertEqual(rows['meta', 'meta']['chains']['mcdonalds'][0], "McDonald's")

    def test_the_sql_runs_twice_and_drops_old_rows(self):
        rows = self.build()
        with tempfile.TemporaryDirectory() as d:
            db = sqlite3.connect(':memory:')
            a, b = os.path.join(d, 'a.sql'), os.path.join(d, 'b.sql')
            fsi.write_sql({**rows, ('chain', "o'gone|90"): {'x': "it's"}}, a, 'run1')
            fsi.write_sql(rows, b, 'run2')
            for path in (a, a, b, b):
                db.executescript(open(path, encoding='utf-8').read())
            self.assertEqual(db.execute('SELECT COUNT(*), COUNT(DISTINCT run) FROM insights').fetchone(), (len(rows), 1))
            body, = db.execute("SELECT body FROM insights WHERE scope = 'overview' AND key = 'us|90'").fetchone()
            self.assertEqual(json.loads(body)['places'], 1000)


if __name__ == '__main__':
    unittest.main()
