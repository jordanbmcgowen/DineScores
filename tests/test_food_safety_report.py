"""The published report's numbers (scripts/food_safety_report.py). No network:
python3 -m unittest tests.test_food_safety_report"""
import json
import os
import re
import sys
import unittest
from unittest import mock

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, os.path.join(ROOT, 'scripts'))
sys.path.insert(0, ROOT)

import food_safety_problems as fsp          # noqa: E402
import food_safety_report as fsr            # noqa: E402


def place(i, chain=None, source='A', grade='A', codes=()):
    return {'id': f'{i:016x}', 'name': 'x', 'city': 'Dallas', 'state': 'TX', 'source': source, 'day': '2026-12-01',
            'grade': grade, 'score': 95 if codes else 100, 'chain': chain, 'points': {c: 1 for c in codes}, 'serious': {},
            'count': {c: 1 for c in codes}, 'lines': len(codes), 'sides': {}, 'quotes': {}}


def crowd(kfc_rate, only=None):
    """Twenty departments: 100 other kitchens and 40 McDonald's cited for
    floors one time in five, and 30 KFCs at `kfc_rate` (in `only`, or everywhere)."""
    out, i = [], 0
    for s in range(20):
        for chain, m, rate in ((None, 100, .2), ('mcdonalds', 40, .2), ('kfc', 30, kfc_rate if only in (None, s) else .2)):
            for k in range(m):
                i += 1
                out.append(place(i, chain, f'Dept {s}', codes=('floors_walls',) if k < rate * m else ()))
    return out


class Naming(unittest.TestCase):
    def says(self, places):
        got = {c['chain']: c['checks']['maintenance']['says'] for c in fsr.named_chains(places)['list']}
        return got['kfc'], got['mcdonalds']

    def test_a_clear_difference_is_named(self):
        self.assertEqual(self.says(crowd(.6))[0], 'more')
        self.assertEqual(self.says(crowd(.02))[0], 'fewer')

    def test_a_small_one_is_not(self):
        self.assertEqual(self.says(crowd(.23)), (None, None))

    def test_one_department_is_not_enough(self):
        self.assertIsNone(self.says(crowd(1.0, only=3))[0])

    def test_a_small_chain_is_not_listed(self):
        few = [p for p in crowd(.6) if p['chain'] != 'kfc' or p['source'] in ('Dept 1', 'Dept 2')]
        self.assertEqual([c['chain'] for c in fsr.named_chains(few)['list']], ['mcdonalds'])


class LeftOut(unittest.TestCase):
    def test_a_reason_is_given_exactly_when_the_counting_drops_a_kitchen(self):
        base = {'id': '0' * 16, 'name': 'x', 'city': 'Dallas', 'state': 'TX', 'source': 'A', 'inspection_date': '2026-06-01',
                'risk_score': 95, 'vetted_grade': 'A', 'kind': None, 'latest': [{'inspection_type': 'Routine', 'violations': None}]}
        for change, reason in (({}, ''), ({'kind': 'school'}, 'institution'), ({'inspection_date': '2024-06-01'}, 'older'),
                               ({'vetted_grade': None}, 'ungraded'),
                               ({'latest': [{'inspection_type': 'Follow-up', 'violations': None}]}, 'followup')):
            rec = {**base, **change}
            self.assertEqual(fsr.why_not(rec, '2025-12-27'), reason)
            self.assertEqual(fsr.fi.compact(rec, '2025-12-27') is None, bool(reason), reason)


class YearEnd(unittest.TestCase):
    """A kitchen inspected again after New Year counts as it stood on December 31."""
    BASE = {'id': '0' * 16, 'name': 'x', 'city': 'Dallas', 'state': 'TX', 'source': 'A', 'kind': None,
            'inspection_date': '2027-01-20', 'risk_score': 100, 'vetted_grade': 'A',
            'visits': [['2027-01-20', 100, 'Routine'], ['2026-11-02', 72, 'Routine'], ['2025-05-01', 90, 'Routine']],
            'latest': [{'inspection_type': 'Routine', 'violations': '[["cooler", "core", "Floor is dirty"]]'}]}

    def test_the_last_visit_of_the_year_is_counted(self):
        rec = fsr.at_year_end(self.BASE, '2026-12-31', {})
        self.assertEqual((rec['inspection_date'], rec['risk_score'], rec['vetted_grade']), ('2026-11-02', 72, 'C'))
        self.assertEqual(fsr.why_not(rec, '2026-01-01'), '')
        self.assertEqual(fsr.fi.compact(rec, '2026-01-01')['day'], '2026-11-02')

    def test_a_follow_up_does_not_lift_that_grade(self):
        visits = [['2026-11-20', 100, 'Follow-up'], ['2026-11-02', 60, 'Routine']]
        self.assertEqual(fsr.at_year_end({**self.BASE, 'visits': visits}, '2026-12-31', {})['vetted_grade'], 'C')

    def test_live_pests_still_cap_it(self):
        roach = [{'inspection_type': 'Routine', 'violations': '[["pest_control", "critical", "Live roaches observed in the kitchen"]]'}]
        visits = [['2026-11-02', 95, 'Routine']]
        self.assertEqual(fsr.at_year_end({**self.BASE, 'visits': visits, 'latest': roach}, '2026-12-31', {})['vetted_grade'], 'F')

    def test_a_kitchen_first_inspected_in_the_new_year_is_not_in_it(self):
        rec = fsr.at_year_end({**self.BASE, 'visits': self.BASE['visits'][:1], 'latest': []}, '2026-12-31', {})
        self.assertEqual(fsr.why_not(rec, '2026-01-01'), 'older')

    def test_reading_sets_the_later_ones_aside_and_needs_the_right_export(self):
        early = {**self.BASE, 'id': '1' * 16, 'inspection_date': '2026-11-02'}
        for until in ('2026-12-31', None):
            later = []
            lines = [json.dumps({'grades': True, 'until': until}), json.dumps(early), json.dumps(self.BASE)]
            with mock.patch.object(fsr.fi, 'read_files', return_value=iter(lines)):
                read = fsr.read_year(['x'], {}, '2026-12-31', later)
                if until:
                    self.assertEqual([r['id'] for r in read], [early['id']])
                    self.assertEqual([r['id'] for r in later], [self.BASE['id']])
                else:
                    self.assertRaises(SystemExit, list, read)


class Edition(unittest.TestCase):
    """The committed file holds together."""

    @classmethod
    def setUpClass(cls):
        with open(os.path.join(ROOT, 'data', 'reports', 'food-safety-2026.json'), encoding='utf-8') as f:
            cls.d = json.load(f)

    def test_totals(self):
        d = self.d
        self.assertEqual(sum(d['us']['grades'].values()), d['kitchens'])
        self.assertLessEqual(sum(s['kitchens'] for s in d['states']), d['kitchens'])
        self.assertLessEqual(d['us']['to'], d['as_of'])
        self.assertEqual(d['year'], 2026)
        self.assertTrue('2026-01-01' <= d['us']['from'] <= d['us']['to'] <= '2026-12-31')
        for p in d['us']['problems']:
            self.assertLessEqual(p['serious'], p['cited'])

    def test_the_kitchens_left_out_add_up(self):
        f = self.d['on_file']
        self.assertEqual(f['kitchens'] - sum(f[k] for k in fsr.WHY_NOT) - self.d['left_out']['kitchens'], self.d['kitchens'])

    def test_every_named_difference_passes_the_printed_tests(self):
        rows = self.d['chains']['list']
        self.assertEqual(self.d['chains']['comparisons'], len(rows) * len(fsr.CHECKS))
        for c in rows:
            self.assertGreaterEqual(c['inspections'], fsr.NAMED_MIN)
            for k, v in c['checks'].items():
                if v['says'] == 'more':
                    self.assertGreaterEqual(min(v['ratio'], v['against_chains']), fsr.MORE, (c['name'], k))
                elif v['says'] == 'fewer':
                    self.assertLessEqual(max(v['ratio'], v['against_chains']), fsr.FEWER, (c['name'], k))

    def test_risk_factors_come_from_the_public_list(self):
        self.assertIn('holding_temps', fsr.RISK)
        self.assertNotIn('floors_walls', fsr.RISK)
        self.assertLessEqual(fsr.RISK, set(fsp.PROBLEMS))
        self.assertIsNone(re.search(r'[^a-z_]', ''.join(fsr.RISK)))


if __name__ == '__main__':
    unittest.main()
