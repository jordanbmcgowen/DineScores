"""A follow-up or re-inspection can lower a grade but never raise it; after an
F a passing one counts as a C, like a reopening (owner decision 2026-12-24,
FOLLOW-UPS in the pipeline). No network."""
import json
import os
import sqlite3
import sys
import tempfile
import unittest

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, os.path.dirname(HERE))

import dinescores_pipeline as dp  # noqa: E402


def insp(day, score, kind='', name='Grill', source='Test County', **extra):
    rec = {'name': name, 'address': '1 Main St', 'city': 'Orange', 'state': 'TX',
           'zip': '77630', 'latitude': 30.09, 'longitude': -93.76,
           'inspection_date': day, 'original_score': score, 'risk_score': score,
           'violations': [], 'inspection_type': kind, 'source': source,
           'source_url': '', 'metro': '', 'source_id': f'{name}-{day}-{kind}'}
    rec.update(extra)
    return rec


class TypeClassTests(unittest.TestCase):
    def test_follow_up_words(self):
        for t in ('Follow-up', 'Follow Up', 'FOLLOW-UP INSPECTION', 'Re-inspection', 'Reinspection',
                  'Canvass Re-Inspection', 'Complaint Re-Inspection', '2nd Re-inspection',
                  'Food Service Establishment Inspection (Follow-Up)', 'Compliance', 'COMPL',
                  'Recheck', 'Revisit'):
            self.assertEqual(dp.followup_type_class(t), 'f', t)

    def test_not_follow_ups(self):
        for t in ('Routine', 'Routine Inspection with Follow Up', 'Follow Up, Routine',
                  'Standard, Follow up', '033 Re-score Grade Inspection', 'Reopening', 'Complaint',
                  'Regular', 'Inspection'):
            self.assertEqual(dp.followup_type_class(t), 'o', t)
        self.assertEqual(dp.followup_type_class(''), 'u')
        self.assertEqual(dp.followup_type_class(None), 'u')

    def test_a_day_is_a_follow_up_only_when_every_report_is(self):
        self.assertEqual(dp._day_type_class(['f', 'f']), 'f')
        self.assertEqual(dp._day_type_class(['f', 'o']), 'o')
        self.assertEqual(dp._day_type_class(['u']), 'u')
        self.assertEqual(dp._day_type_class(['u', 'f']), 'o')


class RuleTests(unittest.TestCase):
    def test_a_passing_recheck_after_a_fail_is_a_c(self):
        # Smoke Daddy, Chicago: failed June 1 (65), passed June 9 (100): a B 89 before
        h = [['2026-06-09', 100, 'f'], ['2026-06-01', 65], ['2025-08-08', 91]]
        ws, letter, counted = dp.history_grade(h)
        self.assertEqual((letter, counted), ('C', True))
        self.assertTrue(70 <= ws <= 79)

    def test_a_recheck_never_lifts_a_passing_grade(self):
        # Sushi Culiacan, Las Vegas: 85 on Apr 7, 100 on the re-inspection next day
        h = [['2026-04-08', 100, 'f'], ['2026-04-07', 85], ['2025-03-06', 92], ['2024-05-07', 92]]
        self.assertEqual(dp.history_grade(h), (88, 'B', False))
        self.assertEqual(dp.history_grade([e[:2] for e in h])[1], 'A')     # without the flag, as before

    def test_a_recheck_that_scores_lower_counts(self):
        self.assertEqual(dp.history_grade([['2026-05-01', 80, 'f'], ['2026-04-20', 90]])[:2], (83, 'B'))
        self.assertEqual(dp.history_grade([['2026-05-01', 66, 'f'], ['2026-04-20', 60]])[1], 'F')

    def test_unlabeled_follow_ups_are_read_from_the_dates(self):
        days = {'2026-11-12': 'u', '2026-11-05': 'u', '2026-06-01': 'u'}
        h = dp.mark_followups([['2026-11-12', 100], ['2026-11-05', 84], ['2026-06-01', 95]], days)
        self.assertEqual(h[0], ['2026-11-12', 100, 'f'])           # 7 days after a lower visit
        self.assertEqual(h[1:], [['2026-11-05', 84], ['2026-06-01', 95]])
        # more than three weeks after, or lower: an ordinary visit
        h = dp.mark_followups([['2026-12-01', 100], ['2026-11-05', 84]], {'2026-12-01': 'u', '2026-11-05': 'u'})
        self.assertEqual(h[0], ['2026-12-01', 100])
        h = dp.mark_followups([['2026-11-12', 80], ['2026-11-05', 84]], {'2026-11-12': 'u', '2026-11-05': 'u'})
        self.assertEqual(h[0], ['2026-11-12', 80])

    def test_labeled_follow_ups_at_any_gap_and_typed_routines_never(self):
        h = dp.mark_followups([['2026-12-20', 100], ['2026-10-01', 84]], {'2026-12-20': 'f'})
        self.assertEqual(h[0], ['2026-12-20', 100, 'f'])
        h = dp.mark_followups([['2026-10-08', 100], ['2026-10-01', 84]], {'2026-10-08': 'o'})
        self.assertEqual(h[0], ['2026-10-08', 100])

    def test_earlier_flags_stand_and_full_reinspection_departments_have_none(self):
        h = dp.mark_followups([['2026-12-20', 95], ['2026-11-12', 100, 'f'], ['2026-11-05', 84]],
                              {'2026-12-20': 'o'})
        self.assertEqual(h[1], ['2026-11-12', 100, 'f'])
        h = dp.mark_followups([['2026-11-12', 100, 'f'], ['2026-11-05', 84]], {'2026-11-12': 'f'},
                              source='NYC Open Data')
        self.assertEqual(h, [['2026-11-12', 100], ['2026-11-05', 84]])

    def test_reopenings_are_never_follow_ups_and_count_as_the_visit_before(self):
        h = dp.mark_followups([['2026-11-20', 92], ['2026-11-16', 70, 'r'], ['2026-11-10', 61]],
                              {'2026-11-20': 'u', '2026-11-16': 'u'})
        self.assertEqual(h[1], ['2026-11-16', 70, 'r'])
        self.assertEqual(h[0], ['2026-11-20', 92, 'f'])             # 4 days after the reopening, higher
        self.assertEqual(dp.history_grade(h)[1], 'C')               # still the reopening's C


class DataJsTests(unittest.TestCase):
    def write(self, records, merge_from=None):
        fd, path = tempfile.mkstemp(suffix='.js')
        os.close(fd)
        self.addCleanup(os.remove, path)
        dp.write_data_js(records, path, merge_from=merge_from)
        with open(path) as f:
            text = f.read()
        return path, json.loads(text[text.index('['):text.rstrip().rindex(';')])

    def test_a_run_with_the_visit_and_its_recheck(self):
        _, out = self.write([insp('2026-11-05', 84, 'Routine'), insp('2026-11-12', 100, 'Follow-up'),
                             insp('2026-06-01', 95, 'Routine')])
        rec = out[0]
        self.assertEqual(rec['h'][0], ['2026-11-12', 100, 'f'])
        self.assertEqual((rec['d'], rec['rs'], rec['vg']), ('2026-11-12', 100, 'B'))

    def test_a_recheck_in_a_later_run_and_its_flag_kept_after(self):
        base, _ = self.write([insp('2026-11-05', 65, 'Routine'), insp('2026-06-01', 95, 'Routine')])
        nxt, out = self.write([insp('2026-11-12', 100, 'Re-inspection')], merge_from=base)
        self.assertEqual((out[0]['vg'], out[0]['h'][0]), ('C', ['2026-11-12', 100, 'f']))
        _, out = self.write([], merge_from=nxt)
        self.assertEqual(out[0]['vg'], 'C')
        # the next routine visit: the recheck stays one of the three, as the C it
        # counted as (96, 70, 65: a B), like a reopening
        _, out = self.write([insp('2026-12-20', 96, 'Routine')], merge_from=nxt)
        self.assertEqual(out[0]['h'][:2], [['2026-12-20', 96], ['2026-11-12', 100, 'f']])
        self.assertEqual((out[0]['ws'], out[0]['vg']), (85, 'B'))


class D1Tests(unittest.TestCase):
    def setUp(self):
        self.db = sqlite3.connect(':memory:')
        self.addCleanup(self.db.close)

    def run_sql(self, records):
        fd, path = tempfile.mkstemp(suffix='.sql')
        os.close(fd)
        self.addCleanup(os.remove, path)
        dp.write_d1_sql(records, path)
        with open(path) as f:
            self.db.executescript(f.read())

    def place(self, name='Grill'):
        rid = dp.make_restaurant_id(name, '1 Main St', 'Orange')
        return self.db.execute('SELECT inspection_date, risk_score, weighted_score, vetted_grade '
                               'FROM restaurants WHERE id = ?', (rid,)).fetchone()

    def test_an_unlabeled_recheck_a_week_later(self):
        # Boston publishes no type: a fail at 84, the clean re-check a week later
        self.run_sql([insp('2026-06-01', 95), insp('2026-11-05', 84)])
        self.run_sql([insp('2026-11-12', 100)])
        self.assertEqual(self.place(), ('2026-11-12', 100, 88, 'B'))

    def test_a_recheck_after_a_fail_is_a_c_and_its_text_can_still_force_an_f(self):
        self.run_sql([insp('2026-06-01', 95, 'Routine'), insp('2026-11-05', 60, 'Routine')])
        self.run_sql([insp('2026-11-12', 100, 'Follow-up')])
        row = self.place()
        self.assertEqual((row[0], row[1], row[3]), ('2026-11-12', 100, 'C'))
        self.assertTrue(70 <= row[2] <= 79)
        self.run_sql([insp('2026-11-12', 92, 'Follow-up',
                           violations=[('pest_control', 'priority', 'Live cockroaches observed in the kitchen.')])])
        self.assertEqual(self.place()[3], 'F')

    def test_new_york_city_re_inspections_count_as_inspections(self):
        nyc = dict(source='NYC Open Data')
        self.run_sql([insp('2026-06-01', 95, 'Cycle Inspection / Initial Inspection', **nyc),
                      insp('2026-11-05', 75, 'Cycle Inspection / Initial Inspection', **nyc)])
        self.run_sql([insp('2026-11-20', 96, 'Cycle Inspection / Re-inspection', **nyc)])
        self.assertEqual(self.place()[3], 'A')

    def test_a_backfill_of_the_visit_before_a_recheck_reweights_it(self):
        self.run_sql([insp('2026-11-12', 100, 'Follow-up')])
        self.assertEqual(self.place()[3], 'A')                       # nothing before it on record
        self.run_sql([insp('2026-11-05', 82, 'Routine'), insp('2026-06-01', 90, 'Routine')])
        self.assertEqual(self.place(), ('2026-11-12', 100, 85, 'B'))


if __name__ == '__main__':
    unittest.main()
