"""Cincinnati: one inspection record (recordnum_insp) holds every visit of
its case, each action on its own day. The reader made one record of the
whole case, dated at the newest action read, with every action's items
(source QA run 51935025464, 2026-12-26: White Castle Cinc #16 read 100 on
2026-11-10 while the site showed 78 with the 2026-11-05 items). Each day is
its own visit now; every day after the first is a follow-up.

The fixture is the dataset's own rows (rg6p-b3h3, read 2026-12-27) for two
cases of one licence and two cases of the old system (CFSI, 2024)."""
import json
import os
import re
import sys
import unittest
from unittest import mock

sys.path.insert(0, os.path.join(os.path.dirname(__file__), '..'))
import dinescores_pipeline as dp  # noqa: E402

FIXTURE = os.path.join(os.path.dirname(__file__), 'fixtures', 'cincinnati', 'cases.json')


def _dataset(rows):
    """A stand-in for the Socrata reads: the window query and the
    whole-case query, answered from `rows` as the dataset would."""
    calls = []

    def fetch(url, params, limit):
        where = params['$where']
        calls.append(where)
        m = re.fullmatch(r"action_date >= '(\d{4}-\d{2}-\d{2})'", where)
        if m:
            return [r for r in rows if r['action_date'][:10] >= m.group(1)]
        m = re.fullmatch(r'recordnum_insp in \((.*)\)', where)
        assert m, where
        ids = set(re.findall(r"'([^']*)'", m.group(1)))
        return [r for r in rows if r['recordnum_insp'] in ids]
    return fetch, calls


class CincinnatiCaseTests(unittest.TestCase):

    @classmethod
    def setUpClass(cls):
        with open(FIXTURE, encoding='utf-8') as f:
            cls.rows = json.load(f)

    def setUp(self):
        self._notes = dict(dp._GROUP_NOTES)

    def tearDown(self):
        dp._GROUP_NOTES.clear()
        dp._GROUP_NOTES.update(self._notes)

    def read(self, since, rows=None):
        fetch, calls = _dataset(self.rows if rows is None else rows)
        with mock.patch.object(dp, '_socrata_fetch_pages', side_effect=fetch), \
                mock.patch.object(dp, '_note_source_lag'):
            out = dp.fetch_cincinnati(since_date=since)
        return out, calls

    def visits(self, out, case):
        return {r['inspection_date']: r for r in out if r['source_id'] == f'cin_{case}'}

    def test_a_window_inside_a_case_reads_the_whole_case(self):
        # the QA window: only the 11-10 abatement action is in it
        out, calls = self.read('2026-11-07')
        self.assertTrue(any(c.startswith('recordnum_insp in (') for c in calls))
        got = self.visits(out, 'CIN-HEFD-000005-26IN2')
        self.assertEqual(sorted(got), ['2026-11-05', '2026-11-10'])
        first, abated = got['2026-11-05'], got['2026-11-10']
        self.assertEqual(first['inspection_type'], 'ROUTINE')
        self.assertEqual(first['results'], 'Not In Compliance')
        self.assertEqual(len(first['violations']), 7)
        self.assertTrue(any('choking' in v[2] for v in first['violations']))
        self.assertEqual(abated['inspection_type'], 'Follow-up')
        self.assertEqual(abated['results'], 'Approved - Violations Abated')
        self.assertEqual(abated['violations'], [])
        self.assertEqual(abated['risk_score'], 100)

    def test_each_action_day_is_its_own_visit(self):
        out, _ = self.read('2024-01-01')
        got = self.visits(out, 'CIN-HEFD-000005-26IN1')
        self.assertEqual(sorted(got), ['2026-03-25', '2026-04-08', '2026-04-22'])
        self.assertEqual([got[d]['inspection_type'] for d in sorted(got)], ['ROUTINE', 'Follow-up', 'Follow-up'])
        self.assertEqual([len(got[d]['violations']) for d in sorted(got)], [15, 2, 0])
        # one place, one source id for the case, so a stored merged row on
        # the newest day is the same report and is rewritten
        rids = {dp.make_restaurant_id(r['name'], r['address'], r['city']) for r in got.values()}
        self.assertEqual(len(rids), 1)
        self.assertEqual({r['source_url'] for r in got.values()},
                         {dp.soda_record_url(dp.CINCINNATI_URL, recordnum_insp='CIN-HEFD-000005-26IN1')})

    def test_the_abatement_visit_never_lifts_the_grade(self):
        out, _ = self.read('2026-11-07')
        got = self.visits(out, 'CIN-HEFD-000005-26IN2')
        days = sorted(got, reverse=True)
        entries = dp.mark_followups([[d, got[d]['risk_score']] for d in days],
                                    {d: dp.followup_type_class(got[d]['inspection_type']) for d in days})
        ws, letter, _ = dp.history_grade(entries)
        self.assertEqual(round(ws), got['2026-11-05']['risk_score'])
        self.assertEqual(letter, dp.calculate_vetted_grade(got['2026-11-05']['risk_score']))

    def test_old_system_status_rows_are_not_findings(self):
        out, _ = self.read('2024-01-01')
        got = self.visits(out, 'CFSI231925')
        self.assertEqual(sorted(got), ['2024-02-13', '2024-04-05', '2024-06-25'])
        self.assertEqual(got['2024-02-13']['inspection_type'], 'ROUTINE')
        # 'Violation has been abated' rows: a status, not a finding
        self.assertEqual(got['2024-04-05']['violations'], [])
        self.assertEqual(got['2024-04-05']['inspection_type'], 'Follow-up')
        lines = [v[2] for v in got['2024-06-25']['violations']]
        self.assertEqual(len(lines), 1)
        self.assertNotIn('abated', lines[0].lower())
        self.assertFalse(any('has been abated' in v[2].lower() for r in out for v in r['violations']))

    def test_one_item_twice_in_a_day_is_one_line(self):
        out, _ = self.read('2024-01-01')
        got = self.visits(out, 'CFSI234415')
        # nine rows: four items cited, each also marked corrected on site, and one more
        self.assertEqual(list(got), ['2024-01-05'])
        lines = [v[2] for v in got['2024-01-05']['violations']]
        self.assertEqual(len(lines), 5)
        self.assertEqual(len(set(lines)), 5)

    def test_a_cancelled_action_day_is_not_a_visit(self):
        def row(day, seq, status, name='TEST KITCHEN', desc='3.2(C)(8) - Protection from Contamination'):
            return {'recordnum_insp': 'X-26IN1', 'business_name': name, 'address': '1 MAIN ST',
                    'city': 'CINCINNATI', 'postal_code': '45202', 'action_date': day + 'T00:00:00.000',
                    'action_sequence': seq, 'action_status': status, 'insp_type': 'ROUTINE',
                    'violation_description': desc, 'violation_comments': 'Uncovered food.'}
        rows = [row('2025-09-25', '2', 'Approved - Minor Violations', name='TEST KITCHEN II'),
                row('2025-06-11', '1', 'Cancelled')]
        out, _ = self.read('2025-01-01', rows)
        self.assertEqual([(r['inspection_date'], r['inspection_type']) for r in out], [('2025-09-25', 'ROUTINE')])
        # a cancelled case standing alone ships as before
        out, _ = self.read('2025-01-01', [row('2025-06-11', '1', 'Cancelled')])
        self.assertEqual(len(out), 1)

    def test_a_renamed_case_stays_one_place(self):
        def row(day, seq, status, name):
            return {'recordnum_insp': 'Y-26CMP1', 'business_name': name, 'address': '2 MAIN ST',
                    'city': 'CINCINNATI', 'postal_code': '45202', 'action_date': day + 'T00:00:00.000',
                    'action_sequence': seq, 'action_status': status, 'insp_type': 'COMPLAINT'}
        rows = [row('2026-09-22', '2', 'Approved - Violations Abated', 'NEW NAME GRILL'),
                row('2026-08-25', '1', 'Not In Compliance', 'OLD NAME GRILL')]
        out, _ = self.read('2026-01-01', rows)
        self.assertEqual({r['name'] for r in out}, {'New Name Grill'})
        self.assertEqual([r['inspection_type'] for r in out], ['Follow-up', 'COMPLAINT'])


if __name__ == '__main__':
    unittest.main()
