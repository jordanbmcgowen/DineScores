"""Hawaii's recheck visits (purpose 'Follow-up') are not graded as full
inspections: Jordan's pick of 2026-12-22. No network."""
import os
import sys
import unittest

sys.path.insert(0, os.path.join(os.path.dirname(__file__), '..'))
sys.path.insert(0, os.path.dirname(__file__))

import dinescores_pipeline as dp  # noqa: E402
import test_expansion_2026_11_27 as t27  # noqa: E402
from test_mhd_buckets import _row  # noqa: E402


def _rec(name, day, purpose, color, risk, iid=None, lines=1):
    return {'name': name, 'address': f'1 {name} St', 'city': 'Honolulu', 'state': 'HI',
            'inspection_date': day, 'purpose': purpose,
            'inspection_type': 'SoH Food Inspection (NEW)' + (' (Follow-up)' if purpose == 'Follow-up' else ''),
            'results': f'{color} placard' if color else '', 'risk_score': risk, 'original_score': None,
            'violations': [['temperature_control', 'priority', '22: 11-50-34(f) Cold holding at 50F.']] * lines,
            'total_violations': lines, 'priority_violations': lines,
            'source_id': iid or f'{name}-{day}',
            'source_url': f'https://inspections.myhealthdepartment.com/soh/inspection/?inspectionID={iid or "X"}'}


class FollowupRuleTests(unittest.TestCase):
    def test_only_the_placard_tenants_carry_the_rule(self):
        on = sorted(k for k, c in dp.MHD_METRO_JURISDICTIONS.items() if c.get('placard_followups'))
        self.assertEqual(on, ['pchd', 'soh'], 'Hawaii and Placer County CA')
        for slug in on:
            self.assertTrue(dp.MHD_METRO_JURISDICTIONS[slug].get('placard_caps'))

    def test_yellow_then_rechecks(self):
        recs = [_rec('Cafe', '2026-06-01', 'Routine', 'Yellow', 79),
                _rec('Cafe', '2026-06-03', 'Follow-up', 'Yellow', 79),
                _rec('Cafe', '2026-06-05', 'Follow-up', 'Green', 100, lines=0)]
        out = dp._mhd_placard_followups(recs, 'Hawaii')
        self.assertEqual([r['inspection_date'] for r in out], ['2026-06-01', '2026-06-05'])
        routine, fixed = out
        self.assertEqual(routine['risk_score'], 79, 'the full visit keeps its grade')
        self.assertEqual(fixed['followup_status'], 'violations_corrected')
        self.assertIsNone(fixed['risk_score'])
        self.assertEqual(fixed['violations'], [])
        self.assertEqual(fixed['results'], 'Violations corrected')

    def test_a_green_recheck_that_still_lists_findings_is_no_tag(self):
        # Hideaway By Aloha Prime, Kihei (2026-10-28): green placard, four
        # findings still listed, one of them new. "Corrected" would be false.
        recs = [_rec('Cafe', '2026-10-27', 'Routine', 'Yellow', 76, lines=6),
                _rec('Cafe', '2026-10-28', 'Follow-up', 'Green', 89, lines=4),
                _rec('Bar', '2026-10-27', 'Routine', 'Yellow', 79, lines=3),
                _rec('Bar', '2026-10-29', 'Follow-up', 'Green', 100, lines=0)]
        notes_only = _rec('Deli', '2026-10-30', 'Follow-up', 'Green', 100, lines=0)
        notes_only['violations'] = [[dp.NOTE_CATEGORY, 'note', 'Discussed cooling logs with staff.']]
        out = dp._mhd_placard_followups(recs + [notes_only], 'Hawaii')
        by = {(r['name'], r['inspection_date']): r for r in out}
        self.assertNotIn(('Cafe', '2026-10-28'), by, 'findings still listed: no "Corrected" tag')
        self.assertEqual(by[('Cafe', '2026-10-27')]['risk_score'], 76)
        self.assertEqual(by[('Bar', '2026-10-29')]['followup_status'], 'violations_corrected')
        self.assertEqual(by[('Deli', '2026-10-30')]['followup_status'], 'violations_corrected',
                         "an inspector's note is not a finding")

    def test_a_closing_recheck_is_graded_and_the_next_green_reopens(self):
        recs = [_rec('Grill', '2026-06-01', 'Routine', 'Yellow', 79),
                _rec('Grill', '2026-06-03', 'Follow-up', 'Red', 65),
                _rec('Grill', '2026-06-04', 'Follow-up', 'Green', 100, lines=1)]
        out = dp._mhd_placard_followups(recs, 'Hawaii')
        self.assertEqual([r['inspection_date'] for r in out], ['2026-06-01', '2026-06-03', '2026-06-04'])
        self.assertEqual(out[1]['risk_score'], 65)
        self.assertNotIn('followup_status', out[1])
        self.assertEqual(out[2]['followup_status'], dp.REOPENING_STATUS)
        self.assertIsNone(out[2]['risk_score'])

    def test_an_illness_investigation_counts_only_when_it_records_a_finding(self):
        # Jordan's pick, 2026-12-24. Four Seasons' Komo (2026-08-26): no
        # placard, two findings. Fairmont Kea Lani's Ko (2026-03-09): no
        # placard, nothing recorded, so no clean 100.
        self.assertIn('fbi', [p.lower() for p in dp.MHD_METRO_JURISDICTIONS['soh']['purpose_allow']])
        recs = [_rec('Komo', '2026-08-26', 'FBI', '', 93, lines=2),
                _rec('Ko', '2026-03-09', 'FBI', '', 100, lines=0)]
        noted = _rec('Spa Cafe', '2026-04-02', 'FBI', '', 100, lines=0)
        noted['violations'] = [[dp.NOTE_CATEGORY, 'note', 'Interviewed staff about the illness report.']]
        out = dp._mhd_placard_followups(recs + [noted], 'Hawaii')
        self.assertEqual([r['name'] for r in out], ['Komo'])
        self.assertEqual(out[0]['risk_score'], 93, 'graded like any visit')
        self.assertNotIn('followup_status', out[0])

    def test_routine_and_complaint_visits_are_untouched(self):
        recs = [_rec('Deli', '2026-06-01', 'Routine', 'Green', 95),
                _rec('Deli', '2026-06-20', 'Complaint', 'Green', 100),
                _rec('Bar', '2026-06-02', 'Follow-up', '', 90)]
        out = dp._mhd_placard_followups(recs, 'Hawaii')
        self.assertEqual([(r['name'], r['risk_score']) for r in out], [('Deli', 95), ('Deli', 100)],
                         'a recheck with no placard read ships nothing')

    def test_places_are_kept_apart(self):
        recs = [_rec('One', '2026-06-01', 'Routine', 'Red', 65),
                _rec('Two', '2026-06-02', 'Follow-up', 'Green', 100, lines=0)]
        out = dp._mhd_placard_followups(recs, 'Hawaii')
        self.assertEqual(out[1]['followup_status'], 'violations_corrected',
                         "another place's red placard is not this one's closure")

    def test_a_corrected_recheck_is_a_tag_in_both_outputs(self):
        recs = dp._mhd_placard_followups(
            [_rec('Cafe', '2026-06-01', 'Routine', 'Yellow', 79, iid='11111111-2222-3333-4444-555555555555'),
             _rec('Cafe', '2026-06-03', 'Follow-up', 'Green', 100, iid='AAAAAAAA-BBBB-CCCC-DDDD-EEEEEEEEEEEE', lines=0)],
            'Hawaii')
        rid = dp.make_restaurant_id('Cafe', '1 Cafe St', 'Honolulu')
        self.assertIsNotNone(dp._d1_followup_row(rid, recs[1]))


class FetchTests(unittest.TestCase):
    """Through the real fetcher and page reader."""
    setUp = t27.PlacardTests.setUp
    _fetch = t27.PlacardTests._fetch

    def test_the_fetcher_applies_the_rule(self):
        rows = [_row('R', name='Cafe R', addr='1 Kapiolani Blvd', program='Food', state='HI', city='Honolulu',
                     date='2026-11-20T00:00:00.000Z', score=0, purpose='Routine'),
                _row('F', name='Cafe F', addr='2 Kapiolani Blvd', program='Food', state='HI', city='Honolulu',
                     date='2026-11-20T00:00:00.000Z', score=0, purpose='Follow-up'),
                _row('Y', name='Cafe Y', addr='3 Kapiolani Blvd', program='Food', state='HI', city='Honolulu',
                     date='2026-11-20T00:00:00.000Z', score=0, purpose='Follow-up')]
        one = ['10: 11-50-72(c) Handwashing sink did not have paper towels.']
        pages = {'R': t27._hawaii_page('Yellow', one), 'F': t27._hawaii_page('Green'),
                 'Y': t27._hawaii_page('Yellow', one)}
        recs = self._fetch('soh', rows, pages)
        self.assertEqual(sorted(recs), ['F', 'R'])
        self.assertEqual(recs['R']['risk_score'], 79)
        self.assertEqual(recs['F']['followup_status'], 'violations_corrected')


if __name__ == '__main__':
    unittest.main()
