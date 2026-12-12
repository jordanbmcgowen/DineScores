"""San Mateo County CA (the county's Salesforce inspection search, read through
its guest Apex class). The fixtures are in the shapes the site answered on
2026-12-11, with made-up places and comments: the real comments name people
and carry their e-mail addresses."""
import json
import os
import sys
import unittest
from unittest import mock

sys.path.insert(0, os.path.join(os.path.dirname(__file__), '..'))

import dinescores_pipeline as dp  # noqa: E402

FIX = os.path.join(os.path.dirname(__file__), 'fixtures', 'san_mateo')
with open(os.path.join(FIX, 'apex.json'), encoding='utf-8') as f:
    APEX = json.load(f)


def _fake_apex(fail_visits=()):
    def call(method, params):
        if method == 'getBlaRecordList':
            assert params['bN'] == 'BLA'
            return APEX[method]
        if method == 'getInspectionRecordList':
            return APEX[method].get(params['blaId'], [])
        if method == 'getViolationRecordList':
            if params['visitRecId'] in fail_visits:
                raise dp._SmcError('getViolationRecordList: HTTP 500')
            return APEX[method].get(params['visitRecId'], [])
        raise AssertionError(method)
    return call


def _visit(vid):
    for visits in APEX['getInspectionRecordList'].values():
        for v in visits:
            if v['visitId'] == vid:
                return v
    raise KeyError(vid)


class SanMateoTest(unittest.TestCase):

    def setUp(self):
        dp._FRESHNESS_HOLDS.pop(dp.SMC_SOURCE, None)
        dp._GROUP_STATUS.pop(dp.SMC_GROUP, None)

    tearDown = setUp

    def _fetch(self, **kw):
        with mock.patch.object(dp, '_smc_apex', _fake_apex(**kw)), \
                mock.patch.object(dp, 'SMC_MIN_PERMITS', 1), \
                mock.patch.object(dp, 'SMC_REREAD_DAYS', 0):
            return dp.fetch_san_mateo(since_date='2026-11-01')

    def test_address(self):
        self.assertEqual(dp._smc_address('100 EXAMPLE AVE, SAN MATEO, CA 94401'),
                         ('100 EXAMPLE AVE', 'SAN MATEO', '94401'))
        self.assertEqual(dp._smc_address('200 SAMPLE ST, DALY CITY, CA 940152708'),
                         ('200 SAMPLE ST', 'DALY CITY', '94015'))
        self.assertEqual(dp._smc_address('300 MAIN ST, REDWOOD CITY, 94063'), ('300 MAIN ST', 'REDWOOD CITY', '94063'))
        self.assertEqual(dp._smc_address('1219 BROADWAY, BURLINGAME, CA 9'), ('1219 BROADWAY', 'BURLINGAME', ''))
        self.assertEqual(dp._smc_address('SAN FRANCISCO INTERNATIONAL AIRPORT, CA 94128'), ('', 'SFO Airport', '94128'))
        self.assertEqual(dp._smc_address('1 TERMINAL 3, SAN FRANCISCO, CA 94128'),
                         ('1 TERMINAL 3', 'SFO Airport', '94128'))

    def test_visit_kind(self):
        kind = lambda t: dp._smc_visit_kind([t])  # noqa: E731
        self.assertEqual(kind('Routine inspection conducted on 12/1/26. Inspection result: PASS'), 'routine')
        self.assertEqual(kind('Inspection Date: 4/29/2026 Inspection Result: PASS/ GREEN'), 'unspecified')
        self.assertEqual(kind('A complaint investigation along with a routine inspection was conducted'), 'routine')
        self.assertEqual(kind('Critical hazard inspection in response to PC-0000014436'), 'complaint')
        self.assertEqual(kind('Change of ownership/routine inspection conducted on 6/2/2025.'), 'opening')
        self.assertEqual(kind('This was an initial licensing inspection conducted 6/3/26.'), 'opening')
        self.assertEqual(kind('The health permit is approved. Okay to make operational after the invoice is paid.'),
                         'opening')
        self.assertEqual(kind('A follow-up inspection was conducted on 08/24/2026'), 'followup')
        self.assertEqual(kind('REINSPECTION Met with person in charge'), 'followup')
        # a routine visit that only mentions the re-inspection fee
        self.assertEqual(kind('Inspection date: 6/30/2026 Inspection results: PASS A $328 per hour (1 hour '
                              'minimum) re-inspection fee will be charged'), 'unspecified')

    def test_result_from_comment_when_the_field_is_empty(self):
        v = _visit('V0502')
        self.assertEqual(dp._smc_result(v, dp._smc_text(v['visitComment'])), 'Pass')
        self.assertEqual(dp._smc_result({}, ['INSPECTION RESULTS: CLOSURE/ FAILED']), 'Failed/Closed')
        self.assertEqual(dp._smc_result({}, ['Inspection results: CONDITIONAL PASS']), 'Conditional Pass')
        self.assertEqual(dp._smc_result({}, ['Attempted the routine inspection. The facility is closed on Tuesdays.']),
                         '')

    def test_item_from_the_standard_text(self):
        cites = {c['violationId']: c for cs in APEX['getViolationRecordList'].values() for c in cs}
        item = lambda cid: dp._smc_item(cites[cid]['violationRegCodeCitation'], '')[0]  # noqa: E731
        self.assertEqual(item('VL0001'), 35)
        self.assertEqual(item('VL0002'), 6)
        self.assertEqual(item('VL0011'), 23)
        self.assertEqual(item('VL0012'), 22)
        self.assertEqual(item('VL0021'), 7)
        # 'stored in an approved area' comes before 'protected from contamination'
        self.assertEqual(item('VL0022'), 30)
        self.assertEqual(dp._smc_item('Utensils, equipment & linens shall be handled & stored to be protected '
                                      'from contamination (114074).', '')[0], 36)
        self.assertEqual(dp._smc_item('Food facilities that prepare, handle or serve non-prepackaged potentially '
                                      'hazardous food shall have an employee who has passed an approved food '
                                      'safety certification examination (113947.1).', '')[0], 1)
        # an unknown text falls back on the item number the inspector wrote
        self.assertEqual(dp._smc_item('Something new (999999).', '#29. Bleach stored above clean utensils.'),
                         (29, 'Toxic substances properly identified, stored, used'))
        self.assertEqual(dp._smc_item('Something new (999999).', 'Bleach stored above clean utensils.'), (None, ''))

    def test_words(self):
        self.assertEqual(dp._smc_words('07. / Observed cut melons at 52F.'), 'Observed cut melons at 52F.')
        self.assertEqual(dp._smc_words('/ / - OBSERVED GRILL WITH DEBRIS.'), 'OBSERVED GRILL WITH DEBRIS.')
        self.assertEqual(dp._smc_words('#29. Bleach stored above clean utensils.'), 'Bleach stored above clean utensils.')
        self.assertEqual(dp._smc_words('11m / Rice measured 129F.'), 'Rice measured 129F.')
        self.assertEqual(dp._smc_words('6. No soap. [Corrective Action] Provide soap.'),
                         'No soap. Corrective Action: Provide soap.')
        self.assertEqual(dp._smc_words('Call 650-555-0100 or e-mail pic@example.com.'),
                         'Call [phone] or e-mail [email].')
        self.assertEqual(dp.finding_text(dp._smc_words('6. No soap. [Corrective Action] Provide soap to prevent '
                                                       'contamination.')), 'No soap.')

    def test_words_mark_the_advice_and_item(self):
        self.assertEqual(dp._smc_words('#23 Observed two dead roaches. [CA]Clean the area.'),
                         'Observed two dead roaches. Corrective Action: Clean the area.')
        self.assertEqual(dp._smc_item('', '23/ Observed droppings')[0], 23)

    def test_names_are_left_out(self):
        cases = {
            'Jamie stated that the cooler was repaired.': 'Staff stated that the cooler was repaired.',
            'Was informed by Robin (GM) that pest service is monthly.':
                'Was informed by staff (GM) that pest service is monthly.',
            'Taylor Quill, Landlord, stated the drain was cleared.': 'Staff, Landlord, stated the drain was cleared.',
            'Joint inspection w/ J Example.': 'Joint inspection w/ [name].',
            'Food program supervisor, N. Sample notified of closure.': 'Food program supervisor, [name] notified of closure.',
            'FSC: Pat Example Person - expires 9/3/27': 'FSC: [name] - expires 9/3/27',
            'Spoke with Casey (owner) about the leak.': 'Spoke with staff (owner) about the leak.',
            'Manager Jordan Example confirmed the delivery.': 'Manager staff confirmed the delivery.',
            'MORGAN STATED THAT THE UNIT IS NEW.': 'Staff STATED THAT THE UNIT IS NEW.',
        }
        for raw, want in cases.items():
            self.assertEqual(dp._smc_unname(raw), want, raw)
        # role words, places, firms and common nouns stay
        for keep in ('Operators stated that utensils were washed.', 'PIC STATED THAT', 'The Person in Charge (PIC) was present.',
                     'Pest control was performed monthly by Ecolab.', 'If not available, provide one.',
                     'Approved by City of South San Francisco.', 'Cassava was not held at 135F.',
                     'PLEASE NOTE THAT CONFIRMED COMPLAINTS ARE BILLED.'):
            self.assertEqual(dp._smc_unname(keep), keep, keep)

    def test_notes_leave_out_people_and_the_result(self):
        v = _visit('V0101')
        notes = dp._smc_notes(dp._smc_text(v['visitComment']))
        self.assertEqual([n[2] for n in notes],
                         ['Discussed insect in floor drains. Observed staff wash hands between tasks.'])
        self.assertTrue(all(n[0] == dp.NOTE_CATEGORY for n in notes))

    def test_fetch(self):
        recs = self._fetch()
        by = {r['source_id']: r for r in recs}
        # REC001 routine pass: items 35 (core) and 6 (twice, counted once, priority foundation)
        r = by['sanmateo_00400001']
        self.assertEqual((r['name'], r['address'], r['city'], r['zip']), ('Noodle House', '100 Example Ave', 'San Mateo',
                                                                          '94401'))
        self.assertEqual((r['risk_score'], r['results'], r['inspection_type']), (97, 'Pass', 'Routine'))
        self.assertEqual((r['priority_foundation_violations'], r['core_violations']), (1, 1))
        lines = [v for v in r['violations'] if v[0] != dp.NOTE_CATEGORY]
        self.assertEqual([(v[1], v[2]) for v in lines], [
            ('priority_foundation', '6: Lack of paper towel in dispenser at the handwash sink in the food prep area. '
                                    'Call [phone] for help.'),
            ('priority_foundation', '6: No soap at the bar handwash sink. Corrective Action: Provide soap at all times.'),
            ('core', '35: OBSERVED COOKLINE EQUIPMENT (STOVE/GRILL) WITH EXCESSIVE STAIN & DEBRIS BUILDUP.  '
                     'Deep clean interior routinely.'.replace('  ', ' ')),
        ])
        self.assertEqual(r['source_url'], dp.SMC_PAGE_URL)
        self.assertNotIn('sanmateo_00390002', by)           # before the window
        # REC002: a closure is an F, the next visit that passes is the clearance to reopen
        closed = by['sanmateo_00410001']
        self.assertEqual((closed['risk_score'], closed['results']), (65, 'Failed/Closed'))
        self.assertEqual([v[2] for v in closed['violations'] if v[0] != dp.NOTE_CATEGORY],
                         ['Wastewater properly disposed',
                          '23: Observed live cockroaches inside the reach-in cooler gasket.'])
        self.assertTrue(dp.has_active_pest_or_sewage(dp.build_violation_text(closed['violations'])))
        reopen = by['sanmateo_00410002']
        self.assertEqual((reopen['followup_status'], reopen['risk_score']), ('cleared_to_reopen', None))
        self.assertNotIn('sanmateo_00410003', by)           # a complaint visit that passed
        # REC003 at SFO: Conditional Pass caps at 79
        r = by['sanmateo_00420001']
        self.assertEqual((r['city'], r['zip'], r['risk_score'], r['inspection_type']),
                         ('SFO Airport', '94128', 79, 'Inspection'))
        # REC004 a pharmacy is left out by name; REC005's change of ownership is an approval
        self.assertNotIn('sanmateo_00420002', by)
        self.assertNotIn('sanmateo_00420003', by)
        # REC005's routine visit with no result field reads the comment's Status=Pass
        r = by['sanmateo_00420004']
        self.assertEqual((r['risk_score'], r['results'], r['total_violations']), (100, 'Pass', 0))
        self.assertEqual(len(recs), 5)
        self.assertNotIn(dp.SMC_SOURCE, dp._FRESHNESS_HOLDS)

    def test_unread_citations_hold(self):
        recs = self._fetch(fail_visits=('V0301',))
        self.assertNotIn('sanmateo_00420001', {r['source_id'] for r in recs})
        self.assertIn(dp.SMC_SOURCE, dp._FRESHNESS_HOLDS)

    def test_a_citation_off_the_form_is_unread(self):
        bad = [{'violationRegCodeCitation': 'Something new (999999).', 'violationComment': 'No number here.'}]
        v = _visit('V0301')
        self.assertIsNone(dp._smc_record(APEX['getBlaRecordList'][2], v, 'unspecified', 'Conditional Pass',
                                         dp._smc_text(v['visitComment']), bad))

    def test_a_row_with_no_code_ships_as_a_note(self):
        cites = [
            {'violationRegCodeCitation': 'Adequate facilities shall be provided for hand washing with soap & towels '
                                         '(113953, 113953.1, 113953.2).',
             'violationComment': 'OBSERVATION: NO PUMP SOAP AT HAND WASH SINK IN KITCHEN. CORRECTED ON SITE'},
            {'violationRegCodeCitation': '',
             'violationComment': 'OBSERVATION: PROPANE TANKS AND GRILLS ON OUTSIDE OF HOUSE. CORRECTIVE ACTION: '
                                 'ONLY COOK INSIDE THE KITCHEN'},
        ]
        v = _visit('V0301')
        rec = dp._smc_record(APEX['getBlaRecordList'][2], v, 'unspecified', 'Pass',
                             dp._smc_text(v['visitComment']), cites)
        self.assertIsNotNone(rec)
        # the coded row is item 6 at 2 points; the loose row costs nothing until Jev counts it
        self.assertEqual((rec['risk_score'], rec['total_violations']), (98, 1))
        notes = [l for l in rec['violations'] if l[0] == dp.NOTE_CATEGORY]
        self.assertTrue(any('PROPANE TANKS AND GRILLS' in l[2] for l in notes), notes)
        self.assertTrue(all(l[1] == dp.NOTE_TIER for l in notes))

    def test_short_list_raises(self):
        with mock.patch.object(dp, '_smc_apex', _fake_apex()):
            with self.assertRaises(RuntimeError):
                dp.fetch_san_mateo(since_date='2026-11-01')


if __name__ == '__main__':
    unittest.main()
