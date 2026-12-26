"""Stanislaus County CA: the inspection site's API answers into records
(JSON in the site's shape, made-up places and people)."""
import logging
import unittest
from unittest import mock

import dinescores_pipeline as P
import jev_reader

FORM = {'lPermitPosted': '1', 'lSanPPM': '200', 'lSanitizerType': '2', 'lFoodSafetyCert': '1',
        'lFoodHandlersCardComp': '1', 'lTempHotHolding': '140', 'lTempRefrigHolding': '40', 'lTempHotWater': '122'}

COLD = ('The salsa at the prep table measured 48F.', 'Keep cold held PHF at 41°F or lower. (113996)')
SOAP = ('Soap is lacking at the kitchen hand sink.',
        'Hand wash facilities shall be operable, accessible, and provided with pressurized hot and cold running '
        'water. Soap and paper towels shall be provided in dispensers. (113953, 113953.2)')
FLOOR = ('Floor tiles are broken at the cook line.',
         'Floors, walls, ceilings shall be constructed of approved materials, maintained, and kept clean. (114271)')
PERMIT = ('The 2026 Permit to Operate is not posted for public view.',
          'Post all required signs and permits. (113978, 113953.5)')


def viol(words, rule, major=False, cos=False):
    return {'lFoodViolID': 1, 'lViolID': 0, 'sViolDesc': words, 'sViolCorrAction': rule, 'bMajorViol': major,
            'bCorrectedOnsite': cos}


def detail(insp=183001, kind='Routine', day='2026-11-18', viols=(), comments=(), closed=False, form=True,
           name='EXAMPLE TAQUERIA (EH)', **extra):
    d = {'lInspectionID': insp, 'lBusinessID': 70001, 'dtInspection': f'{day}T00:00:00', 'inspectionType': kind,
         'dtFollowUp': None, 'sComments': None, 'bFacClosed': closed, 'lNumPrevViols': None,
         'lNumPrevViolsCor': None, 'sRcvdBy': 'Pat Placeholder', 'sName': name, 'lStrNum': '1500',
         'sStrDir': None, 'sAddress': 'EXAMPLE RD', 'sSuite': 'B', 'sCity': 'CERES', 'sState': 'CA', 'sZip': '95307',
         'inspectorFirstName': 'ROBIN', 'inspectorLastName': 'PLACEHOLDER', 'inspectorDisplay': 'R. PLACEHOLDER',
         'signatureImage': 'AAAA', 'violations': list(viols),
         'comments': [{'lFoodOffNoticeCommentID': n, 'lFoodInspectionID': insp, 'sFoodOffNoticeComment': c}
                      for n, c in enumerate(comments)]}
    d.update(FORM if form else {k: None for k in FORM})
    d['lNumMajorViols'] = sum(1 for v in viols if v['bMajorViol'])
    d['lNumMinorViols'] = len(viols) - d['lNumMajorViols']
    d.update(extra)
    return d


def record(d):
    place, why = P._stan_place(d)
    if place is None:
        return None, why
    return P._stan_record(d, place)


class PlaceTest(unittest.TestCase):
    def test_name_address_and_town(self):
        place, why = P._stan_place(detail())
        self.assertEqual(why, '')
        self.assertEqual(place, {'name': 'Example Taqueria', 'address': '1500 Example Rd Ste B', 'city': 'Ceres',
                                 'zip': '95307', 'kind': ''})

    def test_trade_name_person_tail_and_kinds(self):
        self.assertEqual(P._stan_place(detail(name='EXAMPLE FOODS INC DBA:EXAMPLE MARKET'))[0]['name'],
                         'Example Market')
        self.assertEqual(P._stan_place(detail(name='Example Grill - Robin Placeholder'))[0]['name'], 'Example Grill')
        self.assertEqual(P._stan_place(detail(name='EXAMPLE HIGH SCHOOL CAFETERIA'))[0]['kind'], 'school')
        self.assertEqual(P._stan_place(detail(name='STANCO AGING & VET/EXAMPLE SR CENTER'))[0]['kind'], 'senior')
        self.assertEqual(P._stan_place(detail(name="CHURCH'S TEXAS CHICKEN"))[0]['name'], "Church's Texas Chicken")

    def test_left_out_by_name_or_address(self):
        for name in ('EXAMPLE TACO TRUCK', 'ARCO AM/PM #82601', 'EXAMPLE DISCOUNT CIGARETTES', 'EXAMPLE LIQUOR',
                     'EXAMPLE STADIUM SNACK BAR', 'THE SALVATION ARMY EXAMPLE CORPS', '76 GAS STATION & C-STORE',
                     'PLACEHOLDER, ROBIN'):
            self.assertIsNone(P._stan_place(detail(name=name))[0], name)
        self.assertEqual(P._stan_place(detail(sCity='STOCKTON'))[1], 'an address outside the county')
        self.assertEqual(P._stan_place(detail(lStrNum=''))[1], 'no street address')


class TierTest(unittest.TestCase):
    def tier(self, rule, major=False, words=''):
        return P._stan_tier(P.STAN_SECTION_RE.search(rule), major, words)

    def test_major_is_priority(self):
        self.assertEqual(self.tier(FLOOR[1], major=True), 'priority')
        self.assertEqual(P._stan_tier(None, True, 'anything'), 'priority')

    def test_a_minor_follows_its_form_item(self):
        self.assertEqual(self.tier(COLD[1]), 'priority_foundation')            # item 7
        self.assertEqual(self.tier(SOAP[1]), 'priority_foundation')            # item 6
        self.assertEqual(self.tier('(114192)'), 'priority_foundation')         # item 21, hot water
        self.assertEqual(self.tier(FLOOR[1]), 'core')                          # item 45
        self.assertEqual(self.tier(PERMIT[1]), 'core')                         # item 47, signs posted
        self.assertEqual(self.tier('kept clean (113984 to 114257.1)'), 'core')  # equipment
        self.assertEqual(self.tier('(114099.6, 114107, 114185.1)'), 'priority_foundation')  # sanitizing
        self.assertEqual(self.tier('test strips (114107)'), 'core')
        self.assertEqual(self.tier('(114259.1)'), 'priority_foundation')       # vermin
        self.assertEqual(self.tier('(114259)'), 'core')                        # vermin-proofing

    def test_an_unknown_section_takes_the_numeric_rule(self):
        self.assertEqual(self.tier('(113999)'), 'priority_foundation')
        self.assertEqual(self.tier('(114999)'), 'core')

    def test_no_section_is_read_by_topic(self):
        self.assertEqual(P._stan_tier(None, False, 'Paper towels are lacking at the hand sink.'), 'priority_foundation')
        self.assertEqual(P._stan_tier(None, False, 'The hot water at the mop sink measures at 90°F.'),
                         'priority_foundation')
        self.assertEqual(P._stan_tier(None, False, 'Compressed gas cylinders are not secured.'), 'core')
        self.assertEqual(P._stan_tier(None, False, 'The facility added a griddle without submitting plans.'), 'core')


class RecordTest(unittest.TestCase):
    def test_a_routine_visit(self):
        rec, why = record(detail(viols=[viol(*COLD, major=True, cos=True), viol(*SOAP), viol(*FLOOR), viol(*PERMIT)],
                                 comments=['Correct all the above violations.',
                                           'The walk-in refrigerator is noted at 38F. Good.',
                                           'For any menu changes, contact DER at 209-555-0100.']))
        self.assertEqual(why, '')
        self.assertEqual((rec['risk_score'], rec['priority_violations'], rec['priority_foundation_violations'],
                          rec['core_violations'], rec['total_violations']), (91, 1, 1, 2, 4))
        self.assertEqual(rec['violations'][0][1:],
                         ['priority', 'The salsa at the prep table measured 48F. Corrected on site.'])
        self.assertEqual([v[1] for v in rec['violations']],
                         ['priority', 'priority_foundation', 'core', 'core', P.NOTE_TIER])
        self.assertEqual(rec['violations'][-1][2], 'The walk-in refrigerator is noted at 38F. Good.')
        self.assertEqual(rec['source_id'], 'stan_70001_183001')
        self.assertEqual(rec['inspection_type'], 'Routine')
        self.assertEqual(rec['results'], '')
        self.assertIsNone(rec['original_score'])
        self.assertEqual(rec['source_url'], 'https://secure.stancounty.com/foodinspections/?name=EXAMPLE+TAQUERIA'
                                            '+%28EH%29&startDate=2026-11-18&endDate=2026-11-18')
        text = ' '.join(v[2] for v in rec['violations'])
        for private in ('Placeholder', 'ROBIN', '209-555', '41°F or lower', 'shall be'):
            self.assertNotIn(private, text)

    def test_one_section_counts_once_at_its_most_severe(self):
        rec, _ = record(detail(viols=[viol('The dishwasher gasket is torn.', 'kept clean (113984 to 114257.1)'),
                                      viol('The hood baffles are soiled.', 'kept clean (113984 to 114257.1)'),
                                      viol('Rice at 60F in the walk-in.', COLD[1]),
                                      viol('Beans at 120F on the steam table.', COLD[1], major=True)]))
        self.assertEqual((rec['priority_violations'], rec['priority_foundation_violations'], rec['core_violations']),
                         (1, 0, 1))
        self.assertEqual(rec['risk_score'], 94)
        self.assertEqual(rec['violations'][0][2], 'The dishwasher gasket is torn. The hood baffles are soiled.')

    def test_corrections_without_a_section_count_on_their_own(self):
        rec, _ = record(detail(viols=[viol('Cylinders are not secured.', 'Secure all compressed gas cylinders.'),
                                      viol('A wall panel is loose.', 'Repair.'),
                                      viol('Soap is lacking at the bar hand sink.', 'Provide')]))
        self.assertEqual((rec['priority_foundation_violations'], rec['core_violations'], rec['risk_score']), (1, 2, 96))

    def test_counts_that_do_not_match_are_unread(self):
        d = detail(viols=[viol(*COLD)])
        d['lNumMinorViols'] = 2
        self.assertEqual(record(d), (None, 'unread: the violations do not number the counts'))

    def test_a_clean_visit_needs_the_form_filled_in(self):
        rec, why = record(detail(comments=['No significant violations were noted at this time.']))
        self.assertEqual((rec['risk_score'], rec['violations']), (100, []))
        self.assertEqual(record(detail(form=False, comments=['A routine inspection was attempted, but the facility '
                                                             'was closed.'])),
                         (None, 'a visit that was not carried out'))
        self.assertEqual(record(detail(comments=['Upon arrival the facility was found to be closed.'])),
                         (None, 'a visit that was not carried out'))
        self.assertEqual(record(detail(form=False)), (None, 'a visit that was not carried out'))

    def test_an_opening_approval_ships_nothing(self):
        self.assertEqual(record(detail(comments=['This facility is approved to operate by DER pending approval '
                                                 'from other public agencies.'])), (None, 'an opening approval'))
        self.assertEqual(record(detail(kind='Routine_Opening', viols=[viol(*FLOOR)])),
                         (None, 'not graded: routine_opening'))

    def test_visit_kinds(self):
        self.assertEqual(record(detail(kind='Complaint', viols=[viol(*COLD)])), (None, 'not graded: complaint'))
        self.assertEqual(record(detail(kind='FBI', viols=[viol(*COLD)])), (None, 'not graded: fbi'))
        rec, _ = record(detail(kind='Routine_Complaint', viols=[viol(*COLD)]))
        self.assertEqual((rec['inspection_type'], rec['risk_score']), ('Routine', 98))

    def test_a_closure_caps_any_kind_of_visit(self):
        rec, _ = record(detail(kind='Complaint', closed=True, viols=[viol(*COLD, major=True)],
                               comments=['The facility is closed due to above noted violations.']))
        self.assertEqual((rec['risk_score'], rec['results'], rec['inspection_type']), (65, 'Closed', 'Complaint'))
        rec, _ = record(detail(viols=[viol('Hot water is lacking in the facility.', '(114192)', major=True)],
                               comments=['Facility has opted to close on its own due to the lack of hot water.']))
        self.assertEqual((rec['risk_score'], rec['results']), (65, 'Closed'))
        self.assertEqual(record(detail(kind='Complaint', closed=True)), (None, 'a closure that cites nothing'))

    def test_a_permit_closure_is_not_capped(self):
        rule = 'Obtain a valid health permit. (114381) Facility is closed until this violation is corrected.'
        rec, _ = record(detail(closed=True, viols=[viol('Facility does not possess a current health permit.', rule,
                                                        major=True)],
                               comments=['Due to the facility not possessing a current health permit, the facility '
                                         'is closed.']))
        self.assertEqual((rec['risk_score'], rec['results']), (95, ''))
        self.assertEqual(record(detail(kind='Complaint', closed=True, viols=[viol('No current health permit.', rule)],
                                       comments=['Due to the facility not possessing a current health permit, the '
                                                 'facility is closed.'])),
                         (None, 'a closure for a permit, a fire or building work'))

    def test_closed_wording_that_is_no_closure(self):
        for text in ('The facility is closed on Mondays.', 'Keep the restroom door closed.',
                     'The facility was closed at the time of the visit.',
                     'The juice bar will be voluntary closed until all repairs are complete.',
                     'Upon arrival the facility was found to be closed.'):
            self.assertIsNone(P.STAN_CLOSED_RE.search(text), text)
        for text in ('Facility to voluntarily close until hot water is restored.', 'The facility is closed due to '
                     'the above.', 'Facility is closed until this violation is corrected.',
                     'The facility voluntary closed the facility due to no hot water.',
                     'Facility has opted to close on its own due to the lack of hot water.'):
            self.assertIsNotNone(P.STAN_CLOSED_RE.search(text), text)
        # a part of a store closing is not the store closing
        rec, _ = record(detail(viols=[viol(*COLD, major=True)],
                               comments=['The juice bar will be voluntary closed until all repairs are complete.']))
        self.assertEqual((rec['risk_score'], rec['results']), (95, ''))

    def test_a_closed_box_with_nothing_cited_ships_nothing(self):
        self.assertEqual(record(detail(closed=True)), (None, 'a closure that cites nothing'))

    def test_a_negated_pest_sentence_names_no_pest(self):
        rec, _ = record(detail(viols=[viol('Gap under the rear door. No evidence of rodents was observed.', FLOOR[1])],
                               comments=['During today’s inspection, no evidence of a cockroach infestation was '
                                         'observed.', 'There was no evidence of worms or maggots.']))
        text = ' '.join(v[2] for v in rec['violations'])
        for word in ('rodent', 'cockroach', 'maggot', 'worm'):
            self.assertNotIn(word, text)
        self.assertIn('no evidence of a pest infestation', text)
        rec, _ = record(detail(viols=[viol('Found 3 live cockroaches under the bar.', '(114259.1)', major=True)]))
        self.assertIn('live cockroaches', rec['violations'][0][2])

    def test_follow_ups(self):
        rec, _ = record(detail(kind='Reinspection 1', lNumPrevViols='3', lNumPrevViolsCor='3',
                               comments=['Of the three violations noted previously, 3 of 3 have been corrected.']))
        self.assertEqual((rec['followup_status'], rec['source_url']), ('violations_corrected', P.STAN_PAGE))
        self.assertEqual((rec['risk_score'], rec['violations']), (None, []))
        self.assertEqual(record(detail(kind='Reinspection 1', viols=[viol(*COLD)])),
                         (None, 'a reinspection with items still open'))
        self.assertEqual(record(detail(kind='Reinspection', lNumPrevViols='3', lNumPrevViolsCor='1')),
                         (None, 'a reinspection with items still open'))
        rec, _ = record(detail(kind='Reopening following DER closure', viols=[viol(*FLOOR)]))
        self.assertEqual(rec['followup_status'], 'cleared_to_reopen')
        rec, _ = record(detail(kind='Reinspection 3', comments=['Hot water was noted at 130F. The facility can '
                                                                'resume food prep.']))
        self.assertEqual(rec['followup_status'], 'cleared_to_reopen')
        self.assertIn(P.STAN_PAGE, P.FOLLOWUP_DATASET_URLS)

    def test_a_reinspection_after_a_closure_is_the_reopening(self):
        closure, _ = record(detail(insp=1, day='2026-11-18', kind='Complaint', closed=True,
                                   viols=[viol(*COLD, major=True)]))
        fixed, _ = record(detail(insp=2, day='2026-11-20', kind='Reinspection 1'))
        later, _ = record(detail(insp=3, day='2026-12-01', kind='Reinspection 2'))
        other, _ = record(detail(insp=4, day='2026-11-21', kind='Reinspection 1'))
        out = P._stan_reopenings([(7, closure), (7, fixed), (7, later), (8, other)])
        self.assertEqual([r.get('followup_status') for r in out],
                         [None, 'cleared_to_reopen', 'violations_corrected', 'violations_corrected'])

    def test_notes_leave_out_allegations_contacts_and_names(self):
        rec, _ = record(detail(viols=[viol(*FLOOR)], comments=[
            'This is an inspection in response to a reporting party alleging seeing cockroaches near the tables.',
            'The complaint could not be verified.',
            'Inspected by EHS R. Placeholder and P. Placeholder.',
            'Hot water at the food preparation sink measured at 122°F.',
            'Call this Department at 209-555-0100 to schedule the reinspection.',
            'No significant violations noted at this time.']))
        notes = [v[2] for v in rec['violations'] if v[0] == P.NOTE_CATEGORY]
        self.assertEqual(notes, ['Hot water at the food preparation sink measured at 122°F.'])

    def test_a_correction_with_no_words_never_names_pests(self):
        rec, _ = record(detail(viols=[viol('', 'Use effective measures to control the entrance of rodents, flies, '
                                               'cockroaches, and other vermin. (114259)'),
                                      viol('', FLOOR[1])]))
        self.assertEqual([v[2] for v in rec['violations']],
                         [P.SJQ_PEST_TITLE, 'Floors, walls, ceilings shall be constructed of approved materials, '
                                            'maintained, and kept clean.'])
        self.assertEqual(jev_reader.cited_pest_item(P.SJQ_PEST_TITLE), 'pests_unspecified')

    def test_source_lists(self):
        self.assertIn(P.STAN_SOURCE, jev_reader.SOURCE_TIER_SCORE_SOURCES)
        self.assertIn(P.STAN_SOURCE, jev_reader.SOURCE_TIER_SOURCES)


class _Answer:
    def __init__(self, body, status=200):
        self._body, self.status_code, self.text, self.headers = body, status, '', {'content-type': 'application/json'}

    def json(self):
        return self._body


class _Site:
    """A stand-in for the county's API: rows by day, details by id."""

    def __init__(self, rows, details, cap=1000, refuse=False):
        self.rows, self.details, self.cap, self.refuse, self.asked = rows, details, cap, refuse, []
        self.headers = {}

    def get(self, url, params=None, timeout=None):
        self.asked.append((url, dict(params or {})))
        if self.refuse:
            return _Answer({}, 403)
        if url.endswith('api/facilities'):
            hit = [r for r in self.rows if params['startDate'] <= r['dtInspection'][:10] <= params['endDate']]
            cut = len(hit) > self.cap
            first = (params['page'] - 1) * params['pageSize']
            return _Answer({'items': hit[:self.cap][first:first + params['pageSize']],
                            'totalCount': min(len(hit), self.cap), 'page': params['page'],
                            'pageSize': params['pageSize'], 'isTruncated': cut})
        insp = int(url.split('/inspections/')[1].split('/')[0])
        if insp not in self.details:
            return _Answer({}, 500)
        return _Answer(dict(self.details[insp]))


def row(d):
    return {k: d[k] for k in ('lBusinessID', 'sName', 'lStrNum', 'sAddress', 'sCity', 'lInspectionID', 'dtInspection',
                              'inspectionType', 'bFacClosed')}


class FetchTest(unittest.TestCase):
    def setUp(self):
        logging.disable(logging.CRITICAL)
        self.addCleanup(logging.disable, logging.NOTSET)
        for name, value in (('STAN_DELAY', 0), ('STAN_WORKERS', 1)):
            patch = mock.patch.object(P, name, value)
            patch.start()
            self.addCleanup(patch.stop)
        self.holds, self.status = [], []
        for name, sink in (('_hold_freshness', lambda *a, **k: self.holds.append((a, k))),
                           ('_hold_window_start', lambda *a, **k: self.holds.append((a, k))),
                           ('_set_group_status', lambda *a, **k: self.status.append(a)),
                           ('_note_source_lag', lambda *a, **k: None), ('_past_deadline', lambda: False)):
            patch = mock.patch.object(P, name, sink)
            patch.start()
            self.addCleanup(patch.stop)
        patch = mock.patch.object(P.time, 'sleep', lambda *_: None)
        patch.start()
        self.addCleanup(patch.stop)

    def run_fetch(self, site, **kw):
        with mock.patch.object(P, '_stan_session', lambda: site):
            return P.fetch_stanislaus(**kw)

    def details(self):
        today = P.datetime.now()
        day = lambda n: (today - P.timedelta(days=n)).strftime('%Y-%m-%d')      # noqa: E731
        ds = [detail(insp=11, day=day(9), viols=[viol(*COLD, major=True)]),
              detail(insp=12, day=day(8), kind='Complaint', viols=[viol(*FLOOR)]),
              detail(insp=13, day=day(7), kind='Reinspection 1', lNumPrevViols='1', lNumPrevViolsCor='1'),
              detail(insp=14, day=day(6), name='EXAMPLE TACO TRUCK'),
              detail(insp=15, day=day(5), name='EXAMPLE BURGERS', lBusinessID=70002),
              detail(insp=16, day=day(4), name='EXAMPLE PIZZA', lBusinessID=70003, kind='Complaint', closed=True,
                     viols=[viol(*COLD, major=True)]),
              detail(insp=17, day=day(2), name='EXAMPLE PIZZA', lBusinessID=70003, kind='Reinspection 1')]
        return {d['lInspectionID']: d for d in ds}

    def test_a_window(self):
        details = self.details()
        site = _Site([row(d) for d in details.values()], details)
        recs = self.run_fetch(site, since_date=(P.datetime.now() - P.timedelta(days=5)).strftime('%Y-%m-%d'))
        self.assertEqual([(r['source_id'], r.get('risk_score'), r.get('followup_status')) for r in recs],
                         [('stan_70001_11', 95, None), ('stan_70001_13', None, 'violations_corrected'),
                          ('stan_70002_15', 100, None), ('stan_70003_16', 65, None),
                          ('stan_70003_17', None, 'cleared_to_reopen')])
        opened = sorted(int(u.split('/inspections/')[1].split('/')[0]) for u, _ in site.asked if '/inspections/' in u)
        self.assertEqual(opened, [11, 13, 15, 16, 17])          # the complaint and the truck are never opened
        self.assertEqual(self.holds, [])
        for r in recs:
            self.assertFalse({'signatureImage', 'sRcvdBy', 'inspectorDisplay'} & set(r))

    def test_a_cut_search_is_halved(self):
        details = self.details()
        site = _Site([row(d) for d in details.values()], details, cap=4)
        recs = self.run_fetch(site, since_date=(P.datetime.now() - P.timedelta(days=9)).strftime('%Y-%m-%d'))
        self.assertEqual(len(recs), 5)
        self.assertGreater(len([1 for u, _ in site.asked if u.endswith('api/facilities')]), 2)

    def test_a_detail_that_does_not_read_holds_its_day(self):
        details = self.details()
        rows = [row(d) for d in details.values()]
        del details[15]
        recs = self.run_fetch(_Site(rows, details), since_date='2026-01-01')
        self.assertEqual(len(recs), 4)
        self.assertEqual(len(self.holds), 1)
        self.assertEqual(self.holds[0][1]['key'], 'detail:15')

    def test_a_refusal_is_blocked(self):
        recs = self.run_fetch(_Site([], {}, refuse=True), since_date='2026-12-01')
        self.assertEqual(recs, [])
        self.assertEqual(self.status[0][:2], (P.STAN_GROUP, 'blocked'))

    def test_dispatch(self):
        self.assertTrue(callable(P.fetch_stanislaus))
        self.assertGreaterEqual(P.STAN_FORM_MIN, 1)


if __name__ == '__main__':
    unittest.main()
