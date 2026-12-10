"""Six small MyHealthDepartment tenants added 2026-12-02 to the Thursday run,
each on a reader an earlier tenant already uses: Santa Cruz County AZ (the
county's own 0-100 score), Chatham Health District CT and Monroe County WI
(West Virginia's line, scored on the Food Code section), Oak Park IL and
Montgomery County IL (Jackson County's line, scored on the form item) and
Tehama County CA (San Luis Obispo's line, and since it publishes no score,
the California form's items counted once each)."""
import os
import re
import sys
import unittest
from unittest import mock

sys.path.insert(0, os.path.join(os.path.dirname(__file__), '..'))
sys.path.insert(0, os.path.dirname(__file__))
import dinescores_pipeline as dp  # noqa: E402
from test_mhd_buckets import FakeSearch, _run, _row as _search_row  # noqa: E402

SCZ, CHA, OAK, MON, TEH, MWI = ('az-santa-cruz', 'chd', 'il_oakparkdph', 'il-montgomery-county',
                                'ca_tehama', 'wisconsin-monroe')
ALL = (SCZ, CHA, OAK, MON, TEH, MWI)
SLUGS = ('santacruzaz', 'chathamct', 'oakparkil', 'montgomerycountyil', 'tehama', 'monroecountywi')

# Lines as the portals print them (sampled 2026-12-02; people's names removed).
S_PIZZA = ('21: 3-501.16 (A)(1) Pizza stored in steam table measured at ranges between 116-125 F. Inspector '
           'gave instructions for reheating 165 F and hot holding at 135 F. Corrective Actions: Staff were '
           'instructed on properly taking temperatures of foods that they receive from their supplier.')
S_THAW = ('35: 3-501.13 Staff were thawing salami in a metal container on the counter. Educated staff on '
          'proper thawing methods. Corrective Actions: Thaw all frozen TCS foods by one of the approved '
          'methods.')
S_DOOR = ('38: 6-202.15 (A) Restaurant main entrance door has a large gap and broken weather stripping. Dead '
          'roaches were found near traps, reminded staff to frequently clean and replace traps.')
S_GAP = '38: 6-202.15 (A) 30 days to eliminate gaps under back of kitchen exit door.'
S_RAID = ('28: 7-206.11 Bottle of Raid found at 3-compartment sink. Pesticides must only be applied by '
          'permitted applicators, and not by staff on site.')

C_COOLER = '16: 4-601.11 (A) Unclean True Reach-in cooler in the back deli area.'
C_SLICER = '16: 4-601.11 (A) deli slicer unclean with dried food debris'
C_FANS = '49: 4-601.11 (B),(C) Unclean fan guards on the condenser units in the meat prep room'
C_ILLNESS = ('3: 2-103.11 (P) Food employees are not informed in a verifiable manner of their responsibility '
             'to report illness transmissible through food.')
C_CFPM = '2: 2-102.12(a) Person in Charge is not a Certified Food Protection Manager'
C_HOT = '21: 3-501.16 (A)(1) Mac and cheese being hot held at 105°F cos: product voluntarily discarded'
C_FAUCET = '51: 5-205.15(B) faucets leaking at 3 bay sink, does not fully shut off'

O_HANDS = ('9: Employees are using bare hand contact with ready to eat foods. An employee was observed using '
           'bare hands to plate tortilla chips and pickles.')
O_TOWELS = '10: The handwashing sink in the food prep area had no paper towels. COS'
O_SOUP = ('21: Prepared foods not hot held at temperatures of 135F (57C) or above. Soup and black beans were '
          'being held at 109 degrees on the steamtable.')
O_FLIES = ('38: Numerous live drain flies were observed around the floor drain of the dishmachine. The '
           'establishment must be free of pest at all times.')
O_VENTS = '55: The ceiling vents of the kitchen were dusty. All ceilings must be clean to prevent food contamination.'
O_NOTICE = ('59: Allergen awareness notice not posted as required by 410 ILCS 625/3.08. Menu and signage must '
            'include advisory instructing customers to inform staff of food allergies')

G_MILK = ('22: Time/temperature control for safety food are not stored at temperatures of 41F (5C) or less. '
          'Milk fridge and snack fridge are both around 43-47F.')
G_CLOTHS = '41: Wiping cloths are not stored in sanitizing solution in between uses.'
G_BEEF = '15: Raw beef products stored above lettuce in walk in. Establishment rearranged to fix issue.'

T_TOWELS = ('5: 113952, 113953.3, 113953.4 No paper towels were within a reasonable distance from handwashing '
            'sink. The owner acknowledged the issue and supplied paper towels to the area.')
T_MILK = ('7: 113996, 113998, 114037 The refrigerator located in the back of the store, used to store cartons '
          'of milk, was observed holding at 48°F.')
T_SODA = ('33: 114115(b), 114257 Sticky residue was observed beneath the soda machine on the customer-facing '
          'side of the wall.')
T_FRIDGE = '33: 114115(b), 114257 Refrigerators were observed to be heavily dirty on the interior.'
T_MOP = ('44: 114257, 114257.1. Mop sink being used as storage space, needs to be free of unnecessary items '
         'and available for use for cleaning the facility.')
T_BOX = ('27: 113984, 113986, 114060, 114069, 114077, 114089.1(c), 114143(c-d), 114073 An uncovered box of '
         'chopped mushrooms was observed inside the walk-in refrigerator.')

W_FLOOR = ('39: 3-305.11 (A) (3) Food items are stored on the floor in the walk in cooler and walk in freezer. '
           'Corrective Actions: Store all food items 6 inches above the floor.')
W_GAP = ('51: 5-202.13 No air gap provided on ice machine. Corrective Actions: Provide an air gap on water '
         'supply side to protect water supply.')
W_DATE = ('23: 3-501.17 (A) Sprinkles in dry storage are improperly date marked. Corrective Actions: Adjust '
          'method or procedures so that all ready-to-eat time/temperature control for safety food, if '
          'required, are properly date marked.')


def _workflow():
    path = os.path.join(os.path.dirname(__file__), '..', '.github', 'workflows', 'refresh-data.yml')
    with open(path, encoding='utf-8') as fh:
        return fh.read()


class LineTest(unittest.TestCase):
    def test_santa_cruz_reads_like_west_virginia(self):
        self.assertEqual(dp._wv_line(S_THAW),
                         '35: 3-501.13 Staff were thawing salami in a metal container on the counter. '
                         'Educated staff on proper thawing methods.')
        self.assertEqual(dp._wv_form_tier(dp._wv_line(S_PIZZA)), ('priority', 'stated'))
        self.assertEqual(dp._wv_form_tier(S_GAP), ('core', 'stated'))

    def test_dead_roaches_by_a_trap_cap_at_c_and_a_can_of_raid_is_no_pest(self):
        self.assertEqual(dp.calculate_vetted_grade(95, S_DOOR), 'C')
        self.assertFalse(dp.has_active_pest_or_sewage(S_RAID))
        self.assertFalse(dp.has_active_pest_or_sewage(S_GAP))

    def test_chathams_bracket_is_a_paragraph_never_a_tier(self):
        # 2-103.11 (P) is paragraph P of the person in charge's duties
        self.assertEqual(dp._wv_form_tier(C_ILLNESS), ('priority_foundation', 'stated'))
        self.assertEqual(dp.MHD_METRO_JURISDICTIONS[CHA]['tiers'], 'wv-form')
        self.assertEqual(dp._wv_form_tier(C_HOT), ('priority', 'stated'))
        self.assertEqual(dp._wv_form_tier(C_FANS), ('core', 'stated'))
        self.assertEqual(dp._wv_form_tier(C_FAUCET)[0], 'core')

    def test_chatham_each_item_once(self):
        # 16 twice (Pf once), 49 (C), 3 (Pf), 21 (P)
        self.assertEqual(dp._wv_form_score([C_COOLER, C_SLICER, C_FANS, C_ILLNESS, C_HOT]), 100 - 2 - 1 - 2 - 5)

    def test_oak_park_and_montgomery_take_the_form_items_tier(self):
        self.assertEqual(dp._wv_form_tier(O_HANDS), ('priority', 'item'))
        self.assertEqual(dp._wv_form_tier(O_TOWELS), ('priority_foundation', 'item'))
        self.assertEqual(dp._wv_form_tier(O_SOUP), ('priority', 'item'))
        self.assertEqual(dp._wv_form_tier(G_MILK), ('priority', 'item'))
        self.assertEqual(dp._wv_form_tier(G_CLOTHS), ('core', 'item'))
        self.assertEqual(dp._wv_form_tier(G_BEEF), ('priority', 'item'))
        # Illinois's own allergen notice is not on the FDA form
        self.assertEqual(dp._wv_form_tier(O_NOTICE), (None, None))

    def test_drain_flies_are_not_an_f(self):
        self.assertFalse(dp.has_active_pest_or_sewage(O_FLIES))

    def test_tehama_lines_lose_their_section_list(self):
        self.assertEqual(dp._ca_line(T_BOX),
                         '27: An uncovered box of chopped mushrooms was observed inside the walk-in refrigerator.')
        self.assertTrue(dp._ca_line(T_MOP).startswith('44: Mop sink being used as storage space'))
        self.assertTrue(dp._ca_line(T_TOWELS).startswith('5: No paper towels'))

    def test_tehama_is_scored_on_the_form_items_each_once(self):
        lines = [dp._ca_line(t) for t in (T_TOWELS, T_MILK, T_SODA, T_FRIDGE, T_MOP, T_BOX)]
        self.assertEqual([dp._ca_form_tier(t)[0] for t in lines],
                         ['priority_foundation', 'priority_foundation', 'core', 'core', 'core', 'core'])
        # items 5 and 7 (2 each), 33 (once), 44, 27
        self.assertEqual(dp._ca_form_score(lines), 100 - 2 - 2 - 1 - 1 - 1)
        self.assertIsNone(dp._ca_form_score([]))

    def test_tehama_has_its_own_key_and_san_luis_obispo_stays_unscored(self):
        self.assertIs(dp.MHD_TIER_READERS['ca-form-items'], dp._ca_form_tier)
        self.assertIs(dp.MHD_FORM_SCORERS['ca-form-items'], dp._ca_form_score)
        self.assertNotIn('ca-form', dp.MHD_FORM_SCORERS)
        self.assertEqual(dp.MHD_METRO_JURISDICTIONS['ca-san-luis-county']['tiers'], 'ca-form')

    def test_monroe_countys_advice_is_cut(self):
        self.assertEqual(dp._wv_line(W_GAP), '51: 5-202.13 No air gap provided on ice machine.')
        self.assertEqual(dp._wv_form_tier(dp._wv_line(W_FLOOR)), ('core', 'stated'))
        self.assertEqual(dp._wv_form_tier(dp._wv_line(W_DATE)), ('priority_foundation', 'stated'))


class ConfigTest(unittest.TestCase):
    def test_shapes(self):
        cfg = dp.MHD_METRO_JURISDICTIONS
        self.assertEqual([(cfg[k]['state'], cfg[k]['score_scale'], cfg[k].get('tiers'), cfg[k].get('line_rewrite'),
                           cfg[k]['metro'], cfg[k]['group'], cfg[k].get('clean_share_max'),
                           cfg[k]['purpose_allow'])
                          for k in ALL],
                         [('AZ', '100', 'wv-form', 'wv-form', '', 'MHD metros (Thursday)', None,
                           ['Routine', 'Follow-Up']),
                          ('CT', 'none', 'wv-form', None, '', 'MHD metros (Thursday)', 0.9, ['Routine']),
                          ('IL', 'none', 'wv-form', None, '', 'MHD metros (Thursday)', 0.9, ['Routine']),
                          ('IL', 'none', 'wv-form', None, '', 'MHD metros (Thursday)', 0.9, ['Routine']),
                          ('CA', 'none', 'ca-form-items', 'ca-form', '', 'MHD metros (Thursday)', 0.9,
                           ['Routine']),
                          ('WI', 'none', 'wv-form', 'wv-form', '', 'MHD metros (Thursday)', 0.9, ['Routine'])])
        self.assertEqual(dp._mhd_metro_keys(list(SLUGS)), list(ALL))

    def test_display_names_are_unique_and_say_the_state(self):
        cfg = dp.MHD_METRO_JURISDICTIONS
        self.assertEqual([cfg[k]['display_name'] for k in ALL],
                         ['Santa Cruz County AZ', 'Chatham District CT', 'Oak Park IL', 'Montgomery County IL',
                          'Tehama County CA', 'Monroe County WI'])
        names = [c['display_name'] for c in list(cfg.values()) + list(dp.DFW_JURISDICTIONS.values())]
        for k in ALL:
            self.assertEqual(names.count(cfg[k]['display_name']), 1)

    def test_the_slugs_answer_nothing_else(self):
        # Montgomery County MD and PA, Monroe County MI and the Wisconsin
        # state tenant have their own sources and slugs
        self.assertNotIn(MWI, dp._mhd_metro_keys(['wisconsin']))
        for slug, key in zip(SLUGS, ALL):
            self.assertEqual(dp._mhd_metro_keys([slug]), [key])

    def test_they_run_on_thursday(self):
        wf = _workflow()
        thursday = re.search(r'THURSDAY="([^"]+)"', wf).group(1).split()
        for slug in SLUGS:
            self.assertIn(slug, thursday)
            for line in wf.splitlines():
                if line.strip().startswith(('SUNDAY=', 'MIDWEEK=')):
                    self.assertNotIn(slug, line.split())

    @staticmethod
    def _kept(key, rows):
        cfg = dp.MHD_METRO_JURISDICTIONS[key]
        progs = {p.lower() for p in cfg.get('programs') or ()}
        types = {t.lower() for t in cfg.get('inspection_types') or ()}
        purposes = {p.lower() for p in cfg.get('purpose_allow') or ()}
        return [r['inspectionID'] for r in rows
                if not dp._mhd_row_rejection(r, progs, (), dp._mhd_exclude_patterns(cfg), types, purposes)]

    @staticmethod
    def _row(iid, permit, purpose='Routine', program='Food', state='IL', name='Corner Grill', city='Somewhere',
             itype='Food Establishment Inspection Report'):
        r = _search_row(iid, name=name, city=city, program=program, purpose=purpose, state=state)
        r['permitType'], r['inspectionType'] = permit, itype
        return r

    def test_santa_cruz_row_filters(self):
        row = lambda iid, permit, **kw: self._row(iid, permit, **{'state': 'AZ', **kw})   # noqa: E731
        rows = [row('C3', 'Food Service Class 3 - Over 1500 sq ft'), row('C2', 'Food Service Class 2 < 1500 sq ft'),
                row('AGAIN', 'Food Service Class 3 - Over 1500 sq ft', purpose='Follow-Up'),
                row('TRUCK', 'Mobile Food Unit - Class 3', itype='Mobile Food Unit Inspection Report FINAL'),
                row('POOL', 'Pool', program='Pool/Spa', itype='Swimming Pool'),
                row('SPLASH', 'Splash Pad', program='Pool/Spa'),
                row('HAULER', 'Liquid Waste Hauler', program='Septic Pumper'),
                row('SCHOOL', 'Serving Kitchen', name='Rio Rico Elementary School')]
        self.assertEqual(self._kept(SCZ, rows), ['C3', 'C2', 'AGAIN', 'SCHOOL'])   # schools since 2026-12-09

    def test_chatham_row_filters(self):
        row = lambda iid, permit, **kw: self._row(   # noqa: E731
            iid, permit, **{'state': 'CT', 'program': 'Retail Food', **kw})
        rows = [row('II', 'Class II'), row('III', 'Class III'), row('IV', 'Class IV', state='Connecticut'),
                row('SALON', 'Salon', program='Salon', itype='Salon Inspection'),
                row('SCHOOL', 'Class IV', name='Colchester Elementary School'),
                row('CARE', 'Class IV', name='Harrington Court Nursing and Rehab'),
                row('FAIR', 'Temporary Event')]
        self.assertEqual(self._kept(CHA, rows), ['II', 'III', 'IV', 'SCHOOL', 'CARE'])   # since 2026-12-09

    def test_oak_park_row_filters(self):
        row = lambda iid, permit, **kw: self._row(iid, permit, **{'program': 'Retail Food', **kw})   # noqa: E731
        rows = [row('REST', 'RESTAURANT', itype='Food Establishment Inspection Report '),
                row('MARKET', 'MARKET W/ 2+ PREP'),
                row('SCHOOL', 'PRIVATE SCHOOL'), row('DAYCARE', 'DAY CARE'),
                row('PIZZA', 'RESTAURANT', name='Old School Pizza'),
                row('FOLLOW', 'RESTAURANT', purpose='Follow-Up')]
        self.assertEqual(self._kept(OAK, rows), ['REST', 'MARKET', 'SCHOOL', 'DAYCARE', 'PIZZA'])   # since 2026-12-09

    def test_montgomery_row_filters(self):
        row = self._row
        rows = [row('HIGH', 'Food - Annual High (Category 1)'), row('LOW', 'Food - Annual Low (Category 3)'),
                # the follow-up reprints the routine visit's lines
                row('FOLLOW', 'Food - Annual High (Category 1)', purpose='Follow-Up'),
                row('FAIR', 'Food - Temporary'),
                row('SCHOOL', 'Food - Annual High (Category 1)', name='Hillsboro High School'),
                row('CHURCH', 'Food - Annual Low (Category 3)', name='St. Agnes Catholic Church')]
        self.assertEqual(self._kept(MON, rows), ['HIGH', 'LOW', 'SCHOOL'])   # schools since 2026-12-09

    def test_tehama_row_filters(self):
        row = lambda iid, permit, **kw: self._row(   # noqa: E731
            iid, permit, **{'state': 'CA', 'program': 'FOOD', 'itype': 'Food', **kw})
        rows = [row('SMALL', 'RESTAURANT <2000 Sq. FEET'), row('BIG', 'RESTAURANT 2000 Sq. FEET-6000 Sq. FEET'),
                row('BAKERY', 'BAKERY'), row('MARKET', 'RETAIL MARKET <6000 Sq FEET 1 PREP AREA'),
                row('LIMITED', 'LIMITED FOOD PREP'), row('BAR', 'BAR PREPACKAGED FOODS ONLY'),
                row('FOLLOW', 'RESTAURANT <2000 Sq. FEET', purpose='Follow-Up'),
                row('OPENING', 'RESTAURANT <2000 Sq. FEET', purpose='Pre-opening'),
                row('SCHOOL', 'SCHOOL CAFETERIA/SENIOR PROGRAM'), row('SATELLITE', 'SCHOOL SATELLITE FOOD'),
                row('TRUCK', 'FOOD VEHICLE PREPARED FOOD'), row('PACKAGED', 'RETAIL MARKET PREPACKAGED FOODS ONLY'),
                row('KITCHEN', 'APPROVED COMMERCIAL KITCHEN'),
                # other programs on the slug
                row('TATTOO', 'BODY ART FACILITY', program='MEDICAL WASTE', itype='BODY ART'),
                row('TANK', 'FIRST UNDERGROUND STORAGE TANK', program='UNDERGROUND STORAGE TANK',
                    itype='CUPA UST Program'),
                row('WELL', 'TRANSIENT WATER SYSTEM', program='PUBLIC WATER', itype='Water Systems')]
        self.assertEqual(self._kept(TEH, rows), ['SMALL', 'BIG', 'BAKERY', 'MARKET', 'LIMITED', 'BAR',
                                                 'SCHOOL', 'SATELLITE'])   # school kitchens since 2026-12-09

    def test_monroe_wi_row_filters(self):
        row = lambda iid, permit, **kw: self._row(   # noqa: E731
            iid, permit, **{'state': 'WI', 'itype': '1A - Retail Food Inspection', **kw})
        rows = [row('MEALS', 'Retail Food - Serving Meals, Complex'),
                row('DELI', 'Retail Food - Not Serving Meals, Moderate'),
                # the sampled follow-ups cite nothing
                row('FOLLOW', 'Retail Food - Serving Meals, Complex', purpose='Follow-Up'),
                row('ADMIN', 'Retail Food - Serving Meals, Complex', purpose='Administrative Follow-Up'),
                row('PACKAGED', 'Retail Food - Not Serving Meals, Prepackaged'),
                row('SCHOOL', 'DPI School, Production'), row('TRUCK', 'Mobile Retail - Serving Meals, Moderate'),
                row('MARKET', 'Micro Market - One Micro Market in a Building'),
                row('VENDING', 'Vending Machine Operator'),
                row('POOL', '', program='Recreational Water', itype='1A - Recreational Water Inspection'),
                row('AWAY', 'Retail Food - Serving Meals, Simple', state='MN')]
        self.assertEqual(self._kept(MWI, rows), ['MEALS', 'DELI', 'SCHOOL'])   # schools since 2026-12-09

    def test_the_reader_never_moves_a_form_tier_or_an_official_score(self):
        import jev_reader as jr
        for key in (CHA, OAK, MON, TEH, MWI):
            name = dp.MHD_METRO_JURISDICTIONS[key]['display_name'] + ' Health Dept'
            self.assertEqual(jr.tier_policy(name), 'fixed', name)
            self.assertEqual(jr.score_policy(name, None), 'source_tiers', name)
        self.assertEqual(jr.tier_policy('Santa Cruz County AZ Health Dept'), 'fixed')
        self.assertEqual(jr.score_policy('Santa Cruz County AZ Health Dept', 92), 'official')


class FetchTest(unittest.TestCase):
    """One day of each through the real jurisdiction reader and the real
    detail scorer; only the HTTP calls are replaced."""
    DAY = '2026-11-17 to 2026-11-17'

    def _fetch(self, key, rows, pages):
        cfg = dp.MHD_METRO_JURISDICTIONS[key]
        fake = FakeSearch({(self.DAY, '', ''): rows})

        def detail(session, path, inspection_id):
            return list(pages[inspection_id])
        with mock.patch.object(dp, '_mhd_fetch_inspection_detail', side_effect=detail), \
             mock.patch.object(dp, '_mhd_session', return_value=None), \
             mock.patch.object(dp, '_mhd_is_inspection_page', return_value=True):
            return {r['source_id']: r for r in _run(key, cfg, fake, fetch_violations=True,
                                                    since_date='2026-11-17', until_date='2026-11-17')}

    @staticmethod
    def _row(iid, permit, purpose, score, city, state='IL', program='Food', name=None,
             itype='Food Establishment Inspection Report'):
        r = _search_row(iid, name=name or f'Grill {iid}', addr=f'{len(iid)} Main St', city=city,
                        program=program, purpose=purpose, state=state,
                        date='2026-11-17T00:00:00.000Z', score=score)
        r['permitType'], r['inspectionType'] = permit, itype
        return r

    def test_a_day_of_santa_cruz_county(self):
        row = lambda *a, **kw: self._row(*a, **{'state': 'AZ', **kw})   # noqa: E731
        rows = [row('A', 'Food Service Class 3 - Over 1500 sq ft', 'Routine', 79, 'NOGALES'),
                row('HALF', 'Food Service Class 2 < 1500 sq ft', 'Routine', 98.5, 'Rio Rico'),
                row('AGAIN', 'Food Service Class 3 - Over 1500 sq ft', 'Follow-Up', 90, 'Nogales'),
                row('TRUCK', 'Mobile Food Unit - Class 3', 'Routine', 95, 'Nogales'),
                row('POOL', 'Pool', 'Routine', 0, 'Rio Rico', program='Pool/Spa')]
        recs = self._fetch(SCZ, rows, {'A': [S_PIZZA, S_THAW, S_DOOR], 'HALF': [S_GAP], 'AGAIN': [S_THAW]})
        self.assertEqual(sorted(recs), ['A', 'AGAIN', 'HALF'])
        a = recs['A']
        # the county's score, never one worked out from the lines
        self.assertEqual((a['risk_score'], a['original_score']), (79, 79))
        self.assertEqual([v[1] for v in a['violations']], ['priority', 'priority_foundation', 'core'])
        self.assertTrue(all('Corrective Actions' not in v[2] for v in a['violations']))
        self.assertEqual((a['city'], a['state'], a['metro'], a['source']),
                         ('Nogales', 'AZ', '', 'Santa Cruz County AZ Health Dept'))
        self.assertEqual(recs['HALF']['risk_score'], 98)
        self.assertEqual(recs['AGAIN']['risk_score'], 90)

    def test_a_day_of_chatham(self):
        row = lambda *a, **kw: self._row(*a, **{'state': 'CT', 'program': 'Retail Food', **kw})   # noqa: E731
        rows = [row('A', 'Class IV', 'Routine', None, 'COLCHESTER'),
                row('CLEAN', 'Class II', 'Routine', None, 'East Hampton'),
                row('SALON', 'Salon', 'Routine', None, 'Portland', program='Salon')]
        recs = self._fetch(CHA, rows, {'A': [C_CFPM, C_ILLNESS, C_COOLER, C_SLICER, C_HOT, C_FANS], 'CLEAN': []})
        self.assertEqual(sorted(recs), ['A', 'CLEAN'])
        a = recs['A']
        # items 2 (C), 3 (Pf), 16 (once, Pf), 21 (P), 49 (C)
        self.assertEqual((a['risk_score'], a['original_score']), (100 - 1 - 2 - 2 - 5 - 1, None))
        self.assertEqual((a['city'], a['state'], a['source']), ('Colchester', 'CT', 'Chatham District CT Health Dept'))
        self.assertEqual(recs['CLEAN']['risk_score'], 100)

    def test_a_day_of_oak_park_and_of_montgomery_county(self):
        row = lambda *a, **kw: self._row(*a, **{'program': 'Retail Food', **kw})   # noqa: E731
        rows = [row('A', 'RESTAURANT', 'Routine', None, 'OAK PARK'),
                row('SCHOOL', 'PRIVATE SCHOOL', 'Routine', None, 'Oak Park')]
        recs = self._fetch(OAK, rows, {'A': [O_HANDS, O_TOWELS, O_SOUP, O_FLIES, O_VENTS], 'SCHOOL': [O_VENTS]})
        self.assertEqual(sorted(recs), ['A', 'SCHOOL'])     # the school since 2026-12-09
        self.assertEqual(dp.record_facility_kind(recs['SCHOOL']), 'school')
        a = recs['A']
        self.assertEqual([v[1] for v in a['violations']][:3], ['priority', 'priority_foundation', 'priority'])
        self.assertEqual((a['city'], a['source']), ('Oak Park', 'Oak Park IL Health Dept'))
        self.assertEqual(a['risk_score'], dp._wv_form_score([O_HANDS, O_TOWELS, O_SOUP, O_FLIES, O_VENTS]))

        rows = [self._row('M', 'Food - Annual High (Category 1)', 'Routine', None, 'HILLSBORO'),
                self._row('FOLLOW', 'Food - Annual High (Category 1)', 'Follow-Up', None, 'Hillsboro')]
        recs = self._fetch(MON, rows, {'M': [G_MILK, G_CLOTHS, G_BEEF]})
        self.assertEqual(sorted(recs), ['M'])
        # items 22 (P), 41 (C), 15 (P)
        self.assertEqual(recs['M']['risk_score'], 100 - 5 - 1 - 5)
        self.assertEqual((recs['M']['city'], recs['M']['source']), ('Hillsboro', 'Montgomery County IL Health Dept'))

    def test_a_day_of_tehama_county(self):
        row = lambda *a, **kw: self._row(*a, **{'state': 'CA', 'program': 'FOOD', 'itype': 'Food', **kw})   # noqa: E731
        rows = [row('A', 'RESTAURANT <2000 Sq. FEET', 'Routine', 0, 'RED BLUFF'),
                row('CLEAN', 'BAKERY', 'Routine', 0, 'Corning'),
                row('FOLLOW', 'RESTAURANT <2000 Sq. FEET', 'Follow-Up', 0, 'Red Bluff'),
                row('TRUCK', 'FOOD VEHICLE PREPARED FOOD', 'Routine', 0, 'Red Bluff'),
                row('TANK', 'FIRST UNDERGROUND STORAGE TANK', 'Routine', 0, 'Corning',
                    program='UNDERGROUND STORAGE TANK', itype='CUPA UST Program')]
        recs = self._fetch(TEH, rows, {'A': [T_TOWELS, T_MILK, T_SODA, T_FRIDGE, T_BOX], 'CLEAN': []})
        self.assertEqual(sorted(recs), ['A', 'CLEAN'])
        a = recs['A']
        # the published 0 is "no score": items 5 and 7 (2 each), 33 (once), 27
        self.assertEqual((a['risk_score'], a['original_score']), (100 - 2 - 2 - 1 - 1, None))
        self.assertTrue(all(not re.match(r'\d+: 11\d{4}', v[2]) for v in a['violations']))
        self.assertEqual([v[1] for v in a['violations']],
                         ['priority_foundation', 'priority_foundation', 'core', 'core', 'core'])
        self.assertEqual((a['city'], a['state'], a['metro'], a['source']),
                         ('Red Bluff', 'CA', '', 'Tehama County CA Health Dept'))
        self.assertEqual(recs['CLEAN']['risk_score'], 100)

    def test_a_day_of_monroe_county_wi(self):
        row = lambda *a, **kw: self._row(   # noqa: E731
            *a, **{'state': 'WI', 'itype': '1A - Retail Food Inspection', **kw})
        rows = [row('A', 'Retail Food - Serving Meals, Complex', 'Routine', 0, 'SPARTA'),
                row('FOLLOW', 'Retail Food - Serving Meals, Complex', 'Follow-Up', 0, 'Sparta'),
                row('SCHOOL', 'DPI School, Production', 'Routine', 0, 'Tomah')]
        recs = self._fetch(MWI, rows, {'A': [W_FLOOR, W_GAP, W_DATE], 'SCHOOL': [W_FLOOR]})
        self.assertEqual(sorted(recs), ['A', 'SCHOOL'])     # the school since 2026-12-09
        self.assertEqual(dp.record_facility_kind(recs['SCHOOL']), 'school')
        a = recs['A']
        self.assertTrue(all('Corrective Actions' not in v[2] for v in a['violations']))
        # items 39 (C), 51 (P: no air gap), 23 (Pf)
        self.assertEqual(a['risk_score'], 100 - 1 - 5 - 2)
        self.assertEqual((a['city'], a['state'], a['source']), ('Sparta', 'WI', 'Monroe County WI Health Dept'))


if __name__ == '__main__':
    unittest.main()
