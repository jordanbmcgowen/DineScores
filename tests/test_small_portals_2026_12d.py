"""Portal tenants found publishing on 2026-12-24: Union County NC (North
Carolina's form with the state's score, missing from the statewide site),
Lenawee County MI (the 2013 form's numbers, no score), South Plains TX (the
Texas form's demerits), Ledge Light Health District CT (Chatham's line) and
Jackson and Morgan counties OH (Ohio's state form)."""
import os
import re
import sys
import unittest

sys.path.insert(0, os.path.join(os.path.dirname(__file__), '..'))
sys.path.insert(0, os.path.dirname(__file__))
import dinescores_pipeline as dp  # noqa: E402
import test_small_portals_2026_12 as first  # noqa: E402

UNI, LEN, SPL, LLH = 'ucnc', 'lenawee-mi', 'tx_southplains', 'llcthd'
SLUGS = {'unioncountync': UNI, 'lenaweemi': LEN, 'southplainstx': SPL, 'ledgelightct': LLH}
OHIO_NEW = (('jacksoncountyhd', 'Jackson County OH', 'Jackson'), ('morgancountyhd', 'Morgan County OH', 'McConnelsville'))

# Lines as the portals print them (sampled 2026-12-24).
U_SLICER = ('16: 4-601.11 EQUIPMENT FOOD-CONTACT SURFACES and UTENSILS shall be clean to sight and touch. (Pf) '
            'Observed meat slicer that had not been used today with meat residue present on blade and meat press '
            'plate. Manager cleaned and sanitized slicer during inspection.')
U_COLD = ('22: 3-501.16 Cold TIME/TEMPERATURE CONTROL FOR SAFETY FOOD shall be maintained at 41F or less. (P) '
          'Observed a pan of cooked spinach, boiled eggs, sliced cheese and portioned pasta stored in cold hold '
          'units above 41F overnight. Items were voluntarily discarded.')
U_MICE = ('38: 6-501.111 The PREMISES shall be maintained free of insects, rodents, and other pests. Observed '
          'mouse droppings in office and along wall at back of facility. Contact pest control company for service.')
U_PEST_RULE = '38: 6-501.111 The PREMISES shall be maintained free of insects, rodents, and other pests.'
U_CERT = ('2: 2-102.12 (A) The PERSON IN CHARGE shall be a certified FOOD protection manager who has shown '
          'proficiency of required information through passing a test that is part of an ACCREDITED PROGRAM. '
          'Observed owner certificate expired.')
U_CABINET = ('47: 4-501.11 EQUIPMENT shall be maintained in a state of good repair and condition. Observed warming '
             'cabinet in bad repair. Replace or repair unit.')
U_FREEZER = '47: 4-501.11 Repair freezer door and maintain inside freezers clean free of ice and food accumulation.'

L_SINK = ('08: 5-205.11 The hand sink in the grill area had a trash can in front of it as well as dishes inside the '
          'sink. To ensure proper handwashing, all hand sinks should be accessible at all times. Corrective '
          'Actions: Correct by removing the items so that the sink is accessible.')
L_RAW = ('13: 3-302.11 (A)(1)(a & b), (A)(2) At the time of inspection raw uncovered sausage links were found in a '
         'bowl of uncovered chopped onions. Corrective Actions: Correct by moving raw items below ready to eat items.')
L_GREASE = ('53: 6-501.12 The area between the fryer and grill station has an accumulation of grease and debris. '
            'Corrective Actions: Clean these areas.')

T_FLOUR = '9: observed a bowl in a 50 pound bag of flour needs to have a scoop or something with a handle on it'
T_SINK = '31: The handwashing sink was observed to be blocked.'
T_MOP = '45: Mop(s) left on floor/mop bucket not allowing it to properly air dry.'

C_BUTTER = '22: 3-501.16 (A)(2) & (B) Butter packets left out more than 4 hours and reused for following day'
C_TOWELS = '10: 6-301.12 Paper towel dispenser broken at front handwash.'
C_DUST = '49: 4-602.13 Dust build up at top of oven'
C_DROPPINGS = '38: 6-501.115 Rodent droppings at top of dish machine.'

O_PLAN = '05: 3717-1-02.4(C)(18) No written procedures for responding to vomiting or diarrheal events.'
O_HOSE = ('58: 3717-1-05.1(D) Insufficient air gap between the flood rim and the water supply inlet. Observed mop '
          'sink hose hanging down onto drain cover of mop sink.')
O_BLEACH = '28: 3717-1-07(A) Poisonous or toxic chemicals did not have manufacturers label. COS.'


class UnionCountyLineTest(unittest.TestCase):
    def test_the_rule_goes_and_the_countys_mark_moves_beside_the_section(self):
        self.assertEqual(dp._ncm_line(U_SLICER),
                         '16: 4-601.11 (Pf) Observed meat slicer that had not been used today with meat residue '
                         'present on blade and meat press plate. Manager cleaned and sanitized slicer during '
                         'inspection.')
        self.assertTrue(dp._ncm_line(U_COLD).startswith('22: 3-501.16 (P) Observed a pan of cooked spinach'))
        self.assertEqual(dp._ncm_line(U_CERT), '2: 2-102.12(A) Observed owner certificate expired.')
        self.assertEqual(dp._ncm_line(U_CABINET), '47: 4-501.11 Observed warming cabinet in bad repair.')
        self.assertIs(dp.MHD_LINE_REWRITERS['nc-form'], dp._ncm_line)

    def test_the_tier_typed_as_a_word_and_a_double_slash_before_the_words(self):
        # the same comment as some inspectors type it: the words were lost before the reader knew the shape
        self.assertEqual(dp._ncm_line('22: 3-501.16 Priority - Cold TIME/TEMPERATURE CONTROL FOR SAFETY FOOD shall be '
                                      'maintained at 41F or less. // Observed all food in prep-top for three hours '
                                      'between 50 F and 55 F. CDI: PIC moved items to the walk in cooler.'),
                         '22: 3-501.16 (P) Observed all food in prep-top for three hours between 50 F and 55 F. '
                         'Corrected during inspection: PIC moved items to the walk in cooler.')
        self.assertEqual(dp._ncm_line('10: 6-301.12 Pf - Each HANDWASHING SINK or group of adjacent HANDWASHING SINKS '
                                      'shall be provided with individual, disposable towels. // No paper towels at '
                                      'front hand sink. CDI.'),
                         '10: 6-301.12 (Pf) No paper towels at front hand sink.')
        self.assertEqual(dp._ncm_line('2: 2-102.12 (A) The PERSON IN CHARGE shall be a certified FOOD protection manager '
                                      'who has shown proficiency of required information through passing a test that is '
                                      'part of an ACCREDITED PROGRAM. // Person in charge did not have a certificate.'),
                         '2: 2-102.12(A) Person in charge did not have a certificate.')
        core = dp._ncm_line('47: 4-501.11 Core - EQUIPMENT shall be maintained in a state of good repair and condition. '
                            '// Torn gasket on reach in cooler door.')
        self.assertEqual((core, dp._ncm_form_tier(core)), ('47: 4-501.11 (C) Torn gasket on reach in cooler door.',
                                                           ('core', 'stated')))

    def test_the_audit_sets_the_rule_sentence_aside_and_keeps_the_words(self):
        import json
        with open(os.path.join(os.path.dirname(__file__), '..', 'data', 'qa', 'allowlist.json'), encoding='utf-8') as fh:
            strip = re.compile(json.load(fh)['strip']['ucnc'][0]['strip'], re.I)
        self.assertEqual(strip.sub(' ', '3-501.16 Priority - Cold TIME/TEMPERATURE CONTROL FOR SAFETY FOOD shall be '
                                        'maintained at 41F or less. // Observed all food between 50 F and 55 F.').strip(),
                         'Observed all food between 50 F and 55 F.')
        self.assertEqual(strip.sub(' ', '6-301.12 Each HANDWASHING SINK shall be provided with towels.').strip(), '')
        self.assertEqual(strip.sub(' ', 'Observed mouse droppings in the office.'), 'Observed mouse droppings in the office.')

    def test_the_pest_rule_is_no_finding_and_recorded_droppings_are(self):
        # the rule names every pest: alone, the item ships in the registered wording
        self.assertEqual(dp._ncm_line(U_PEST_RULE), '38: Insects, rodents, and animals not present')
        self.assertFalse(dp._text_forces_f(dp._ncm_line(U_PEST_RULE)))
        line = dp._ncm_line(U_MICE)
        self.assertTrue(line.startswith('38: 6-501.111 Observed mouse droppings in office'))
        self.assertNotIn('PREMISES', line)
        self.assertTrue(dp._text_forces_f(line))

    def test_instructions_ship_when_nothing_was_seen(self):
        self.assertTrue(dp._ncm_line(U_FREEZER).startswith('47: 4-501.11 Repair freezer door'))
        self.assertEqual(dp._ncm_line('Dishes stacked wet'), 'Dishes stacked wet')
        self.assertEqual(dp._ncm_line(''), '')

    def test_the_countys_mark_is_the_tier(self):
        tier = lambda t: dp._ncm_form_tier(dp._ncm_line(t))   # noqa: E731
        # the Food Code would call a dirty slicer priority foundation or core by paragraph; the county says Pf
        self.assertEqual(tier(U_SLICER), ('priority_foundation', 'stated'))
        self.assertEqual(tier(U_COLD), ('priority', 'stated'))
        # no mark printed: the Food Code's tier for the section
        self.assertEqual(tier(U_CABINET)[0], 'core')
        self.assertEqual(tier(U_CERT)[0], 'core')
        # a paragraph glued to its section is never read as a mark
        self.assertEqual(dp._ncm_form_tier('3: 2-103.11(P) Observed no employee health policy.')[0],
                         'priority_foundation')
        self.assertEqual(dp._ncm_form_tier('16: (C) Observed residue on a shelf.'), ('core', 'stated'))
        self.assertIs(dp.MHD_TIER_READERS['nc-form'], dp._ncm_form_tier)

    def test_a_score_that_lost_its_decimal_point(self):
        self.assertEqual(dp._mhd_tenths({'score': '955'})['score'], 95.5)
        self.assertEqual(dp._mhd_tenths({'score': 970})['score'], 97.0)
        for ok in ('95.5', 100, '0', None, '', 'A'):
            self.assertEqual(dp._mhd_tenths({'score': ok})['score'], ok)


class ConfigTest(unittest.TestCase):
    _kept = staticmethod(first.ConfigTest._kept)
    _row = staticmethod(first.ConfigTest._row)

    def test_shapes(self):
        cfg = dp.MHD_METRO_JURISDICTIONS
        self.assertEqual([(cfg[k]['display_name'], cfg[k]['state'], cfg[k]['score_scale'], cfg[k]['tiers'],
                           cfg[k].get('line_rewrite'), cfg[k]['metro']) for k in (UNI, LEN, SPL, LLH)],
                         [('Union County NC', 'NC', '100', 'nc-form', 'nc-form', 'Charlotte'),
                          ('Lenawee County MI', 'MI', 'none', 'mo13-form', None, ''),
                          ('South Plains TX', 'TX', 'tx-demerit', 'tx-form', None, ''),
                          ('Ledge Light Health District CT', 'CT', 'none', 'wv-form', None, '')])
        for key in (UNI, LEN, SPL, LLH):
            self.assertEqual(cfg[key]['group'], 'MHD metros (Thursday)')
        # a tenant with no score must show findings on some of its reports
        self.assertEqual((cfg[LEN]['clean_share_max'], cfg[LLH]['clean_share_max']), (0.9, 0.9))
        self.assertTrue(cfg[UNI]['score_tenths'])

    def test_slugs_names_and_the_thursday_run(self):
        thursday = re.search(r'THURSDAY="([^"]+)"', first._workflow()).group(1).split()
        names = [c['display_name'] for c in list(dp.MHD_METRO_JURISDICTIONS.values())
                 + list(dp.DFW_JURISDICTIONS.values())]
        for slug, key in SLUGS.items():
            self.assertEqual(dp._mhd_metro_keys([slug]), [key])
            self.assertIn(slug, thursday)
            self.assertEqual(names.count(dp.MHD_METRO_JURISDICTIONS[key]['display_name']), 1)

    def test_two_more_ohio_districts(self):
        for key, name, seat in OHIO_NEW:
            self.assertEqual(dp.MHD_METRO_JURISDICTIONS[key], dp._mhd_oh_district(name, seat))
            self.assertIn(key, dp._mhd_metro_keys(['ohio']))
        self.assertEqual(dp.MHD_OH_CITY_MAP['Mcconnelsville'], 'McConnelsville')

    def test_union_county_row_filters(self):
        row = lambda iid, permit, **kw: self._row(iid, permit, **{'state': 'NC', 'program': 'Food Service',   # noqa: E731
                                                                 'purpose': 'Inspection', 'itype': 'Food Code 2017', **kw})
        rows = [row('REST', 'Restaurants (including Drink Stand)'), row('STAND', 'Food Stands'),
                row('AGAIN', 'Restaurants (including Drink Stand)', purpose='Re-Inspection'),
                row('LUNCH', 'Educational Food Service'),
                row('TRUCK', 'Mobile Food Units'), row('CART', 'Pushcarts'), row('LIMITED', 'Limited Food Service'),
                row('NURSING', 'Rest/Nursing Homes', program='Institutions',
                    itype='Hospitals Nursing Homes Adult Care Homes and Other Instituti'),
                row('KIDS', 'Child Day Care', program='Child Care', itype='Child Care'),
                row('POOL', 'Year-Round Swimming Pools', program='Pools', itype='Public Swimming Pools'),
                row('INK', 'Tattoo', program='Tattoo', itype='Tattoo Establishment')]
        # the sanitation visits of care homes, child care, pools and tattoo studios are other forms
        self.assertEqual(self._kept(UNI, rows), ['REST', 'STAND', 'AGAIN', 'LUNCH'])

    def test_lenawee_south_plains_and_ledge_light_row_filters(self):
        mi = lambda iid, permit, **kw: self._row(iid, permit, **{'state': 'MI', 'itype': 'Food Report 2009', **kw})   # noqa: E731
        self.assertEqual(self._kept(LEN, [mi('SMALL', 'Fixed Establishment (0-50 seats / SMALL)'),
                                          mi('CHARITY', 'Fixed Establishment w/IRS Charitable 501c(3) status*'),
                                          mi('TRUCK', 'Mobile Food Establishment'), mi('STFU', 'Special Transitory Food Unit'),
                                          mi('AGAIN', 'Fixed Establishment (>200 seats / LARGE)', purpose='Follow-Up')]),
                         ['SMALL'])
        tx = lambda iid, permit, **kw: self._row(iid, permit, **{'state': 'TX', 'program': 'RETAIL FOOD',   # noqa: E731
                                                                'itype': 'Retail Food', **kw})
        self.assertEqual(self._kept(SPL, [tx('R2', 'Risk 2 Restaurant/Retail (2 Inspections per year)'),
                                          tx('HOME', 'Nursing Home (Nonprofit)'), tx('TRUCK', 'Mobile Food Unit'),
                                          tx('EVENT', 'Temporary Event'), tx('AGAIN', 'Risk 3 Restaurant/Retail',
                                                                             purpose='Follow-Up')]),
                         ['R2', 'HOME'])
        ct = lambda iid, permit, **kw: self._row(iid, permit, **{'state': 'CT', 'program': 'Retail Food',   # noqa: E731
                                                                'itype': '2022 FDA Food Inspection - New', **kw})
        self.assertEqual(self._kept(LLH, [ct('IV', 'Class IV Food License'), ct('BLANK', 'Class IA Food License', state=''),
                                          ct('SCHOOL', 'Municipal/School'),
                                          ct('MEALS', 'Class IV - Charitable Feeding Site'),
                                          ct('CART', 'Itinerant Vendor'), ct('SALON', 'Salon', program='Cosmetology')]),
                         ['IV', 'BLANK', 'SCHOOL'])

    def test_tiers(self):
        self.assertEqual([dp._mo13_form_tier(t)[0] for t in (L_SINK, L_RAW, L_GREASE)],
                         ['priority_foundation', 'priority', 'core'])
        self.assertEqual([dp._wv_form_tier(t)[0] for t in (C_BUTTER, C_TOWELS, C_DUST)],
                         ['priority', 'priority_foundation', 'core'])
        # Texas form items: 1-20 three points, 21-33 two, 34-47 one
        self.assertEqual([dp._tx_form_tier(t)[0] for t in (T_FLOUR, T_SINK, T_MOP)],
                         ['priority', 'priority_foundation', 'core'])
        self.assertTrue(dp._text_forces_f(C_DROPPINGS))

    def test_the_reader_never_moves_these_tiers(self):
        import jev_reader as jr
        for name in ('Lenawee County MI Health Dept', 'Ledge Light Health District CT Health Dept',
                     'Jackson County OH Health Dept', 'Morgan County OH Health Dept'):
            self.assertEqual(jr.tier_policy(name), 'fixed', name)
            self.assertEqual(jr.score_policy(name, None), 'source_tiers', name)
        for name in ('Union County NC Health Dept', 'South Plains TX Health Dept'):
            self.assertEqual(jr.tier_policy(name), 'fixed', name)
            self.assertEqual(jr.score_policy(name, 95), 'official', name)


class FetchTest(unittest.TestCase):
    _fetch = first.FetchTest._fetch
    DAY = first.FetchTest.DAY
    _row = staticmethod(first.FetchTest._row)

    def test_a_day_of_union_county(self):
        row = lambda *a, **kw: self._row(*a, **{'state': 'NC', 'program': 'Food Service',   # noqa: E731
                                                'itype': 'Food Code 2017', **kw})
        rows = [row('A', 'Restaurants (including Drink Stand)', 'Inspection', 94.5, 'MONROE'),
                row('SLIP', 'Food Stands', 'Inspection', '955', 'Indian Trail'),
                row('CLEAN', 'Food Stands', 'Inspection', 100, 'Waxhaw'),
                row('POOL', 'Year-Round Swimming Pools', 'Inspection', 0, 'Monroe', program='Pools',
                    itype='Public Swimming Pools')]
        recs = self._fetch(UNI, rows, {'A': [U_SLICER, U_COLD, U_MICE, U_CABINET], 'SLIP': [U_CERT], 'CLEAN': []})
        self.assertEqual(sorted(recs), ['A', 'CLEAN', 'SLIP'])
        a = recs['A']
        # the state's score, floored like every North Carolina county's
        self.assertEqual((a['risk_score'], a['original_score']), (94, 94.5))
        self.assertEqual([v[1] for v in a['violations']], ['priority_foundation', 'priority', 'core', 'core'])
        self.assertTrue(all('shall' not in v[2] for v in a['violations']))
        self.assertEqual((a['city'], a['state'], a['metro'], a['source']),
                         ('Monroe', 'NC', 'Charlotte', 'Union County NC Health Dept'))
        self.assertEqual((recs['SLIP']['risk_score'], recs['SLIP']['original_score']), (95, 95.5))
        self.assertEqual(recs['CLEAN']['risk_score'], 100)

    def test_a_day_of_lenawee_county(self):
        row = lambda *a, **kw: self._row(*a, **{'state': 'MI', 'itype': 'Food Report 2009', **kw})   # noqa: E731
        rows = [row('A', 'Fixed Establishment (51-200 seats / MEDIUM)', 'Routine', None, 'ADRIAN'),
                row('CLEAN', 'Fixed Establishment (0-50 seats / SMALL)', 'Routine', 0, 'Tecumseh'),
                row('AGAIN', 'Fixed Establishment (0-50 seats / SMALL)', 'Follow-Up', None, 'Adrian')]
        recs = self._fetch(LEN, rows, {'A': [L_SINK, L_RAW, L_GREASE], 'CLEAN': []})
        self.assertEqual(sorted(recs), ['A', 'CLEAN'])
        a = recs['A']
        self.assertEqual((a['risk_score'], a['original_score']), (100 - 2 - 5 - 1, None))
        self.assertEqual((a['city'], a['state'], a['source']), ('Adrian', 'MI', 'Lenawee County MI Health Dept'))
        self.assertEqual(recs['CLEAN']['risk_score'], 100)

    def test_a_day_of_the_south_plains(self):
        row = lambda *a, **kw: self._row(*a, **{'state': 'TX', 'program': 'RETAIL FOOD', 'itype': 'Retail Food', **kw})   # noqa: E731
        rows = [row('A', 'Risk 2 Restaurant/Retail (2 Inspections per year)', 'Routine', '5', 'LAMESA'),
                row('CLEAN', 'Risk 3 Restaurant/Retail (3 Inspections per year)', 'Routine', '0', 'Seminole')]
        recs = self._fetch(SPL, rows, {'A': [T_FLOUR, T_SINK], 'CLEAN': []})
        a = recs['A']
        # the district's demerits: 100 less them, never re-scored
        self.assertEqual((a['risk_score'], a['original_score']), (95, 5))
        self.assertEqual([v[1] for v in a['violations']], ['priority', 'priority_foundation'])
        self.assertEqual((a['city'], a['state'], a['source']), ('Lamesa', 'TX', 'South Plains TX Health Dept'))
        self.assertEqual(recs['CLEAN']['risk_score'], 100)

    def test_a_day_of_ledge_light(self):
        row = lambda *a, **kw: self._row(*a, **{'state': 'CT', 'program': 'Retail Food',   # noqa: E731
                                                'itype': '2022 FDA Food Inspection - New', **kw})
        rows = [row('A', 'Class III Food License', 'Routine', 0, 'Groton (City)'),
                row('B', 'Class II Food License', 'Routine', 0, 'Groton (Town)', state=''),
                row('CLEAN', 'Class IA Food License', 'Routine', 0, 'NEW LONDON')]
        recs = self._fetch(LLH, rows, {'A': [C_BUTTER, C_TOWELS, C_DUST, C_DROPPINGS], 'B': [C_DUST], 'CLEAN': []})
        self.assertEqual(sorted(recs), ['A', 'B', 'CLEAN'])
        a = recs['A']
        # items 22 (P), 10 (Pf), 49 (C), 38 (6-501.115 is not in the table: the item's tier)
        self.assertEqual(a['original_score'], None)
        self.assertEqual([v[1] for v in a['violations']][:3], ['priority', 'priority_foundation', 'core'])
        # the district's two Grotons are one postal town, and a row with no state is Connecticut's
        self.assertEqual((a['city'], recs['B']['city'], recs['B']['state']), ('Groton', 'Groton', 'CT'))
        self.assertEqual(a['source'], 'Ledge Light Health District CT Health Dept')
        self.assertEqual(recs['CLEAN']['risk_score'], 100)

    def test_a_day_of_jackson_county_oh(self):
        row = lambda iid, permit, purpose, city: self._row(iid, permit, purpose, 0, city, state='OH', itype='')   # noqa: E731
        rows = [row('A', 'Commercial FSO < 25000 sq. ft. - Risk Level 4', 'Standard,CCP', 'JACKSON'),
                row('MORGAN', 'Commercial RFE < 25000 sq. ft. - Risk Level 3', 'Standard', 'Wellston'),
                row('VEND', 'Vending', 'Standard', 'Jackson'),
                row('OPEN', 'Commercial FSO < 25000 sq. ft. - Risk Level 3', 'Pre-licensing', 'Oak Hill')]
        recs = self._fetch('jacksoncountyhd', rows, {'A': [O_PLAN, O_HOSE, O_BLEACH], 'MORGAN': []})
        self.assertEqual(sorted(recs), ['A', 'MORGAN'])
        self.assertEqual((recs['A']['city'], recs['A']['state'], recs['A']['source']),
                         ('Jackson', 'OH', 'Jackson County OH Health Dept'))
        self.assertLess(recs['A']['risk_score'], 100)
        self.assertEqual(recs['MORGAN']['risk_score'], 100)


if __name__ == '__main__':
    unittest.main()
