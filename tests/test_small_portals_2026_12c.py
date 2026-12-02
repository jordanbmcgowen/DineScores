"""Portal tenants that answered no rows on 2026-11-22 and publish on
2026-12-02: Henry and Stark counties IL (the section's title, then the
county's tier after a colon), Navajo County AZ (the words and the rule in
one run, scored on the section) and Madison, Henry and Highland counties OH
(Ohio's state form)."""
import os
import re
import sys
import unittest

sys.path.insert(0, os.path.join(os.path.dirname(__file__), '..'))
sys.path.insert(0, os.path.dirname(__file__))
import dinescores_pipeline as dp  # noqa: E402
import test_small_portals_2026_12 as first  # noqa: E402

HEN, MAD, NAV = 'henry-stark', 'oh_madison', 'navajo'
OHIO_NEW = (('oh_madison', 'Madison County OH', 'London'), ('oh_henry', 'Henry County OH', 'Napoleon'),
            ('oh_highland', 'Highland County OH', 'Hillsboro'))

# Lines as the portal prints them (sampled 2026-12-02).
RULE = ('Corrective Actions: Outer openings of a FOOD ESTABLISHMENT shall be protected against the entry of '
        'insects and rodents by: (1) Filling or closing holes and other gaps along floors, walls, and ceilings;')
H_DOOR = ('38: 6-202.15 (A) Outer Openings, Protected: C Observed the back door open to the establishment '
          'allowing insects / pest to enter the building. COS by CFPM by closing outside door. ' + RULE)
H_DATES = ('23: 3-501.17 (A) Date marking - On-premises Preparation of RTE, TCS Food: *Pf Observed absence of '
           'date labels on frozen fish in walk in freezer. COS by CFPM by date labeling food items. Corrective '
           'Actions: Refrigerated, READY-TO -EAT, TIME/TEMPERATURE CONTROL FOR SAFETY FOOD prepared and held '
           'in a FOOD ESTABLISHMENT for more than 24 hours shall be clearly marked.')
H_MILK = ('23: 3-501.17 (B) (2) Date Marking - Commercially Processed RTE Food with Use-by-Date - Open & Hold '
          'Cold: *Pf Observed gallon jug of 2% milk past Best Buy date. COS by CFPM by discarding item. '
          'Corrective Actions: Refrigerated READY-TO-EAT TIME/TEMPERATURE CONTROL FOR SAFETY FOOD shall be '
          'clearly marked.')
H_RAW = ('15: 3-302.11 (A) (1) Separation of Raw Animal Foods: *P Observed raw animal products (chicken '
         'breast) stored above ready-to-eat food (cooked potatoes). COS by CFPM by moving chicken breast to '
         'the bottom shelf. Corrective Actions: To prevent Food and Ingredient Contamination FOOD shall be '
         'protected from cross contamination.')
H_PIC = ('03: 2-103.11 (O) Duties - PIC Informing FOOD Employees about Reporting: *Pf Observed establishment '
         'does not have a policy in place. Corrective Actions: The person in charge shall ensure that.')
H_BARE = ('39: 3-305.11 Food Storage - Preventing Contamination from the Premises: C Corrective Actions: FOOD '
          'shall be protected from contamination by storing the FOOD (1) In a clean, dry location;')
H_ALLERGEN = ('58: Henry & Stark County Food Ordinance Section P - Training 3. Allergen Awareness Training: C '
              'Two Certified Food Protection Managers did not have documentation of current allergen '
              'awareness training. Corrective Actions: All CFPMs are required to complete accredited '
              'allergen awareness training within 30 days of employment.')

N_SOAP = ('10: 5-205.11 (B) The handwashing sink had no soap or paper towels. Employee replaced the soap and '
          'paper towels. All handwashing sinks shall be properly supplied with soap.')
N_WATER = ('10: 5-205.11 (B) The hand wash sink had no hot water at time of inspection. A HANDWASHING SINK shall '
           'be equipped to provide water at a temperature of at least 38oC (100oF).')
N_HANDS = ('8: 2-301.14 Several food employees were not washing hands after changing gloves and doing other '
           'tasks. FOOD EMPLOYEES shall clean their hands and exposed portions of their arms.')
N_FLOOR = ('55: 6-201.11 Accumulated food debris and dirt on floors underneath the shake machines. The manager '
           'has employees begin to sweep and mop. All floors throughout the establishment shall be cleaned on '
           'a routine basis to prevent pests and other hazards.')
N_CARDS = ('58: 58 Reg. 1-5-103 Display of Food Worker Certificate and Manager Certification. In every food '
           'establishment the manager certification must be prominently posted.')

O_SOAP = '10: 3717-1-06.2(B) No soap at handwashing sinks (neither cookline sink and the server hand sink by the tea)'
O_TOWELS = '10: 3717-1-06.2(C) No towels or drying device at the handwashing sinks'
O_HOT = ('21: 3717-1-03.4(F)(1)(a) TCS foods not being hot held at the proper temperature. Observed soup in '
         'steam well at 115*F.')
O_DRAIN = '60: 3717-1-06.4(H) Plumbing fixtures unclean. Observed mop sink with black build up'


class HenryStarkLineTest(unittest.TestCase):
    def test_the_title_and_the_rule_go_and_the_tier_moves_into_brackets(self):
        self.assertEqual(dp._hs_line(H_DATES),
                         '23: 3-501.17 (A) (Pf) Observed absence of date labels on frozen fish in walk in '
                         'freezer. COS by CFPM by date labeling food items.')
        self.assertTrue(dp._hs_line(H_MILK).startswith('23: 3-501.17 (B) (2) (Pf) Observed gallon jug'))
        self.assertTrue(dp._hs_line(H_RAW).startswith('15: 3-302.11 (A) (1) (P) Observed raw animal products'))
        self.assertIs(dp.MHD_LINE_REWRITERS['hs-form'], dp._hs_line)

    def test_the_rule_about_insects_and_rodents_never_ships(self):
        line = dp._hs_line(H_DOOR)
        self.assertTrue(line.startswith('38: 6-202.15 (A) (C) Observed the back door open'))
        self.assertNotIn('rodents', line)
        self.assertNotIn('Outer Openings', line)
        # a door left open is no pest finding
        self.assertFalse(dp._text_forces_f(line))

    def test_a_line_with_no_words_ships_as_its_citation(self):
        self.assertEqual(dp._hs_line(H_BARE), '39: 3-305.11 (C)')

    def test_a_county_ordinance_item_ships_as_its_words(self):
        self.assertEqual(dp._hs_line(H_ALLERGEN),
                         '58: Two Certified Food Protection Managers did not have documentation of current '
                         'allergen awareness training.')

    def test_a_line_with_no_tier_keeps_its_words(self):
        plain = '36: 4-204.112 (B) Freezer has no thermometer.'
        self.assertEqual(dp._hs_line(plain + ' Corrective Actions: Provide one.'), plain)
        self.assertEqual(dp._hs_line(''), '')

    def test_the_countys_tier_is_the_tier(self):
        lines = [dp._hs_line(t) for t in (H_RAW, H_DATES, H_MILK, H_PIC, H_DOOR, H_BARE, H_ALLERGEN)]
        self.assertEqual([dp._il_form_tier(t) for t in lines],
                         [('priority', 'stated'), ('priority_foundation', 'stated'),
                          ('priority_foundation', 'stated'), ('priority_foundation', 'stated'),
                          ('core', 'stated'), ('core', 'stated'), ('core', 'item')])
        # the paragraph (O) of 2-103.11 is not read as a tier
        self.assertIn('(O) (Pf)', lines[3])
        # items 15 (P), 23 (Pf, twice, once), 3 (Pf), 38, 39, 58 (C)
        self.assertEqual(dp._il_form_score(lines), 100 - 5 - 2 - 2 - 1 - 1 - 1)


class ConfigTest(unittest.TestCase):
    _kept = staticmethod(first.ConfigTest._kept)
    _row = staticmethod(first.ConfigTest._row)

    def test_henry_stark_shape(self):
        cfg = dp.MHD_METRO_JURISDICTIONS[HEN]
        self.assertEqual((cfg['display_name'], cfg['state'], cfg['score_scale'], cfg['tiers'],
                          cfg['line_rewrite'], cfg['metro'], cfg['group'], cfg['clean_share_max'],
                          cfg['purpose_allow']),
                         ('Henry County IL', 'IL', 'none', 'il-form', 'hs-form', '', 'MHD metros (Thursday)',
                          0.9, ['Routine']))
        self.assertEqual(dp._mhd_metro_keys(['henrycountyil']), [HEN])
        names = [c['display_name'] for c in list(dp.MHD_METRO_JURISDICTIONS.values())
                 + list(dp.DFW_JURISDICTIONS.values())]
        self.assertEqual(names.count('Henry County IL'), 1)

    def test_henry_stark_runs_on_thursday(self):
        wf = first._workflow()
        self.assertIn('henrycountyil', re.search(r'THURSDAY="([^"]+)"', wf).group(1).split())

    def test_henry_stark_row_filters(self):
        row = lambda iid, permit, **kw: self._row(iid, permit, **{'itype': 'Food Report 2022', **kw})   # noqa: E731
        rows = [row('A', 'Restaurant'), row('BAR', 'Bar'), row('STORE', 'Convenience Store'),
                row('HOTEL', 'Hotel/Motel'), row('OTHER', 'Other'), row('BAKERY', 'Bakery'),
                row('PANTRY', 'Food Pantry - Exempt'), row('KIDS', 'Day Care'), row('SCHOOL', 'School - Tax Supported'),
                row('HOME', 'Long Term Care'), row('NURSING', 'Nursing Home'), row('HALL', 'Rental Room'),
                row('CATER', 'Catering'), row('CALL', 'Restaurant', purpose='Complaint')]
        self.assertEqual(self._kept(HEN, rows), ['A', 'BAR', 'STORE', 'HOTEL', 'OTHER', 'BAKERY'])

    def test_three_more_ohio_districts(self):
        for key, name, seat in OHIO_NEW:
            self.assertEqual(dp.MHD_METRO_JURISDICTIONS[key], dp._mhd_oh_district(name, seat))
            self.assertIn(key, dp._mhd_metro_keys(['ohio']))
        # one town, two spellings on the portal
        self.assertEqual(dp.MHD_OH_CITY_MAP['Mc Clure'], 'Mcclure')

    def test_navajo_shape_and_row_filters(self):
        cfg = dp.MHD_METRO_JURISDICTIONS[NAV]
        self.assertEqual((cfg['display_name'], cfg['state'], cfg['score_scale'], cfg['tiers'],
                          cfg.get('line_rewrite'), cfg['metro'], cfg['group'], cfg['clean_share_max'],
                          cfg['purpose_allow']),
                         ('Navajo County AZ', 'AZ', 'none', 'wv-form', None, '', 'MHD metros (Thursday)', 0.9,
                          ['Regular']))
        self.assertEqual(dp._mhd_metro_keys(['navajocountyaz']), [NAV])
        self.assertIn('navajocountyaz', re.search(r'THURSDAY="([^"]+)"', first._workflow()).group(1).split())
        row = lambda iid, permit, **kw: self._row(iid, permit, **{'state': 'AZ', 'program': 'Food Establishment',   # noqa: E731
                                                                 'purpose': 'Regular', 'itype': 'NEW Food', **kw})
        rows = [row('T1', 'EH-01 Type 1'), row('T3', 'EH-05 Type 3'),
                row('AGAIN', 'EH-03 Type 2', purpose='Follow-Up'),
                row('POOL', 'EH-14 Swimming Pool / Spa', program='Bathing Places'),
                row('HOTEL', 'EH-10 Hotel/Motel, 31+ rooms (Complex)', program='Hotels'),
                row('SCHOOL', 'EH-03 Type 2', name='Show Low High School')]
        self.assertEqual(self._kept(NAV, rows), ['T1', 'T3'])

    def test_navajo_lines_take_the_food_codes_tier_and_the_rule_is_no_finding(self):
        self.assertEqual([dp._wv_form_tier(t)[0] for t in (N_HANDS, N_SOAP, N_FLOOR, N_CARDS)],
                         ['priority', 'priority_foundation', 'core', 'core'])
        # "to prevent pests" is the rule restated, not something seen
        self.assertFalse(dp._text_forces_f(N_FLOOR))

    def test_the_reader_never_moves_these_tiers(self):
        import jev_reader as jr
        for name in ('Henry County IL Health Dept', 'Madison County OH Health Dept', 'Henry County OH Health Dept',
                     'Highland County OH Health Dept', 'Navajo County AZ Health Dept'):
            self.assertEqual(jr.tier_policy(name), 'fixed', name)
            self.assertEqual(jr.score_policy(name, None), 'source_tiers', name)


class FetchTest(unittest.TestCase):
    _fetch = first.FetchTest._fetch
    DAY = first.FetchTest.DAY
    _row = staticmethod(first.FetchTest._row)

    def test_a_day_of_henry_and_stark_counties(self):
        row = lambda *a, **kw: self._row(*a, **{'itype': 'Food Report 2022', **kw})   # noqa: E731
        rows = [row('A', 'Restaurant', 'Routine', 0, 'GENESEO'),
                row('CLEAN', 'Bar', 'Routine', None, 'Kewanee'),
                row('PANTRY', 'Food Pantry - Exempt', 'Routine', 0, 'Kewanee'),
                row('CALL', 'Restaurant', 'Complaint', 0, 'Colona')]
        recs = self._fetch(HEN, rows, {'A': [H_RAW, H_DATES, H_MILK, H_DOOR, H_ALLERGEN], 'CLEAN': []})
        self.assertEqual(sorted(recs), ['A', 'CLEAN'])
        a = recs['A']
        self.assertEqual((a['risk_score'], a['original_score']), (100 - 5 - 2 - 1 - 1, None))
        self.assertEqual([v[1] for v in a['violations']],
                         ['priority', 'priority_foundation', 'priority_foundation', 'core', 'core'])
        self.assertTrue(all('Corrective Actions' not in v[2] and 'shall be' not in v[2] for v in a['violations']))
        self.assertEqual((a['city'], a['state'], a['metro'], a['source']),
                         ('Geneseo', 'IL', '', 'Henry County IL Health Dept'))
        self.assertEqual(recs['CLEAN']['risk_score'], 100)

    def test_a_day_of_navajo_county(self):
        row = lambda *a, **kw: self._row(*a, **{'state': 'AZ', 'program': 'Food Establishment',   # noqa: E731
                                                'itype': 'NEW Food', **kw})
        rows = [row('A', 'EH-05 Type 3', 'Regular', 0, 'SHOW LOW'),
                row('CLEAN', 'EH-01 Type 1', 'Regular', None, 'Holbrook'),
                row('AGAIN', 'EH-03 Type 2', 'Follow-Up', 0, 'Snowflake'),
                row('POOL', 'EH-14 Swimming Pool / Spa', 'Regular', 0, 'Show Low', program='Bathing Places')]
        recs = self._fetch(NAV, rows, {'A': [N_HANDS, N_SOAP, N_WATER, N_FLOOR, N_CARDS], 'CLEAN': []})
        self.assertEqual(sorted(recs), ['A', 'CLEAN'])
        a = recs['A']
        # items 8 (P), 10 (Pf, twice, once), 55 (C), 58 (C)
        self.assertEqual((a['risk_score'], a['original_score']), (100 - 5 - 2 - 1 - 1, None))
        self.assertEqual(a['violations'][0][2], N_HANDS)
        self.assertEqual((a['city'], a['state'], a['metro'], a['source']),
                         ('Show Low', 'AZ', '', 'Navajo County AZ Health Dept'))
        self.assertEqual(recs['CLEAN']['risk_score'], 100)

    def test_a_day_of_madison_county(self):
        def row(iid, permit, purpose, city):
            r = self._row(iid, permit, purpose, 0, city, state='OH', itype='')
            return r
        rows = [row('A', 'Commercial FSO < 25000 sq. ft. - Risk Level 4', 'Standard,CCP', 'LONDON'),
                row('CLEAN', 'Commercial RFE < 25000 sq. ft. - Risk Level 3', 'Standard', 'West Jefferson'),
                row('OPEN', 'Commercial FSO < 25000 sq. ft. - Risk Level 3', 'Pre-licensing', 'London'),
                row('SCHOOL', 'Non-Commercial FSO < 25000 sq. ft. - Risk Level 3', 'Standard', 'Plain City')]
        recs = self._fetch(MAD, rows, {'A': [O_SOAP, O_TOWELS, O_HOT, O_DRAIN], 'CLEAN': []})
        self.assertEqual(sorted(recs), ['A', 'CLEAN'])
        a = recs['A']
        # item 10 once (Pf), 21 (P), 60 (plumbing, core)
        self.assertEqual(a['risk_score'], 100 - 2 - 5 - 1)
        self.assertEqual((a['city'], a['state'], a['source']), ('London', 'OH', 'Madison County OH Health Dept'))


if __name__ == '__main__':
    unittest.main()
