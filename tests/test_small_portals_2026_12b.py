"""Six more small MyHealthDepartment tenants added 2026-12-02 (the second
sample of that day): Central Utah Public Health (the district's own 0-100
score, the rules it cites cut off each line), Pike and Clinton counties IL
(the county's printed (P) / (Pf) / (C)), Hancock County IL and the
Jasper-Newton district TX (West Virginia's reading: Food Code section, else
form item) and Monroe County WV (one more West Virginia department)."""
import os
import re
import sys
import unittest

sys.path.insert(0, os.path.join(os.path.dirname(__file__), '..'))
sys.path.insert(0, os.path.dirname(__file__))
import dinescores_pipeline as dp  # noqa: E402
import test_small_portals_2026_12 as first  # noqa: E402

UTA, PIK, HAN, CLI, JAS, MWV = ('utah-centralutah-county', 'il-pike-county', 'il-hancock',
                                'il-clinton-county', 'tx_jaspernewton', 'wv:mchd_wv')
THURSDAY_KEYS = (UTA, PIK, HAN, CLI, JAS)
SLUGS = ('centralutah', 'pikecountyil', 'hancockcountyil', 'clintoncountyil', 'jaspernewtontx')

# Lines as the portals print them (sampled 2026-12-02).
U_ICE = ('19: R392-100-4; 4-501.111; 4-501.112; 4-501.113; 4-501.114; 4-501.115; 4-601.11(A); 4-602.11; '
         '4-602.12; 4-702.11; 4-703.11 Food contact surfaces are not clean or sanitized. ice machine mold')
U_STORAGE = ('40: R392-100-4; 3-202.17; 3-303.11; 3-303.12; 3-304.13; 3-305.11; 3-305.12; 3-305.14; 3-306.12; '
             '3-306.13(B) and (C); 3-307.11; 6-404.11 Risk of contamination observed at food storage.')
U_STRIPS = '41: No test strips to check sanitizer concentration.'
U_FLY = '39: Fly strip hanging above food prep. areas in back room.'

P_CFM = ('2: 2-102.12 ***750.540 REQUIREMENT***Establishment employs an insufficient number of Certified Food '
         'Managers. A staff member is currently registered for class. undefined Corrective Actions: All '
         'employees working in the kitchen must have food training within 30 days of hire.')
P_HOT = ('21: 3-501.16 (P) Prepared foods not hot held at temperatures of 135F (57C) or above. undefined '
         'Corrective Actions: Provide a temperature to maintain the proper temperature of hot holding.')
P_FISH = ('22: 3-501.16 (P) Time/temperature control for safety food are not stored at temperatures of 41F '
          '(5C) or less. Catfish in sink at 77 degrees. Corrective Actions: fish was disposed of. Corrected '
          'on site.')
P_COLD = ('22: 3-501.16 (P) Time/temperature control for safety food are not stored at temperatures of 41F '
          '(5C) or less. Corrective Actions: provide work order on equipment to fix holding temperature.')
P_DATES = '23: 3-501.17 A (Pf) Food Product is not date marked. Not all food was marked with the disposal date.'
P_THERMO = '36: 4-204-112 B&C (C) Food thermometers are not provided.'
P_CLOTHS = '41: 3.304.14 E (C) No sanitizing solution for wiping cloths available.'

H_DATES = '23: 3-501.17 Food in walk in was past 7 day expiration date.'
H_ICE = '49: 4-602.13 Ice machine had not been cleaned frequently enough to prevent a buildup of grime.'
H_PANS = '44: 4-903.11 (A),(B), and (D) Used pans sat out uncleaned after use.'

L_COLD = ("22: 3-501.16 (P) Time/Temperature Control For Safety Food not stored at a temperature of 41 degrees "
          "Fahrenheit or less. Grab n' Go cooler temps are above 41 degrees.")
L_THERMO = '36: 4-204.112 (C) Food thermometers are not provided in several of the freezers.'
L_BARE = '2: 2-102.12 (C)'
L_DISH = ('48: 4-501.116 (Pf) Could not get a read for sanitzer in dish machine. Manager called dish machine '
          'company.')

J_SAUSAGE = '15: 3-302.11 Can not store cooked meat ( sausage) and cheese in the same container Corrective Actions: COS'
J_SOAP = '10: no soap or paper towels at hand sink'
J_CERT = '2: staff person on duty has no FH cert post 30 days or TABC'
J_DROPPINGS = '38: rodent droppings on dog food shelf'
J_OUTLET = '55: need to electrical outlet behind chest freezer'

M_SINK = '51: 5-205.15 The hand sink is inoperative. Corrective Actions: Repair, Replace, or Remove'
M_WRAP = '44: 4-903.11 Aluminum and cling wrap are not covered or protected.'


class LineTest(unittest.TestCase):
    def test_central_utah_loses_its_rule_list(self):
        self.assertEqual(dp._ut_line(U_ICE), '19: Food contact surfaces are not clean or sanitized. ice machine mold')
        self.assertEqual(dp._ut_line(U_STORAGE), '40: Risk of contamination observed at food storage.')
        self.assertEqual(dp._ut_line(U_STRIPS), U_STRIPS)
        # a line that is only the list stays as printed
        bare = '19: R392-100-4; 4-501.111; 4-703.11'
        self.assertEqual(dp._ut_line(bare), bare)
        self.assertEqual(dp._ut_line(''), '')
        self.assertIs(dp.MHD_LINE_REWRITERS['ut-form'], dp._ut_line)

    def test_a_fly_strip_is_no_pest_finding(self):
        self.assertFalse(dp._text_forces_f(U_FLY))

    def test_pikes_advice_and_the_portals_undefined_are_cut(self):
        self.assertEqual(dp._wv_line(P_HOT),
                         '21: 3-501.16 (P) Prepared foods not hot held at temperatures of 135F (57C) or above.')
        self.assertTrue(dp._wv_line(P_CFM).endswith('registered for class.'))
        self.assertTrue(dp._wv_line(P_FISH).endswith('Catfish in sink at 77 degrees.'))
        # West Virginia's own lines are read as before
        self.assertEqual(dp._wv_line(M_SINK), '51: 5-205.15 The hand sink is inoperative.')
        # the word inside a sentence is the inspector's
        kept = '55: 6-501.12 Cleaning schedule is undefined for the hood.'
        self.assertEqual(dp._wv_line(kept), kept)

    def test_pike_takes_the_countys_printed_tier(self):
        self.assertEqual([dp._il_form_tier(dp._wv_line(t)) for t in (P_HOT, P_DATES, P_THERMO, P_CLOTHS)],
                         [('priority', 'stated'), ('priority_foundation', 'stated'), ('core', 'stated'),
                          ('core', 'stated')])
        # no printed tier: the Food Code's for the section
        self.assertEqual(dp._il_form_tier(dp._wv_line(P_CFM))[0], 'core')
        # items 2 (C), 21 (P), 22 (P, cited twice, once), 23 (Pf), 36 (C), 41 (C)
        lines = [dp._wv_line(t) for t in (P_CFM, P_HOT, P_FISH, P_COLD, P_DATES, P_THERMO, P_CLOTHS)]
        self.assertEqual(dp._il_form_score(lines), 100 - 1 - 5 - 5 - 2 - 1 - 1)

    def test_clinton_reads_like_mcdonough(self):
        self.assertEqual([dp._il_form_tier(t)[0] for t in (L_COLD, L_THERMO, L_BARE, L_DISH)],
                         ['priority', 'core', 'core', 'priority_foundation'])
        self.assertEqual(dp._il_form_score([L_COLD, L_THERMO, L_BARE, L_DISH]), 100 - 5 - 1 - 1 - 2)

    def test_hancock_takes_the_food_codes_tier(self):
        self.assertEqual([dp._wv_form_tier(t)[0] for t in (H_DATES, H_ICE, H_PANS)],
                         ['priority_foundation', 'core', 'core'])
        self.assertEqual(dp._wv_form_score([H_DATES, H_ICE, H_PANS]), 100 - 2 - 1 - 1)

    def test_jasper_newton_reads_the_fda_forms_items(self):
        self.assertEqual(dp._wv_line(J_SAUSAGE),
                         '15: 3-302.11 Can not store cooked meat ( sausage) and cheese in the same container')
        self.assertEqual([dp._wv_form_tier(t)[0] for t in (J_SOAP, J_CERT, J_OUTLET)],
                         ['priority_foundation', 'core', 'core'])
        self.assertTrue(dp._text_forces_f(J_DROPPINGS))
        self.assertFalse(dp._text_forces_f('|||'.join((J_SOAP, J_CERT, J_OUTLET))))


class ConfigTest(unittest.TestCase):
    def test_shapes(self):
        cfg = dp.MHD_METRO_JURISDICTIONS
        self.assertEqual([(cfg[k]['state'], cfg[k]['score_scale'], cfg[k].get('tiers'), cfg[k].get('line_rewrite'),
                           cfg[k]['metro'], cfg[k]['group'], cfg[k].get('clean_share_max'),
                           cfg[k]['purpose_allow'])
                          for k in THURSDAY_KEYS],
                         [('UT', '100', None, 'ut-form', '', 'MHD metros (Thursday)', None, ['Routine']),
                          ('IL', 'none', 'il-form', 'wv-form', '', 'MHD metros (Thursday)', 0.9, ['Routine']),
                          ('IL', 'none', 'wv-form', None, '', 'MHD metros (Thursday)', 0.9, ['Routine']),
                          ('IL', 'none', 'il-form', None, '', 'MHD metros (Thursday)', 0.9, ['Routine']),
                          ('TX', 'none', 'wv-form', 'wv-form', '', 'MHD metros (Thursday)', 0.9, ['Routine'])])
        self.assertEqual(dp._mhd_metro_keys(list(SLUGS)), list(THURSDAY_KEYS))

    def test_monroe_county_wv_is_one_more_west_virginia_department(self):
        cfg = dp.MHD_METRO_JURISDICTIONS[MWV]
        self.assertEqual(cfg, dp._mhd_wv_district('mchd_wv', 'Monroe County WV', 'Union'))
        self.assertIn(MWV, dp._mhd_metro_keys(['westvirginia']))
        # the bare portal slug answers nothing
        self.assertNotIn('mchd_wv', dp.MHD_METRO_JURISDICTIONS)

    def test_display_names_are_unique(self):
        cfg = dp.MHD_METRO_JURISDICTIONS
        self.assertEqual([cfg[k]['display_name'] for k in THURSDAY_KEYS + (MWV,)],
                         ['Central Utah', 'Pike County IL', 'Hancock County IL', 'Clinton County IL',
                          'Jasper-Newton TX', 'Monroe County WV'])
        names = [c['display_name'] for c in list(cfg.values()) + list(dp.DFW_JURISDICTIONS.values())]
        for k in THURSDAY_KEYS + (MWV,):
            self.assertEqual(names.count(cfg[k]['display_name']), 1)

    def test_the_slugs_answer_nothing_else(self):
        for slug, key in zip(SLUGS, THURSDAY_KEYS):
            self.assertEqual(dp._mhd_metro_keys([slug]), [key])

    def test_they_run_on_thursday(self):
        wf = first._workflow()
        thursday = re.search(r'THURSDAY="([^"]+)"', wf).group(1).split()
        for slug in SLUGS:
            self.assertIn(slug, thursday)
            for line in wf.splitlines():
                if line.strip().startswith(('SUNDAY=', 'MIDWEEK=')):
                    self.assertNotIn(slug, line.split())

    _kept = staticmethod(first.ConfigTest._kept)
    _row = staticmethod(first.ConfigTest._row)

    def test_central_utah_row_filters(self):
        row = lambda iid, permit, **kw: self._row(iid, permit, **{'state': 'UT', **kw})   # noqa: E731
        rows = [row('R2', 'Risk Level 2 Food Establishment Permit'),
                row('R4', 'Risk Level 4 Food Establishment Permit'),
                row('POOL', 'Tier 2 Recreational Water Permit', program='Recreational Water'),
                row('TRUCK', 'Mobile Food Unit Permit'),
                row('EVENT', 'Temporary Food Establishment Permit'),
                row('SCHOOL', 'Risk Level 2 Food Establishment Permit', name='Loa Elementary School'),
                row('AGAIN', 'Risk Level 2 Food Establishment Permit', purpose='Follow-Up')]
        self.assertEqual(self._kept(UTA, rows), ['R2', 'R4', 'SCHOOL'])   # schools since 2026-12-09

    def test_illinois_row_filters(self):
        rows = [self._row('A', 'Food Permit'),
                self._row('SCHOOL', 'Food Permit', name='Pittsfield High School'),
                self._row('CHURCH', 'Food Permit', name='First Baptist Church'),
                self._row('AGAIN', 'Food Permit', purpose='Follow-up'),
                self._row('POOL', 'Pool', program='Pools')]
        self.assertEqual(self._kept(PIK, rows), ['A', 'SCHOOL'])   # a school since 2026-12-09, a church not
        rows = [self._row('A', 'Class A'), self._row('B', 'Class B'), self._row('C', 'Class C'),
                self._row('EXEMPT', 'Class B - Fee Exempt'),
                self._row('CARE', 'Class A', name='Hancock County Nursing Home')]
        self.assertEqual(self._kept(HAN, rows), ['A', 'B', 'C', 'CARE'])   # since 2026-12-09
        rows = [self._row('HIGH', 'Food Establishment - High Priority'),
                self._row('MED', 'Food Establishment - Medium Priority'),
                self._row('CLUB', 'Non-Profit Organization'),
                self._row('AGAIN', 'Food Establishment - Medium Priority', purpose='Follow-up'),
                self._row('CALL', 'Food Establishment - Medium Priority', purpose='Complaint')]
        self.assertEqual(self._kept(CLI, rows), ['HIGH', 'MED'])

    def test_jasper_newton_row_filters(self):
        row = lambda iid, permit, **kw: self._row(iid, permit, **{'state': 'TX', **kw})   # noqa: E731
        rows = [row('F2', 'Food - Risk Level 2'), row('STORE', 'Retail - Risk Level 1'),
                row('PLANT', 'Processor - Risk Level 3'), row('TRUCK', 'Mobile - Risk Level 2'),
                row('SCHOOL', 'Food - Risk Level 2', name='Kirbyville Elementary')]
        self.assertEqual(self._kept(JAS, rows), ['F2', 'STORE', 'SCHOOL'])   # schools since 2026-12-09

    def test_monroe_wv_row_filters(self):
        row = lambda iid, permit, **kw: self._row(iid, permit, **{'state': 'WV', **kw})   # noqa: E731
        rows = [row('A', 'Food Service Establishment'), row('STORE', 'Retail Food Store (Food Facility)'),
                row('EXEMPT', 'Food Service Establishment (Fee Exempt)'),
                row('OPEN', 'Retail Food Establishment', purpose='Opening'),
                row('CAMP', 'Campground', program='Campground'),
                row('PARK', 'Mobile Home Park', program='Manufactured Home Community')]
        self.assertEqual(self._kept(MWV, rows), ['A', 'STORE'])

    def test_the_reader_never_moves_a_form_tier_or_an_official_score(self):
        import jev_reader as jr
        for key in (PIK, HAN, CLI, JAS, MWV):
            name = dp.MHD_METRO_JURISDICTIONS[key]['display_name'] + ' Health Dept'
            self.assertEqual(jr.tier_policy(name), 'fixed', name)
            self.assertEqual(jr.score_policy(name, None), 'source_tiers', name)
        self.assertEqual(jr.score_policy('Central Utah Health Dept', 94), 'official')


class FetchTest(unittest.TestCase):
    """One day of each through the real jurisdiction reader and the real
    detail scorer; only the HTTP calls are replaced."""
    _fetch = first.FetchTest._fetch
    DAY = first.FetchTest.DAY
    _row = staticmethod(first.FetchTest._row)

    def test_a_day_of_central_utah(self):
        row = lambda *a, **kw: self._row(*a, **{'state': 'UT', **kw})   # noqa: E731
        rows = [row('A', 'Risk Level 2 Food Establishment Permit', 'Routine', 94, 'RICHFIELD'),
                row('CLEAN', 'Risk Level 3 Food Establishment Permit', 'Routine', 100, 'Manti'),
                row('POOL', 'Tier 2 Recreational Water Permit', 'Routine', 0, 'Richfield',
                    program='Recreational Water')]
        recs = self._fetch(UTA, rows, {'A': [U_ICE, U_STRIPS], 'CLEAN': []})
        self.assertEqual(sorted(recs), ['A', 'CLEAN'])
        a = recs['A']
        # the district's score, never one worked out from the lines
        self.assertEqual((a['risk_score'], a['original_score']), (94, 94))
        self.assertEqual([v[2] for v in a['violations']],
                         ['19: Food contact surfaces are not clean or sanitized. ice machine mold', U_STRIPS])
        self.assertEqual((a['city'], a['state'], a['metro'], a['source']),
                         ('Richfield', 'UT', '', 'Central Utah Health Dept'))
        self.assertEqual(recs['CLEAN']['risk_score'], 100)

    def test_a_day_of_pike_and_of_clinton_county(self):
        rows = [self._row('A', 'Food Permit', 'Routine', None, 'PITTSFIELD'),
                self._row('CLEAN', 'Food Permit', 'Routine', None, 'Pleasant Hill')]
        recs = self._fetch(PIK, rows, {'A': [P_CFM, P_HOT, P_FISH, P_COLD, P_DATES, P_THERMO], 'CLEAN': []})
        self.assertEqual(sorted(recs), ['A', 'CLEAN'])
        a = recs['A']
        self.assertEqual(a['risk_score'], 100 - 1 - 5 - 5 - 2 - 1)
        self.assertTrue(all('Corrective Actions' not in v[2] and 'undefined' not in v[2] for v in a['violations']))
        self.assertEqual((a['city'], a['state'], a['source']), ('Pittsfield', 'IL', 'Pike County IL Health Dept'))

        rows = [self._row('A', 'Food Establishment - High Priority', 'Routine', None, 'TRENTON'),
                self._row('AGAIN', 'Food Establishment - Medium Priority', 'Follow-up', None, 'Breese'),
                self._row('CLUB', 'Non-Profit Organization', 'Routine', None, 'Carlyle')]
        recs = self._fetch(CLI, rows, {'A': [L_COLD, L_THERMO, L_BARE]})
        self.assertEqual(sorted(recs), ['A'])
        self.assertEqual(recs['A']['risk_score'], 100 - 5 - 1 - 1)
        self.assertEqual((recs['A']['city'], recs['A']['source']), ('Trenton', 'Clinton County IL Health Dept'))

    def test_a_day_of_hancock_county(self):
        rows = [self._row('A', 'Class A', 'Routine', None, 'NAUVOO', itype='Retail Food 2022'),
                self._row('EXEMPT', 'Class B - Fee Exempt', 'Routine', None, 'Carthage', itype='Retail Food 2022')]
        recs = self._fetch(HAN, rows, {'A': [H_DATES, H_ICE, H_PANS]})
        self.assertEqual(sorted(recs), ['A'])
        a = recs['A']
        self.assertEqual(a['risk_score'], 96)
        self.assertEqual([v[1] for v in a['violations']], ['priority_foundation', 'core', 'core'])
        self.assertEqual((a['city'], a['source']), ('Nauvoo', 'Hancock County IL Health Dept'))

    def test_a_day_of_jasper_newton(self):
        row = lambda *a, **kw: self._row(*a, **{'state': 'TX', 'itype': 'Food Inspection', **kw})   # noqa: E731
        # the portal sends 0 or nothing as the score on every row
        rows = [row('A', 'Food - Risk Level 3', 'Routine', 0, 'JASPER'),
                row('STORE', 'Retail - Risk Level 1', 'Routine', None, 'Kirbyville'),
                row('CLEAN', 'Food - Risk Level 2', 'Routine', 0, 'Newton'),
                row('PLANT', 'Processor - Risk Level 3', 'Routine', 0, 'Jasper')]
        recs = self._fetch(JAS, rows, {'A': [J_SAUSAGE, J_SOAP, J_CERT], 'STORE': [J_DROPPINGS], 'CLEAN': []})
        self.assertEqual(sorted(recs), ['A', 'CLEAN', 'STORE'])
        a = recs['A']
        # items 15 (P), 10 (Pf), 2 (C)
        self.assertEqual((a['risk_score'], a['original_score']), (100 - 5 - 2 - 1, None))
        self.assertTrue(all('Corrective Actions' not in v[2] for v in a['violations']))
        self.assertEqual((a['city'], a['state'], a['source']), ('Jasper', 'TX', 'Jasper-Newton TX Health Dept'))
        self.assertEqual(recs['CLEAN']['risk_score'], 100)
        # droppings: the score is the line's, the F comes from the text rule
        self.assertEqual(recs['STORE']['violations'][0][2], J_DROPPINGS)

    def test_a_day_of_monroe_county_wv(self):
        row = lambda *a, **kw: self._row(*a, **{'state': 'WV', 'itype': 'Food Report 2013', **kw})   # noqa: E731
        rows = [row('A', 'Food Service Establishment', 'Routine', 0, 'UNION'),
                row('EXEMPT', 'Food Service Establishment (Fee Exempt)', 'Routine', 0, 'Peterstown')]
        recs = self._fetch(MWV, rows, {'A': [M_SINK, M_WRAP]})
        self.assertEqual(sorted(recs), ['A'])
        a = recs['A']
        self.assertEqual(a['risk_score'], 98)
        self.assertEqual(a['violations'][0][2], '51: 5-205.15 The hand sink is inoperative.')
        self.assertEqual((a['city'], a['state'], a['source']), ('Union', 'WV', 'Monroe County WV Health Dept'))


if __name__ == '__main__':
    unittest.main()
