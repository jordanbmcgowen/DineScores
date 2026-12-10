"""Two single tenants of the MyHealthDepartment portal added 2026-11-30:
Wisconsin DATCP (the state's own retail food inspections: the FDA form with
the Food Code section, the form item's title, 'Observation:' and 'Corrective
Actions test:' on every line, no score) and Benton-Franklin Health District
WA (Washington's violation points as the score)."""
import os
import re
import sys
import unittest
from unittest import mock

sys.path.insert(0, os.path.join(os.path.dirname(__file__), '..'))
sys.path.insert(0, os.path.dirname(__file__))
import dinescores_pipeline as dp  # noqa: E402
from test_mhd_buckets import FakeSearch, _run, _row as _search_row  # noqa: E402

# Lines as the portals print them (sampled 2026-11-30).
PEST_TITLE = 'Insects, rodents & animals not present,/outer openings protected'
WI_COLD = ('22: 3-501.16 (A) (2) AND (B) - Proper cold holding temperatures Observation: A container of raw '
           'scrambled egg in the prep cooler was measured at 44 degrees F. Corrective Actions test: Maintain '
           'cold time/temperature control for safety food at or below 41°F. The operator moved product.')
WI_DATE = ('23: 3-501.17 (A) - Proper date marking and disposition Observation: Leftover soups in the walk-in '
           'cooler are not date marked. Corrective Actions test: Adjust method or procedures so that all '
           'ready-to-eat food is provided with date marking.')
WI_WIPE = ('41: 3-304.14 (D) - Wiping cloths: properly used and stored Observation: Wiping cloth solution is '
           'dirty at the prep line. Corrective Actions test: Maintain wiping cloth sanitizer solution clean.')
WI_CLUTTER = (f'38: 6-501.111 (D) - {PEST_TITLE} Observation: Back storage area contains unnecessary items '
              'which provide harborage conditions for insects and rodents. Corrective Actions test: Remove '
              'all unnecessary items from this area to minimize harborage for pests.')
WI_FLY_STRIP = (f'38: 6-202.13 (B) (1) - {PEST_TITLE} Observation: Fly strip is observed to be hung over the '
                'prep counter across from the stove. Corrective Actions test: Remove or relocate this device.')
WI_MICE = (f'38: 6-501.111 (B) - {PEST_TITLE} Observation: Excessive evidence of mice and insects were '
           'observed throughout the kitchen. Corrective Actions test: Routinely inspect facilities for '
           'insects and rodents.')
WI_DEAD_MICE = (f'38: 6-501.111 (C) - {PEST_TITLE} Observation: Dead mice are present in the basement traps. '
                'Corrective Actions test: Eliminate pests or insects from food establishment.')
WI_PEST_BARE = (f'38: 6-501.111 (C) - {PEST_TITLE} Observation: Corrective Actions test: Eliminate pests or '
                'insects from food establishment.')
WI_SEWAGE_BARE = ('52: 5-402.11 - Sewage and waste water properly disposed Observation: Corrective Actions '
                  'test: Design the sewage system in a manner that would preclude a direct connection.')
WI_SURFACE_BARE = ('47: 4-501.11 (A) - Food and non-food contact surfaces cleanable, properly designed, '
                   'constructed and used Observation: Corrective Actions test: Repair equipment.')
WI_TOILET = ('58: ATCP 75.08 - Public toilet rooms Observation: No covered waste bin in the public toilet '
             'room. Corrective Actions test: Provide one.')

WA_CHICKEN = ('21A: WAC 246-215-03525(1b, 2) three small containers of cooked and cooled chicken found at '
              '45F. Corrective Actions: Cold held food must maintain 41°F or less. PIC removed plastic wrap.')
WA_SOAP = ('25: WAC 246-215-07105 Dish soap in squeeze bottle observed without a label. Rule: Working '
           'containers of chemicals taken from bulk supplies must be clearly identified. Corrective Actions: '
           'Corrected by PIC labeling container with contents.')
WA_CREAM = ('31: WAC 246-215-03526 2 Containers of heavy whipping cream stored in dessert fridge found without '
            'date marking. Corrective Actions: Rule: Ready-to-eat food held for more than 24 hours must have a '
            'date mark.')
WA_CARDS = ('02: Observation: Lack of records documenting valid Food Worker Cards for employees. Rule: Food '
            'worker cards must be displayed or available for review during inspection. Corrective Actions: '
            'Correction: Provide copies of food worker cards.')
WA_LIME = ('05: WAC 246-215-03300(2) Observation: Upon arrival it was observed food employee cutting a whole '
           'lime with bare hands. Rule: Food must be handled with utensils or barriers.')
WA_PEST_RULE = ('44: WAC 246-215-06550 Back door propped open. Rule: Rodents, insects and other pests must be '
                'controlled; droppings and dead pests must be removed. Corrective Actions: Door closed.')
WA_PEST_BARE = ('44: WAC 246-215-06550 Rule: Rodents, insects and other pests must be controlled. '
                'Corrective Actions: Call pest control.')
WA_DROPPINGS = ('44: WAC 246-215-06550 Mouse droppings under the dish machine. Rule: Rodents, insects and '
                'other pests must be controlled.')


class WisconsinLineTest(unittest.TestCase):
    def test_the_item_title_and_the_advice_are_cut_off(self):
        self.assertEqual(dp._wi_line(WI_DATE),
                         '23: 3-501.17 (A) Leftover soups in the walk-in cooler are not date marked.')
        self.assertEqual(dp._wi_line(WI_COLD),
                         '22: 3-501.16 (A) (2) A container of raw scrambled egg in the prep cooler was '
                         'measured at 44 degrees F.')
        self.assertEqual(dp._wi_line(WI_FLY_STRIP),
                         '38: 6-202.13 (B) (1) Fly strip is observed to be hung over the prep counter across '
                         'from the stove.')
        self.assertEqual(dp._wi_line(''), '')

    def test_a_line_with_no_words_keeps_the_title_unless_it_names_pests(self):
        self.assertEqual(dp._wi_line(WI_SURFACE_BARE),
                         '47: 4-501.11 (A) Food and non-food contact surfaces cleanable, properly designed, '
                         'constructed and used')
        self.assertEqual(dp._wi_line(WI_PEST_BARE), '38: 6-501.111 (C) Food Code 6-501.111(C)')
        self.assertEqual(dp._wi_line(WI_SEWAGE_BARE), '52: 5-402.11 Food Code 5-402.11')

    def test_a_line_without_the_observation_label_is_read_like_west_virginias(self):
        self.assertEqual(dp._wi_line('13: 3-202.15 Dented cans on the shelf. Corrective Actions test: Discard.'),
                         '13: 3-202.15 Dented cans on the shelf.')
        self.assertEqual(dp._wi_line('38: 6-202.15 Corrective Actions test: To prevent the entrance of '
                                     'insects and rodents make appropriate repairs.'),
                         '38: 6-202.15 Food Code 6-202.15')

    def test_the_title_and_the_advice_never_reach_the_text_rule(self):
        for line in (WI_CLUTTER, WI_FLY_STRIP, WI_PEST_BARE, WI_SEWAGE_BARE, WI_COLD):
            shipped = dp._wi_line(line)
            self.assertNotIn('not present', shipped)
            self.assertNotIn('Corrective', shipped)
            self.assertFalse(dp.has_active_pest_or_sewage(shipped), shipped)

    def test_what_the_inspector_wrote_still_does(self):
        self.assertTrue(dp.has_active_pest_or_sewage(dp._wi_line(WI_MICE)))
        self.assertFalse(dp.pest_finding_is_minor(dp._wi_line(WI_MICE)))
        # dead mice in traps: the cap at C, not the F
        self.assertTrue(dp.has_active_pest_or_sewage(dp._wi_line(WI_DEAD_MICE)))
        self.assertTrue(dp.pest_finding_is_minor(dp._wi_line(WI_DEAD_MICE)))

    def test_the_shipped_line_keeps_its_tier(self):
        for line, tier in ((WI_COLD, 'priority'), (WI_DATE, 'priority_foundation'), (WI_WIPE, 'core'),
                           (WI_PEST_BARE, 'priority_foundation'), (WI_CLUTTER, 'core')):
            self.assertEqual(dp._wv_form_tier(dp._wi_line(line)), (tier, 'stated'), line)
        # Wisconsin's own item 58 has no Food Code section
        self.assertEqual(dp._wv_form_tier(dp._wi_line(WI_TOILET)), ('core', 'item'))
        self.assertEqual(dp._wv_form_score([dp._wi_line(x) for x in (WI_COLD, WI_DATE, WI_WIPE)]),
                         100 - 5 - 2 - 1)

    def test_registered_on_the_portal(self):
        self.assertIs(dp.MHD_LINE_REWRITERS['wi-form'], dp._wi_line)


class WashingtonLineTest(unittest.TestCase):
    def test_the_citation_the_rule_and_the_correction_are_cut_off(self):
        self.assertEqual(dp._wa_line(WA_CHICKEN),
                         '21A: three small containers of cooked and cooled chicken found at 45F.')
        self.assertEqual(dp._wa_line(WA_SOAP), '25: Dish soap in squeeze bottle observed without a label.')
        # the observation starts with a number: the citation must not eat it
        self.assertEqual(dp._wa_line(WA_CREAM),
                         '31: 2 Containers of heavy whipping cream stored in dessert fridge found without '
                         'date marking.')
        self.assertEqual(dp._wa_line(WA_CARDS),
                         '02: Lack of records documenting valid Food Worker Cards for employees.')
        self.assertEqual(dp._wa_line(WA_LIME),
                         '05: Upon arrival it was observed food employee cutting a whole lime with bare hands.')
        self.assertEqual(dp._wa_line(''), '')
        self.assertEqual(dp._wa_line('no item number'), 'no item number')

    def test_a_line_with_no_words_ships_its_citation(self):
        self.assertEqual(dp._wa_line(WA_PEST_BARE), '44: WAC 246-215-06550')
        self.assertEqual(dp._wa_line('44: Rule: Pests must be controlled.'), '44:')
        self.assertEqual(dp._wa_line('34: Item #34 [04565]'), '34: WAC 246-215-04565')
        self.assertEqual(dp._wa_line('6: 05270'), '6: WAC 246-215-05270')

    def test_the_other_counties_ways_of_citing(self):
        # Grant, Okanogan and Adams repeat the item before the citation
        self.assertEqual(dp._wa_line('2B: Item #02 WAC 246-215-02120 Two food workers without a valid food '
                                     'worker card.'),
                         '2B: Two food workers without a valid food worker card.')
        self.assertEqual(dp._wa_line('21A: Item #21 WAC 246-215-08350(1,11) Fry sauce was at 42F in the walk '
                                     'in cooler'),
                         '21A: Fry sauce was at 42F in the walk in cooler')
        # Clallam prints the section in brackets, Island County on its own
        self.assertEqual(dp._wa_line('06: Item #06 [06305] Soap was not provided at the handwashing sink in '
                                     'the dishwasher area.'),
                         '06: Soap was not provided at the handwashing sink in the dishwasher area.')
        self.assertEqual(dp._wa_line('17: 03525 At time of inspection observed bacon under heat lamp at 110 F.'),
                         '17: At time of inspection observed bacon under heat lamp at 110 F.')
        # a count at the start of the observation is not a section
        self.assertEqual(dp._wa_line('33: 3 scoops stored in the flour.'), '33: 3 scoops stored in the flour.')
        self.assertEqual(dp._wa_line('33: 12345 is the lot number on the can.'),
                         '33: 12345 is the lot number on the can.')
        for line, tier in (('2B: Item #02 WAC 246-215-02120 No cards.', 'priority'),
                           ('06: Item #06 [06305] No soap.', 'priority'), ('31: 03526 No date marks.', 'core')):
            self.assertEqual(dp._wa_form_tier(dp._wa_line(line)), (tier, 'item'), line)

    def test_the_rule_restated_never_reaches_the_text_rule(self):
        for line in (WA_PEST_RULE, WA_PEST_BARE):
            self.assertFalse(dp.has_active_pest_or_sewage(dp._wa_line(line)), line)
        self.assertEqual(dp._wa_line(WA_PEST_RULE), '44: Back door propped open.')
        self.assertTrue(dp.has_active_pest_or_sewage(dp._wa_line(WA_DROPPINGS)))

    def test_red_items_are_priority_and_blue_ones_core(self):
        for line, tier in ((WA_CHICKEN, 'priority'), (WA_CARDS, 'priority'), (WA_SOAP, 'priority'),
                           ('27: Variance not followed.', 'priority'), ('28: Thawing on the counter.', 'core'),
                           (WA_CREAM, 'core'), (WA_DROPPINGS, 'core')):
            self.assertEqual(dp._wa_form_tier(dp._wa_line(line)), (tier, 'item'), line)
        for text in ('', 'Floor dirty', '99: nothing', '0: nothing'):
            self.assertEqual(dp._wa_form_tier(text), (None, None), text)

    def test_registered_on_the_portal(self):
        self.assertIs(dp.MHD_LINE_REWRITERS['wa-form'], dp._wa_line)
        self.assertIs(dp.MHD_TIER_READERS['wa-form'], dp._wa_form_tier)
        # the district's points are the score: nothing recomputes it
        self.assertNotIn('wa-form', dp.MHD_FORM_SCORERS)


class PointsScaleTest(unittest.TestCase):
    def _risk(self, score):
        row = _search_row('X', score=score, state='WA', city='Pasco', program='Food')
        rec = dp._parse_mhd_record(row, 'bfhd', 'Benton-Franklin WA', 'Kennewick', 'WA',
                                   score_scale='points', metro='')
        return rec['risk_score'], rec.get('original_score')

    def test_points_are_taken_off_100(self):
        self.assertEqual(self._risk(0), (100, 0))
        self.assertEqual(self._risk(15), (85, 15))
        self.assertEqual(self._risk(38), (62, 38))
        self.assertEqual(self._risk(105), (0, 105))

    def test_the_points_are_trusted_through_the_detail_pass(self):
        self.assertIn('points', dp.MHD_TRUSTED_SCORE_SCALES)


class ConfigTest(unittest.TestCase):
    WI = 'wisconsin-datcp'
    WA = 'bfhd'

    def test_shape(self):
        wi, wa = dp.MHD_METRO_JURISDICTIONS[self.WI], dp.MHD_METRO_JURISDICTIONS[self.WA]
        self.assertEqual((wi['state'], wi['score_scale'], wi['tiers'], wi['line_rewrite'], wi['programs'],
                          wi['metro'], wi['clean_share_max']),
                         ('WI', 'none', 'wv-form', 'wi-form', ['Food'], '', 0.9))
        self.assertEqual((wa['state'], wa['score_scale'], wa['tiers'], wa['line_rewrite'], wa['programs'],
                          wa['metro']),
                         ('WA', 'points', 'wa-form', 'wa-form', ['Food'], ''))
        for cfg in (wi, wa):
            self.assertEqual(cfg['group'], 'MHD metros (Thursday)')
        self.assertEqual(dp._mhd_metro_keys(['wisconsin']), [self.WI])
        self.assertEqual(dp._mhd_metro_keys(['tricities']), [self.WA])
        self.assertEqual(dp._mhd_metro_keys(['washingtoncounties']), list(self.WA_COUNTIES))

    WA_COUNTIES = {'grant-county': ('Grant County WA', 'Moses Lake'),
                   'clallam': ('Clallam County WA', 'Port Angeles'),
                   'wa_islandcounty': ('Island County WA', 'Oak Harbor'),
                   'wa-okanogan': ('Okanogan County WA', 'Omak'),
                   'adams-wa': ('Adams County WA', 'Othello'),
                   'wa-wallawalla-county': ('Walla Walla County WA', 'Walla Walla')}

    def test_the_washington_counties_share_one_shape(self):
        import jev_reader as jr
        names = set()
        for key, (name, town) in {**self.WA_COUNTIES, self.WA: ('Benton-Franklin WA', 'Kennewick')}.items():
            cfg = dp.MHD_METRO_JURISDICTIONS[key]
            self.assertEqual((cfg['display_name'], cfg['default_city'], cfg['state'], cfg['score_scale'],
                              cfg['tiers'], cfg['line_rewrite'], cfg['metro'], cfg['group']),
                             (name, town, 'WA', 'points', 'wa-form', 'wa-form', '', 'MHD metros (Thursday)'),
                             key)
            # Okanogan's rows carry no programName
            self.assertEqual(cfg.get('programs'), None if key == 'wa-okanogan' else ['Food'], key)
            self.assertEqual(jr.tier_policy(name + ' Health Dept'), 'fixed', key)
            self.assertEqual(jr.score_policy(name + ' Health Dept', 15), 'official', key)
            names.add(name)
        # Adams County CO is another source
        self.assertNotIn('Adams County', names)
        self.assertEqual(dp.MHD_METRO_JURISDICTIONS['adcogoveh']['display_name'], 'Adams County')

    def test_washington_county_row_filters(self):
        def row(iid, permit, purpose='Routine', program='Food', itype='Food 2022'):
            r = self._row(iid, purpose, permit, program=program, state='WA')
            r['inspectionType'] = itype
            return r
        cases = {
            'grant-county': ([row('A', 'Food Service 3'), row('B', 'Grocery 2'),
                              row('C', 'Food Service 3 with Catering'), row('FU', 'Food Service 1', 'Follow-Up'),
                              row('X1', 'School Central Kitchen (School 2)'), row('X2', 'Push Cart Food 1'),
                              row('X3', 'Mobile 3'),
                              row('X4', 'Annual Pool/Spa', program='Recreational Water', itype='Pool')],
                             ['A', 'B', 'C', 'FU', 'X1']),     # a school kitchen ships since 2026-12-09
            'clallam': ([row('A', 'FSE Risk Category 3 50+ Seats'), row('RE', 'FSE Risk Category 1', 'Reinspection'),
                         row('X1', 'FSE Satellite School Kitchen'), row('X2', 'FSE Catering Add-On'),
                         row('X3', 'Donated Food Distributing Organization')], ['A', 'RE', 'X1']),
            'wa-okanogan': ([row('A', 'Restaurant', program=''), row('B', 'Caterer & Restaurant', program=''),
                             row('X1', 'Institution ', program=''), row('X2', 'Mobile High', program=''),
                             row('X3', 'Restaurant', program='', itype='Pool Inspection')], ['A', 'B']),
            'adams-wa': ([row('A', 'CATEGORY 3'), row('B', 'GROCERY W/ DELI'), row('X1', 'SCHOOL KITCHEN'),
                          row('X2', 'SENIOR CENTER'), row('X3', 'MOBILE FOOD UNIT'),
                          row('X4', 'CATEGORY 3', 'Pre-Operational')], ['A', 'B', 'X1', 'X2']),
            # the county's one restaurant permit type names everything it covers
            'wa-wallawalla-county': ([row('A', 'Restaurants, Bars, Taverns, Wineries, Coffee Shops, Transient '
                                                'Accommodations, Temporary Events'),
                                      row('X1', 'Institutional Kitchen'),
                                      row('X2', 'Satellite Kitchen (Service Only)'),
                                      row('X3', 'Temporary Food Booth')], ['A']),
        }
        for key, (rows, kept) in cases.items():
            cfg = dp.MHD_METRO_JURISDICTIONS[key]
            progs = {p.lower() for p in cfg.get('programs') or ()}
            allow = {p.lower() for p in cfg['purpose_allow']}
            got = [r['inspectionID'] for r in rows
                   if not dp._mhd_row_rejection(r, progs, (), dp._mhd_exclude_patterns(cfg), (), allow)]
            self.assertEqual(got, kept, key)
        self.assertEqual(sorted(dp._mhd_metro_groups([self.WA, self.WI])['MHD metros (Thursday)']),
                         [self.WA, self.WI])

    def test_they_run_on_thursday(self):
        with open(os.path.join(os.path.dirname(__file__), '..', '.github', 'workflows',
                               'refresh-data.yml'), encoding='utf-8') as f:
            wf = f.read()
        thursday = re.search(r'THURSDAY="([^"]+)"', wf).group(1).split()
        self.assertIn('wisconsin', thursday)
        self.assertIn('tricities', thursday)
        self.assertIn('washingtoncounties', thursday)
        for line in wf.splitlines():
            if line.strip().startswith(('SUNDAY=', 'MIDWEEK=')):
                self.assertNotIn('wisconsin', line.split())
                self.assertNotIn('tricities', line.split())

    def _kept(self, key, rows):
        cfg = dp.MHD_METRO_JURISDICTIONS[key]
        progs = {p.lower() for p in cfg['programs']}
        allow = {p.lower() for p in cfg['purpose_allow']}
        return [r['inspectionID'] for r in rows
                if not dp._mhd_row_rejection(r, progs, (), dp._mhd_exclude_patterns(cfg), (), allow)]

    @staticmethod
    def _row(iid, purpose='Routine', permit='', program='Food', state='WI'):
        r = _search_row(iid, program=program, purpose=purpose, state=state, score=0)
        r['permitType'] = permit
        return r

    def test_wisconsin_row_filters(self):
        row = self._row
        rows = [
            row('MEALS', permit='Retail Food - Serving Meals, Complex'),
            row('DELI', permit='Retail Food - Not Serving Meals, Simple TCS'),
            row('RE', 'Re-Inspection', 'Retail Food - Serving Meals, Moderate'),
            row('RE2', 'Second Re-Inspection', 'Retail Food - Serving Meals, Moderate'),
            row('FU', 'Follow-Up', 'Retail Food - Serving Meals, Simple'),
            row('SPELLED', permit='Retail Food - Serving Meals, Moderate', state='Wisconsin'),
            # not an inspection of an operating kitchen
            row('PRE', 'Pre-Inspection', 'Retail Food - Serving Meals, Complex'),
            row('PREFU', 'Pre-Inspection Follow-Up', 'Retail Food - Serving Meals, Complex'),
            row('ADMIN', 'Administrative Follow-Up', 'Retail Food - Serving Meals, Complex'),
            # school kitchens: ship since 2026-12-09, tagged
            row('SCHOOL', permit='DPI School, Production'),
            row('SCHOOL2', permit='Retail Food - Serving Meals, Complex (DPI School)'),
            # not a restaurant
            row('PACKAGED', permit='Retail Food - Not Serving Meals, Prepackaged'),
            row('MICRO', permit='Micro Market - One Micro Market in a Building'),
            row('TRUCK', permit='Mobile Retail - Serving Meals, Moderate'),
            row('BASE', permit='Mobile Base - Serving Meals, Simple'),
            row('TENT', permit='Transient Retail Food - TCS'),
            row('BNB', permit='Bed and Breakfast'),
            # a licence holder's out-of-state mailing address
            row('ILLINOIS', permit='Retail Food - Serving Meals, Complex', state='IL'),
            # other programs on the same slug
            row('HOTEL', program='Lodging'), row('POOL', program='Recreational Water'),
            row('CAMP', permit='Campground 1-25 Sites', program='Campground'),
            row('UNIT', permit='Mobile Retail - Serving Meals, Moderate', program='Mobile / Transient Unit'),
        ]
        self.assertEqual(self._kept(self.WI, rows),
                         ['MEALS', 'DELI', 'RE', 'RE2', 'FU', 'SPELLED', 'SCHOOL', 'SCHOOL2'])

    def test_benton_franklin_row_filters(self):
        def row(iid, purpose='Routine', permit='Food Service'):
            return self._row(iid, purpose, permit, state='WA')
        rows = [
            row('ROUTINE'), row('FU', 'Follow-up'), row('GROCERY', permit='Grocery Store'),
            row('PREOP', 'Pre-Operational'),
            row('SCHOOL', permit='School Kitchen'), row('SATELLITE', permit='Satellite School'),
            row('TRUCK', permit='Mobile Unit'), row('COMMISSARY', permit='Commissary Kitchen'),
            row('COMMISSARY2', permit='Commissary Use '), row('CATERER', permit='Caterer'),
            row('VEND', permit='Vending Machine/Micro Market w/ TCS food'),
        ]
        # school kitchens ship since 2026-12-09
        self.assertEqual(self._kept(self.WA, rows), ['ROUTINE', 'FU', 'GROCERY', 'SCHOOL', 'SATELLITE'])

    def test_the_reader_never_moves_a_tier(self):
        import jev_reader as jr
        self.assertEqual(jr.tier_policy('Wisconsin DATCP Health Dept'), 'fixed')
        self.assertEqual(jr.score_policy('Wisconsin DATCP Health Dept'), 'source_tiers')
        self.assertEqual(jr.tier_policy('Benton-Franklin WA Health Dept'), 'fixed')
        # the district's own points: never a score computed from tiers
        self.assertEqual(jr.score_policy('Benton-Franklin WA Health Dept', 38), 'official')
        self.assertEqual(jr.score_policy('Benton-Franklin WA Health Dept', 0), 'official')


class FetchTest(unittest.TestCase):
    """One day of each tenant through the real jurisdiction reader and the
    real detail scorer; only the HTTP calls are replaced."""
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

    def test_a_day_of_wisconsin(self):
        rows = []
        for iid, purpose, permit, city, state in (
                ('A', 'Routine', 'Retail Food - Serving Meals, Complex', 'Sturgeon Bay', 'WI'),
                ('MICE', 'Re-Inspection', 'Retail Food - Serving Meals, Moderate', 'Portage', 'Wisconsin'),
                ('CLEAN', 'Routine', 'Retail Food - Not Serving Meals, Simple TCS', 'Shawano', 'WI'),
                ('SCHOOL', 'Routine', 'DPI School, Production', 'Portage', 'WI'),
                ('PRE', 'Pre-Inspection', 'Retail Food - Serving Meals, Complex', 'Portage', 'WI')):
            r = _search_row(iid, name=f'Supper Club {iid}', addr=f'{len(rows) + 1} Main St', city=city,
                            program='Food', purpose=purpose, state=state,
                            date='2026-11-17T00:00:00.000Z', score=0)
            r['permitType'] = permit
            rows.append(r)
        recs = self._fetch('wisconsin-datcp', rows,
                           {'A': [WI_COLD, WI_DATE, WI_WIPE, WI_CLUTTER, WI_FLY_STRIP], 'MICE': [WI_MICE],
                            'CLEAN': [], 'SCHOOL': [WI_WIPE]})
        self.assertEqual(sorted(recs), ['A', 'CLEAN', 'MICE', 'SCHOOL'])
        self.assertEqual(dp.record_facility_kind(recs['SCHOOL']), 'school')
        a = recs['A']
        self.assertEqual(a['risk_score'], 100 - 5 - 2 - 1 - 1)        # items 22, 23, 41 and 38 (once)
        self.assertEqual([v[1] for v in a['violations']],
                         ['priority', 'priority_foundation', 'core', 'core', 'core'])
        texts = [v[2] for v in a['violations']]
        self.assertFalse(any('Corrective' in t or 'not present' in t for t in texts))
        self.assertEqual(texts[1], '23: 3-501.17 (A) Leftover soups in the walk-in cooler are not date marked.')
        self.assertFalse(dp.has_active_pest_or_sewage('|||'.join(texts)))
        self.assertEqual((a['city'], a['state'], a['metro'], a['source']),
                         ('Sturgeon Bay', 'WI', '', 'Wisconsin DATCP Health Dept'))
        self.assertIsNone(a.get('original_score'))
        self.assertEqual(recs['CLEAN']['risk_score'], 100)
        self.assertEqual(recs['MICE']['state'], 'WI')                 # 'Wisconsin' on the row
        self.assertTrue(dp.has_active_pest_or_sewage(recs['MICE']['violations'][0][2]))

    def test_a_day_of_benton_franklin(self):
        rows = []
        for iid, purpose, permit, score in (
                ('A', 'Routine', 'Food Service', 38), ('CLEAN', 'Routine', 'Grocery Store', 0),
                ('FU', 'Follow-up', 'Food Service', 5), ('TRUCK', 'Routine', 'Mobile Unit', 10),
                ('PREOP', 'Pre-Operational', 'Food Service', 0)):
            r = _search_row(iid, name=f'Cafe {iid}', addr=f'{len(rows) + 1} Clearwater Ave', city='Kennewick',
                            program='Food', purpose=purpose, state='WA',
                            date='2026-11-17T00:00:00.000Z', score=score)
            r['permitType'] = permit
            rows.append(r)
        recs = self._fetch('bfhd', rows, {'A': [WA_LIME, WA_CHICKEN, WA_CREAM, WA_PEST_RULE],
                                           'CLEAN': [], 'FU': [WA_CARDS]})
        self.assertEqual(sorted(recs), ['A', 'CLEAN', 'FU'])
        a = recs['A']
        # the district's points, whatever the lines add up to
        self.assertEqual((a['risk_score'], a['original_score']), (62, 38))
        self.assertEqual([v[1] for v in a['violations']], ['priority', 'priority', 'core', 'core'])
        texts = [v[2] for v in a['violations']]
        self.assertFalse(any('WAC' in t or 'Rule:' in t or 'Corrective' in t for t in texts))
        self.assertEqual(texts[3], '44: Back door propped open.')
        self.assertFalse(dp.has_active_pest_or_sewage('|||'.join(texts)))
        self.assertEqual((a['city'], a['state'], a['metro'], a['source']),
                         ('Kennewick', 'WA', '', 'Benton-Franklin WA Health Dept'))
        # 0 points is a clean visit here, not "not scored"
        self.assertEqual((recs['CLEAN']['risk_score'], recs['CLEAN']['original_score']), (100, 0))
        self.assertEqual(recs['FU']['risk_score'], 95)


if __name__ == '__main__':
    unittest.main()
