"""Four more MyHealthDepartment tenants on the Thursday run: Yavapai County
AZ and DeKalb County IL (West Virginia's form, no score; DeKalb prints its
own tier after each citation) and Johnson and Christian counties MO (each
county's own 0-100 score, routine visits only)."""
import os
import re
import sys
import unittest
from unittest import mock

sys.path.insert(0, os.path.join(os.path.dirname(__file__), '..'))
sys.path.insert(0, os.path.dirname(__file__))
import dinescores_pipeline as dp  # noqa: E402
from test_mhd_buckets import FakeSearch, _run, _row as _search_row  # noqa: E402

YAV, DEK, JOH, CHR = 'az_yavapai', 'dkchd', 'johnsoncounty', 'christian'

# Lines as the portals print them (sampled 2026-11-30).
Y_CARDS = ('02: YCHC (1-6-102) Insufficient number of food worker certificates. 15 food worker certificates '
           'out of 24 employees. Corrective Actions: Each food worker is required to obtain a YCCHS approved '
           'food worker certificate.')
Y_COLD = ('22: 3-501.16 (A)(2),(B) Dressing in downstairs 2-door salad prep being cold held at 46-52°F. '
          'Corrective Actions: Maintain time/temperature control for safety foods (TCS) at 41°F or less.')
Y_LOG = ('29: YCHC (1-4-102) No current food / refrigeration temperature log available for October. '
         'Corrective Actions: Maintain a daily temperature log to demonstrate active implementation of food '
         'safety procedures.')
Y_HOOD = ('49: 4-602.13 Observed grease build-up on the cook-line hood filters. Corrective Actions: Clean the '
          'non-food contact surfaces of equipment on a frequent basis to prevent accumulation of soil residues.')
Y_EGGS = ('15: 3-302.11 (A)(1)(a-c)(A)(2) Raw shelled eggs being cold held in right 3 door prep unit above soy '
          'bean pods. Corrective Actions: Separate raw animal foods from ready-to-eat foods and produce during '
          'storage, preparation, holding and display. Staff relocated raw shelled eggs.')

D_DATE = '23: 3-501.17 A (Pf) Food Product is not date marked. Corrective Actions: Date mark food in RIC.'
D_ICE = '16: 4-602.11 E (C) Ice machine is dirty. Corrective Actions: Clean ice machine.'
D_THAW = '16: 4-601.11 A (Pf) Thawing meat in 3 compartment sink. Corrective Actions: MUST use food prep sink'
D_RAW = ('15: 3-302.11 A (2) (P) observed raw meat in container stored on ground. Corrective Actions: Have '
         'food products 6 inches off the ground')
D_LEAK = '51: 5-205.15 P Leakage from temperature control lever. Corrective Actions: Fix leakage.'
D_CFPM = ('2: 2-102.12 Establishment does not employ a Certified Food Protection Manager Corrective Actions: '
          'Obtain a CFPM within 90 days.')
D_NO_SECTION = '49: Ice machine lid is dirty or moldy. Corrective Actions: Clean ice machine.'
D_SHELF = ('49: 4-601.11 (C) Underneath dry storage shelving of coffee stations is dirty and attracting '
           'insects. Corrective Actions: Clean.')
D_HEALTH = ('3: 2-103.11 O (Pf) Employee health policy not updated for the year. Corrective Actions: Update '
            'employee health policy for each employee.')

J_FAN = '45: Fan guards in reach-in cooler by hand sink were observed with dust accumulation.'
J_DOOR = ('51: The screen on the back window was partially detached, and the window was observed open, '
          'allowing potential entry of insects and pests.')
J_RAID = ('26: Chemicals such as cleaning products, a can of Raid, and butane were observed being stored with '
          'food items located in the kitchen.')
J_MOUSE = ('34: Mouse droppings were observed in cabinet storing styrofoam cups. 11/05/26- cabinets were '
           'observed cleaned out with no new signs of rodent droppings.')
C_RACKS = '54: 4-602.13 Storage racks in walk in cooler observed with dust build up'
C_DAYLIGHT = '84: 6-202.15 Day light observed under the back exit door. must be sealed completely to prevent pest entry'
C_SANI = '21: 4-703.11 Sanitizer in dishwasher washer observed at 0ppm. work order will be placed per manager.'
C_RODENT = "36: 6-501.111 Rodent droppings observed in corner of dry storage room across women's restroom"


def _workflow():
    with open(os.path.join(os.path.dirname(__file__), '..', '.github', 'workflows', 'refresh-data.yml'),
              encoding='utf-8') as f:
        return f.read()


class YavapaiLineTest(unittest.TestCase):
    def test_the_standard_advice_and_what_staff_did_are_cut(self):
        self.assertEqual(dp._wv_line(Y_HOOD), '49: 4-602.13 Observed grease build-up on the cook-line hood filters.')
        self.assertTrue(dp._wv_line(Y_EGGS).endswith('above soy bean pods.'))
        self.assertEqual(dp._wv_line(Y_CARDS),
                         '02: YCHC (1-6-102) Insufficient number of food worker certificates. 15 food worker '
                         'certificates out of 24 employees.')

    def test_the_countys_own_code_takes_the_form_items_tier(self):
        self.assertEqual(dp._wv_form_tier(dp._wv_line(Y_CARDS)), ('core', 'item'))
        self.assertEqual(dp._wv_form_tier(dp._wv_line(Y_LOG)), ('priority_foundation', 'item'))
        self.assertEqual(dp._wv_form_tier(dp._wv_line(Y_COLD)), ('priority', 'stated'))
        self.assertEqual(dp._wv_form_tier(dp._wv_line(Y_HOOD)), ('core', 'stated'))
        self.assertEqual(dp._wv_form_tier(dp._wv_line(Y_EGGS))[0], 'priority')


class DeKalbTierTest(unittest.TestCase):
    def test_the_countys_printed_tier_wins(self):
        for line, tier in ((D_DATE, 'priority_foundation'), (D_RAW, 'priority'), (D_HEALTH, 'priority_foundation'),
                           (D_SHELF, 'core'),
                           # the Food Code table and the form item would both say otherwise
                           (D_ICE, 'core'), (D_THAW, 'priority_foundation'), (D_LEAK, 'priority')):
            self.assertEqual(dp._il_form_tier(dp._wv_line(line)), (tier, 'stated'), line)
        self.assertEqual(dp._wv_form_tier(dp._wv_line(D_ICE))[0], 'priority')
        self.assertEqual(dp._wv_form_tier(dp._wv_line(D_LEAK))[0], 'core')

    def test_a_line_without_one_is_read_like_west_virginias(self):
        self.assertEqual(dp._il_form_tier(dp._wv_line(D_CFPM)), dp._wv_form_tier(dp._wv_line(D_CFPM)))
        self.assertEqual(dp._il_form_tier(dp._wv_line(D_NO_SECTION)), ('core', 'item'))
        # a bare letter is a paragraph unless it is P or Pf
        self.assertEqual(dp._il_form_tier('22: 3-501.16 C Cold food at 50F'),
                         dp._wv_form_tier('22: 3-501.16 C Cold food at 50F'))
        self.assertEqual(dp._il_form_tier('2: 2-102.12 A staff member has completed class'),
                         dp._wv_form_tier('2: 2-102.12 A staff member has completed class'))
        for text in ('', 'Floor dirty', None):
            self.assertEqual(dp._il_form_tier(text), (None, None), text)

    def test_each_item_counts_once_at_its_most_severe_line(self):
        lines = [dp._wv_line(x) for x in (D_ICE, D_THAW, D_DATE, D_SHELF, D_NO_SECTION)]
        # item 16: Pf (not C + Pf), item 23: Pf, item 49: C once
        self.assertEqual(dp._il_form_score(lines), 100 - 2 - 2 - 1)
        self.assertIsNone(dp._il_form_score([]))

    def test_registered_on_the_portal(self):
        self.assertIs(dp.MHD_TIER_READERS['il-form'], dp._il_form_tier)
        self.assertIs(dp.MHD_FORM_SCORERS['il-form'], dp._il_form_score)

    def test_dirt_that_attracts_insects_is_not_a_pest_finding(self):
        self.assertFalse(dp.has_active_pest_or_sewage(dp._wv_line(D_SHELF)))


class MissouriLineTest(unittest.TestCase):
    def test_gaps_and_a_can_of_spray_are_not_pest_findings(self):
        for line in (J_FAN, J_DOOR, J_RAID, C_RACKS, C_DAYLIGHT, C_SANI):
            self.assertFalse(dp.has_active_pest_or_sewage(line), line)

    def test_droppings_are(self):
        self.assertTrue(dp.has_active_pest_or_sewage(J_MOUSE))
        self.assertTrue(dp.has_active_pest_or_sewage(C_RODENT))


class ConfigTest(unittest.TestCase):
    def test_shapes(self):
        cfg = dp.MHD_METRO_JURISDICTIONS
        self.assertEqual([(cfg[k]['state'], cfg[k]['score_scale'], cfg[k].get('tiers'), cfg[k].get('line_rewrite'),
                           cfg[k]['metro'], cfg[k]['group'], cfg[k].get('clean_share_max'))
                          for k in (YAV, DEK, JOH, CHR)],
                         [('AZ', 'none', 'wv-form', 'wv-form', '', 'MHD metros (Thursday)', 0.9),
                          ('IL', 'none', 'il-form', 'wv-form', '', 'MHD metros (Thursday)', 0.9),
                          ('MO', '100', None, None, '', 'MHD metros (Thursday)', None),
                          ('MO', '100', None, None, '', 'MHD metros (Thursday)', None)])
        self.assertEqual(dp._mhd_metro_keys(['yavapai', 'dekalbil', 'johnsoncountymo', 'christiancountymo']),
                         [YAV, DEK, JOH, CHR])
        # the display names do not collide with another state's county
        self.assertEqual([cfg[k]['display_name'] for k in (YAV, DEK, JOH, CHR)],
                         ['Yavapai County', 'DeKalb County IL', 'Johnson County MO', 'Christian County MO'])
        group = dp._mhd_metro_groups([YAV, DEK, JOH, CHR])['MHD metros (Thursday)']
        self.assertEqual(sorted(group), sorted([YAV, DEK, JOH, CHR]))

    def test_they_run_on_thursday(self):
        wf = _workflow()
        thursday = re.search(r'THURSDAY="([^"]+)"', wf).group(1).split()
        for slug in ('yavapai', 'dekalbil', 'johnsoncountymo', 'christiancountymo'):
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
    def _row(iid, permit, purpose='Routine', program='Food', state='MO', itype='Food Inspection',
             name='Corner Grill', city='Somewhere'):
        r = _search_row(iid, name=name, city=city, program=program, purpose=purpose, state=state)
        r['permitType'], r['inspectionType'] = permit, itype
        return r

    def test_yavapai_row_filters(self):
        row = lambda iid, permit, **kw: self._row(iid, permit, state='AZ', itype='', **kw)   # noqa: E731
        rows = [row('SMALL', 'Eating-Sml (0-30)'), row('TYPE3', 'Eating-Med (31-100) Type 3'),
                row('RETAIL', 'Retail/Deli Food'), row('MEAT', 'Meat Market'), row('BAR', 'Drinking'),
                row('BAKERY', 'Bakery'), row('RECHECK', 'Eating-Lrg (100+)', purpose='Re-inspection'),
                row('AGAIN', 'Other Food', purpose='Repeat Re-inspection'),
                # not a restaurant
                row('HOSPITAL', 'Health Care Facility (food)'), row('TRUCK', 'Mobile Food Unit'),
                row('COMMISSARY', 'Commissary'), row('NONPROFIT', 'Non-Profit Public Health Inst.'),
                row('SCHOOL', 'School Food'), row('DAYCARE', 'Day Care Food'), row('CATERER', 'Food Caterer'),
                row('PLANT', 'Food Processor'),
                # other programs on the slug
                row('POOL', 'Pool-Annual Semi-Public', program='Recreational Water'),
                row('GROUNDS', 'School Grounds-Small', program='School'),
                row('COMPLAINT', 'Eating-Sml (0-30)', purpose='Complaint')]
        self.assertEqual(self._kept(YAV, rows),
                         ['SMALL', 'TYPE3', 'RETAIL', 'MEAT', 'BAR', 'BAKERY', 'RECHECK', 'AGAIN',
                          'HOSPITAL', 'SCHOOL', 'DAYCARE'])     # institutional kitchens ship since 2026-12-09

    def test_dekalb_row_filters(self):
        row = lambda iid, permit, **kw: self._row(iid, permit, state='IL',   # noqa: E731
                                                  itype='Food Establishment Inspection Report', **kw)
        rows = [row('B', 'Class B No Catering'), row('C', 'Class C'), row('HALF', 'Class D 50% Fee'),
                row('GROCERY', 'Multiple Department'), row('FOLLOW', 'Class C', purpose='Follow-Up'),
                row('PIZZA', 'Class B w/Catering', name='Old School Pizza'),
                row('CHURCHS', 'Class B No Catering', name="Church's Chicken"),
                # by permit type
                row('PANTRY', 'Food Pantry'), row('STAND', 'Seasonal/ Mobile with Food Preparation'),
                row('VENDING', 'Vending Machine'), row('SHARED', 'Shared Kitchen - Owner/Operator - 50%'),
                # a truck has no town
                row('TRUCK', 'Class B No Catering', city='Mobile Truck'),
                # the classes say nothing about who runs the kitchen
                row('SCHOOL', 'Class C', name='Sycamore Middle School'),
                row('CHURCH', 'Class B No Catering', name='First Lutheran Church'),
                row('DAYCARE', 'Class B No Catering', name='Little Sprouts Day Care'),
                row('NURSING', 'Class C', name='Oak Crest Nursing Home'),
                row('COMPLAINT', 'Class C', purpose='Complaint')]
        # a school, day care or nursing home kitchen ships since 2026-12-09; a church's does not
        self.assertEqual(self._kept(DEK, rows), ['B', 'C', 'HALF', 'GROCERY', 'FOLLOW', 'PIZZA', 'CHURCHS',
                                                 'SCHOOL', 'DAYCARE', 'NURSING'])

    def test_johnson_row_filters(self):
        row = self._row
        rows = [row('HIGH', 'High Risk Priority'), row('MEDIUM', 'Medium Risk Priority'),
                row('LOW', 'Low Risk Priority'),
                # the follow-up reprints the routine visit's lines and score
                row('FOLLOW', 'High Risk Priority', purpose='Follow-Up'),
                row('SCHOOL', 'School'), row('EVENT', 'Temporary Food Permit For- Profit Annual',
                                             itype='Temporary Food Inspection'),
                row('EVENT2', 'Temporary Food Permit For- Profit Annual'),
                row('FUNDRAISER', 'Not-for-profit and/or fundraiser'),
                # a licence holder's mailing address in Kansas
                row('KANSAS', 'Medium Risk Priority', state='KS')]
        self.assertEqual(self._kept(JOH, rows), ['HIGH', 'MEDIUM', 'LOW', 'SCHOOL'])   # since 2026-12-09

    def test_christian_row_filters(self):
        row = lambda iid, permit, **kw: self._row(iid, permit, **{'itype': 'Food Inspection Report', **kw})  # noqa: E731
        rows = [row('HIGH', 'Food Service/Restaurant (high)'), row('MED', 'Food Service/Restaurant (med)'),
                row('STORE', 'Retail/Convenience-High'),
                row('SPELLED', 'Food Service/Restaurant (high)', state='Missouri'),
                # a reinspection carries no score
                row('RECHECK', 'Food Service/Restaurant (high)', purpose='Reinspection'),
                row('SCHOOL', 'School'),
                row('SEASONAL', 'Seasonal Food License', program='Seasonal Food',
                    itype='Seasonal or Temporary Food Inspection'),
                row('SEASONAL2', 'Seasonal Food License'),
                row('ELSEWHERE', 'Food Service/Restaurant (high)', state='AR')]
        self.assertEqual(self._kept(CHR, rows), ['HIGH', 'MED', 'STORE', 'SPELLED', 'SCHOOL'])  # since 2026-12-09

    def test_the_reader_never_moves_a_form_tier_or_an_official_score(self):
        import jev_reader as jr
        for name in ('Yavapai County Health Dept', 'DeKalb County IL Health Dept'):
            self.assertEqual(jr.tier_policy(name), 'fixed')
            self.assertEqual(jr.score_policy(name, None), 'source_tiers')
        for name in ('Johnson County MO Health Dept', 'Christian County MO Health Dept'):
            self.assertEqual(jr.score_policy(name, 85), 'official')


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
    def _row(iid, permit, purpose, score, city, state, itype, name=None):
        r = _search_row(iid, name=name or f'Grill {iid}', addr=f'{len(iid)} Main St', city=city,
                        program='Food', purpose=purpose, state=state,
                        date='2026-11-17T00:00:00.000Z', score=score)
        r['permitType'], r['inspectionType'] = permit, itype
        return r

    def test_a_day_of_yavapai(self):
        row = lambda *a: self._row(*a, 'AZ', '')   # noqa: E731
        rows = [row('A', 'Eating-Med (31-100) Type 3', 'Routine', 0, 'PRESCOTT'),
                row('CLEAN', 'Eating-Sml (0-30)', 'Routine', 0, 'VOC'),
                row('RECHECK', 'Eating-Sml (0-30) Type 3', 'Re-inspection', 0, 'Chino Valley'),
                row('TRUCK', 'Mobile Food Unit', 'Routine', 0, 'Prescott')]
        recs = self._fetch(YAV, rows, {'A': [Y_CARDS, Y_COLD, Y_LOG, Y_HOOD], 'CLEAN': [], 'RECHECK': [Y_CARDS]})
        self.assertEqual(sorted(recs), ['A', 'CLEAN', 'RECHECK'])
        a = recs['A']
        self.assertEqual([v[1] for v in a['violations']], ['core', 'priority', 'priority_foundation', 'core'])
        self.assertEqual((a['risk_score'], a['original_score']), (100 - 1 - 5 - 2 - 1, None))
        self.assertFalse(any('Corrective' in v[2] for v in a['violations']))
        self.assertEqual((a['city'], a['state'], a['metro'], a['source']),
                         ('Prescott', 'AZ', '', 'Yavapai County Health Dept'))
        self.assertEqual(recs['CLEAN']['city'], 'Village of Oak Creek')
        self.assertEqual(recs['RECHECK']['risk_score'], 99)

    def test_a_day_of_dekalb(self):
        row = lambda *a, **kw: self._row(*a, 'IL', 'Food Establishment Inspection Report', **kw)   # noqa: E731
        rows = [row('A', 'Class B No Catering', 'Routine', None, 'DEKALB'),
                row('FOLLOW', 'Class C', 'Follow-Up', 0, 'Sycamore'),
                row('SCHOOL', 'Class C', 'Routine', None, 'Genoa', name='Genoa Elementary School'),
                row('TRUCK', 'Class B No Catering', 'Routine', None, 'Mobile Truck')]
        recs = self._fetch(DEK, rows, {'A': [D_RAW, D_ICE, D_THAW, D_DATE, D_LEAK, D_CFPM], 'FOLLOW': [D_CFPM],
                                       'SCHOOL': [D_CFPM]})
        # the school kitchen ships since 2026-12-09, tagged
        self.assertEqual(sorted(recs), ['A', 'FOLLOW', 'SCHOOL'])
        self.assertEqual(dp.record_facility_kind(recs['SCHOOL']), 'school')
        a = recs['A']
        self.assertEqual([v[1] for v in a['violations']],
                         ['priority', 'core', 'priority_foundation', 'priority_foundation', 'priority', 'core'])
        # items 15 (P), 16 (once, Pf), 23 (Pf), 51 (P), 2 (C)
        self.assertEqual(a['risk_score'], 100 - 5 - 2 - 2 - 5 - 1)
        self.assertEqual((a['city'], a['state'], a['source']), ('DeKalb', 'IL', 'DeKalb County IL Health Dept'))
        self.assertTrue(all('Corrective' not in v[2] for v in a['violations']))
        self.assertEqual(recs['FOLLOW']['risk_score'], 99)

    def test_a_day_of_johnson_county(self):
        row = lambda *a: self._row(*a, 'MO', 'Food Inspection')   # noqa: E731
        rows = [row('A', 'High Risk Priority', 'Routine', 65, 'WARRENSBURG'),
                row('CLEAN', 'Low Risk Priority', 'Routine', 100, 'Knob'),
                row('FOLLOW', 'High Risk Priority', 'Follow-Up', 65, 'Warrensburg'),
                row('SCHOOL', 'School', 'Routine', 98, 'Holden')]
        recs = self._fetch(JOH, rows, {'A': [J_FAN, J_DOOR, J_RAID], 'CLEAN': [], 'SCHOOL': [J_FAN]})
        # the school ships since 2026-12-09 on the county's score, tagged by its permit type
        self.assertEqual(sorted(recs), ['A', 'CLEAN', 'SCHOOL'])
        self.assertEqual((recs['SCHOOL']['risk_score'], dp.record_facility_kind(recs['SCHOOL'])), (98, 'school'))
        a = recs['A']
        # the county's score, whatever the lines add up to
        self.assertEqual((a['risk_score'], a['original_score']), (65, 65))
        self.assertEqual([v[2] for v in a['violations']], [J_FAN, J_DOOR, J_RAID])
        self.assertEqual((a['city'], a['source']), ('Warrensburg', 'Johnson County MO Health Dept'))
        self.assertEqual((recs['CLEAN']['city'], recs['CLEAN']['risk_score']), ('Knob Noster', 100))

    def test_a_day_of_christian_county(self):
        row = lambda *a: self._row(*a, 'Food Inspection Report')   # noqa: E731
        rows = [row('A', 'Food Service/Restaurant (high)', 'Routine', 81, 'NIXA', 'MO'),
                row('SPELLED', 'Food Service/Restaurant (med)', 'Routine', 99, 'Ozark', 'Missouri'),
                # a 0 here is "not scored": graded from its lines, left out when it has none
                row('ZERO', 'Food Service/Restaurant (high)', 'Routine', 0, 'Ozark', 'MO'),
                row('EMPTYZERO', 'Retail/Convenience-High', 'Routine', 0, 'Sparta', 'MO'),
                row('RECHECK', 'Food Service/Restaurant (high)', 'Reinspection', None, 'Nixa', 'MO')]
        recs = self._fetch(CHR, rows, {'A': [C_SANI, C_RACKS, C_DAYLIGHT], 'SPELLED': [C_RACKS],
                                       'ZERO': [C_RACKS, C_DAYLIGHT], 'EMPTYZERO': []})
        self.assertEqual(sorted(recs), ['A', 'SPELLED', 'ZERO'])
        self.assertEqual((recs['A']['risk_score'], recs['A']['original_score']), (81, 81))
        self.assertEqual((recs['SPELLED']['state'], recs['SPELLED']['risk_score']), ('MO', 99))
        self.assertEqual((recs['A']['city'], recs['A']['source']), ('Nixa', 'Christian County MO Health Dept'))
        zero = recs['ZERO']
        self.assertIsNone(zero['original_score'])
        self.assertGreaterEqual(zero['risk_score'], 90)


if __name__ == '__main__':
    unittest.main()
