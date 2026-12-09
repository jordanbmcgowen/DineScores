"""Four more MyHealthDepartment tenants on the Thursday run: Jackson County
IL (lines by form item), McDonough / Henderson and Bureau / Putnam /
Marshall counties IL (the county's printed tier, like DeKalb) and Somerset
County NJ (the county's own 0-100 score and no lines)."""
import os
import re
import sys
import unittest
from unittest import mock

sys.path.insert(0, os.path.join(os.path.dirname(__file__), '..'))
sys.path.insert(0, os.path.dirname(__file__))
import dinescores_pipeline as dp  # noqa: E402
from test_mhd_buckets import FakeSearch, _run, _row as _search_row  # noqa: E402

JAC, MCD, BUR, SOM = 'il-jackson', 'il-msh-county', 'bureau-putnam-marshall', 'scdoh'

# Lines as the portals print them (sampled 2026-11-30).
J_SINK = '10: sharp knife in hand wash sink.'
J_PORK = '22: In walk in, pan of raw pork cutlets at 51F. Keep TCS foods at <41F'
J_PASTA = '22: In micro mart fridge, pasta @44F, cheese stick @44.9F. Keep TCS products at <41F'
J_DATE = '23: In walk in, pan of cooked baked potatoes with use by date 10/27.'
J_LABEL = '37: Desserts in reach in cooler in the self serve area without proper retail labels.'
J_BLEACH = '28: Bleach at >200ppm at bar sink. Bleach >100 ppm is a toxic substance.'
J_HOSE = ('51: In back room when checking the refrigerators/freezer, there are two fresh water lines that are '
          'connected directly to chemical hoses and also connected to a y splitter')
J_FAUCET = '51: Faucet at the bar hand sink drips.'

M_SANI = '16: 4-501.114 (P) Sanitizer bottles used for service are not registering a ppm.'
M_ICE = '16: 4-602.11 E (C) Ice chute has mold.'
M_SLICER = '16: 4-602.11 C & D (P) Meat slicer has an accumulation of dried food on it.'
M_FLOOR = '55: 6-501.12 (C) Grease is starting to pool on the floor behind the fryers.'
M_FANS = '55: 6-501.12 (C) Dust is beginning to accumulate on the fan guards in the walk-in cooler.'
M_FLIES = '38: 6-501.111 (C) (Pf) Flies have collected by the drain by the syrup station.'
M_DRAIN = ('55: 6-501.12 (C) Drain from the soda machine going into the floor has a large amount of sugar '
           'build-up and is starting to attract pests.')
M_CFM = '2: 2-102.12 ***750.540 REQUIREMENT***Establishment employs an insufficient number of Certified Food Managers.'
M_TPHC = ('24: 3-501.19 A (Pf) Ingredients for the breakfast service are on a TPHC plan but not written '
          'instructions or procedures are in place.')

B_DATE = ('23: 3-501.17 C (Pf) No date on ribs and 3 containers of sauce in Magic Chef in grill room. '
          'Corrective Actions: Date/label ribs and sauces in Magic Chef. Refrigerated, READY-TO-EAT, '
          'TIME/TEMPERATURE CONTROL FOR SAFETY FOOD prepared and held in a FOOD ESTABLISHMENT for more than '
          '24 hours shall be clearly marked.')
B_DOOR = ('38: 6-202.15 (C) Door going outside near gaming area gaps at bottom and handle side has gaps. '
          'Corrective Actions: Fix/replace weather stripping around door. outer openings of a FOOD '
          'ESTABLISHMENT shall be protected against the entry of insects and rodents by: Filling or closing '
          'holes and other gaps along floors, walls, and ceilings.')
B_EGGS = ('15: 3-302.11 A (2) (P) Cartons of raw eggs stored on shelf above cooked meats in walk-in cooler. '
          'Corrective Actions: Store raw eggs below ready to eat foods.')
B_FLOUR = ('24: 3-501.19 B4 (P) Flour dredge needs time label and switched out every 4 hours. Corrective '
           'Actions: Label the dredge with the time.')
B_LABEL = ('37: 3-602.11 PF Ingredients and allergens not listed on label; Salsa, Rice, Guacamole. Corrective '
           'Actions: Label packaged food.')
B_COVER = ('15: 3-302.11 A (4) Container of breading not covered in walk in cooler. Corrective Actions: '
           'Cover food in storage.')
B_ALLERGEN = ('59: Food Handling Enforcement Act No Allergen notice posted- PIC stated it fell down and she '
              "hadn't put it back up yet. Corrective Actions: Post the notice.")


def _workflow():
    path = os.path.join(os.path.dirname(__file__), '..', '.github', 'workflows', 'refresh-data.yml')
    with open(path, encoding='utf-8') as fh:
        return fh.read()


class JacksonLineTest(unittest.TestCase):
    """No section and no printed tier: the form item's usual tier."""

    def test_item_tiers(self):
        tiers = {t: dp._wv_form_tier(t) for t in (J_SINK, J_PORK, J_DATE, J_LABEL, J_BLEACH)}
        self.assertEqual(tiers[J_SINK], ('priority_foundation', 'item'))
        self.assertEqual(tiers[J_PORK], ('priority', 'item'))
        self.assertEqual(tiers[J_DATE], ('priority_foundation', 'item'))
        self.assertEqual(tiers[J_LABEL], ('core', 'item'))
        self.assertEqual(tiers[J_BLEACH], ('priority', 'item'))

    def test_plumbing_is_core_unless_the_words_name_a_cross_connection(self):
        self.assertEqual(dp._wv_form_tier(J_FAUCET), ('core', 'item'))
        self.assertEqual(dp._wv_form_tier(J_FAUCET.replace('drips', 'has no backflow preventer'))[1], 'item')
        self.assertNotEqual(dp._wv_form_tier(J_FAUCET.replace('drips', 'has no backflow preventer'))[0], 'core')

    def test_each_item_once(self):
        # 22 twice (P once), 23 (Pf), 37 (C)
        self.assertEqual(dp._wv_form_score([J_PORK, J_PASTA, J_DATE, J_LABEL]), 100 - 5 - 2 - 1)


class PrintedTierTest(unittest.TestCase):
    """The county's own word after the citation, in the shapes two more
    Illinois departments write it."""

    def test_mcdonough(self):
        self.assertEqual(dp._il_form_tier(M_SANI), ('priority', 'stated'))
        self.assertEqual(dp._il_form_tier(M_ICE), ('core', 'stated'))
        self.assertEqual(dp._il_form_tier(M_FLOOR), ('core', 'stated'))
        self.assertEqual(dp._il_form_tier(M_TPHC), ('priority_foundation', 'stated'))
        # two brackets: the last is the tier
        self.assertEqual(dp._il_form_tier(M_FLIES), ('priority_foundation', 'stated'))

    def test_an_ampersand_between_paragraphs(self):
        self.assertEqual(dp._il_form_tier(M_SLICER), ('priority', 'stated'))

    def test_a_paragraph_with_a_digit_and_a_bare_pf(self):
        self.assertEqual(dp._il_form_tier(dp._wv_line(B_FLOUR)), ('priority', 'stated'))
        self.assertEqual(dp._il_form_tier(dp._wv_line(B_LABEL)), ('priority_foundation', 'stated'))

    def test_a_bare_c_is_still_a_paragraph(self):
        self.assertEqual(dp._il_form_tier('16: 4-602.11 C Slicer is dirty.'),
                         dp._wv_form_tier('16: 4-602.11 C Slicer is dirty.'))
        # ... and the Food Code calls that paragraph priority, which a printed (C) would not
        self.assertEqual(dp._il_form_tier('16: 4-602.11 C Slicer is dirty.')[0], 'priority')

    def test_no_printed_tier_reads_like_west_virginia(self):
        for line in (M_CFM, dp._wv_line(B_COVER)):
            self.assertEqual(dp._il_form_tier(line), dp._wv_form_tier(line))

    def test_dekalbs_lines_still_read_the_same(self):
        self.assertEqual(dp._il_form_tier('23: 3-501.17 A (Pf) Food Product is not date marked.'),
                         ('priority_foundation', 'stated'))
        self.assertEqual(dp._il_form_tier('51: 5-205.15 P Leakage from temperature control lever.'),
                         ('priority', 'stated'))
        self.assertEqual(dp._il_form_tier('16: 4-602.11 E (C) Ice machine is dirty.'), ('core', 'stated'))

    def test_each_item_once(self):
        # 16 three times (P once), 55 twice (C once)
        self.assertEqual(dp._il_form_score([M_SANI, M_ICE, M_SLICER, M_FLOOR, M_FANS]), 100 - 5 - 1)


class BureauLineTest(unittest.TestCase):
    def test_the_advice_and_the_rule_are_cut(self):
        self.assertEqual(dp._wv_line(B_DATE),
                         '23: 3-501.17 C (Pf) No date on ribs and 3 containers of sauce in Magic Chef in grill room.')
        door = dp._wv_line(B_DOOR)
        self.assertNotIn('rodents', door)
        self.assertTrue(door.endswith('handle side has gaps.'))

    def test_the_rule_under_a_door_gap_is_not_a_pest_finding(self):
        # the rule's text alone would be: it names insects and rodents
        self.assertFalse(dp.has_active_pest_or_sewage(dp._wv_line(B_DOOR)))
        for line in (M_FLIES, M_DRAIN, dp._wv_line(B_EGGS)):
            self.assertFalse(dp.has_active_pest_or_sewage(line), line)

    def test_recorded_droppings_still_are(self):
        line = dp._wv_line('38: 6-501.111 (Pf) Mouse droppings on the floor of the dry storage room. '
                           'Corrective Actions: Clean and contact pest control.')
        self.assertTrue(dp.has_active_pest_or_sewage(line))

    def test_the_states_own_item_takes_a_keyword_tier(self):
        self.assertEqual(dp._il_form_tier(dp._wv_line(B_ALLERGEN)), (None, None))
        self.assertIsNotNone(dp._il_form_score([dp._wv_line(B_ALLERGEN)]))


class ConfigTest(unittest.TestCase):
    def test_shapes(self):
        cfg = dp.MHD_METRO_JURISDICTIONS
        self.assertEqual([(cfg[k]['state'], cfg[k]['score_scale'], cfg[k].get('tiers'), cfg[k].get('line_rewrite'),
                           cfg[k]['metro'], cfg[k]['group'], cfg[k].get('clean_share_max'),
                           cfg[k]['purpose_allow'])
                          for k in (JAC, MCD, BUR, SOM)],
                         [('IL', 'none', 'wv-form', None, '', 'MHD metros (Thursday)', 0.9, ['Routine']),
                          ('IL', 'none', 'il-form', None, '', 'MHD metros (Thursday)', 0.9, ['Routine']),
                          ('IL', 'none', 'il-form', 'wv-form', '', 'MHD metros (Thursday)', 0.9, ['Routine']),
                          ('NJ', '100', None, None, '', 'MHD metros (Thursday)', None,
                           ['Initial Inspection', 'Re-Inspection'])])
        self.assertEqual(dp._mhd_metro_keys(['jacksoncountyil', 'mcdonoughil', 'bureauil', 'somersetnj']),
                         [JAC, MCD, BUR, SOM])
        # the display names do not collide with another state's county
        self.assertEqual([cfg[k]['display_name'] for k in (JAC, MCD, BUR, SOM)],
                         ['Jackson County IL', 'McDonough County IL', 'Bureau County IL', 'Somerset County NJ'])
        names = [c['display_name'] for c in cfg.values()]
        for k in (JAC, MCD, BUR, SOM):
            self.assertEqual(names.count(cfg[k]['display_name']), 1)

    def test_the_missouri_slug_still_means_missouri(self):
        self.assertNotIn(JAC, dp._mhd_metro_keys(['jacksoncountymo']))

    def test_they_run_on_thursday(self):
        wf = _workflow()
        thursday = re.search(r'THURSDAY="([^"]+)"', wf).group(1).split()
        for slug in ('jacksoncountyil', 'mcdonoughil', 'bureauil', 'somersetnj'):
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
    def _row(iid, permit, purpose='Routine', program='Food', state='IL', name='Corner Grill', city='Somewhere'):
        r = _search_row(iid, name=name, city=city, program=program, purpose=purpose, state=state)
        r['permitType'], r['inspectionType'] = permit, 'Food Establishment Inspection Report'
        return r

    def test_jackson_row_filters(self):
        row = self._row
        rows = [row('CAT1', 'Food Permit Category I (0 to 50)'), row('CAT2', 'Food Permit Category II (over 100)'),
                row('SHR', 'Food Permit - Special High Risk (over 100)'),
                row('STORE', 'Retail Permit Category I (1 to 4,999)'),
                row('PIZZA', 'Food Permit Category I (0 to 50)', name='Old School Pizza'),
                # a follow-up carries notes on the routine visit's lines
                row('FOLLOW', 'Food Permit Category I (0 to 50)', purpose='Follow-Up'),
                row('MONTHLY', 'Food Permit Category II (0 to 50)', purpose='Monthly'),
                row('LODGE', 'Non-profit or Charitable Organizations'),
                row('SCHOOL', 'Food Permit Category I (over 100)', name='Carbondale Middle School'),
                row('CARE', 'Food Permit Category I (51 to 75)', name='Prairie Nursing and Rehab')]
        # a school or nursing-home kitchen ships since 2026-12-09
        self.assertEqual(self._kept(JAC, rows), ['CAT1', 'CAT2', 'SHR', 'STORE', 'PIZZA', 'SCHOOL', 'CARE'])

    def test_mcdonough_row_filters(self):
        row = lambda iid, permit, program='McDonough - Food', **kw: self._row(   # noqa: E731
            iid, permit, program=program, **kw)
        rows = [row('CAT1', 'Annual FS - Category I - McDonough'),
                row('CAT2', 'Annual FS - Category II - McDonough'),
                row('HENDERSON', 'Annual FS Category I- Henderson', program='Henderson - Food'),
                row('FOLLOW', 'Annual FS - Category I - McDonough', purpose='Follow-Up'),
                row('SATELLITE', 'Satellite FS - Category II'), row('TRUCK', 'Mobile FS - Category I'),
                row('DAYCARE', 'Annual FS - Category I - McDonough', name='Wee Care Day Care'),
                # another program on the slug would not be a food row
                row('WELL', 'Annual FS - Category I - McDonough', program='McDonough - Water')]
        self.assertEqual(self._kept(MCD, rows), ['CAT1', 'CAT2', 'HENDERSON', 'DAYCARE'])   # since 2026-12-09

    def test_bureau_row_filters(self):
        row = self._row
        rows = [row('RESTAURANT', 'Restaurant'), row('TAVERN', 'Tavern'), row('GROCERY', 'Retail Grocery'),
                row('DELI', 'Deli'), row('OTHER', 'Other'),
                # the follow-up reprints the routine visit's lines
                row('FOLLOW', 'Restaurant', purpose='Follow-Up'),
                row('SCHOOL', 'School'), row('NURSING', 'Nursing Home'), row('TRUCK', 'Mobile Unit'),
                row('CHURCH', 'Other', name='St. Louis Catholic Church')]
        # school and nursing-home kitchens ship since 2026-12-09; a church's does not
        self.assertEqual(self._kept(BUR, rows), ['RESTAURANT', 'TAVERN', 'GROCERY', 'DELI', 'OTHER',
                                                 'SCHOOL', 'NURSING'])

    def test_somerset_row_filters(self):
        row = lambda iid, permit, purpose='Initial Inspection', **kw: self._row(   # noqa: E731
            iid, permit, purpose=purpose, program='Retail Food', state='NJ', **kw)
        rows = [row('FIRST', 'Retail Food'), row('AGAIN', 'Retail Food', purpose='Re-Inspection'),
                row('OPENING', 'Retail Food', purpose='Pre-Operational'),
                row('FOLLOW', 'Retail Food', purpose='Follow-Up'),
                row('SCHOOL', 'Childcare/School'), row('VENDING', 'Vending Machines')]
        self.assertEqual(self._kept(SOM, rows), ['FIRST', 'AGAIN', 'SCHOOL'])   # school kitchens ship since 2026-12-09

    def test_the_reader_never_moves_a_form_tier_or_an_official_score(self):
        import jev_reader as jr
        for name in ('Jackson County IL Health Dept', 'McDonough County IL Health Dept',
                     'Bureau County IL Health Dept'):
            self.assertEqual(jr.tier_policy(name), 'fixed')
            self.assertEqual(jr.score_policy(name, None), 'source_tiers')
        self.assertEqual(jr.score_policy('Somerset County NJ Health Dept', 88), 'official')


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
    def _row(iid, permit, purpose, score, city, state='IL', program='Food', name=None):
        r = _search_row(iid, name=name or f'Grill {iid}', addr=f'{len(iid)} Main St', city=city,
                        program=program, purpose=purpose, state=state,
                        date='2026-11-17T00:00:00.000Z', score=score)
        r['permitType'], r['inspectionType'] = permit, 'Food Establishment Inspection Report'
        return r

    def test_a_day_of_jackson_county(self):
        row = self._row
        rows = [row('A', 'Food Permit Category I (0 to 50)', 'Routine', 0, 'CARBONDALE'),
                row('CLEAN', 'Food Permit Category II (0 to 50)', 'Routine', 0, 'Murphysboro'),
                row('FOLLOW', 'Food Permit Category I (0 to 50)', 'Follow-Up', 0, 'Carbondale'),
                row('LODGE', 'Non-profit or Charitable Organizations', 'Routine', 0, 'Ava')]
        recs = self._fetch(JAC, rows, {'A': [J_SINK, J_PORK, J_PASTA, J_DATE, J_LABEL], 'CLEAN': []})
        self.assertEqual(sorted(recs), ['A', 'CLEAN'])
        a = recs['A']
        self.assertEqual([v[1] for v in a['violations']],
                         ['priority_foundation', 'priority', 'priority', 'priority_foundation', 'core'])
        # items 10 (Pf), 22 (once, P), 23 (Pf), 37 (C)
        self.assertEqual((a['risk_score'], a['original_score']), (100 - 2 - 5 - 2 - 1, None))
        self.assertEqual([v[2] for v in a['violations']], [J_SINK, J_PORK, J_PASTA, J_DATE, J_LABEL])
        self.assertEqual((a['city'], a['state'], a['metro'], a['source']),
                         ('Carbondale', 'IL', '', 'Jackson County IL Health Dept'))
        self.assertEqual(recs['CLEAN']['risk_score'], 100)

    def test_a_day_of_mcdonough_and_henderson(self):
        row = lambda *a, **kw: self._row(*a, **{'program': 'McDonough - Food', **kw})   # noqa: E731
        rows = [row('A', 'Annual FS - Category I - McDonough', 'Routine', 0, 'MACOMB'),
                row('NOSCORE', 'Annual FS - Category I - McDonough', 'Routine', None, 'Bushnell'),
                row('H', 'Annual FS Category I- Henderson', 'Routine', 0, 'Stronghurst',
                    program='Henderson - Food'),
                row('TRUCK', 'Mobile FS - Category I', 'Routine', 0, 'Macomb')]
        recs = self._fetch(MCD, rows, {'A': [M_SANI, M_ICE, M_SLICER, M_FLOOR, M_FANS, M_FLIES],
                                       'NOSCORE': [M_CFM], 'H': []})
        self.assertEqual(sorted(recs), ['A', 'H', 'NOSCORE'])
        a = recs['A']
        self.assertEqual([v[1] for v in a['violations']],
                         ['priority', 'core', 'priority', 'core', 'core', 'priority_foundation'])
        # items 16 (once, P), 55 (once, C), 38 (Pf)
        self.assertEqual(a['risk_score'], 100 - 5 - 1 - 2)
        self.assertEqual((a['city'], a['source']), ('Macomb', 'McDonough County IL Health Dept'))
        self.assertEqual(recs['H']['city'], 'Stronghurst')
        self.assertEqual(recs['NOSCORE']['risk_score'], 99)

    def test_a_day_of_bureau_putnam_and_marshall(self):
        row = self._row
        rows = [row('A', 'Restaurant', 'Routine', 0, 'PRINCETON'),
                row('TAVERN', 'Tavern', 'Routine', 0, 'Spring Valley'),
                row('FOLLOW', 'Restaurant', 'Follow-Up', 0, 'Princeton'),
                row('SCHOOL', 'School', 'Routine', 0, 'Wenona')]
        recs = self._fetch(BUR, rows, {'A': [B_EGGS, B_COVER, B_DATE, B_FLOUR, B_DOOR, B_LABEL],
                                       'TAVERN': [B_DOOR], 'SCHOOL': [B_DOOR]})
        self.assertEqual(sorted(recs), ['A', 'SCHOOL', 'TAVERN'])     # the school since 2026-12-09
        self.assertEqual(dp.record_facility_kind(recs['SCHOOL']), 'school')
        a = recs['A']
        self.assertTrue(all('Corrective' not in v[2] for v in a['violations']))
        self.assertEqual([v[1] for v in a['violations']],
                         ['priority', 'priority', 'priority_foundation', 'priority', 'core',
                          'priority_foundation'])
        # items 15 (once, P), 23 (Pf), 24 (P), 38 (C), 37 (Pf)
        self.assertEqual(a['risk_score'], 100 - 5 - 2 - 5 - 1 - 2)
        self.assertEqual((a['city'], a['source']), ('Princeton', 'Bureau County IL Health Dept'))
        # a gap under a door is one core line, not a pest finding
        self.assertEqual(recs['TAVERN']['risk_score'], 99)
        self.assertFalse(dp.has_active_pest_or_sewage(recs['TAVERN']['violations'][0][2]))

    def test_a_day_of_somerset_county(self):
        row = lambda *a: self._row(*a, state='NJ', program='Retail Food')   # noqa: E731
        rows = [row('A', 'Retail Food', 'Initial Inspection', 94, 'SOMERVILLE'),
                row('LOW', 'Retail Food', 'Initial Inspection', 54, 'North Plainfield'),
                row('AGAIN', 'Retail Food', 'Re-Inspection', 88, 'Manville'),
                # a 0 on a 0-100 scale is "not scored": nothing to grade it from here
                row('ZERO', 'Retail Food', 'Initial Inspection', 0, 'Somerset'),
                row('OPENING', 'Retail Food', 'Pre-Operational', 100, 'Somerville'),
                row('SCHOOL', 'Childcare/School', 'Initial Inspection', 97, 'Somerset')]
        recs = self._fetch(SOM, rows, {'A': [], 'LOW': [], 'AGAIN': [], 'ZERO': [], 'SCHOOL': []})
        # a school or child-care kitchen ships since 2026-12-09 on the county's score
        self.assertEqual(sorted(recs), ['A', 'AGAIN', 'LOW', 'SCHOOL'])
        self.assertEqual(recs['SCHOOL']['risk_score'], 97)
        self.assertEqual([(recs[k]['risk_score'], recs[k]['original_score']) for k in ('A', 'LOW', 'AGAIN')],
                         [(94, 94), (54, 54), (88, 88)])
        self.assertEqual(recs['A']['violations'], [])
        self.assertEqual((recs['A']['city'], recs['A']['state'], recs['A']['metro'], recs['A']['source']),
                         ('Somerville', 'NJ', '', 'Somerset County NJ Health Dept'))


if __name__ == '__main__':
    unittest.main()
