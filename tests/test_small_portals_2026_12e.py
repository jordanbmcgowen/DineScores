"""Three MyHealthDepartment tenants found on 2026-12-24 by asking every
tenant not yet read for a search string: Uncas Health District CT (Norwich),
Bear River Health Department UT (Logan, Brigham City) and Joplin MO. Lines
are in the shapes sampled that day; places are made up."""
import os
import sys
import unittest
from unittest import mock

sys.path.insert(0, os.path.join(os.path.dirname(__file__), '..'))
import dinescores_pipeline as dp  # noqa: E402
import jev_reader  # noqa: E402

J = dp.MHD_METRO_JURISDICTIONS


def _row(**kw):
    row = {'inspectionID': 'A1B2C3D4-0000-0000-0000-0000000000E1', 'establishmentName': 'SAMPLE DINER',
           'addressLine1': '12 MAIN ST', 'city': 'NORWICH', 'state': 'CT', 'zip': '06360',
           'inspectionDate': '2026-12-01T00:00:00.000Z', 'purpose': 'Routine',
           'programName': 'Retail Food', 'permitType': 'Class III', 'score': None}
    row.update(kw)
    return row


def _keep(cfg):
    return dict(programs={str(p).lower() for p in cfg.get('programs') or []},
                purpose_allow={str(p).lower() for p in cfg.get('purpose_allow') or []},
                exclude=dp._mhd_exclude_patterns(cfg))


class UncasTests(unittest.TestCase):
    cfg = J['uhd']

    def test_routine_visits_of_the_food_program_ship(self):
        self.assertEqual(dp._mhd_metro_keys(['uncasct']), ['uhd'])
        self.assertEqual(self.cfg['group'], dp.MHD_THURSDAY_GROUP)
        keep = _keep(self.cfg)
        self.assertEqual(dp._mhd_row_rejection(_row(), **keep), '')
        self.assertEqual(dp._mhd_row_rejection(_row(purpose='Pre-Opening'), **keep), 'purpose')
        self.assertEqual(dp._mhd_row_rejection(_row(purpose='Reinspection'), **keep), 'purpose')
        self.assertEqual(dp._mhd_row_rejection(_row(programName='Salon', permitType='Salon'), **keep), 'program')
        self.assertEqual(dp._mhd_row_rejection(_row(permitType='MFU III'), **keep), 'excluded')
        self.assertEqual(dp._mhd_row_rejection(_row(permitType='Class II (Seasonal)'), **keep), 'excluded')

    def test_a_line_takes_its_form_items_tier_and_an_item_counts_once(self):
        tier = dp.MHD_TIER_READERS[self.cfg['tiers']]
        self.assertEqual(tier('22: salsa verde not kept at 41 as required Food observed holding at temperatures '
                              'between 42-50 degrees F.'), ('priority', 'item'))
        self.assertEqual(tier('49: fan cover in walk in cooler is dirty'), ('core', 'item'))
        self.assertEqual(tier('21: Proper Hot Holding Temperatures (P)')[0], 'priority')
        score = dp.MHD_FORM_SCORERS[self.cfg['tiers']]
        self.assertEqual(score(['49: fan cover dirty', '49: shelves dirty', '22: Food observed at 45 degrees F.']), 94)

    def test_the_library_pest_sentence_alone_forces_nothing(self):
        for line in ('38: Pests are not eliminated within the facility.',
                     '38: Pests are not eliminated within the facility. Flies.',
                     '28: Poisonous or toxic materials are improperly stored in the establishment. Pest spray '
                     'located on floor in food prep area.'):
            self.assertFalse(dp.has_active_pest_or_sewage(dp.finding_text(line)), line)
        self.assertEqual(jev_reader.tier_policy('Uncas Health District CT Health Dept'), 'fixed')


class BearRiverTests(unittest.TestCase):
    cfg = J['brhdut']

    def test_the_misplaced_label_goes_and_the_finding_is_read_as_one(self):
        raw = ('38: 6-202.15 Corrective Actions: Outer openings are not protected against the entry of pests. '
               'back door propped open due to ventilation hoods not working.')
        line = dp._brh_line(raw)
        self.assertEqual(line, '38: 6-202.15 Outer openings are not protected against the entry of pests. '
                               'back door propped open due to ventilation hoods not working.')
        # with the label in place the whole finding read as advice
        self.assertIn('back door propped open', dp.finding_text(line))
        self.assertEqual(dp._brh_line('55: Corrective Actions: Physical facilities are not maintained in good '
                                      'repair. Chipped walls/paint.'),
                         '55: Physical facilities are not maintained in good repair. Chipped walls/paint.')

    def test_a_citation_with_several_paragraphs_keeps_its_tier(self):
        line = dp._brh_line('22: 3-501.16 (A)(2) & (B) Corrective Actions: Food observed holding at temperatures '
                            'between 42-50 degrees F.')
        self.assertEqual(line, '22: 3-501.16 (A)(2),(B) Food observed holding at temperatures between 42-50 degrees F.')
        tier = dp.MHD_TIER_READERS[self.cfg['tiers']]
        self.assertEqual(tier(line), ('priority', 'stated'))
        self.assertEqual(tier(dp._brh_line('49: 4-601.11 (B),(C) Corrective Actions: Nonfood contact surfaces of '
                                           'equipment not kept clean.'))[0], 'core')

    def test_a_line_with_words_before_the_label_is_left_as_printed(self):
        raw = '16: 4-601.11 Slicer blade has dried food on it. Corrective Actions: Clean and sanitize the slicer.'
        self.assertEqual(dp._brh_line(raw), raw)
        self.assertEqual(dp._brh_line('47: 4-501.13 Microwave door is cracked.'), '47: 4-501.13 Microwave door is cracked.')

    def test_recorded_droppings_still_reach_the_text_rule(self):
        line = dp._brh_line('38: 6-501.111 Corrective Actions: Pests are not eliminated within the facility. '
                            'Observed mouse droppings on the shelf under the prep table.')
        self.assertTrue(dp.has_active_pest_or_sewage(dp.finding_text(line)))

    def test_the_tenant(self):
        self.assertEqual(dp._mhd_metro_keys(['bearriverut']), ['brhdut'])
        self.assertIs(dp.MHD_LINE_REWRITERS[self.cfg['line_rewrite']], dp._brh_line)
        keep = _keep(self.cfg)
        row = dict(programName='Food', permitType='Permanent Food Establishment Permit - Risk 3 ', state='UT')
        self.assertEqual(dp._mhd_row_rejection(_row(**row), **keep), '')
        self.assertEqual(dp._mhd_row_rejection(_row(**dict(row, purpose='Follow-Up')), **keep), 'purpose')
        self.assertEqual(dp._mhd_row_rejection(
            _row(**dict(row, permitType='Mobile Food Establishment Permit - Tier 2')), **keep), 'excluded')
        self.assertEqual(dp._mhd_row_rejection(
            _row(**dict(row, permitType='Catering - Commissary Permit')), **keep), 'excluded')
        self.assertEqual(dp._mhd_row_rejection(_row(programName='Emissions', permitType='I/M Station Permit'),
                                               **keep), 'program')
        self.assertEqual(jev_reader.tier_policy('Bear River UT Health Dept'), 'fixed')


JOPLIN = ('3-3: 3-302.11 (A) Type: Corrected On Site,Violation Violation Code: 3-302.11 (A) \u2013 Priority \u2013 '
          'Packaged & Unpackaged Food - Separation, Packaging, and Segregation Raw chicken was observed being stored '
          'over cooked chicken in a reach-in cooler. Comments: Raw chicken was observed being stored over cooked '
          'chicken in a reach-in cooler.')
JOPLIN_CORE = ('4-5: 4-501.11 Type: Repeat,Violation Violation Code: 4-501.11 \u2013 Core \u2013 Good Repair and Proper '
               'Adjustment - Equipment The floor of the walk-in cooler is heavily rusted. Comments: The floor of the '
               'walk-in cooler is heavily rusted. Corrective Actions: Maintain equipment in good repair.')


class JoplinTests(unittest.TestCase):
    cfg = J['jhd']

    def test_a_line_ships_the_section_the_citys_tier_and_the_inspectors_words(self):
        self.assertEqual(dp._jhd_line(JOPLIN),
                         '3-302.11 (A) (P) Raw chicken was observed being stored over cooked chicken in a '
                         'reach-in cooler. Corrected on site.')
        self.assertEqual(dp._jhd_line(JOPLIN_CORE),
                         '4-501.11 (C) The floor of the walk-in cooler is heavily rusted. Repeat violation. '
                         'Corrective Actions: Maintain equipment in good repair.')
        pf = JOPLIN_CORE.replace('\u2013 Core \u2013', '\u2013 Priority Foundation \u2013')
        self.assertTrue(dp._jhd_line(pf).startswith('4-501.11 (Pf) The floor'))

    def test_the_sections_title_never_ships_beside_words(self):
        line = dp._jhd_line('6-5: 6-501.111 Type: Violation Violation Code: 6-501.111 \u2013 Priority \u2013 Controlling '
                            'Pests A door gap at the rear exit lets daylight through. Comments: A door gap at the '
                            'rear exit lets daylight through. Corrective Actions: Seal all openings.')
        self.assertNotIn('Controlling Pests', line)
        self.assertFalse(dp.has_active_pest_or_sewage(dp.finding_text(line)))
        # a citation with no Comments box: the title and words ship as printed, a pest title never
        self.assertEqual(dp._jhd_line('6-5: 6-501.111 Type: Violation Violation Code: 6-501.111 \u2013 Core \u2013 '
                                      'Controlling Pests'), '6-501.111 (C) Food Code 6-501.111.')
        self.assertEqual(dp._jhd_line('4-5: 4-501.11 Type: Violation Violation Code: 4-501.11 \u2013 Core \u2013 Good '
                                      'Repair and Proper Adjustment - Equipment'),
                         '4-501.11 (C) Good Repair and Proper Adjustment - Equipment.')

    def test_recorded_roaches_reach_the_text_rule(self):
        line = dp._jhd_line('6-5: 6-501.111 Type: Violation Violation Code: 6-501.111 \u2013 Priority \u2013 Controlling '
                            'Pests Live cockroaches were observed behind the fryer. Comments: Live cockroaches were '
                            'observed behind the fryer. Corrective Actions: Eliminate pests.')
        self.assertTrue(dp.has_active_pest_or_sewage(dp.finding_text(line)))

    def test_a_line_in_another_shape_is_left_as_printed(self):
        self.assertEqual(dp._jhd_line('Kitchen floor needs cleaning.'), 'Kitchen floor needs cleaning.')
        self.assertEqual(dp._jhd_form_tier('Kitchen floor needs cleaning.'), (None, None))

    def test_the_tier_is_the_citys_and_a_section_counts_once(self):
        tier = dp.MHD_TIER_READERS[self.cfg['tiers']]
        self.assertIs(tier, dp._jhd_form_tier)
        self.assertEqual(tier(dp._jhd_line(JOPLIN)), ('priority', 'stated'))
        self.assertEqual(tier(dp._jhd_line(JOPLIN_CORE)), ('core', 'stated'))
        # a paragraph letter is not a tier: '(B) (C)' is paragraph B, Core
        self.assertEqual(tier('5-205.15 (B) (C) Three compartment sink faucet is leaking.'), ('core', 'stated'))
        self.assertEqual(tier('3-302.11 (C) (P) Raw eggs stored above lettuce.'), ('priority', 'stated'))
        score = dp.MHD_FORM_SCORERS[self.cfg['tiers']]
        three = [dp._jhd_line(JOPLIN_CORE)] * 2 + ['4-501.11 (C) Dishwasher is leaking.']
        self.assertEqual(score(three), 99)                     # one section, three things
        self.assertEqual(score(three + [dp._jhd_line(JOPLIN)]), 94)
        self.assertIsNone(score([]))

    def test_the_tenant_and_its_verdict(self):
        self.assertEqual(dp._mhd_metro_keys(['joplin']), ['jhd'])
        self.assertIs(dp.MHD_LINE_REWRITERS[self.cfg['line_rewrite']], dp._jhd_line)
        keep = _keep(self.cfg)
        row = dict(programName='Food', permitType='Restaurant - Full Service', state='MO', city='JOPLIN')
        self.assertEqual(dp._mhd_row_rejection(_row(**row), **keep), '')
        self.assertEqual(dp._mhd_row_rejection(_row(**dict(row, purpose='Routine Re-Visit')), **keep), 'purpose')
        self.assertEqual(dp._mhd_row_rejection(_row(**dict(row, permitType='Mobile')), **keep), 'excluded')
        self.assertEqual(dp._mhd_row_rejection(_row(**dict(row, permitType='Concessions')), **keep), 'excluded')
        self.assertEqual(dp._mhd_row_rejection(_row(**dict(row, state='KS', city='BAXTER SPRINGS')), **keep),
                         'excluded')
        # a Fail is a C at best, a closure an F, a Pass caps nothing
        recs = [{'_verdict': 'Fail', 'risk_score': 95}, {'_verdict': 'Pass', 'risk_score': 95},
                {'_verdict': 'Fail - Closure', 'risk_score': 95}, {'_verdict': 'Fail', 'risk_score': 60}]
        dp._mhd_apply_verdicts(recs, self.cfg['verdict_caps'], 'Joplin MO')
        self.assertEqual([r['risk_score'] for r in recs], [79, 95, 65, 60])
        self.assertEqual([r['results'] for r in recs], ['Fail', 'Pass', 'Fail - Closure', 'Fail'])
        self.assertEqual(jev_reader.tier_policy('Joplin MO Health Dept'), 'fixed')


class ListTests(unittest.TestCase):

    def test_the_three_run_on_thursdays(self):
        with open(os.path.join(os.path.dirname(__file__), '..', '.github', 'workflows', 'refresh-data.yml')) as f:
            text = f.read()
        thursday = next(line for line in text.splitlines() if line.strip().startswith('THURSDAY="'))
        slugs = thursday.split('"')[1].split()
        for slug in ('uncasct', 'bearriverut', 'joplin'):
            self.assertIn(slug, slugs)

    def test_the_fetch_rewrites_bear_rivers_lines(self):
        row = _row(programName='Food', permitType='Permanent Food Establishment Permit - Risk 2', state='UT',
                   city='LOGAN', zip='84321')
        with mock.patch.object(dp, '_mhd_fetch_window', return_value=[row]), \
                mock.patch.object(dp.time, 'sleep'), \
                mock.patch.object(dp, 'SKIP_KNOWN_INSPECTIONS', False):
            out = dp._fetch_mhd_jurisdiction_api(object(), 'brhdut', J['brhdut'], since_date='2026-12-01',
                                                 until_date='2026-12-01', fetch_violations=False)
        self.assertEqual([(r['name'], r['city'], r['source']) for r in out],
                         [('Sample Diner', 'Logan', 'Bear River UT Health Dept')])


if __name__ == '__main__':
    unittest.main()
