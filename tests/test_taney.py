"""Taney County MO (Branson, Hollister) on the MyHealthDepartment portal: the
2013 FDA form with the Food Code section's TITLE on every line, no score,
and the county's own Pass / Fail verdict on the row."""
import os
import re
import sys
import unittest
from unittest import mock

sys.path.insert(0, os.path.join(os.path.dirname(__file__), '..'))
sys.path.insert(0, os.path.dirname(__file__))
import dinescores_pipeline as dp  # noqa: E402
from test_mhd_buckets import FakeSearch, _run, _row as _search_row  # noqa: E402

KEY = 'taneycounty'

# Lines as the portal prints them (sampled 2026-12-01).
COBWEB = ('36:6-501.111 (A-B), (D) - Controlling Pests. Observed cobwebs present underneath the white wooden '
          'storage shelves.')
GNATS = ('36:6-501.112 - Removing Dead or Trapped Birds, Insects, Rodents, and Other Pests. Observed a cobweb '
         'behind and underneath the soda fountain that contained dead trapped gnat like insects.')
DOOR = ('36:6-202.15 (A) - Outer Openings, Protected. Observed a gap between the two front doors of the '
        'facility when both doors were fully closed. Sunlight was visible through the gaps.')
ROACH = ("36:6-501.111 (C) - Controlling Pests. Observed a live juvenile cockroach crawling on the tile floor "
         "near the boiler vats in the kitchen area on the cook's line.")
DROPPINGS = ('36:6-501.111 (A-B), (D) - Controlling Pests. Observed what appeared to be rodent like droppings '
             'underneath the wire dry storage shelf close to the 3 compartment sink.')
EGGS = ('13:3-302.11 (A)(1)(a-b), (A)(2) - Packaged and Unpackaged Food - Separation, Packaging, and '
        'Segregation. Observed raw shell eggs stored directly next to whole lemons in the walk in cooler.')
SALT = ('13:3-302.11 (A)(1)(c), (A)(3-8) - Packaged and Unpackaged Food - Separation, Packaging, and '
        'Segregation. Observed two opened bags of salt stored next to the prep table in the kitchen.')
COLD = ('20:3-501.16 (A)(2) - Potentially Hazardous Food (Time/Temperature Control for Safety Food), Hot and '
        'Cold Holding. Observed precooked grilled chicken measure at 44.4F, 45.8F, and 45.3F inside of the '
        'prep cooler.')
CHLORINE = ('14:4-501.114 (A) - Manual and Mechanical Warewashing Equipment, Chemical Sanitization - '
            'Temperature, pH, Concentration, and Hardness. The bar dish machine was observed with a chlorine '
            'sanitizer concentration of <10ppm.')
NO_SANI = ('14:4-702.11 - Before Use After Cleaning There were no sanitizer solutions in buckets or spray '
           'bottles available for sanitizing surfaces in the kitchen area.')
SOAP = '8:6-301.11 - Handwashing Cleanser, Availability. No hand soap was available at the handwashing sink.'
ICE = ('47:4-602.13 - Nonfood-Contact Surfaces 1. Observed a buildup of ice on the inner walls of the ice '
       'cream freezer. 2. Observed Ice buildup on the condenser units.')
SYRUP = ('47:4-602.13 - Nonfood-Contact Surfaces Observed syrup spilled on the top shelf of a cabinet located '
         'below the waffle making station.')
STEM = ('34:4-302.12 - Food Temperature Measuring Devices Facility did not have a working stem probe '
        'thermometer available on site.')
NOZZLE = ('14:4-602.11(E) - Dry cleaning methods. Observed mold/slime like and other debris build up on the '
          'soda nozzles and ice chutes of the soda dispenser.')
LADLE = ('14:4-602.11(C) - Food-contact surfaces and utensils. Observed a ladle used for marinara sauce on '
         'the prep counter with sauce build up.')
RAW_MENU = ('23:3-603.11 (B) - Consumption of Animal Foods that are Raw, Undercooked, or Not Otherwise '
            'Processed to Eliminate Pathogens. Observed no identification of specific menu items that can be '
            'ordered and served raw or undercooked.')
LABELS = ('35:3-602.11 (B)(1-4, 6-7) - Food Labels. Observed candy apples with various toppings that are made '
          'in the food establishment and sold in boxes. The box does not contain any written information.')
TPHC = ('22:3-501.19 (B) (1, 3-4) - Time as a Public Health Control. Facility holds tapioca boba on the '
        'counter with no time marked.')
MICROWAVE = ("14:4-602.12 - Food contact surfaces All 3 microwaves located on the cook's line had a buildup "
             'of debris and food residue on the interior surfaces.')
AIR_GAP = ('49:5-205.15 (B) - System Maintained in Good Repair. Observed the 3 compartment sink to leak from '
           'the air gap when the sanitizer compartment is drained.')
FLOORS = ('53:6-501.12 (A-B) - Cleaning, Frequency and Restrictions. Observed floors and walls throughout the '
          'kitchen with a build of food, grease, or other debris.')
REPAIR = '53:6-501.11 - Repairing. 1. Observed cracked, chipped, and pitted flooring throughout the facility.'
BARE_PEST = '36:6-501.111 (C) - Controlling Pests.'
BARE_STORAGE = '37:3-305.11 (A) - Food Storage.'


def _workflow():
    path = os.path.join(os.path.dirname(__file__), '..', '.github', 'workflows', 'refresh-data.yml')
    with open(path, encoding='utf-8') as fh:
        return fh.read()


class TitleCutTest(unittest.TestCase):
    def test_a_title_with_a_full_stop(self):
        self.assertEqual(dp._mo13_line(COBWEB),
                         '36: 6-501.111(A-B),(D) Observed cobwebs present underneath the white wooden '
                         'storage shelves.')
        self.assertEqual(dp._mo13_line(SOAP),
                         '8: 6-301.11 No hand soap was available at the handwashing sink.')
        self.assertTrue(dp._mo13_line(RAW_MENU).startswith('23: 3-603.11(B) Observed no identification'))
        self.assertTrue(dp._mo13_line(COLD).startswith('20: 3-501.16(A)(2) Observed precooked grilled chicken'))

    def test_a_title_that_holds_a_dash(self):
        self.assertTrue(dp._mo13_line(EGGS).startswith('13: 3-302.11(A)(1)(a-b),(A)(2) Observed raw shell eggs'))
        self.assertTrue(dp._mo13_line(CHLORINE).startswith('14: 4-501.114(A) The bar dish machine was observed'))

    def test_a_title_that_runs_into_the_words(self):
        self.assertTrue(dp._mo13_line(NO_SANI).startswith('14: 4-702.11 There were no sanitizer solutions'))
        self.assertTrue(dp._mo13_line(SYRUP).startswith('47: 4-602.13 Observed syrup spilled'))
        self.assertTrue(dp._mo13_line(STEM).startswith('34: 4-302.12 Facility did not have a working'))
        self.assertTrue(dp._mo13_line(MICROWAVE).startswith('14: 4-602.12 All 3 microwaves'))
        # a numbered list starts the words
        self.assertTrue(dp._mo13_line(ICE).startswith('47: 4-602.13 1. Observed a buildup of ice'))
        self.assertTrue(dp._mo13_line(REPAIR).startswith('53: 6-501.11 1. Observed cracked'))

    def test_a_title_that_is_not_in_title_case(self):
        self.assertTrue(dp._mo13_line(NOZZLE).startswith('14: 4-602.11(E) Observed mold/slime like'))
        self.assertTrue(dp._mo13_line(LADLE).startswith('14: 4-602.11(C) Observed a ladle'))

    def test_no_title_survives_in_the_sample(self):
        for line in (COBWEB, GNATS, DOOR, ROACH, DROPPINGS, EGGS, SALT, COLD, CHLORINE, NO_SANI, SOAP, ICE,
                     SYRUP, STEM, NOZZLE, LADLE, RAW_MENU, LABELS, TPHC, MICROWAVE, AIR_GAP, FLOORS, REPAIR):
            out = dp._mo13_line(line)
            m = dp.MO13_SHIPPED_RE.match(out)
            self.assertTrue(m, out)
            words = out[m.end():].strip()
            self.assertRegex(words, r'^(?:Observed|No |There |The |Facility |All |\d\. )', out)

    def test_a_line_with_no_words_keeps_a_harmless_title_only(self):
        self.assertEqual(dp._mo13_line(BARE_STORAGE), '37: 3-305.11(A) Food Storage')
        self.assertEqual(dp._mo13_line(BARE_PEST), '36: 6-501.111(C) Food Code 6-501.111')
        self.assertEqual(dp._mo13_line('36:6-501.112 - Removing Dead or Trapped Birds, Insects, Rodents, '
                                       'and Other Pests.'), '36: 6-501.112 Food Code 6-501.112')

    def test_another_shape_is_left_alone(self):
        self.assertEqual(dp._mo13_line('Follow-up needed.'), 'Follow-up needed.')
        self.assertEqual(dp._mo13_line(''), '')


class PestRuleTest(unittest.TestCase):
    def test_the_pest_titles_are_not_findings(self):
        for line in (COBWEB, GNATS, DOOR, BARE_PEST):
            self.assertFalse(dp._text_forces_f(dp._mo13_line(line)), line)

    def test_recorded_roaches_and_droppings_are(self):
        for line in (ROACH, DROPPINGS):
            self.assertTrue(dp._text_forces_f(dp._mo13_line(line)), line)


class TierTest(unittest.TestCase):
    def _tier(self, line):
        return dp._mo13_form_tier(dp._mo13_line(line))

    def test_the_food_code_section_gives_the_tier(self):
        self.assertEqual(self._tier(COLD), ('priority', 'stated'))
        self.assertEqual(self._tier(CHLORINE), ('priority', 'stated'))
        self.assertEqual(self._tier(SOAP), ('priority_foundation', 'stated'))
        self.assertEqual(self._tier(FLOORS), ('core', 'stated'))
        self.assertEqual(self._tier(COBWEB), ('core', 'stated'))
        self.assertEqual(self._tier(AIR_GAP), ('core', 'stated'))

    def test_the_countys_own_paragraph_groups(self):
        self.assertEqual(self._tier(EGGS), ('priority', 'stated'))
        self.assertEqual(self._tier(SALT), ('core', 'stated'))
        self.assertEqual(self._tier(TPHC), ('priority', 'stated'))
        self.assertEqual(self._tier(MICROWAVE), ('core', 'stated'))

    def test_an_unsettled_section_takes_the_2013_form_item(self):
        # item 35 on the 2013 form is food labelling (37 on the 2017 form)
        self.assertEqual(self._tier(LABELS), (dp.fda2013_item_tier(35), 'item'))
        self.assertEqual(dp._mo13_form_tier('35: 9-999.99 Observed something.'),
                         (dp.fda2013_item_tier(35), 'item'))

    def test_plumbing_by_item_is_core_unless_the_words_name_backflow(self):
        self.assertEqual(dp._mo13_form_tier('49: 9-999.99 Faucet at the bar hand sink drips.'), ('core', 'item'))
        self.assertEqual(dp._mo13_form_tier('49: 9-999.99 No backflow preventer on the mop sink.')[1], 'item')
        self.assertNotEqual(dp._mo13_form_tier('49: 9-999.99 No backflow preventer on the mop sink.')[0], 'core')

    def test_a_line_of_another_shape_is_left_to_the_keywords(self):
        self.assertEqual(dp._mo13_form_tier('Follow-up needed.'), (None, None))

    def test_each_item_once(self):
        shipped = [dp._mo13_line(x) for x in (EGGS, SALT, CHLORINE, NOZZLE, LADLE, COLD, FLOORS, REPAIR)]
        # items 13 (P), 14 (P), 20 (P), 53 (core): eight lines, four items
        self.assertEqual(dp._mo13_form_score(shipped), 100 - 5 - 5 - 5 - 1)
        self.assertIsNone(dp._mo13_form_score([]))


class ConfigTest(unittest.TestCase):
    def test_shape(self):
        cfg = dp.MHD_METRO_JURISDICTIONS[KEY]
        self.assertEqual((cfg['state'], cfg['score_scale'], cfg['tiers'], cfg['line_rewrite'], cfg['metro'],
                          cfg['group'], cfg['clean_share_max'], cfg['purpose_allow'], cfg['programs']),
                         ('MO', 'none', 'mo13-form', 'mo13-form', '', 'MHD metros (Thursday)', 0.9,
                          ['Routine'], ['Food']))
        self.assertEqual(dp._mhd_metro_keys(['taneycountymo']), [KEY])
        names = [c['display_name'] for c in dp.MHD_METRO_JURISDICTIONS.values()]
        self.assertEqual(names.count('Taney County MO'), 1)
        for name in ('mo13-form',):
            self.assertIn(name, dp.MHD_TIER_READERS)
            self.assertIn(name, dp.MHD_FORM_SCORERS)
            self.assertIn(name, dp.MHD_LINE_REWRITERS)

    def test_it_runs_on_thursday(self):
        wf = _workflow()
        thursday = re.search(r'THURSDAY="([^"]+)"', wf).group(1).split()
        self.assertIn('taneycountymo', thursday)
        for line in wf.splitlines():
            if line.strip().startswith(('SUNDAY=', 'MIDWEEK=')):
                self.assertNotIn('taneycountymo', line.split())

    def test_row_filters(self):
        cfg = dp.MHD_METRO_JURISDICTIONS[KEY]
        progs = {p.lower() for p in cfg.get('programs') or ()}
        purposes = {p.lower() for p in cfg.get('purpose_allow') or ()}

        def row(iid, permit, purpose='Routine', program='Food', state='MO', name='Corner Grill'):
            r = _search_row(iid, name=name, city='Branson', program=program, purpose=purpose, state=state)
            r['permitType'], r['inspectionType'] = permit, 'Branson Food'
            return r
        rows = [row('HIGH', 'Branson Food (High Risk)'), row('LOW', 'Hollister Food (Low Risk)'),
                row('COUNTY', 'County Food (Medium Risk)'),
                # a revisit reprints the routine visit's lines; a complaint visit reports on one thing
                row('REVISIT', 'Branson Food (High Risk)', purpose='Revisit'),
                row('COMPLAINT', 'Branson Food (High Risk)', purpose='Complaint'),
                row('REVISIT2', 'Branson Food (High Risk)', purpose='Revisit - Complaint'),
                row('EXEMPT', 'Hollister Fee Exempt'),
                row('POOL', 'Branson Indoor Recreational Water', program='Recreational Water'),
                row('HOTEL', 'Branson Lodging 51-200 Rooms', program='Hotel'),
                row('SCHOOL', 'County Food (High Risk)', name='Forsyth Elementary School'),
                row('KANSAS', 'Branson Food (Low Risk)', state='KS')]
        kept = [r['inspectionID'] for r in rows
                if not dp._mhd_row_rejection(r, progs, (), dp._mhd_exclude_patterns(cfg), set(), purposes)]
        self.assertEqual(kept, ['HIGH', 'LOW', 'COUNTY', 'SCHOOL'])   # schools since 2026-12-09

    def test_the_reader_never_moves_a_form_tier(self):
        import jev_reader as jr
        self.assertEqual(jr.tier_policy('Taney County MO Health Dept'), 'fixed')
        self.assertEqual(jr.score_policy('Taney County MO Health Dept', None), 'source_tiers')


class VerdictTest(unittest.TestCase):
    def _apply(self, records, caps=None):
        caps = dp.MHD_METRO_JURISDICTIONS[KEY]['verdict_caps'] if caps is None else caps
        dp._mhd_apply_verdicts(records, caps, 'Taney County MO')
        return records

    def test_a_fail_is_a_c_at_best_and_a_closure_an_f(self):
        recs = self._apply([{'_verdict': 'Pass', 'risk_score': 95, 'results': ''},
                            {'_verdict': 'Fail', 'risk_score': 85, 'results': ''},
                            {'_verdict': 'Fail without Closure', 'risk_score': 92, 'results': ''},
                            {'_verdict': 'Fail with Closure', 'risk_score': 90, 'results': ''}])
        self.assertEqual([r['risk_score'] for r in recs], [95, 79, 79, 65])
        self.assertEqual([r['results'] for r in recs],
                         ['Pass', 'Fail', 'Fail without Closure', 'Fail with Closure'])
        self.assertTrue(all('_verdict' not in r for r in recs))

    def test_a_cap_only_lowers(self):
        recs = self._apply([{'_verdict': 'Fail', 'risk_score': 62, 'results': ''},
                            {'_verdict': 'Fail', 'risk_score': 74, 'results': ''},
                            {'_verdict': 'Fail with Closure', 'risk_score': 40, 'results': ''}])
        self.assertEqual([r['risk_score'] for r in recs], [62, 74, 40])

    def test_a_conditional_verdict_would_cap_at_a_c(self):
        recs = self._apply([{'_verdict': 'Conditional Pass', 'risk_score': 93, 'results': ''}],
                           caps=((r'(?i)^fail', 'failed'), (r'(?i)conditional', 'conditional')))
        self.assertEqual(recs[0]['risk_score'], 79)

    def test_a_row_without_a_verdict_keeps_its_score(self):
        recs = self._apply([{'_verdict': '', 'risk_score': 88, 'results': 'x'}, {'risk_score': 70, 'results': ''}])
        self.assertEqual([(r['risk_score'], r['results']) for r in recs], [(88, 'x'), (70, '')])

    def test_a_window_without_verdicts_raises(self):
        recs = [{'_verdict': '', 'risk_score': 90, 'results': ''} for _ in range(dp.DFW_HOLE_UNSCORED_MIN)]
        with self.assertRaises(RuntimeError):
            self._apply(recs)


class FetchTest(unittest.TestCase):
    """One day through the real jurisdiction reader and the real detail
    scorer; only the HTTP calls are replaced."""
    DAY = '2026-11-17 to 2026-11-17'

    def _fetch(self, rows, pages):
        cfg = dp.MHD_METRO_JURISDICTIONS[KEY]
        fake = FakeSearch({(self.DAY, '', ''): rows})

        def detail(session, path, inspection_id):
            return list(pages[inspection_id])
        with mock.patch.object(dp, '_mhd_fetch_inspection_detail', side_effect=detail), \
             mock.patch.object(dp, '_mhd_session', return_value=None), \
             mock.patch.object(dp, '_mhd_is_inspection_page', return_value=True):
            return {r['source_id']: r for r in _run(KEY, cfg, fake, fetch_violations=True,
                                                    since_date='2026-11-17', until_date='2026-11-17')}

    @staticmethod
    def _row(iid, permit, purpose, outcome, city='BRANSON', program='Food', state='MO'):
        r = _search_row(iid, name=f'Grill {iid}', addr=f'{len(iid)} Main St', city=city, program=program,
                        purpose=purpose, state=state, date='2026-11-17T00:00:00.000Z', score=0)
        r['permitType'], r['inspectionType'] = permit, 'Branson Food'
        r['InspectionOutcome'], r['followUpRequired'] = outcome, 'YES' if outcome.startswith('Fail') else 'NO'
        return r

    def test_a_day_of_taney_county(self):
        row = self._row
        rows = [row('PASS', 'Branson Food (High Risk)', 'Routine', 'Pass'),
                row('CLEAN', 'Hollister Food (Low Risk)', 'Routine', 'Pass', city='Hollister'),
                row('FAIL', 'Branson Food (Low Risk)', 'Routine', 'Fail'),
                row('WORSE', 'County Food (High Risk)', 'Routine', 'Fail', city='Forsyth'),
                row('SHUT', 'Branson Food (High Risk)', 'Routine', 'Fail with Closure'),
                row('ROACH', 'Branson Food (High Risk)', 'Routine', 'Pass'),
                row('REVISIT', 'Branson Food (High Risk)', 'Revisit', 'Pass'),
                row('COMPLAINT', 'Branson Food (High Risk)', 'Complaint', 'N/A'),
                row('EXEMPT', 'Branson Fee Exempt', 'Routine', 'Pass'),
                row('POOL', 'Branson Indoor Recreational Water', 'Routine', 'Fail with Closure',
                    program='Recreational Water')]
        pages = {'PASS': [COLD, COBWEB, FLOORS, REPAIR], 'CLEAN': [], 'FAIL': [SOAP, DOOR, FLOORS],
                 'WORSE': [EGGS, SALT, CHLORINE, NO_SANI, COLD, RAW_MENU, SOAP, STEM, FLOORS],
                 'SHUT': [AIR_GAP], 'ROACH': [ROACH, FLOORS]}
        recs = self._fetch(rows, pages)
        self.assertEqual(sorted(recs), ['CLEAN', 'FAIL', 'PASS', 'ROACH', 'SHUT', 'WORSE'])

        a = recs['PASS']
        self.assertEqual([v[1] for v in a['violations']], ['priority', 'core', 'core', 'core'])
        # items 20 (P), 36 (core), 53 (once, core)
        self.assertEqual((a['risk_score'], a['original_score'], a['results']), (100 - 5 - 1 - 1, None, 'Pass'))
        self.assertEqual(a['violations'][1][2],
                         '36: 6-501.111(A-B),(D) Observed cobwebs present underneath the white wooden '
                         'storage shelves.')
        self.assertTrue(all(' - ' not in v[2][:40] and 'Controlling Pests' not in v[2] for v in a['violations']))
        self.assertEqual((a['city'], a['state'], a['metro'], a['source']),
                         ('Branson', 'MO', '', 'Taney County MO Health Dept'))

        self.assertEqual((recs['CLEAN']['risk_score'], recs['CLEAN']['results']), (100, 'Pass'))
        # 97 on its lines; the county failed it, so it reads no better than a C
        self.assertEqual((recs['FAIL']['risk_score'], recs['FAIL']['results']), (79, 'Fail'))
        # nine lines on eight items: 100 - 5 (13) - 5 (14) - 5 (20) - 2 (23) - 2 (8) - 34 - 1 (53)
        worse = recs['WORSE']
        own = dp._mo13_form_score([v[2] for v in worse['violations']])
        self.assertTrue(70 <= own < 80, own)
        # a Fail already under the cap keeps the score its own lines give
        self.assertEqual((worse['risk_score'], worse['results'], worse['city']), (own, 'Fail', 'Forsyth'))
        self.assertEqual((recs['SHUT']['risk_score'], recs['SHUT']['results']), (65, 'Fail with Closure'))
        # a recorded live roach is still a finding once the title is gone
        self.assertTrue(dp._text_forces_f(' ||| '.join(v[2] for v in recs['ROACH']['violations'])))
        self.assertTrue(all('_verdict' not in r for r in recs.values()))


if __name__ == '__main__':
    unittest.main()
