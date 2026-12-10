"""Virginia, Utah County, Montana, Hawaii and the Wyoming counties take a
line's tier from the FDA form item it is filed under (2026-12-10), and the
keyword category reads the inspector's finding, not the department's advice.
No network."""
import os
import sys
import unittest

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, os.path.dirname(HERE))

import dinescores_pipeline as dp   # noqa: E402
import jev_reader as jr            # noqa: E402

FORM_2017 = ('montana', 'casper-natrona', 'soh', 'utah-utahcounty')
FORM_2013 = ('cheyenne-laramie', 'tetonwy')


class ConfigTest(unittest.TestCase):

    def test_the_sources_read_their_form(self):
        cfgs = dp.MHD_METRO_JURISDICTIONS
        vdh = [k for k, c in cfgs.items() if c['display_name'].startswith('VDH ')]
        self.assertEqual(len(vdh), 33)
        for k in vdh + list(FORM_2017):
            self.assertEqual(cfgs[k].get('tiers'), 'wv-form', k)
        for k in FORM_2013:
            self.assertEqual(cfgs[k].get('tiers'), 'fda13-items', k)
        self.assertIs(dp.MHD_TIER_READERS['fda13-items'], dp._fda13_item_tier)
        self.assertIs(dp.MHD_FORM_SCORERS['fda13-items'], dp._fda13_form_score)

    def test_jev_never_moves_their_tiers(self):
        for k in FORM_2017 + FORM_2013 + ('va-loudoun',):
            label = dp.MHD_METRO_JURISDICTIONS[k]['display_name'] + jr.MHD_SOURCE_SUFFIX
            self.assertEqual(jr.tier_policy(label), 'fixed', label)
            self.assertEqual(jr.score_policy(label), 'source_tiers', label)


class Form2017Test(unittest.TestCase):

    def test_virginia(self):
        # 12VAC5-421 sections are Virginia's, not the Food Code's: the item says it
        self.assertEqual(dp._wv_form_tier('10: 12VAC5-421-2310 Observed a sponge at a handsink on the '
                                          'drink line. Corrective Actions: PIC removed the sponge.'),
                         ('priority_foundation', 'item'))
        self.assertEqual(dp._wv_form_tier('47: 4-501.11 The door gaskets of the following unit(s) are '
                                          'damaged: 3 door cooler.'), ('core', 'stated'))
        self.assertEqual(dp._wv_form_tier('22: 12VAC5-421-820 Cheese steak egg rolls in the reach-in '
                                          'measured 56F. Corrective Actions: Maintain at 41F or below '
                                          'to prevent contamination.'), ('priority', 'item'))
        self.assertEqual(dp._wv_form_tier('99: 15.2-2825.D No "no smoking" signs at the entrance.'),
                         (None, None))      # the smoking law: the keyword tier stands

    def test_advice_no_longer_sets_the_tier(self):
        line = ('55: 12VAC5-421-3220 Floor under the fryer is soiled. Corrective Actions: Clean the '
                'floor. Accumulated debris can attract insects and rodents.')
        self.assertEqual(dp._wv_form_tier(line), ('core', 'item'))

    def test_hawaii_montana_casper(self):
        self.assertEqual(dp._wv_form_tier('23: 11-50-34(g) Observed ready to eat foods in the walk-in '
                                          'refrigerator that are unlabeled with discard dates.'),
                         ('priority_foundation', 'item'))
        self.assertEqual(dp._wv_form_tier('22: 3-501.16(A)(2), (B) Carmelized onions in #6 drawer '
                                          'cooler 45.'), ('priority', 'stated'))
        self.assertEqual(dp._wv_form_tier('02: No certified food protection manager on staff.'),
                         ('core', 'item'))

    def test_utah_county_permit_posting_is_core(self):
        line = ('1: 8-304.11(A) Upon acceptance of the PERMIT issued by the REGULATORY AUTHORITY, the '
                'PERMIT HOLDER in order to retain the PERMIT shall Post the PERMIT')
        self.assertEqual(dp._wv_form_tier(line), ('core', 'stated'))
        self.assertEqual(dp._pa_code_tier('8-304.11(C)'), None, 'only the posting paragraph is listed')

    def test_each_item_counts_once(self):
        lines = ['47: 4-501.11 Cooler gasket torn.', '47: 4-501.11 Freezer gasket torn.',
                 '22: 12VAC5-421-820 Milk at 48F.']
        self.assertEqual(dp._wv_form_score(lines), 100 - 1 - 5)


class Form2013Test(unittest.TestCase):

    def test_items(self):
        self.assertEqual(dp._fda13_item_tier('20: 3.50 Cut tomatoes at 49F in the prep top.'),
                         ('priority', 'item'))
        self.assertEqual(dp._fda13_item_tier('21: 3.60 Mango smoothies not date marked.'),
                         ('priority_foundation', 'item'))
        self.assertEqual(dp._fda13_item_tier('37: 3.23 Plates stored upright on the shelves.'),
                         ('core', 'item'))
        self.assertEqual(dp._fda13_item_tier('39: 7.6 Sponges being used to clean interior sinks.'),
                         ('core', 'item'))
        self.assertEqual(dp._fda13_item_tier('Proper cold holding temperatures.'), (None, None))
        self.assertEqual(dp._fda13_item_tier('77: 1.1 Something off the form.'), (None, None))

    def test_plumbing_is_core_unless_backflow(self):
        self.assertEqual(dp._fda13_item_tier('49: 7.20 Leak under the three compartment sink.'),
                         ('core', 'item'))
        self.assertEqual(dp._fda13_item_tier('49: 7.20 No air gap on the ice machine drain line.'),
                         ('priority', 'item'))

    def test_score(self):
        lines = ['20: 3.50 Milk at 47F.', '20: 3.50 Ham at 45F.', '37: 3.23 Plates stored upright.']
        self.assertEqual(dp._fda13_form_score(lines), 100 - 5 - 1)
        self.assertIsNone(dp._fda13_form_score([]))


class CategoryReadsTheFindingTest(unittest.TestCase):

    def test_advice_words_do_not_set_the_category(self):
        line = ('37: 3.23 No drip catcher installed under condenser waste line in walk-in cooler. '
                'Corrective Actions: Install to prevent any miscellaneous contamination.')
        self.assertNotEqual(dp.classify_violation(line)[0], 'cross_contamination')

    def test_the_category_is_the_finding_s(self):
        finding = '22: Observed raw chicken at 52F in the reach-in cooler.'
        line = finding + ' Corrective Actions: Store raw animal foods below ready-to-eat food to prevent contamination.'
        self.assertEqual(dp.classify_violation(line)[:2], dp.classify_violation(finding)[:2])


if __name__ == '__main__':
    unittest.main()
