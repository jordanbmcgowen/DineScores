"""Weber-Morgan Health Department UT (Ogden) on Paragon Inspections Online.

The portal's rows carry the Food Code section cited where the other Paragon
databases carry a short title: the 'code_lines' reader, the Priority
Foundation rule for its Critical rows and the hand-typed towns. Report pages
are built here in the site's markup with made-up findings.
"""
import os
import re
import sys
import unittest
from unittest import mock

sys.path.insert(0, os.path.join(os.path.dirname(__file__), '..'))
import dinescores_pipeline as dp
import jev_reader

CFG = dp.IO_PORTALS['webermorgan']
ADVICE = 'Standard advice the department prints for the section; it is never read.'
DATE_MARK_RULE = ('Except when PACKAGING FOOD using a REDUCED OXYGEN PACKAGING method, refrigerated, '
                  'READY-TO-EAT FOOD held for more than 24 hours shall be clearly marked.')
COLD_RULE = 'TIME/TEMPERATURE CONTROL FOR SAFETY FOOD shall be maintained at 41F or less.'
KIT_RULE = 'A test kit that accurately measures the concentration of SANITIZING solutions shall be provided.'
COOLING_RULE = 'Cooling shall be accomplished by using one or more approved methods.'
LEAK_RULE = 'A PLUMBING SYSTEM shall be repaired according to LAW and maintained in good repair.'
PEST_RULE = ('The PREMISES shall be maintained free of insects, rodents, and other pests. The presence of '
             'insects, rodents, and other pests shall be controlled.')
FLOOR_RULE = 'PHYSICAL FACILITIES shall be cleaned as often as necessary to keep them clean.'


def row(code, rule, tier='CRITICAL', words=''):
    obs = f'<TR><TD COLSPAN=2><B>OBSERVATIONS & CORRECTIVE ACTIONS:</B> {words}</TD></TR>' if words is not None else ''
    return ("<TR onMouseOver=\"this.className='bg1'\" onMouseOut=\"this.className=''\">"
            f'<TD ALIGN=center CLASS=bS>{code}</TD><TD CLASS=bS><TABLE CLASS=gt WIDTH=100%>'
            '<THEAD><TR><TH WIDTH=50%><TH WIDTH=50%></TR></THEAD>'
            f'<TR><TD COLSPAN=2><I>{rule}</I></TD></TR><TR><TD><B>{tier}</B></TD></TR>'
            f'<TR><TD COLSPAN=2><B>RECOMMENDED RESOLUTION:</B> {ADVICE}</TD></TR>{obs}</TABLE></TD></TR>')


def report(rows, shown='13 November, 2026'):
    return ('<HTML><BODY><TABLE><TR><TD><B>Inspection Report</B></TD></TR>'
            '<TR><TD><B>Inspection details</B></TD></TR>'
            f'<TR><TD>Inspection Date</TD><TD>{shown}</TD></TR><TR><TD>Inspection Type</TD><TD>Routine</TD></TR>'
            '<TR><TD><B>Violation Details</B></TD></TR>' + ''.join(rows) + '</TABLE></BODY></HTML>')


ROWS = [
    row('3-501.17(A)', DATE_MARK_RULE, words='Cooked pork in the walk-in cooler is dated 11-5.'),
    row('3-501.16(A)(2)', COLD_RULE, words='Sliced tomatoes at 48F on the prep line.'),
    row('4-501.116', KIT_RULE, words='No test strips for the sanitizer.'),
    row('3-501.15', COOLING_RULE, words='Soup cooling in a deep covered pot.'),
    row('5-205.15', LEAK_RULE, words='Leak under the three-compartment sink.'),
    row('6-501.111', PEST_RULE, tier='', words=''),
    row('6-501.12(A)', FLOOR_RULE, tier='', words=''),
]


class ConfigTests(unittest.TestCase):

    def test_the_portal(self):
        self.assertEqual(CFG['db'], 'ut/weberogden/inspect.nsf')
        self.assertEqual((CFG['state'], CFG['default_city'], CFG['metro']), ('UT', 'Ogden', ''))
        self.assertFalse(CFG['grade'])
        self.assertTrue(CFG['code_lines'])
        self.assertIn('Ogden', CFG['towns'])
        self.assertIn('Morgan', CFG['towns'])
        self.assertEqual(CFG['history_start'], '2025-01-01')

    def test_only_this_portal_reads_code_lines_and_towns(self):
        for slug, cfg in dp.IO_PORTALS.items():
            if slug != 'webermorgan':
                self.assertFalse(cfg.get('code_lines'), slug)
                self.assertFalse(cfg.get('towns'), slug)

    def test_the_wrapper_reads_the_portal(self):
        with mock.patch.object(dp, '_fetch_paragon', return_value=['x']) as fetch:
            self.assertEqual(dp.fetch_weber_morgan('2026-11-01', 5), ['x'])
        fetch.assert_called_once_with('webermorgan', '2026-11-01', 5)


class ReportTests(unittest.TestCase):

    def setUp(self):
        self.rows = dp._io_parse_report(report(ROWS), '2026-11-13', CFG)

    def test_a_row_ships_as_its_section_and_the_inspectors_words(self):
        self.assertEqual([r[2] for r in self.rows], [
            '3-501.17(A) Cooked pork in the walk-in cooler is dated 11-5.',
            '3-501.16(A)(2) Sliced tomatoes at 48F on the prep line.',
            '4-501.116 No test strips for the sanitizer.',
            '3-501.15 Soup cooling in a deep covered pot.',
            '5-205.15 Leak under the three-compartment sink.',
            'Food Code 6-501.111',                                  # the rule quoted names every pest
            f'6-501.12(A) {FLOOR_RULE}',                            # no words: the rule's own text
        ])

    def test_the_departments_advice_never_ships(self):
        self.assertNotIn('Standard advice', ' '.join(r[2] for r in self.rows))

    def test_the_parser_keeps_the_departments_mark(self):
        self.assertEqual([r[1] for r in self.rows], ['priority'] * 5 + ['core'] * 2)

    def test_a_critical_row_takes_priority_foundation_where_the_food_code_says_so(self):
        shipped = dp._io_shipped_rows(CFG, self.rows)
        self.assertEqual([r[1] for r in shipped], [
            'priority_foundation',        # 3-501.17(A), date marking
            'priority',                   # 3-501.16(A)(2), cold holding
            'priority_foundation',        # 4-501.116, the sanitizer test kit
            'priority_foundation',        # 3-501.15 with no paragraph: (A) Pf, (B) core
            'priority',                   # 5-205.15: its (A) is Priority
            'core', 'core'])
        self.assertEqual([r[2] for r in shipped], [r[2] for r in self.rows])

    def test_the_quoted_pest_rule_is_no_finding(self):
        line = self.rows[5][2]
        self.assertFalse(dp.has_active_pest_or_sewage(line))
        self.assertEqual(dp.detect_infractions(line), [])

    def test_the_record_scores_the_shipped_tiers(self):
        shipped = dp._io_shipped_rows(CFG, self.rows)
        row_ = {'date': '2026-11-13', 'type': 'Routine', 'score': '', 'unid': 'A' * 32}
        place = {'name': 'Blue Heron Diner', 'street': '123 Maple St', 'city': 'Ogden', 'zip': '84401', 'types': []}
        rec = dp._io_record(CFG, row_, place, shipped)
        self.assertEqual((rec['priority_violations'], rec['priority_foundation_violations'],
                          rec['core_violations']), (2, 3, 2))
        self.assertEqual(rec['risk_score'], 100 - 10 - 6 - 2)
        self.assertEqual(rec['source'], 'Weber-Morgan Health Department')
        self.assertEqual(rec['state'], 'UT')
        self.assertTrue(rec['source_id'].startswith('wmhd_'))
        self.assertIn('ut/weberogden/inspect.nsf', rec['source_url'])

    def test_a_report_of_another_day_is_unread(self):
        with self.assertRaisesRegex(ValueError, 'the report is dated'):
            dp._io_parse_report(report(ROWS), '2026-11-14', CFG)

    def test_a_portal_without_code_lines_ships_title_and_words_as_before(self):
        rows = dp._io_parse_report(report(ROWS[:1]), '2026-11-13', dp.IO_PORTALS['kansascity'])
        self.assertTrue(rows[0][2].endswith(': Cooked pork in the walk-in cooler is dated 11-5.'))
        self.assertFalse(rows[0][2].startswith('3-501.17'))
        self.assertEqual(dp._io_parse_report(report(ROWS[:1]), '2026-11-13'), rows)
        # and its Critical rows are never re-tiered by section
        kc = dp._io_shipped_rows(dp.IO_PORTALS['kansascity'],
                                 [['temperature_control', 'priority', '3-501.17(A) Date mark missing.']])
        self.assertEqual(kc[0][1], 'priority')


class CodeLineTests(unittest.TestCase):

    def test_words_follow_the_section(self):
        self.assertEqual(dp._io_code_line(' 3-501.16(A)(2) ', COLD_RULE, 'Milk at 50F.'), '3-501.16(A)(2) Milk at 50F.')
        self.assertEqual(dp._io_code_line('', COLD_RULE, 'Milk at 50F.'), 'Milk at 50F.')

    def test_a_row_with_no_words_ships_the_rule_unless_it_names_pests_or_sewage(self):
        self.assertEqual(dp._io_code_line('6-501.12(A)', FLOOR_RULE, ''), f'6-501.12(A) {FLOOR_RULE}')
        self.assertEqual(dp._io_code_line('6-501.111', PEST_RULE, ''), 'Food Code 6-501.111')
        self.assertEqual(dp._io_code_line('5-402.13', 'SEWAGE shall be conveyed to the point of disposal.', ''),
                         'Food Code 5-402.13')

    def test_a_row_with_no_section_and_no_words(self):
        self.assertEqual(dp._io_code_line('', PEST_RULE, ''), dp.MHD_PEST_ITEM_TITLE)
        self.assertEqual(dp._io_code_line('', 'SEWAGE shall be conveyed to the point of disposal.', ''),
                         dp.MHD_SEWAGE_ITEM_TITLE)
        self.assertEqual(dp._io_code_line('', '', ''), '')

    def test_the_inspectors_own_pest_words_still_ship(self):
        line = dp._io_code_line('6-501.111', PEST_RULE, 'Mouse droppings under the dish machine.')
        self.assertEqual(line, '6-501.111 Mouse droppings under the dish machine.')
        self.assertTrue(dp.has_active_pest_or_sewage(line))


class PriorityFoundationTests(unittest.TestCase):

    def test_sections_the_food_code_marks_priority_foundation(self):
        for code in ('3-501.17(A)', '4-501.116', '3-501.15', '6-301.11', '6-301.12'):
            self.assertTrue(dp._io_code_is_pf(code), code)

    def test_sections_that_stay_as_the_department_marked_them(self):
        for code in ('3-501.16(A)(2)', '3-501.16', '5-205.15', '2-301.14', 'not a section', ''):
            self.assertFalse(dp._io_code_is_pf(code), code)


class TownTests(unittest.TestCase):

    def test_spellings_of_the_districts_towns(self):
        for typed, town in (
                ('Ogden', 'Ogden'), ('Roy,', 'Roy'), ('N Ogden', 'North Ogden'), ('No. Ogden', 'North Ogden'),
                ('So Ogden', 'South Ogden'), ('S. Ogden', 'South Ogden'), ('W Haven', 'West Haven'),
                ('Marriott/Slaterville', 'Marriott-Slaterville'), ('Marriot Slaterville', 'Marriott-Slaterville'),
                ('Slaterville', 'Marriott-Slaterville'), ('Washington Terr', 'Washington Terrace'),
                ('Wash Terrace', 'Washington Terrace'), ('Pleasant', 'Pleasant View'),
                ('Ogdne', 'Ogden'), ('Unitah', 'Uintah'), ('Eden', 'Eden'), ('Utah', 'Ogden')):
            self.assertEqual(dp._io_town(CFG, typed), town, typed)

    def test_a_town_outside_the_list_stays_as_typed(self):
        for typed in ('Layton', 'Salt Lake City', 'Brigham City'):
            self.assertEqual(dp._io_town(CFG, typed), typed)

    def test_a_portal_with_no_town_list_is_unchanged(self):
        for slug in ('missoula', 'kansascity', 'eiph'):
            cfg = dp.IO_PORTALS[slug]
            self.assertEqual(dp._io_town(cfg, 'Ogdne'), cfg.get('city_map', {}).get('Ogdne', 'Ogdne'))
            self.assertEqual(dp._io_town(cfg, 'N Ogden'), 'N Ogden')


class RegistrationTests(unittest.TestCase):

    def test_the_source_is_scored_on_the_tiers_it_states(self):
        self.assertIn(CFG['source'], jev_reader.SOURCE_TIER_SOURCES)
        self.assertIn(CFG['source'], jev_reader.SOURCE_TIER_SCORE_SOURCES)
        self.assertEqual(jev_reader.tier_policy(CFG['source']), 'fixed')

    def test_on_the_sunday_list(self):
        path = os.path.join(os.path.dirname(__file__), '..', '.github', 'workflows', 'refresh-data.yml')
        with open(path) as f:
            wf = f.read()
        self.assertIn('webermorgan', re.search(r'SUNDAY="([^"]*)"', wf).group(1).split())

    def test_the_slugs_run_the_fetcher(self):
        with open(dp.__file__) as f:
            src = f.read()
        self.assertIn("(('webermorgan', 'ogden'), 'webermorgan')", src)
        self.assertIn("'webermorgan': fetch_weber_morgan", src)


if __name__ == '__main__':
    unittest.main()
