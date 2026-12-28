"""Tests for Tooele County UT's inspection lookup (the CDP Utah site). No
network: the pages are written here in the site's markup, with made-up
places."""
import os
import sys
import unittest

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, ROOT)
import dinescores_pipeline as dp  # noqa: E402


def cell(v, cls='ttc'):
    return f'<td class="{cls}">{v}</td>'


def list_page(rows):
    out = '<html><form><input type="hidden" name="__VIEWSTATE" value="vs" />'
    for k, (num, name, street, town, zip5) in enumerate(rows):
        out += (f'<tr><td><a href="javascript:__doPostBack(&#39;ctl00$PageContent$VW_EST_PUBLIC3TableControlRepeater'
                f'$ctl{k:02d}$btnInspection$_Button&#39;,&#39;&#39;)">Inspections</a></td>'
                + cell('&nbsp;') + cell(num) + cell(name) + cell(street) + cell(town) + cell(zip5) + '</tr>')
    return out + '</form></html>'


def history_page(rows):
    out = '<html><form>'
    for k, r in enumerate(rows):
        out += (f'<tr><td><a href="javascript:__doPostBack(&#39;ctl00$PageContent$INSPECTIONTableControlRepeater'
                f'$ctl{k:02d}$btnViolations$_Button&#39;,&#39;&#39;)">Violations</a></td>'
                + ''.join(cell(x) for x in r) + '</tr>')
    return out + '</form></html>'


def violations_page(lines):
    out = '<html><table><tr><td class="tre">Violation Code Violation Title Comments '
    out += (lines[0][0] + '</td>' + cell(lines[0][1]) + cell(lines[0][2])) if lines else '</td>'
    for code, title, words in lines[1:]:
        out += '</tr><tr>' + cell(code) + cell(title) + cell(words)
    return out + '</tr></table></html>'


ROW = {'number': '45-000001', 'name': 'FABLE GRILL', 'street': '100 MAIN ST', 'town': 'TOOELE', 'zip': '84074'}


class TooeleTests(unittest.TestCase):
    def test_list_rows(self):
        rows = dp._too_list_rows(list_page([('45-000001', 'FABLE GRILL', '100 MAIN ST', 'TOOELE', '84074')]))
        self.assertEqual(rows[0]['name'], 'FABLE GRILL')
        self.assertTrue(rows[0]['button'].endswith('$ctl00$btnInspection$_Button'))

    def test_history_rows(self):
        hist = dp._too_history(history_page([['5/14/2026', '01 - Routine', '&nbsp;', '1', '0'],
                                            ['5/1/2025', '02 - Followup', '&nbsp;', '0', '0']]))
        self.assertEqual([r for _b, r in hist][0], ['5/14/2026', '01 - Routine', '', '1', '0'])

    def test_violations_parse_every_line(self):
        page = violations_page([('3-501.16(A)(2)/(B)', 'COLD HOLDING', 'Sliced ham at 47 F in the prep cooler.'),
                                ('4-501.11', 'GOOD REPAIR', 'Door gasket torn on the reach-in.')])
        self.assertEqual(dp._too_violations(page)[1], ('4-501.11', 'GOOD REPAIR', 'Door gasket torn on the reach-in.'))

    def test_counts_choose_the_critical_lines(self):
        lines = [('4-501.11', 'GOOD REPAIR', 'Door gasket torn on the reach-in.'),
                 ('3-501.16(A)(2)/(B)', 'COLD HOLDING', 'Sliced ham at 47 F in the prep cooler.')]
        rec, why = dp._too_record(ROW, ['5/14/2026', '01 - Routine', '', '1', '1'], lines, 'u')
        tiers = {v[2].split()[0]: v[1] for v in rec['violations']}
        self.assertEqual(tiers['3-501.16(A)(2)/(B)'], 'priority')
        self.assertEqual(tiers['4-501.11'], 'core')
        self.assertEqual(rec['risk_score'], 94)
        self.assertEqual((rec['name'], rec['city'], rec['source_id']), ('Fable Grill', 'Tooele', 'too_45-000001_20260514'))

    def test_lines_that_do_not_number_the_counts_are_unread(self):
        with self.assertRaises(dp._TooUnread):
            dp._too_record(ROW, ['5/14/2026', '01 - Routine', '', '2', '0'], [('4-501.11', 'X', 'Torn.')], 'u')

    def test_a_pest_title_never_ships_alone(self):
        rec, _w = dp._too_record(ROW, ['5/14/2026', '01 - Routine', '', '1', '0'],
                                 [('6-501.111', 'CONTROLLING PESTS', '')], 'u')
        self.assertEqual(rec['violations'][0][2], '6-501.111 Food Code 6-501.111')

    def test_two_routine_visits_of_one_day_keep_their_own_ids(self):
        hist = dp._too_history(history_page([['5/14/2026', '01 - Routine', '&nbsp;', '0', '0'],
                                            ['5/14/2026', '01 - Routine', '&nbsp;', '0', '1'],
                                            ['5/14/2026', '02 - Followup', '&nbsp;', '0', '0'],
                                            ['5/1/2025', '01 - Routine', '&nbsp;', '0', '0']]))
        numbered = dp._too_numbered(hist)
        self.assertEqual([n for _b, _r, n in numbered], [1, 2, 1, 1])
        first, _w = dp._too_record(ROW, numbered[0][1], [], 'u', numbered[0][2])
        second, _w = dp._too_record(ROW, numbered[1][1], [('4-501.11', 'X', 'Door gasket torn.')], 'u',
                                    numbered[1][2])
        self.assertEqual(first['source_id'], 'too_45-000001_20260514')
        self.assertEqual(second['source_id'], 'too_45-000001_20260514_2')


if __name__ == '__main__':
    unittest.main()
