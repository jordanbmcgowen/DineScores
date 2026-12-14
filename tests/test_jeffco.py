"""Jefferson County CO: Jeffco Public Health's citizen portal.

The portal's answers and inspection pages are built here in its own shapes
with made-up places and findings; nothing is fetched.
"""
import collections
import json
import os
import re
import sys
import unittest
from unittest import mock

sys.path.insert(0, os.path.join(os.path.dirname(__file__), '..'))
import dinescores_pipeline as dp
import jev_reader

LIBRARY = 'Standard sentence of the state library for the item'


def row(code, words, tier='Core', section='retail', corrected='', library=LIBRARY, food='3-501.16(A)(2)',
        stop='.'):
    """A page row as _jfc_page reads it."""
    cite = f' ({food}){stop}' if food else ''
    return {'section': section, 'code': f'{code:02d}', 'title': f'{code:02d}-Form item title',
            'corrected': corrected, 'tier': tier, 'text': f'{code:02d} {library}{cite} {words}'.strip()}


COLD = row(20, 'Cut tomatoes in the reach-in cooler measured 47 F.', 'Priority', 'risk', food='3-501.16(A)(2)')
HANDS = row(10, 'No paper towels at the hand sink beside the grill.', 'Priority Foundation', 'risk',
            food='6-301.12')
FLOOR = row(55, 'Grease and debris on the floor under the fryers.', 'Core', food='6-501.12(A)')
DATES = row(23, 'Sliced turkey opened four days ago carried no date.', 'Priority Foundation', 'risk',
            food='3-501.17')


def page(name='Blue Heron Diner', address='123 35th Ave.', date='10/06/2026', typ='ROUTINE INSPECTION',
         result='Not Pass', rows=()):
    """An inspection's page in the portal's markup."""
    head = ('<section id="tealhead2">Inspection Details<br>\n'
            '<span style="color: black; font-size:12px; font-style: oblique;">\n'
            f'<span style="font-style:normal;">Name: </span>\n {name}<br>\n'
            f'<span style="font-style:normal;">Address: </span>\n {address}<br>\n'
            f'<span style="font-style:normal;">Date: </span>\n {date}&nbsp; &nbsp;\n'
            f'<span style="font-style:normal;">Type: </span>\n {typ}&nbsp; &nbsp;\n'
            f'<span style="font-style:normal;">Inspection Result: </span>\n {result}<br>\n'
            '<!-- <span style="font-style:normal;">Sample: </span> <a href="x.htm">here</a> -->\n'
            '</span>\n</section>\n')
    if not rows:
        return f'<html><body>{head}<p>No violations were cited.</p></body></html>'
    body = ''
    for section, title in (('risk', 'F O O D B O R N E &nbsp; I L L N E S S &nbsp; R I S K &nbsp; F A C T O R S'),
                           ('retail', 'G O O D &nbsp; R E T A I L &nbsp; P R A C T I C E S')):
        mine = [r for r in rows if r['section'] == section]
        if not mine:
            continue
        body += (f'<tr><td colspan=3 style="text-align:center; font-weight:bold;">{title}'
                 '<input type="button" class="button" value="?"></td></tr>\n'
                 '<tr style="font-weight:bold;"><td>Violation Code</td>'
                 + ('<td>Violation Description</td><td>Corrected</td>' if section == 'risk'
                    else '<td colspan=2>Violation Description</td>') + '</tr>\n')
        for r in mine:
            if section == 'risk':
                fixed = (f'<td >\n{r["corrected"]}\n</td>' if r['corrected']
                         else '<td style="background-color:red;">\n\n</td>')
                item = (f'<td>\n{r["code"]}\n</td><td style="text-align:left;"><a href="#">{r["title"]}</a></td>'
                        f'{fixed}')
            else:
                item = (f'<td>\n{r["code"]}\n</td><td style="text-align:left;" colspan=2>'
                        f'<a href="#">{r["title"]}</a></td>')
            tier = f'<b>{r["tier"]}</b>' if r['tier'] else ''
            body += (f'<tr style="text-align:center; font-size:12;">{item}</tr>\n'
                     f'<tr><td colspan=3 style="text-align:left; font-size:12;">\n{r["text"]} {tier}\n</td></tr>\n')
    return (f'<html><body>{head}<table border="1" cellspacing="0" cellpadding="2" align="center">\n{body}'
            '</table><p>Questions? Contact the department.</p></body></html>')


def visit(ident, date, typ='Routine Inspection', result='Pass', rows=()):
    """A visit as _jfc_visits answers it, with the page rows it would read."""
    y = f'{date[6:]}-{date[:2]}-{date[3:5]}'
    rows = list(rows)
    return {'id': str(ident), 'pid': f'p{ident}', 'date': y, 'type': typ, 'result': result,
            'risk': sum(1 for r in rows if r['section'] == 'risk'),
            'ppf': sum(1 for r in rows if r['tier'] != 'Core'), 'total': len(rows), '_rows': rows, '_shown': date}


PLACE = {'id': '700001', 'fid': 'f700001', 'listed': 'Blue Heron Diner', 'name': 'Blue Heron Diner',
         'street': '123 W 35th Ave', 'city': 'Lakewood', 'zip': '80214', 'kind': '', 'type': 'Full service'}


def _records(visits, unread=(), start='2025-01-01', until='9999-12-31', place=PLACE):
    skipped = collections.Counter()
    asked = []

    def read(v):
        asked.append(v['id'])
        if v['id'] in unread:
            raise dp._JfcUnread('HTTP 500')
        return v['_rows']

    out, lost = dp._jfc_place_records(visits, place, start, until, read, skipped)
    return out, lost, skipped, asked


def _list_row(name, address='123 W 35Th AVE', city='LAKEWOOD', zip5='80214', rsn='700001'):
    return {'Name': name, 'Address': address, 'City': city, 'Zip': zip5, 'Actions': 'Detail',
            'FOLDERRSN': rsn, '_id': f'f{rsn}'}


class ListTests(unittest.TestCase):

    def test_a_row_becomes_a_place_with_the_street_and_town_normalised(self):
        place, why = dp._jfc_place(_list_row('MESA GRILL', '123 W 35Th AVE', 'LAKEWOOD', '80214', '700009'))
        self.assertEqual(why, '')
        self.assertEqual((place['name'], place['street'], place['city'], place['zip'], place['id'], place['fid']),
                         ('Mesa Grill', '123 W 35th Ave', 'Lakewood', '80214', '700009', 'f700009'))
        self.assertEqual(place['listed'], 'MESA GRILL')

    def test_streets_keep_the_countys_capitals_but_for_type_and_ordinal(self):
        for typed, shipped in (('34375 S Us Hwy 285', '34375 S US Hwy 285'), ('26295 Hill Top DR', '26295 Hill Top Dr'),
                               ('100 McIntyre ST', '100 McIntyre St'), ('7777 W 1St PL', '7777 W 1st Pl'),
                               ('500 E NE Frontage RD', '500 E NE Frontage Rd'), ('12 Wadsworth BLVD', '12 Wadsworth Blvd')):
            self.assertEqual(dp._jfc_street(typed), shipped)

    def test_an_unincorporated_row_takes_its_zips_town(self):
        self.assertEqual(dp._jfc_town('Unincorporated', '80439'), 'Evergreen')
        self.assertEqual(dp._jfc_town('', '80401'), 'Golden')
        self.assertEqual(dp._jfc_town('wheat ridge', '80033'), 'Wheat Ridge')
        self.assertEqual(dp._jfc_place(_list_row('Blue Heron Diner', city='Jefferson County', zip5='99999')),
                         (None, 'no town'))

    def test_rows_with_no_street_or_zip_are_never_opened(self):
        self.assertEqual(dp._jfc_place(_list_row('Cedar Taco Truck', 'Mobile Unit', 'Jefferson County', ''))[1],
                         'no street (mobile units)')
        self.assertEqual(dp._jfc_place(_list_row('Cedar Tacos', '123 W 35Th AVE Mobile Unit'))[1],
                         'no street (mobile units)')
        self.assertEqual(dp._jfc_place(_list_row('Blue Heron Diner', zip5=''))[1], 'no ZIP')

    def test_names_that_are_not_restaurants_are_left_out(self):
        for name in ('Birch Motel', 'Harbor Inn & Suites', 'Elks Lodge 9999', 'VFW Post 9999', 'St. Brendan Parish',
                     'Summit Fuel Center', 'Pine Liquor', 'Breakroom Canteen', 'Pioneer Stadium Concessions',
                     'Summit Detention Center', 'Lupine Food Pantry', 'Alpine Wholesale Foods'):
            self.assertIsNone(dp._jfc_place(_list_row(name))[0], name)

    def test_names_that_only_look_like_them_stay(self):
        for name in ('Costco Wholesale #999', 'Church Ranch Cafe', 'Harbor Inn Bar & Grill', 'Juniper Catering',
                     'Juniper BBQ & Catering', 'Golden Diner'):
            place, why = dp._jfc_place(_list_row(name))
            self.assertEqual(why, '', name)
            self.assertEqual(place['kind'], '', name)

    def test_kitchens_that_are_not_restaurants_are_tagged(self):
        for name, kind in (('Aspen Elementary School', 'school'), ('Evergreen Hospital Cafe', 'hospital'),
                           ('Maple Assisted Living', 'care'), ('Columbine Child Care Center', 'childcare'),
                           ('Ridge Senior Center', 'senior')):
            self.assertEqual(dp._jfc_place(_list_row(name))[0]['kind'], kind, name)

    def test_the_licence_type_decides_what_ships(self):
        diner = dict(PLACE, type='')
        school = dict(PLACE, listed='Aspen Elementary School', kind='school')

        def ships(kind, place=diner, status='Active'):
            return dp._jfc_type_ships({'Type': f'Retail Food - {kind} - Risk Category 2', 'Status': status}, place)

        self.assertEqual(ships('Full service'), ('Full service', ''))
        self.assertEqual(ships('Limited menu'), ('Limited menu', ''))
        self.assertEqual(ships('Grocery'), ('Grocery', ''))
        self.assertEqual(ships('Institution', school), ('Institution', ''))
        self.assertEqual(ships('Institution'), ('Institution', 'licence type Institution'))
        for kind in ('Mobile unit', 'Caterer', 'Seasonal', 'Something new'):
            self.assertTrue(ships(kind)[1], kind)
        self.assertTrue(ships('Full service', status='Closed')[1])
        self.assertEqual(dp._jfc_type_ships({'Type': 'Retail Food - Grocery - Not Risked', 'Status': 'Active'}, diner),
                         ('Grocery', ''))
        self.assertEqual(dp._jfc_type_ships({'Type': 'Pool', 'Status': 'Active'}, diner)[1], 'licence type unknown')

    def test_a_school_filed_without_the_word_is_a_school_on_an_institution_licence(self):
        # The district lists '<Name> Middle', '<Name> High', '<Name> Primary'.
        for name in ('CEDAR HOLLOW MIDDLE', 'Juniper Ridge High', 'Quartz Creek Primary', 'Pine Bluff K-8',
                     'Sage Meadow Elementary'):
            place = dp._jfc_place(_list_row(name))[0]
            self.assertEqual(dp._jfc_licence_kind('Institution', place), 'school', name)
            self.assertEqual(dp._jfc_type_ships({'Type': 'Retail Food - Institution - Risk Category 3',
                                                 'Status': 'Active'}, place), ('Institution', ''), name)
        # A restaurant's name can end the same way: only the licence makes it a school.
        bar = dp._jfc_place(_list_row('Rocky Mountain High'))[0]
        self.assertEqual(bar['kind'], '')
        self.assertEqual(dp._jfc_licence_kind('Full service', bar), '')
        # An Institution licence that names no kind and no level still ships nothing.
        home = dp._jfc_place(_list_row('Larkspur Estates'))[0]
        self.assertEqual(dp._jfc_licence_kind('Institution', home), '')
        self.assertEqual(dp._jfc_type_ships({'Type': 'Retail Food - Institution - Risk Category 3',
                                             'Status': 'Active'}, home)[1], 'licence type Institution')
        # A name that names its kind keeps it whatever the licence.
        care = dict(home, kind='care')
        self.assertEqual(dp._jfc_licence_kind('Full service', care), 'care')


class TableTests(unittest.TestCase):

    def test_a_transaction_answer_is_read_by_column(self):
        cols = dp._jfc_table([{'columnName': 'Name', 'columnValues': ['A', 'B']},
                              {'columnName': 'Zip', 'columnValues': ['80214', '80401']}])
        self.assertEqual(dp._jfc_rows(cols), [{'Name': 'A', 'Zip': '80214'}, {'Name': 'B', 'Zip': '80401'}])
        self.assertEqual(dp._jfc_rows(dp._jfc_table([])), [])

    def test_an_answer_that_is_no_table_is_unread(self):
        for bad in ({'error': 'x'}, [{'x': 1}], 'nope',
                    [{'columnName': 'A', 'columnValues': ['1']}, {'columnName': 'B', 'columnValues': []}]):
            with self.assertRaises(dp._JfcUnread):
                dp._jfc_table(bad)

    def test_the_inspection_list_is_read_oldest_first(self):
        cols = {'Inspection Date': ['10/20/2026', '10/06/2026', '03/01/2025', 'soon', '01/05/2031'],
                'Inspection Result': ['<span style="color:green;">Pass</span>', '<span>Not Pass</span>', 'Pass',
                                      'Pass', 'Pass'],
                'Inspection Type': ['<span>Re-Inspection</span>', '<span>Routine Inspection</span>',
                                    'Routine Inspection', 'Routine Inspection', 'Routine Inspection'],
                'Foodborne Ill Risk': ['0', '2', '', '0', '0'], 'Priority/Priority Fndn.': ['0', '2', '0', '0', '0'],
                'Total Violations': ['1', '3', '0', '0', '0'], 'Actions': ['Detail'] * 5,
                'PROCESSRSN': ['900210', '900200', '900100', '900300', '900400'],
                '_id': ['p900210', 'p900200', 'p900100', 'p900300', 'p900400']}
        got = dp._jfc_visits(cols, '2026-12-12')
        self.assertEqual([(v['id'], v['date'], v['type'], v['result'], v['risk'], v['ppf'], v['total']) for v in got],
                         [('900100', '2025-03-01', 'Routine Inspection', 'Pass', None, 0, 0),
                          ('900200', '2026-10-06', 'Routine Inspection', 'Not Pass', 2, 2, 3),
                          ('900210', '2026-10-20', 'Re-Inspection', 'Pass', 0, 0, 1)])
        self.assertEqual(got[1]['pid'], 'p900200')

    def test_visits_of_one_day_are_read_in_the_order_they_were_entered(self):
        cols = {'Inspection Date': ['07/20/2026', '07/20/2026'],
                'Inspection Result': ['Re-opening Approved', 'Imminent Health Closure'],
                'Inspection Type': ['Imminent Health Re-Opening Inspection', 'Routine Inspection'],
                'Foodborne Ill Risk': ['1', '1'], 'Priority/Priority Fndn.': ['2', '2'],
                'Total Violations': ['4', '4'], 'Actions': ['Detail'] * 2,
                'PROCESSRSN': ['900310', '900300'], '_id': ['p900310', 'p900300']}
        self.assertEqual([v['id'] for v in dp._jfc_visits(cols, '2026-12-12')], ['900300', '900310'])


class PageTests(unittest.TestCase):

    def test_a_page_reads_as_its_header_and_rows(self):
        got = dp._jfc_page(page(rows=[dict(COLD, corrected='10/06/2026'), HANDS, FLOOR]))
        self.assertEqual(got['head'], {'Name': 'Blue Heron Diner', 'Address': '123 35th Ave.', 'Date': '10/06/2026',
                                       'Type': 'ROUTINE INSPECTION', 'Inspection Result': 'Not Pass'})
        self.assertEqual(got['problems'], [])
        self.assertEqual([(r['section'], r['code'], r['tier'], r['corrected']) for r in got['rows']],
                         [('risk', '20', 'Priority', '10/06/2026'), ('risk', '10', 'Priority Foundation', ''),
                          ('retail', '55', 'Core', '')])
        self.assertEqual(got['rows'][0]['text'], COLD['text'])
        self.assertEqual(got['rows'][0]['title'], '20-Form item title')

    def test_a_clean_page_has_no_rows_and_no_header_is_no_page(self):
        self.assertEqual(dp._jfc_page(page(result='Pass'))['rows'], [])
        self.assertIsNone(dp._jfc_page('<html><body>Session expired</body></html>'))

    def test_a_page_is_read_only_as_the_list_rows_own(self):
        v = visit(900200, '10/06/2026', result='Not Pass', rows=[COLD, HANDS, FLOOR])
        text = page(rows=v['_rows'])
        self.assertEqual(len(dp._jfc_page_rows(text, PLACE, v)), 3)
        for other in (dict(v, date='2026-10-07'), dict(v, type='Re-Inspection'), dict(v, result='Pass'),
                      dict(v, total=4), dict(v, risk=1), dict(v, ppf=1)):
            with self.assertRaises(dp._JfcUnread):
                dp._jfc_page_rows(text, PLACE, other)

    def test_another_establishments_page_is_unread(self):
        v = visit(900200, '10/06/2026', result='Not Pass', rows=[FLOOR])
        with self.assertRaises(dp._JfcUnread):
            dp._jfc_page_rows(page(name='Red Fox Cafe', address='900 Elm St.', rows=[FLOOR]), PLACE, v)
        # a name the page spells another way still reads at the listed house number
        self.assertEqual(len(dp._jfc_page_rows(page(name='Blue Heron Diner & Bar', rows=[FLOOR]), PLACE, v)), 1)

    def test_a_row_with_no_tier_or_item_is_unread(self):
        v = visit(900200, '10/06/2026', result='Not Pass', rows=[FLOOR])
        for bad in (dict(FLOOR, tier=''), dict(FLOOR, code='A1'), dict(FLOOR, code='00')):
            with self.assertRaises(dp._JfcUnread):
                dp._jfc_page_rows(page(rows=[bad]), PLACE, v)

    def test_a_table_that_does_not_pair_items_and_words_is_unread(self):
        v = visit(900200, '10/06/2026', result='Not Pass', rows=[FLOOR])
        text = page(rows=[FLOOR])
        cut = re.sub(r'<tr><td colspan=3 style="text-align:left; font-size:12;">.*?</tr>', '', text, flags=re.S)
        self.assertEqual(dp._jfc_page(cut)['problems'], ['an item with no text'])
        with self.assertRaises(dp._JfcUnread):
            dp._jfc_page_rows(cut, PLACE, v)


class LineTests(unittest.TestCase):

    def _line(self, r, day='2026-10-06'):
        return dp._jfc_lines([r], day)[0][0]

    def test_a_line_is_the_item_and_the_inspectors_words(self):
        self.assertEqual(self._line(COLD)[1:],
                         ['priority', '20: Cut tomatoes in the reach-in cooler measured 47 F.'])
        self.assertEqual(self._line(HANDS)[1], 'priority_foundation')
        self.assertEqual(self._line(FLOOR)[1], 'core')
        self.assertNotIn('Standard sentence', self._line(FLOOR)[2])

    def test_the_section_is_cut_with_or_without_its_full_stop(self):
        self.assertEqual(self._line(dict(row(55, 'Grease and debris on the floor under the fryers.', stop='')))[2],
                         '55: Grease and debris on the floor under the fryers.')

    def test_next_to_no_words_ship_with_the_librarys_sentence(self):
        self.assertEqual(self._line(row(47, 'Observed.'))[2], f'47: {LIBRARY}. Observed.')
        self.assertEqual(self._line(row(47, ''))[2], f'47: {LIBRARY}')

    def test_a_sentence_that_names_pests_or_sewage_never_ships(self):
        pests = 'The premises shall be maintained free of insects, rodents and other pests'
        self.assertEqual(self._line(row(38, 'See above.', library=pests, food='6-501.111'))[2],
                         f'38: {dp.MHD_PEST_ITEM_TITLE}. See above.')
        self.assertEqual(self._line(row(52, '', library='Sewage shall be disposed of through an approved system'))[2],
                         '52: Wastewater properly disposed')
        self.assertEqual(self._line(row(55, 'Noted.', library=pests, food='6-501.111'))[2],
                         '55: Food Code 6-501.111. Noted.')
        self.assertFalse(dp.has_active_pest_or_sewage(self._line(row(38, '', library=pests, food='6-501.111'))[2]))

    def test_the_inspectors_own_pest_words_ship(self):
        text = self._line(row(38, 'Rodent droppings on the dry storage shelves and behind the ice machine.',
                              library='Pests shall be controlled', food='6-501.111'))[2]
        self.assertEqual(text, '38: Rodent droppings on the dry storage shelves and behind the ice machine.')
        self.assertTrue(dp.has_active_pest_or_sewage(text))

    def test_a_row_with_no_section_ships_whole(self):
        self.assertEqual(self._line(row(55, 'Grease and debris on the floor under the fryers.', library='', food=''))[2],
                         '55: Grease and debris on the floor under the fryers.')

    def test_corrected_on_the_day_is_said_once(self):
        fixed = dict(COLD, corrected='10/06/2026')
        self.assertEqual(self._line(fixed)[2],
                         '20: Cut tomatoes in the reach-in cooler measured 47 F. Corrected on site.')
        self.assertNotIn('Corrected on site', self._line(dict(COLD, corrected='10/09/2026'))[2])
        said = dict(row(20, 'Cut tomatoes measured 47 F; corrected by discarding them.', 'Priority', 'risk'),
                    corrected='10/06/2026')
        self.assertEqual(self._line(said)[2].count('orrected'), 1)

    def test_contacts_are_taken_out_of_the_words(self):
        text = self._line(row(55, 'Send the repair invoice to pat@example.com or call 303-555-0100 by Friday.'))[2]
        self.assertNotIn('@', text)
        self.assertNotIn('555-0100', text)

    def test_each_item_counts_once_at_its_most_severe_row(self):
        rows = [COLD, dict(COLD, tier='Priority Foundation'), HANDS, FLOOR, dict(FLOOR), row(47, 'Torn gasket.')]
        lines, pv, pfv, cv = dp._jfc_lines(rows, '2026-10-06')
        self.assertEqual((len(lines), pv, pfv, cv), (6, 1, 1, 2))


class PlaceRecordTests(unittest.TestCase):

    def test_a_routine_visit_is_graded_on_its_rows(self):
        out, lost, skipped, _ = _records([visit(900200, '10/06/2026', result='Not Pass', rows=[COLD, HANDS, FLOOR])])
        self.assertEqual((lost, dict(skipped)), ([], {}))
        rec = out[0]
        self.assertEqual((rec['risk_score'], rec['priority_violations'], rec['priority_foundation_violations'],
                          rec['core_violations'], rec['total_violations']), (92, 1, 1, 1, 3))
        self.assertEqual((rec['inspection_type'], rec['results'], rec['original_score']),
                         ('Routine Inspection', 'Not Pass', None))
        self.assertEqual((rec['name'], rec['address'], rec['city'], rec['state'], rec['zip'], rec['metro']),
                         ('Blue Heron Diner', '123 W 35th Ave', 'Lakewood', 'CO', '80214', ''))
        self.assertEqual((rec['source'], rec['source_url'], rec['source_id'], rec['facility_type']),
                         (dp.JFC_SOURCE, dp.JFC_SEARCH_PAGE, 'jfc_900200', 'Full service'))

    def test_a_visit_the_list_counts_nothing_for_ships_clean_with_no_page_read(self):
        out, _lost, _skipped, asked = _records([visit(900100, '03/01/2025')])
        self.assertEqual((out[0]['risk_score'], out[0]['violations'], asked), (100, [], []))

    def test_a_reinspection_is_graded_on_its_own_rows(self):
        out, *_ = _records([visit(900200, '10/06/2026', result='Not Pass', rows=[COLD, HANDS, FLOOR]),
                            visit(900210, '10/20/2026', 'Re-Inspection', rows=[FLOOR])])
        self.assertEqual([(r['inspection_type'], r['risk_score']) for r in out],
                         [('Routine Inspection', 92), ('Re-Inspection', 99)])

    def test_a_closure_is_capped_and_the_approved_reopening_follows(self):
        out, lost, skipped, asked = _records([
            visit(900300, '11/02/2026', result='Enforcement Closure', rows=[COLD, FLOOR]),
            visit(900310, '11/04/2026', 'Enforcement Re-Opening Inspection', 'Re-opening Approved',
                  rows=[COLD, FLOOR])])
        self.assertEqual((lost, dict(skipped), asked), ([], {}, ['900300']))
        self.assertEqual((out[0]['risk_score'], out[0]['results']), (dp.JFC_CLOSED_CAP, 'Closed'))
        self.assertEqual((out[1]['risk_score'], out[1]['results'], out[1]['followup_status'], out[1]['violations']),
                         (None, 'Cleared to reopen', dp.REOPENING_STATUS, []))
        self.assertEqual(out[1]['source_url'], dp.JFC_SEARCH_PAGE)

    def test_a_low_score_under_a_closure_stays_below_the_cap(self):
        rows = [row(i, 'Something serious was seen at this station today.', 'Priority', 'risk') for i in range(1, 9)]
        out, *_ = _records([visit(900300, '11/02/2026', result='Temporary Closure', rows=rows)])
        self.assertEqual((out[0]['risk_score'], out[0]['results']), (60, 'Closed'))

    def test_a_closure_for_a_fire_does_not_change_the_grade(self):
        fire = row(47, 'The kitchen experienced a fire overnight; the hood and line must be rebuilt before use.')
        out, _lost, skipped, _ = _records([
            visit(900300, '11/02/2026', result='Temporary Closure', rows=[fire]),
            visit(900305, '11/09/2026', 'Re-Inspection', 'Temporary Closure', rows=[fire])])
        self.assertEqual([(r['risk_score'], r['results']) for r in out], [(99, 'Temporary Closure')])
        self.assertEqual(dict(skipped), {'a visit that found the place still closed': 1})
        out, _lost, skipped, _ = _records([visit(900305, '11/09/2026', 'Re-Inspection', 'Temporary Closure',
                                                 rows=[fire])])
        self.assertEqual((out, dict(skipped)), ([], {'a closure for a fire or building work': 1}))
        roaches = row(38, 'Live roaches behind the line after the fire damage was cleared.')
        out, *_ = _records([visit(900300, '11/02/2026', result='Temporary Closure', rows=[fire, roaches])])
        self.assertEqual(out[0]['results'], 'Closed')

    def test_a_closure_that_cites_nothing_ships_nothing_and_the_place_stays_closed(self):
        out, lost, skipped, _ = _records([
            visit(900300, '11/02/2026', result='Enforcement Closure'),
            visit(900305, '11/05/2026', 'Re-Inspection', 'Enforcement Closure', rows=[FLOOR]),
            visit(900310, '11/09/2026', 'Enforcement Re-Opening Inspection', 'Re-opening Approved')])
        self.assertEqual([r.get('followup_status') for r in out], [dp.REOPENING_STATUS])
        self.assertEqual(dict(skipped), {'a closure that cites nothing': 1,
                                         'a visit that found the place still closed': 1})
        self.assertEqual(lost, [])

    def test_an_imminent_health_closure_is_a_closure_and_its_reopening_follows(self):
        backup = row(52, 'Waste water was backing up from the floor drain on the cook line.', 'Priority')
        out, lost, skipped, asked = _records([
            visit(900300, '11/02/2026', result='Imminent Health Closure', rows=[backup]),
            visit(900310, '11/03/2026', 'Imminent Health Re-Opening Inspection', 'Re-opening Approved')])
        self.assertEqual((lost, dict(skipped), asked), ([], {}, ['900300']))
        self.assertEqual([(r['inspection_date'], r['risk_score'], r['results'], r.get('followup_status')) for r in out],
                         [('2026-11-02', dp.JFC_CLOSED_CAP, 'Closed', None),
                          ('2026-11-03', None, 'Cleared to reopen', dp.REOPENING_STATUS)])

    def test_an_imminent_health_closure_that_cites_nothing_is_still_an_f(self):
        out, lost, skipped, asked = _records([
            visit(900300, '11/02/2026', result='Imminent Health Closure'),
            visit(900310, '11/03/2026', 'Imminent Health Re-Opening Inspection', 'Re-opening Approved')])
        self.assertEqual((lost, dict(skipped), asked), ([], {}, []))
        self.assertEqual((out[0]['risk_score'], out[0]['results'], out[0]['violations'], out[0]['total_violations']),
                         (dp.JFC_CLOSED_CAP, 'Closed', [], 0))
        self.assertEqual(out[1]['followup_status'], dp.REOPENING_STATUS)

    def test_a_reopening_on_the_day_of_the_closure_reprints_its_rows_and_is_not_graded(self):
        water = row(50, 'No hot water at any fixture in the kitchen; the place closed until it was restored.',
                    'Priority Foundation')
        out, lost, skipped, asked = _records([
            visit(900300, '11/02/2026', result='Imminent Health Closure', rows=[water, FLOOR]),
            visit(900310, '11/02/2026', 'Imminent Health Re-Opening Inspection', 'Re-opening Approved',
                  rows=[water, FLOOR])])
        self.assertEqual((lost, dict(skipped), asked), ([], {}, ['900300']))
        self.assertEqual([(r['source_id'], r['risk_score'], r.get('followup_status')) for r in out],
                         [('jfc_900300', dp.JFC_CLOSED_CAP, None), ('jfc_900310', None, dp.REOPENING_STATUS)])

    def test_an_imminent_health_closure_for_a_fire_does_not_change_the_grade(self):
        fire = row(47, 'The kitchen experienced a fire overnight; the hood and line must be rebuilt before use.')
        out, *_ = _records([visit(900300, '11/02/2026', result='Imminent Health Closure', rows=[fire])])
        self.assertEqual([(r['risk_score'], r['results']) for r in out], [(99, 'Imminent Health Closure')])

    def test_a_closure_before_the_window_still_makes_the_next_one_a_repeat(self):
        out, _lost, skipped, _ = _records([
            visit(900300, '11/02/2024', result='Enforcement Closure', rows=[COLD]),
            visit(900305, '01/05/2025', 'Re-Inspection', 'Enforcement Closure', rows=[COLD]),
            visit(900310, '01/09/2025', 'Enforcement Re-Opening Inspection', 'Re-opening Approved'),
            visit(900400, '06/02/2025', rows=[FLOOR])])
        self.assertEqual([(r['inspection_date'], r.get('followup_status'), r['risk_score']) for r in out],
                         [('2025-01-09', dp.REOPENING_STATUS, None), ('2025-06-02', None, 99)])
        self.assertEqual(dict(skipped), {'a visit that found the place still closed': 1})

    def test_visits_the_reader_does_not_know_ship_nothing(self):
        out, lost, skipped, _ = _records([
            visit(900500, '09/01/2026', 'Complaint Investigation', rows=[FLOOR]),
            visit(900510, '09/02/2026', result='Deferred', rows=[FLOOR]),
            visit(900520, '09/03/2026', 'Enforcement Re-Opening Inspection', 'Not Approved')])
        self.assertEqual((out, lost), ([], []))
        self.assertEqual(dict(skipped), {'another visit type: Complaint Investigation': 1,
                                         'a result the reader does not know: Deferred': 1,
                                         'a re-opening visit that approved nothing': 1})

    def test_only_visits_in_the_window_ship(self):
        visits = [visit(900100, '03/01/2025', rows=[FLOOR]), visit(900200, '10/06/2026', rows=[COLD])]
        out, _lost, _skipped, asked = _records(visits, start='2026-09-01')
        self.assertEqual(([r['inspection_date'] for r in out], asked), (['2026-10-06'], ['900200']))
        out, *_ = _records(visits, until='2025-12-31')
        self.assertEqual([r['inspection_date'] for r in out], ['2025-03-01'])

    def test_an_unread_visit_is_lost_and_the_others_ship(self):
        visits = [visit(900100, '03/01/2025', rows=[FLOOR]), visit(900200, '10/06/2026', rows=[COLD]),
                  dict(visit(900250, '10/30/2026'), total=None)]
        out, lost, _skipped, _ = _records(visits, unread={'900200'})
        self.assertEqual([r['inspection_date'] for r in out], ['2025-03-01'])
        self.assertEqual(lost, [('2026-10-06', '900200', 'HTTP 500'),
                                ('2026-10-30', '900250', 'no violation count on the list')])


class _Answer:
    def __init__(self, status=200, payload=None, token='', text=None):
        self.status_code = status
        self.headers = {'x-auth-token': token} if token else {}
        self._payload = payload
        self.text = text if text is not None else json.dumps(payload)

    def json(self):
        if self._payload is None:
            raise ValueError('no JSON')
        return self._payload


class _Wire:
    """A requests.Session that answers from a script and records the calls."""

    def __init__(self, answers):
        self.headers = {}
        self.answers = list(answers)
        self.calls = []

    def post(self, url, json=None, headers=None, timeout=None):
        self.calls.append(('POST', url.replace(dp.JFC_REST, ''), json, (headers or {}).get('Authorization')))
        return self.answers.pop(0)

    def get(self, url, params=None, timeout=None):
        self.calls.append(('GET', url, params, None))
        return self.answers.pop(0)


def _config(code):
    return {'allEstablishments': {'dataTable': {'dataLoad': {'parameters': {'transactionCode': code}}}},
            'inspectionDateRange': {'dataTable': {'dataLoad': {'parameters': {'transactionCode': code + 'D'}}}}}


class SessionTests(unittest.TestCase):

    def _session(self, answers):
        with mock.patch.object(dp.requests, 'Session', lambda: _Wire(answers)):
            return dp._JfcSession()

    def setUp(self):
        patcher = mock.patch.object(dp.time, 'sleep')
        patcher.start()
        self.addCleanup(patcher.stop)

    def test_every_answer_hands_over_the_next_token(self):
        table = [{'columnName': 'Name', 'columnValues': ['A']}]
        s = self._session([_Answer(token='t1'), _Answer(payload=_config('LIST'), token='t2'),
                           _Answer(payload=table, token='t3')])
        self.assertEqual(s.listing(), {'Name': ['A']})
        self.assertEqual([(c[1], c[3]) for c in s.s.calls],
                         [('securityservice/publicAccessToken/', None),
                          ('configurationservices/pageConfiguration/', 'Bearer t1'),
                          ('amandaservice/executeCustomTransaction/', 'Bearer t2')])
        self.assertEqual(s.s.calls[0][2], {'currentPage': dp.JFC_PUBLIC_PAGE})
        self.assertEqual(s.s.calls[2][2], {'transactionCode': 'LIST', 'transactionParameters': []})
        self.assertEqual(s.tok, 't3')
        self.assertEqual(s.s.headers['User-Agent'], dp.NOMINATIM_USER_AGENT)

    def test_the_date_search_sends_both_days(self):
        s = self._session([_Answer(token='t1'), _Answer(payload=_config('LIST'), token='t2'),
                           _Answer(payload=[], token='t3')])
        self.assertEqual(s.dated('2026-11-20', '2026-12-14'), {})
        self.assertEqual(s.s.calls[2][2], {'transactionCode': 'LISTD', 'transactionParameters': [
            {'fieldName': 'fromDate', 'fieldValue': '2026-11-20'}, {'fieldName': 'toDate', 'fieldValue': '2026-12-14'}]})

    def test_an_inspection_page_starts_from_a_new_token(self):
        s = self._session([_Answer(token='t1'), _Answer(payload=_config('LIST'), token='t2'),
                           _Answer(payload={'actionResponse': '1'}, token='t3'),
                           _Answer(payload={'actionResponse': '1'}, token='t4'),
                           _Answer(text='<html>page</html>')])
        self.assertEqual(s.page('f700001', 'p900200'), '<html>page</html>')
        calls = s.s.calls
        self.assertEqual(calls[2][2], {'section': 'allEstablishments', 'buttonAction': 'Detail',
                                       'param': '{"folderId": "f700001"}', 'currentPage': dp.JFC_LIST_PAGE})
        self.assertEqual(calls[3][2], {'section': 'main', 'buttonAction': 'Detail',
                                       'param': '{"processId": "p900200"}', 'currentPage': 'folder-process'})
        self.assertEqual(calls[4][:3], ('GET', dp.JFC_REPORT_PAGE, {'x-auth-token': 't4', 'isSelfPost': 'Y'}))

    def test_a_refused_token_is_a_block_and_an_error_is_unread(self):
        for status in (401, 403):
            with self.assertRaises(dp._JfcBlocked):
                self._session([_Answer(status=status)]).token()
        with self.assertRaises(dp._JfcUnread):
            self._session([_Answer(status=500)]).token()
        with self.assertRaises(dp._JfcUnread):
            self._session([_Answer()]).token()          # no token header
        s = self._session([_Answer(token='t1'), _Answer(status=401, payload={'message': 'Invalid page overwrite'})])
        s.token()
        with self.assertRaises(dp._JfcUnread):
            s.config(dp.JFC_LIST_PAGE)
        s = self._session([_Answer(token='t1'), _Answer(status=403, text='Access Denied')])
        s.token()
        with self.assertRaises(dp._JfcBlocked):
            s.config(dp.JFC_LIST_PAGE)

    def test_a_page_the_portal_does_not_open_is_unread(self):
        s = self._session([_Answer(token='t1'), _Answer(payload=_config('LIST'), token='t2'),
                           _Answer(payload={'actionResponse': '0'}, token='t3')])
        with self.assertRaises(dp._JfcUnread):
            s.page('f700001', 'p900200')

    def test_a_sequence_is_tried_again_from_its_start(self):
        tries = []

        def flaky():
            tries.append(1)
            if len(tries) < 3:
                raise dp._JfcUnread('HTTP 401')
            return 'read'

        with mock.patch.object(dp, '_past_deadline', lambda: False):
            self.assertEqual(dp._jfc_try(flaky), 'read')
        self.assertEqual(len(tries), 3)

        def never():
            tries.append(1)
            raise dp._JfcUnread('HTTP 500')

        del tries[:]
        with mock.patch.object(dp, '_past_deadline', lambda: False):
            with self.assertRaises(dp._JfcUnread):
                dp._jfc_try(never)
        self.assertEqual(len(tries), dp.JFC_TRIES)

        def refused():
            tries.append(1)
            raise dp._JfcBlocked('HTTP 403')

        del tries[:]
        with self.assertRaises(dp._JfcBlocked):
            dp._jfc_try(refused)
        self.assertEqual(len(tries), 1)


def _site_place(rsn, name, address, city, zip5, kind, visits):
    return {'rsn': str(rsn), 'name': name, 'address': address, 'city': city, 'zip': zip5,
            'type': f'Retail Food - {kind} - Risk Category 2', 'visits': visits}


SITE = [
    _site_place(700001, 'Blue Heron Diner', '123 W 35Th AVE', 'LAKEWOOD', '80214', 'Full service', [
        visit(900100, '03/01/2025', rows=[COLD, FLOOR]),
        visit(900200, '10/06/2026', result='Not Pass', rows=[COLD, HANDS, FLOOR]),
        visit(900210, '10/20/2026', 'Re-Inspection', rows=[FLOOR])]),
    _site_place(700002, 'Aspen Elementary School', '5 Oak ST', 'Unincorporated', '80439', 'Institution', [
        visit(900300, '11/03/2026')]),
    _site_place(700003, 'Birch Motel', '7 Pine RD', 'Golden', '80401', 'Limited menu', [
        visit(900400, '11/04/2026', rows=[FLOOR])]),
    _site_place(700004, 'Cedar Taco Truck', 'Mobile Unit', 'Jefferson County', '', 'Mobile unit', [
        visit(900500, '11/04/2026')]),
    _site_place(700005, 'Juniper Catering', '9 Pine RD', 'Golden', '80401', 'Caterer', [
        visit(900600, '11/05/2026')]),
]


class _FakeSession:
    """The portal, answered from SITE-shaped data."""
    places = []
    fail = set()
    opened = []
    searched = []

    def _rows(self, places):
        cols = collections.defaultdict(list)
        for p in places:
            for k, v in _list_row(p['name'], p['address'], p['city'], p['zip'], p['rsn']).items():
                cols[k].append(v)
        return dict(cols)

    def listing(self):
        if 'blocked' in self.fail:
            raise dp._JfcBlocked('HTTP 403 on the public token')
        if 'list' in self.fail:
            raise dp._JfcUnread('HTTP 503')
        return self._rows(self.places)

    def dated(self, after, before):
        type(self).searched.append((after, before))
        if 'dates' in self.fail:
            raise dp._JfcUnread('HTTP 500')
        return self._rows([p for p in self.places if any(after <= v['date'] < before for v in p['visits'])])

    def _place(self, fid):
        return next(p for p in self.places if f"f{p['rsn']}" == fid)

    def place(self, fid):
        type(self).opened.append(fid)
        place = self._place(fid)
        if 'refuse-places' in self.fail:
            raise dp._JfcBlocked('HTTP 403 at buttonAction')
        if fid in self.fail:
            raise dp._JfcUnread('HTTP 500')
        record = {'Name': place.get('record_name', place['name']), 'Type': place['type'], 'Status': 'Active'}
        visits = sorted(place['visits'], key=lambda v: v['date'], reverse=True)
        cols = {'Inspection Date': [v['_shown'] for v in visits],
                'Inspection Result': [f"<span>{v['result']}</span>" for v in visits],
                'Inspection Type': [f"<span>{v['type']}</span>" for v in visits],
                'Foodborne Ill Risk': [str(v['risk']) for v in visits],
                'Priority/Priority Fndn.': [str(v['ppf']) for v in visits],
                'Total Violations': [str(v['total']) for v in visits],
                'PROCESSRSN': [v['id'] for v in visits], '_id': [v['pid'] for v in visits]}
        return record, cols

    def page(self, fid, pid):
        place = self._place(fid)
        v = next(v for v in place['visits'] if v['pid'] == pid)
        if pid in self.fail:
            raise dp._JfcUnread('HTTP 500')
        return page(name=place['name'], address=re.sub(r' [NSEW] ', ' ', place['address']) + '.', date=v['_shown'],
                    typ=v['type'].upper(), result=v['result'], rows=v['_rows'])


def _district_places():
    return [
        _site_place(700006, 'Juniper Ridge High', '11 Elm ST', 'ARVADA', '80004', 'Institution', [
            visit(900700, '11/05/2026', rows=[FLOOR])]),
        _site_place(700007, 'Rocky Mountain High', '13 Elm ST', 'ARVADA', '80004', 'Full service', [
            visit(900800, '11/06/2026', rows=[FLOOR])])]


class FetchTests(unittest.TestCase):

    def setUp(self):
        dp._FRESHNESS_HOLDS.pop(dp.JFC_SOURCE, None)
        dp._GROUP_STATUS.pop(dp.JFC_GROUP, None)
        _FakeSession.places, _FakeSession.fail = SITE, set()
        _FakeSession.opened, _FakeSession.searched = [], []

    def _run(self, since='2026-09-01', search_days=-1, limit=None, **env):
        with mock.patch.object(dp, '_JfcSession', _FakeSession), \
                mock.patch.object(dp, 'JFC_MIN_ROWS', 1), \
                mock.patch.object(dp, 'JFC_WORKERS', 1), \
                mock.patch.object(dp, 'JFC_DATE_SEARCH_MAX_DAYS', search_days), \
                mock.patch.object(dp, '_past_deadline', lambda: False), \
                mock.patch.object(dp.time, 'sleep'), \
                mock.patch.dict(os.environ, env):
            return dp.fetch_jeffco(since_date=since, limit=limit)

    def test_a_run_ships_the_window_and_only_in_scope_places(self):
        out = self._run()
        self.assertEqual([(r['name'], r['inspection_date'], r['inspection_type'], r['risk_score']) for r in out],
                         [('Blue Heron Diner', '2026-10-06', 'Routine Inspection', 92),
                          ('Blue Heron Diner', '2026-10-20', 'Re-Inspection', 99),
                          ('Aspen Elementary School', '2026-11-03', 'Routine Inspection', 100)])
        self.assertEqual((out[2]['facility_kind'], out[2]['city'], out[2]['address'], out[2]['facility_type']),
                         ('school', 'Evergreen', '5 Oak St', 'Institution'))
        self.assertEqual(out[0]['violations'][0][1:], ['priority', '20: Cut tomatoes in the reach-in cooler measured 47 F.'])
        self.assertNotIn(dp.JFC_SOURCE, dp._FRESHNESS_HOLDS)
        self.assertNotIn(dp.JFC_GROUP, dp._GROUP_STATUS)
        # the motel and the truck are never opened; the caterer is, and ships nothing
        self.assertEqual(set(_FakeSession.opened), {'f700001', 'f700002', 'f700005'})
        self.assertEqual(_FakeSession.searched, [])

    def test_a_short_window_opens_only_what_the_date_search_lists(self):
        out = self._run(since='2026-10-28', search_days=10 ** 6)
        self.assertEqual([r['name'] for r in out], ['Aspen Elementary School'])
        self.assertEqual(set(_FakeSession.opened), {'f700002', 'f700005'})
        (after, before), = _FakeSession.searched
        self.assertLess(after, '2026-10-28')

    def test_a_date_search_that_fails_or_lists_nothing_opens_every_place(self):
        _FakeSession.fail = {'dates'}
        self.assertEqual(len(self._run(search_days=10 ** 6)), 3)
        self.assertEqual(set(_FakeSession.opened), {'f700001', 'f700002', 'f700005'})
        self.assertNotIn(dp.JFC_GROUP, dp._GROUP_STATUS)

    def test_an_unread_list_holds_and_reports_an_error(self):
        _FakeSession.fail = {'list'}
        self.assertEqual(self._run(), [])
        self.assertEqual(dp._GROUP_STATUS[dp.JFC_GROUP][0], 'error')
        self.assertIn(dp.JFC_SOURCE, dp._FRESHNESS_HOLDS)

    def test_a_refused_session_is_reported_blocked_and_nothing_ships(self):
        _FakeSession.fail = {'blocked'}
        self.assertEqual(self._run(), [])
        self.assertEqual(dp._GROUP_STATUS[dp.JFC_GROUP][0], 'blocked')
        self.setUp()
        _FakeSession.fail = {'refuse-places'}
        self.assertEqual(self._run(), [])
        self.assertEqual(dp._GROUP_STATUS[dp.JFC_GROUP][0], 'blocked')
        self.assertEqual(len(_FakeSession.opened), 1)        # the others are not tried
        self.assertIn(dp.JFC_SOURCE, dp._FRESHNESS_HOLDS)

    def test_a_short_list_raises(self):
        with mock.patch.object(dp, '_JfcSession', _FakeSession), mock.patch.object(dp.time, 'sleep'):
            with self.assertRaises(RuntimeError):
                dp.fetch_jeffco(since_date='2026-09-01')

    def test_an_unread_place_holds_and_the_others_ship(self):
        _FakeSession.fail = {'f700001'}
        out = self._run()
        self.assertEqual([r['name'] for r in out], ['Aspen Elementary School'])
        self.assertEqual(dp._GROUP_STATUS[dp.JFC_GROUP][0], 'error')
        self.assertIn(dp.JFC_SOURCE, dp._FRESHNESS_HOLDS)

    def test_a_portal_that_stops_answering_ends_the_run_and_ships_what_it_read(self):
        """2026-12-13: two hours of HTTP 500 at every establishment. The run
        stops at the streak, ships what it read, holds without counting."""
        more = [_site_place(700010 + n, f'Larch Grill #{n}', f'{20 + n} Elm ST', 'ARVADA', '80004', 'Full service',
                            [visit(901000 + n, '11/09/2026', rows=[FLOOR])]) for n in range(6)]
        _FakeSession.places = [SITE[0]] + more
        _FakeSession.fail = {f'f{700010 + n}' for n in range(6)}
        with mock.patch.object(dp, 'JFC_OUTAGE_MIN', 3):
            out = self._run()
        self.assertEqual({r['name'] for r in out}, {'Blue Heron Diner'})
        # three establishments in a row not answered, twice each; the other three are not tried
        self.assertEqual(_FakeSession.opened.count('f700012'), 2)
        self.assertNotIn('f700013', _FakeSession.opened)
        status, note = dp._GROUP_STATUS[dp.JFC_GROUP][:2]
        self.assertEqual(status, 'error')
        self.assertIn('stopped answering', note)
        holds = dp._FRESHNESS_HOLDS[dp.JFC_SOURCE]
        self.assertTrue(holds and all(not counted for counted, _adv in holds.values()))

    def test_an_outage_is_not_the_portal_changed(self):
        more = [_site_place(700010 + n, f'Larch Grill #{n}', f'{20 + n} Elm ST', 'ARVADA', '80004', 'Full service',
                            [visit(901000 + n, '11/09/2026', rows=[FLOOR])]) for n in range(8)]
        _FakeSession.places, _FakeSession.fail = more, {f'f{700010 + n}' for n in range(8)}
        with mock.patch.object(dp, 'JFC_OUTAGE_MIN', 3), mock.patch.object(dp, 'JFC_UNREAD_ERROR_MIN', 2):
            self.assertEqual(self._run(), [])                 # no "the portal changed" raise
        self.assertEqual(dp._GROUP_STATUS[dp.JFC_GROUP][0], 'error')
        # a wrong answer is still an answer: it is no outage, and many of them do raise
        self.setUp()
        _FakeSession.places = [dict(p, record_name='Red Fox Cafe') for p in more]
        with mock.patch.object(dp, 'JFC_OUTAGE_MIN', 3), mock.patch.object(dp, 'JFC_UNREAD_ERROR_MIN', 2):
            with self.assertRaisesRegex(RuntimeError, 'the portal changed'):
                self._run()

    def test_a_portal_that_answers_now_and_then_is_an_outage_too(self):
        """No unbroken streak, but most of what failed was a server error:
        what was read ships and nothing is counted."""
        more = [_site_place(700010 + n, f'Larch Grill #{n}', f'{20 + n} Elm ST', 'ARVADA', '80004', 'Full service',
                            [visit(901000 + n, '11/09/2026', rows=[FLOOR])]) for n in range(9)]
        _FakeSession.places = more
        _FakeSession.fail = {f'f{700010 + n}' for n in range(9) if n % 3}      # two fail, one answers, ...
        with mock.patch.object(dp, 'JFC_OUTAGE_MIN', 3), mock.patch.object(dp, 'JFC_UNREAD_ERROR_MIN', 2):
            out = self._run()
        self.assertEqual(sorted(r['name'] for r in out), ['Larch Grill #0', 'Larch Grill #3', 'Larch Grill #6'])
        self.assertEqual(len(set(_FakeSession.opened)), 9)                      # every one was tried
        status, note = dp._GROUP_STATUS[dp.JFC_GROUP][:2]
        self.assertEqual(status, 'error')
        self.assertIn('stopped answering (HTTP 500)', note)
        holds = dp._FRESHNESS_HOLDS[dp.JFC_SOURCE]
        self.assertTrue(holds and all(not counted for counted, _adv in holds.values()))

    def test_an_unread_inspection_page_holds_that_inspection(self):
        _FakeSession.fail = {'p900200'}
        out = self._run()
        self.assertEqual([(r['name'], r['inspection_date']) for r in out],
                         [('Blue Heron Diner', '2026-10-20'), ('Aspen Elementary School', '2026-11-03')])
        self.assertEqual(dp._GROUP_STATUS[dp.JFC_GROUP][0], 'error')
        self.assertIn(dp.JFC_SOURCE, dp._FRESHNESS_HOLDS)

    def test_another_establishments_record_is_unread(self):
        _FakeSession.places = [dict(SITE[0], record_name='Red Fox Cafe'), SITE[1]]
        out = self._run()
        self.assertEqual([r['name'] for r in out], ['Aspen Elementary School'])
        self.assertEqual(dp._GROUP_STATUS[dp.JFC_GROUP][0], 'error')

    def test_kinds_only_reads_only_the_tagged_kitchens(self):
        out = self._run(since='2023-01-01', BACKFILL_KINDS_ONLY='1', BACKFILL_UNTIL_DATE='2026-12-31')
        self.assertEqual({r['name'] for r in out}, {'Aspen Elementary School'})
        self.assertEqual(set(_FakeSession.opened), {'f700002'})

    def test_a_district_school_ships_tagged_and_a_kitchens_only_read_finds_it(self):
        _FakeSession.places = SITE + _district_places()
        out = self._run()
        got = {r['name']: (r['facility_kind'], r['facility_type'], r['risk_score']) for r in out}
        self.assertEqual(got['Juniper Ridge High'], ('school', 'Institution', 99))
        self.assertEqual(got['Rocky Mountain High'], ('', 'Full service', 99))
        self.setUp()
        _FakeSession.places = SITE + _district_places()
        out = self._run(since='2023-01-01', BACKFILL_KINDS_ONLY='1', BACKFILL_UNTIL_DATE='2026-12-31')
        self.assertEqual({r['name'] for r in out}, {'Aspen Elementary School', 'Juniper Ridge High'})
        # the bar is opened (its name ends like a school's) and ships nothing
        self.assertEqual(set(_FakeSession.opened), {'f700002', 'f700006', 'f700007'})

    def test_a_backfill_chunk_ends_at_its_until_date(self):
        out = self._run(since='2023-01-01', BACKFILL_UNTIL_DATE='2025-12-31')
        self.assertEqual([(r['inspection_date'], r['risk_score']) for r in out], [('2025-03-01', 94)])
        self.assertNotIn(dp.JFC_SOURCE, dp._FRESHNESS_HOLDS)

    def test_no_window_starts_before_the_history_floor(self):
        old = [dict(SITE[0], visits=[visit(900050, '06/01/2022', rows=[FLOOR])] + SITE[0]['visits'])]
        _FakeSession.places = old
        out = self._run(since='2020-01-01')
        self.assertEqual(min(r['inspection_date'] for r in out), '2025-03-01')

    def test_a_test_run_opens_a_sample(self):
        with mock.patch.object(dp, 'JFC_TEST_PLACES', 1):
            self._run(since=None, limit=5)
        self.assertEqual(len(_FakeSession.opened), 1)

    def test_many_results_the_reader_does_not_know_raise(self):
        odd = [_site_place(710000 + i, f'Blue Heron Diner {i}', f'{100 + i} W 35Th AVE', 'LAKEWOOD', '80214',
                           'Full service', [visit(910000 + i, '11/03/2026', result='Deferred', rows=[FLOOR])])
               for i in range(dp.JFC_UNKNOWN_RESULT_MIN)]
        _FakeSession.places = odd
        with self.assertRaises(RuntimeError):
            self._run()


class RegistrationTests(unittest.TestCase):

    def test_the_source_is_tier_fixed_for_the_reader(self):
        self.assertIn(dp.JFC_SOURCE, jev_reader.SOURCE_TIER_SOURCES)
        self.assertEqual(jev_reader.tier_policy(dp.JFC_SOURCE), 'fixed')

    def test_on_the_sunday_list(self):
        path = os.path.join(os.path.dirname(__file__), '..', '.github', 'workflows', 'refresh-data.yml')
        with open(path) as f:
            wf = f.read()
        self.assertIn('jeffco', re.search(r'SUNDAY="([^"]*)"', wf).group(1).split())

    def test_the_group_is_not_birminghams(self):
        self.assertNotEqual(dp.JFC_GROUP, dp.JCDH_GROUP)
        self.assertNotEqual(dp.JFC_SOURCE, dp.JCDH_SOURCE)

    def test_followups_are_stored_against_the_search_page(self):
        self.assertIn(dp.JFC_SEARCH_PAGE, dp.FOLLOWUP_DATASET_URLS)
        path = os.path.join(os.path.dirname(__file__), '..', 'functions', '_lib', 'followups.js')
        with open(path) as f:
            self.assertIn(f"'{dp.JFC_SEARCH_PAGE}'", f.read())
        rec = dp._jfc_followup(PLACE, visit(900310, '11/04/2026', 'Enforcement Re-Opening Inspection',
                                            'Re-opening Approved'))
        row_sql = dp._d1_followup_row('abc123', rec)
        self.assertIn(f"'{dp.REOPENING_STATUS}'", row_sql)
        self.assertIn(f"'{dp.JFC_SEARCH_PAGE}'", row_sql)

    def test_the_official_link_is_listed_as_a_search_page(self):
        path = os.path.join(os.path.dirname(__file__), '..', 'src', 'officialLink.js')
        with open(path) as f:
            self.assertIn(f"'{dp.JFC_SEARCH_PAGE}'", f.read())


if __name__ == '__main__':
    unittest.main()
