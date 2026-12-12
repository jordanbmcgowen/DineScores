"""Madison / Dane County WI (Public Health Madison & Dane County's inspection
site: a name search, a licence's inspections, an inspection's violation
rows, all postbacks of one session). The pages here are built in the site's
markup by the helpers below; every establishment, address, licence id and
finding in this file is made up."""
import collections
import html
import os
import re
import sys
import unittest
from unittest import mock

sys.path.insert(0, os.path.join(os.path.dirname(__file__), '..'))

import dinescores_pipeline as dp  # noqa: E402
import jev_reader  # noqa: E402


def _cell(observation, code='', category='Good Retail Practice', advice='Fix it as the code requires.',
          action='', repeat=False, corrected=False):
    parts = [f'Observation: {observation}', f'Corrective action: {advice}']
    if code:
        parts.append(f'Code reference: {code}')
        parts.append(category)
    parts += [f'Action taken notes: {action}'.rstrip(), f"Repeat Violation: {'Yes' if repeat else 'No'}",
              f"Corrected Onsite: {'Yes' if corrected else 'No'}"]
    return '<br>'.join(parts)


def _violation_page(heading, rows, n_priority, shown_all=False):
    """An inspection's page: `rows` are (title, text cell) of the view shown."""
    n_all = len(rows) if shown_all else max(len(rows), n_priority)
    if isinstance(shown_all, int) and not isinstance(shown_all, bool):
        n_all = shown_all
        shown_all = False
    checked0 = '' if shown_all else ' checked="checked"'
    checked1 = ' checked="checked"' if shown_all else ''
    body = ''.join(
        f'<tr>\n<td title="Violation {html.escape(t)}" class="ViolationColumn">{html.escape(t)}</td>\n</tr>'
        f'<tr>\n<td class="FullColumn" colspan="3">{c}</td>\n</tr>' for t, c in rows)
    return (
        '<form><input type="hidden" name="__VIEWSTATE" id="__VIEWSTATE" value="vs" />'
        f'<h1><span id="MainContent_lblInspection" class="content">{heading}</span></h1>'
        f'<input id="MainContent_rblCDC_0" type="radio" name="ctl00$MainContent$rblCDC" '
        f'value="Show Priority (CDC Risk Factor) Violations - {n_priority}"{checked0} />'
        f'<input id="MainContent_rblCDC_1" type="radio" name="ctl00$MainContent$rblCDC" '
        f'value="Show All Violations - {n_all}"{checked1} />'
        f'<table>{body}</table></form>')


def _history_page(stored, visits):
    rows = ''.join(
        f'<tr>\n<td><a id="MainContent_{v["id"]}" title="x" href="javascript:__doPostBack()">{v["type"]}</a></td>'
        f'<td>{v["shown"]}</td><td>{v["result"]}</td>\n</tr>' for v in visits)
    return ('<form><input type="hidden" name="__VIEWSTATE" id="__VIEWSTATE" value="vs" />'
            f'<h1><span id="MainContent_lblEstablishment" class="content">{html.escape(stored)} Inspection Report'
            f'</span></h1><table id="MainContent_tblInspection">{rows}</table></form>')


def _list_page(places):
    rows = ''.join(
        f'<tr>\n<td><a id="MainContent_{html.escape(p["id"])}" title="x" href="javascript:__doPostBack()">'
        f'{html.escape(p["listed"])}</a></td><td>{p["address"]}</td>'
        f'<td class="MidColumn">{p["type"]}</td>\n</tr>' for p in places)
    return ('<form><input type="hidden" name="__VIEWSTATE" id="__VIEWSTATE" value="vs" />'
            f'<table>{rows}</table></form>')


def _visit(ident, typ, shown, result='No Reinspection Required'):
    return {'id': str(ident), 'type': typ, 'shown': shown, 'date': dp._mdn_day(shown), 'result': result}


PLACE = {'id': 'LICFDD-2020-00001', 'listed': 'Maple Leaf Diner', 'name': 'Maple Leaf Diner',
         'street': '10 Elm St', 'city': 'Madison', 'zip': '53703', 'type': 'Primarily Restaurant', 'kind': ''}

COLD = ('COLD HOLDING', _cell('Sliced tomatoes at 47 F in the prep cooler.', 'WFC 3-501.16(A)(2)',
                              'Time/Temperature Control', action='Tomatoes discarded.', corrected=True))
SINK = ('HANDWASHING SINK - ACCESSIBLE', _cell('Bucket stored in the hand sink at the bar.', 'WFC 5-205.11(A)',
                                               'Preventing Contamination by Hands'))
FLOOR = ('FLOORS, WALLS, CEILINGS - CLEAN', _cell('Debris on the floor under the fryers.', 'WFC 6-501.12'))
ROACH = ('PEST - EVIDENCE', _cell('Live cockroaches observed under the dish machine.', 'WFC 6-501.111',
                                  action='Establishment closed until a pest control operator treats.'))


def _records(visits, pages, start='2022-01-01', until='9999-12-31', unread=()):
    """_mdn_place_records over visits whose rows are `pages[id]` =
    (all rows, priority rows)."""
    def read(visit, want_rows):
        if visit['id'] in unread:
            raise dp._MdnUnread('HTTP 500')
        rows, pri = pages.get(visit['id'], ((), ()))
        return (len(pri), len(rows)), (list(rows) if want_rows else None), (list(pri) if want_rows else None)

    skipped = collections.Counter()
    out, lost = dp._mdn_place_records(sorted(visits, key=lambda v: (v['date'], int(v['id']))),
                                      PLACE, start, until, read, skipped)
    return out, lost, skipped


class ListTests(unittest.TestCase):

    def test_list_rows_and_addresses(self):
        page = _list_page([
            {'id': 'LICFDD-2020-00001', 'listed': 'Maple Leaf Diner 12', 'address': '10 ELM ST\nMADISON, WI 53703',
             'type': 'Primarily Restaurant'},
            {'id': '57597-51282', 'listed': "Juniper's Thai Kitchen", 'address': '200 MAIN ST\nCITY OF SUN PRAIRIE, WI',
             'type': 'Retail Food Establishment'},
            {'id': 'LICFDD-2021-00009', 'listed': 'Birch Motel', 'address': 'no address on file',
             'type': 'Lodging'},
        ])
        rows = dp._mdn_list_rows(page)
        self.assertEqual([r['id'] for r in rows], ['LICFDD-2020-00001', '57597-51282', 'LICFDD-2021-00009'])
        self.assertEqual((rows[0]['street'], rows[0]['city'], rows[0]['zip']), ('10 Elm St', 'Madison', '53703'))
        self.assertEqual((rows[1]['city'], rows[1]['zip']), ('Sun Prairie', ''))
        self.assertEqual((rows[2]['street'], rows[2]['city']), ('', ''))
        self.assertEqual(rows[1]['listed'], "Juniper's Thai Kitchen")

    def test_scope_by_licence_type_and_name(self):
        self.assertEqual(dp._mdn_ships('Maple Leaf Diner', 'Primarily Restaurant'), '')
        self.assertEqual(dp._mdn_ships('Maple Leaf Market', 'Retail Food Establishment'), '')
        self.assertEqual(dp._mdn_ships('Birch Motel', 'Lodging'), 'another licence type')
        self.assertEqual(dp._mdn_ships('Sample, Pat Q', 'Primarily Restaurant'), "filed under a person's name")
        self.assertEqual(dp._mdn_ships('Cedar Liquor', 'Retail Food Establishment'), 'a liquor store')
        self.assertEqual(dp._mdn_ships('Cedar Catering', 'Primarily Restaurant'), 'catering only')
        self.assertEqual(dp._mdn_ships('Cedar BBQ & Catering', 'Primarily Restaurant'), '')
        self.assertEqual(dp._mdn_ships('Church Key', 'Primarily Restaurant'), '')
        self.assertEqual(dp._mdn_ships('', 'Primarily Restaurant'), 'no name')

    def test_institutions_ship_tagged(self):
        self.assertEqual(dp._mdn_ships('Aspen Elementary School', 'Primarily Restaurant'), '')
        self.assertEqual(dp._mdn_kind('Aspen Elementary School'), 'school')
        self.assertEqual(dp._mdn_kind('Aspen Retirement Community'), 'care')
        self.assertEqual(dp._mdn_kind('Aspen Hospital'), 'hospital')
        self.assertEqual(dp._mdn_kind('Maple Leaf Diner'), '')

    def test_names_are_cleaned_for_display(self):
        self.assertEqual(dp._mdn_name('Maple Leaf Diner, The'), 'The Maple Leaf Diner')
        self.assertEqual(dp._mdn_name('Maple Leaf Diner LLC'), 'Maple Leaf Diner')
        self.assertEqual(dp._mdn_name("Mcdonald's #1234"), "McDonald's #1234")
        self.assertEqual(dp._mdn_name_key('Maple  Leaf Diner #12'), dp._mdn_name_key('Maple Leaf Diner 12'))

    def test_search_terms_hold_no_digit_or_wildcard(self):
        terms = dp._mdn_terms('Maple Leaf Diner 12')
        self.assertEqual(terms[0], 'Maple Leaf Diner')
        for name in ("Juniper's Thai Kitchen", '100% Sample Cafe 7', '[Sample] Bar'):
            for term in dp._mdn_terms(name):
                self.assertIsNone(re.search(r"[%_\[\]#'’\d]", term), (name, term))
                self.assertGreaterEqual(len(term), 3)


class PageTests(unittest.TestCase):

    def test_history_is_ordered_by_date_then_id(self):
        page = _history_page('Maple Leaf Diner', [
            _visit(300, 'Re-Inspection', '8/20/2026', 'Immediate Suspension'),
            _visit(310, 'Routine Inspection', '8/13/2026', 'Immediate Suspension'),
            _visit(290, 'Re-Inspection', '8/13/2026', 'Reinspection Required'),
            _visit(100, 'Routine Inspection', '1/8/2024'),
        ])
        hist = dp._mdn_history(page)
        self.assertEqual([v['id'] for v in hist], ['100', '290', '310', '300'])
        self.assertEqual(hist[0], {'id': '100', 'type': 'Routine Inspection', 'date': '2024-01-08',
                                   'shown': '1/8/2024', 'result': 'No Reinspection Required'})
        self.assertEqual(dp._mdn_history(_history_page('Maple Leaf Diner', [])), [])

    def test_a_history_row_with_no_date_is_unread(self):
        page = _history_page('Maple Leaf Diner', [dict(_visit(1, 'Routine Inspection', '1/8/2024'), shown='soon')])
        with self.assertRaises(dp._MdnUnread):
            dp._mdn_history(page)

    def test_views_and_rows(self):
        page = _violation_page('Routine Inspection on 4/7/2026', [COLD, SINK], 2, shown_all=3)
        self.assertEqual(dp._mdn_views(page), ((2, 3), 'Show All Violations - 3', False))
        self.assertEqual([t for t, _ in dp._mdn_rows(page)], ['COLD HOLDING', 'HANDWASHING SINK - ACCESSIBLE'])
        page = _violation_page('Routine Inspection on 4/7/2026', [COLD, SINK, FLOOR], 2, shown_all=True)
        self.assertEqual(dp._mdn_views(page)[0], (2, 3))
        self.assertTrue(dp._mdn_views(page)[2])
        with self.assertRaises(dp._MdnUnread):
            dp._mdn_views('<form></form>')

    def test_body_leaves_the_advice_out(self):
        body = dp._mdn_body(COLD[1])
        self.assertEqual(body['observation'], 'Sliced tomatoes at 47 F in the prep cooler.')
        self.assertEqual(body['codes'], 'WFC 3-501.16(A)(2)')
        self.assertEqual(body['category'], 'Time/Temperature Control')
        self.assertEqual(body['action'], 'Tomatoes discarded.')
        self.assertTrue(body['corrected'])
        self.assertFalse(body['repeat'])
        self.assertNotIn('Fix it', ' '.join(str(v) for v in body.values()))

    def test_advice_over_several_lines_never_ships(self):
        cell = ('Observation: No test strips for the sanitizer.<br>Corrective action: Provide a test kit.<br>'
                'Insects and rodents are attracted to residue.<br>Code reference: WFC 4-302.14<br>'
                'Good Retail Practice<br>Action taken notes:<br>Repeat Violation: Yes<br>Corrected Onsite: No')
        body = dp._mdn_body(cell)
        self.assertEqual(body['observation'], 'No test strips for the sanitizer.')
        self.assertTrue(body['repeat'])
        line = dp._mdn_line('SANITIZER TEST KIT', body)
        self.assertEqual(line, '4-302.14 No test strips for the sanitizer. Repeat violation.')

    def test_line_wording(self):
        self.assertEqual(dp._mdn_line('COLD HOLDING', dp._mdn_body(COLD[1])),
                         '3-501.16(A)(2) Sliced tomatoes at 47 F in the prep cooler. '
                         'Corrective action: Tomatoes discarded. Corrected on site.')
        # no observation: the title, but never a pest title
        bare = dp._mdn_body('Observation: <br>Corrective action: x<br>Code reference: WFC 6-501.111<br>'
                            'Good Retail Practice<br>Action taken notes:<br>Repeat Violation: No<br>'
                            'Corrected Onsite: No')
        self.assertEqual(dp._mdn_line('FLOORS, WALLS, CEILINGS - CLEAN', bare),
                         '6-501.111 Floors, walls, ceilings - clean')
        self.assertEqual(dp._mdn_line('PEST - EVIDENCE', bare), 'Food Code 6-501.111')
        self.assertFalse(dp.has_active_pest_or_sewage(dp._mdn_line('PEST - EVIDENCE', bare)))

    def test_tiers(self):
        self.assertEqual(dp._mdn_tier('COLD HOLDING', 'WFC 3-501.16(A)(2)', 'Time/Temperature Control', True),
                         'priority')
        self.assertEqual(dp._mdn_tier('PEST - EVIDENCE', 'WFC 6-501.111', 'Good Retail Practice', False),
                         'priority_foundation')
        self.assertEqual(dp._mdn_tier('PEST - HARBORAGE', 'WFC 6-501.111', '', True), 'core')
        # no section the tables know: the category, else the view the row is in
        self.assertEqual(dp._mdn_tier('SOMETHING', 'WFC 99-999.99', 'Good Retail Practice', True), 'core')
        self.assertEqual(dp._mdn_tier('SOMETHING', 'WFC 99-999.99', 'Protection From Contamination', False),
                         'priority_foundation')
        self.assertEqual(dp._mdn_tier('SOMETHING', '', '', True), 'priority_foundation')
        self.assertEqual(dp._mdn_tier('SOMETHING', '', '', False), 'core')

    def test_each_title_counts_once_at_its_worst_row(self):
        second = ('COLD HOLDING', _cell('Milk at 45 F at the bar.', 'WFC 3-501.16(A)(2)',
                                        'Time/Temperature Control'))
        lines, pv, pfv, cv = dp._mdn_lines([COLD, second, SINK, FLOOR, FLOOR], [COLD, second, SINK])
        self.assertEqual((pv, pfv, cv), (1, 1, 1))
        self.assertEqual(len(lines), 4)           # the row printed twice ships once
        self.assertEqual([ln[1] for ln in lines], ['priority', 'priority', 'priority_foundation', 'core'])


class NameTests(unittest.TestCase):

    def test_people_named_before_a_verb_of_speech_become_staff(self):
        self.assertEqual(dp._mdn_unname('Raw chicken over lettuce. Alex and Robin indicated that it would move.'),
                         'Raw chicken over lettuce. Staff indicated that it would move.')
        self.assertEqual(dp._mdn_unname('During the visit Alex stated the cooler was new.'),
                         'During the visit staff stated the cooler was new.')
        self.assertEqual(dp._mdn_unname('Inspector spoke with Robin about date marking.'),
                         'Inspector spoke with staff about date marking.')
        self.assertEqual(dp._mdn_unname('Mr. Sample will order test strips.'), 'staff will order test strips.')

    def test_roles_and_things_are_left_alone(self):
        for text in ('Operator stated the unit was serviced.', 'Manager and Owner indicated a repair is planned.',
                     'Thermometer indicated 47 F.', 'Label stated keep refrigerated.',
                     'Handsink is not available.', 'Package states keep frozen.', 'Service called.',
                     'Spoke with Operator about cooling.', 'Staff said the sanitizer was just made.',
                     'Employee reported no illness.'):
            self.assertEqual(dp._mdn_unname(text), text)

    def test_a_shipped_line_carries_no_name(self):
        cell = _cell('Vacuum packaged fish thawing in its package. Alex and Robin indicated they would open it.',
                     'WFC 3-501.13', 'Time/Temperature Control', action='Robin stated the fish was opened.')
        line = dp._mdn_line('THAWING', dp._mdn_body(cell))
        self.assertNotIn('Alex', line)
        self.assertNotIn('Robin', line)
        self.assertIn('Staff indicated they would open it', line)
        self.assertIn('Corrective action: Staff stated the fish was opened', line)


class OwnRowsTests(unittest.TestCase):

    def test_rows_of_the_visit_before_are_taken_out_once_each(self):
        own, copied = dp._mdn_own_rows([COLD, SINK, FLOOR], [COLD, FLOOR])
        self.assertEqual((own, copied), ([SINK], 2))
        # a finding written again is on the page twice: one copy, one its own
        own, copied = dp._mdn_own_rows([COLD, COLD, SINK], [COLD])
        self.assertEqual((own, copied), ([COLD, SINK], 1))
        self.assertEqual(dp._mdn_own_rows([COLD], []), ([COLD], 0))
        self.assertEqual(dp._mdn_own_rows([], [COLD]), ([], 0))

    def test_not_corrected_on_the_title_is_the_same_row(self):
        marked = (COLD[0] + ' - Not Corrected', COLD[1])
        self.assertEqual(dp._mdn_own_rows([marked], [COLD]), ([], 1))
        # an edited copy (a dated note added) is the visit's own
        edited = (COLD[0] + ' - Not Corrected', COLD[1].replace('Tomatoes discarded.', 'Tomatoes discarded. 8/20 ok.'))
        self.assertEqual(dp._mdn_own_rows([edited], [COLD]), ([edited], 0))


class PlaceRecordTests(unittest.TestCase):

    def test_a_routine_visit_is_graded_on_its_rows(self):
        v = _visit(100, 'Routine Inspection', '4/7/2026', 'Reinspection Required')
        out, lost, skipped = _records([v], {'100': ([COLD, SINK, FLOOR], [COLD, SINK])})
        self.assertEqual(lost, [])
        rec = out[0]
        self.assertEqual(rec['risk_score'], 100 - 5 - 2 - 1)
        self.assertEqual((rec['priority_violations'], rec['priority_foundation_violations'],
                          rec['core_violations'], rec['total_violations']), (1, 1, 1, 3))
        self.assertEqual(rec['results'], 'Reinspection Required')          # carried, never a cap
        self.assertEqual(rec['inspection_type'], 'Routine Inspection')
        self.assertEqual(rec['source_id'], 'mdn_100')
        self.assertEqual(rec['source'], dp.MDN_SOURCE)
        self.assertEqual(rec['source_url'], dp.MDN_SEARCH_PAGE)
        self.assertIsNone(rec['original_score'])
        self.assertEqual((rec['city'], rec['state'], rec['zip']), ('Madison', 'WI', '53703'))
        self.assertNotIn('followup_status', rec)

    def test_a_clean_routine_visit_ships_at_100(self):
        out, _lost, _skipped = _records([_visit(100, 'Routine Inspection', '4/7/2026')], {})
        self.assertEqual((out[0]['risk_score'], out[0]['violations']), (100, []))

    def test_rows_copied_from_the_visit_before_are_not_counted_again(self):
        first = _visit(100, 'Routine Inspection', '3/1/2025')
        second = _visit(200, 'Routine Inspection', '4/7/2026')
        out, _lost, skipped = _records([first, second], {
            '100': ([COLD, FLOOR], [COLD]),
            '200': ([COLD, FLOOR, SINK], [COLD, SINK]),
        })
        self.assertEqual([r['risk_score'] for r in out], [94, 98])
        self.assertEqual([ln[2] for ln in out[1]['violations']],
                         ['5-205.11(A) Bucket stored in the hand sink at the bar.'])
        self.assertEqual(skipped['rows copied from the visit before (not counted again)'], 2)

    def test_the_visit_before_is_read_even_outside_the_window(self):
        first = _visit(100, 'Routine Inspection', '3/1/2025')
        second = _visit(200, 'Routine Inspection', '4/7/2026')
        out, _lost, _skipped = _records([first, second], {
            '100': ([COLD, FLOOR], [COLD]), '200': ([COLD, FLOOR, SINK], [COLD, SINK])}, start='2026-01-01')
        self.assertEqual([(r['inspection_date'], r['risk_score']) for r in out], [('2026-04-07', 98)])

    def test_a_routine_visit_with_nothing_of_its_own_that_requires_a_reinspection_is_left_out(self):
        first = _visit(100, 'Routine Inspection', '3/1/2025')
        second = _visit(200, 'Routine Inspection', '4/7/2026', 'Reinspection Required')
        out, _lost, skipped = _records([first, second], {'100': ([COLD], [COLD]), '200': ([COLD], [COLD])},
                                       start='2026-01-01')
        self.assertEqual(out, [])
        self.assertEqual(
            skipped['a routine visit that lists nothing of its own and requires a re-inspection'], 1)

    def test_reinspections_are_never_graded(self):
        routine = _visit(100, 'Routine Inspection', '4/7/2026', 'Reinspection Required')
        still = _visit(110, 'Re-Inspection', '4/21/2026', 'Reinspection Required')
        listed = _visit(120, 'Re-Inspection', '5/5/2026')
        clean = _visit(130, 'Re-Inspection', '5/19/2026')
        pre = _visit(90, 'Pre-Inspection', '1/5/2026')
        out, lost, skipped = _records([pre, routine, still, listed, clean], {
            '100': ([COLD, SINK], [COLD, SINK]), '110': ([COLD], [COLD]), '120': ([COLD], [COLD])})
        self.assertEqual(lost, [])
        self.assertEqual([(r['inspection_date'], r.get('followup_status')) for r in out],
                         [('2026-04-07', None), ('2026-05-19', 'violations_corrected')])
        follow = out[1]
        self.assertIsNone(follow['risk_score'])
        self.assertEqual((follow['results'], follow['violations']), ('Violations corrected', []))
        self.assertEqual(skipped['a re-inspection that requires another'], 1)
        self.assertEqual(skipped['a re-inspection that still lists items'], 1)
        self.assertEqual(skipped['a pre-inspection or other visit'], 1)

    def test_a_suspension_is_a_closure_and_the_next_reinspection_reopens(self):
        closure = _visit(310, 'Routine Inspection', '8/13/2026', 'Immediate Suspension')
        still = _visit(320, 'Re-Inspection', '8/20/2026', 'Immediate Suspension')
        opened = _visit(330, 'Re-Inspection', '8/24/2026', 'Reinspection Required')
        done = _visit(340, 'Re-Inspection', '9/10/2026')
        edited = (ROACH[0] + ' - Not Corrected', ROACH[1].replace('treats.', 'treats. 8/20 still active.'))
        out, lost, skipped = _records([closure, still, opened, done], {
            '310': ([ROACH, FLOOR], [ROACH]), '320': ([ROACH, FLOOR, edited], [ROACH, edited]),
            '330': ([ROACH, FLOOR], [ROACH]), '340': ([FLOOR], [])})
        self.assertEqual(lost, [])
        self.assertEqual([(r['inspection_date'], r['results']) for r in out],
                         [('2026-08-13', 'Closed'), ('2026-08-24', 'Cleared to reopen')])
        self.assertEqual(out[0]['risk_score'], dp.MDN_CLOSED_CAP)
        self.assertEqual(out[1]['followup_status'], dp.REOPENING_STATUS)
        self.assertEqual(skipped['a visit that found the place still closed'], 1)
        self.assertEqual(skipped['a re-inspection that still lists items'], 1)
        self.assertTrue(dp.has_active_pest_or_sewage('|||'.join(ln[2] for ln in out[0]['violations'])))

    def test_a_low_score_under_a_suspension_stays_below_the_cap(self):
        many = [(f'ITEM {i}', _cell(f'Finding {i}.', 'WFC 3-501.16(A)(2)', 'Time/Temperature Control'))
                for i in range(9)]
        out, _lost, _skipped = _records([_visit(310, 'Routine Inspection', '8/13/2026', 'Immediate Suspension')],
                                        {'310': (many, many)})
        self.assertEqual((out[0]['risk_score'], out[0]['results']), (55, 'Closed'))

    def test_a_suspension_on_a_reinspection_ships_the_items_it_lists(self):
        routine = _visit(100, 'Routine Inspection', '4/7/2026', 'Reinspection Required')
        closure = _visit(110, 'Re-Inspection', '4/14/2026', 'Immediate Suspension')
        out, _lost, _skipped = _records([routine, closure], {
            '100': ([ROACH, FLOOR], [ROACH]), '110': ([ROACH], [ROACH])})
        self.assertEqual([(r['inspection_date'], r['results'], r['risk_score']) for r in out],
                         [('2026-04-07', 'Reinspection Required', 97), ('2026-04-14', 'Closed', 65)])
        self.assertEqual(len(out[1]['violations']), 1)

    def test_a_closure_for_a_fire_does_not_change_the_grade(self):
        fire = ('PREMISES', _cell('Facility is closed due to a kitchen fire; the hood is being replaced.',
                                  'WFC 6-501.11'))
        routine = _visit(100, 'Routine Inspection', '4/7/2026', 'Immediate Suspension')
        out, _lost, _skipped = _records([routine], {'100': ([fire], [])})
        self.assertEqual((out[0]['results'], out[0]['risk_score']), ('Immediate Suspension', 99))
        follow = _visit(90, 'Routine Inspection', '3/1/2026')
        again = _visit(110, 'Re-Inspection', '4/8/2026', 'Immediate Suspension')
        out, _lost, skipped = _records([follow, again], {'110': ([fire], [])})
        self.assertEqual([r['inspection_date'] for r in out], ['2026-03-01'])
        self.assertEqual(skipped['a closure for a fire or building work'], 1)

    def test_only_visits_in_the_window_ship(self):
        visits = [_visit(100, 'Routine Inspection', '3/1/2025'), _visit(200, 'Routine Inspection', '4/7/2026'),
                  _visit(300, 'Routine Inspection', '11/2/2026')]
        out, _lost, _skipped = _records(visits, {}, start='2026-01-01', until='2026-06-30')
        self.assertEqual([r['inspection_date'] for r in out], ['2026-04-07'])

    def test_an_unread_visit_is_lost_and_the_others_ship(self):
        visits = [_visit(100, 'Routine Inspection', '3/1/2025'), _visit(200, 'Routine Inspection', '4/7/2026')]
        out, lost, _skipped = _records(visits, {'100': ([COLD], [COLD])}, unread={'200'})
        self.assertEqual([r['inspection_date'] for r in out], ['2025-03-01'])
        self.assertEqual(lost, [('2026-04-07', '200', 'HTTP 500')])


class _FakeSession:
    """The site, answered from pages built here: `places` are list rows with
    'stored' and 'visits' ({'id', 'type', 'shown', 'result', 'rows', 'pri'})."""
    places = []
    fail = set()
    opened = []

    def __init__(self):
        self.visit = None

    def search(self, term):
        if term == '%':
            if 'list' in self.fail:
                raise dp._MdnUnread('HTTP 503')
            return _list_page(self.places)
        return _list_page([p for p in self.places if term.lower() in p['stored'].lower()])

    def open(self, page_name, page, target, extra=None):
        type(self).opened.append((page_name, target))
        if page_name == 'Estab.aspx':
            place = next(p for p in self.places if p['id'] == target)
            if target in self.fail:
                raise dp._MdnUnread('HTTP 500')
            return _history_page(place['stored'], place['visits'])
        if page_name == 'Inspection.aspx':
            visit = next(v for p in self.places for v in p['visits'] if v['id'] == target)
            self.visit = visit
            return _violation_page(f"{visit['type']} on {visit['shown']}", visit['pri'], len(visit['pri']),
                                   shown_all=len(visit['rows']))
        visit = self.visit
        return _violation_page(f"{visit['type']} on {visit['shown']}", visit['rows'], len(visit['pri']),
                               shown_all=True)


def _site_visit(ident, typ, shown, result='No Reinspection Required', rows=(), pri=()):
    return {'id': str(ident), 'type': typ, 'shown': shown, 'result': result, 'rows': list(rows), 'pri': list(pri)}


SITE = [
    {'id': 'LICFDD-2020-00001', 'listed': 'Maple Leaf Diner 12', 'stored': 'Maple Leaf Diner #12',
     'address': '10 ELM ST\nMADISON, WI 53703', 'type': 'Primarily Restaurant',
     'visits': [_site_visit(100, 'Routine Inspection', '3/1/2025', rows=[COLD, FLOOR], pri=[COLD]),
                _site_visit(200, 'Routine Inspection', '10/6/2026', 'Reinspection Required',
                            rows=[COLD, FLOOR, SINK], pri=[COLD, SINK]),
                _site_visit(210, 'Re-Inspection', '10/20/2026')]},
    {'id': 'LICFDD-2021-00002', 'listed': 'Aspen Elementary School', 'stored': 'Aspen Elementary School',
     'address': '5 OAK AVE\nVILLAGE OF WAUNAKEE, WI 53597', 'type': 'Primarily Restaurant',
     'visits': [_site_visit(300, 'Routine Inspection', '11/3/2026')]},
    {'id': 'LICFDD-2021-00003', 'listed': 'Birch Motel', 'stored': 'Birch Motel',
     'address': '7 PINE RD\nMADISON, WI 53704', 'type': 'Lodging',
     'visits': [_site_visit(400, 'Routine Inspection', '11/4/2026', rows=[FLOOR])]},
    {'id': 'LICFDD-2021-00004', 'listed': 'Sample, Pat Q', 'stored': 'Sample, Pat Q',
     'address': '9 PINE RD\nMADISON, WI 53704', 'type': 'Primarily Restaurant',
     'visits': [_site_visit(500, 'Routine Inspection', '11/4/2026')]},
]


class FetchTests(unittest.TestCase):

    def setUp(self):
        dp._FRESHNESS_HOLDS.pop(dp.MDN_SOURCE, None)
        dp._GROUP_STATUS.pop(dp.MDN_GROUP, None)
        _FakeSession.places, _FakeSession.fail, _FakeSession.opened = SITE, set(), []

    def _run(self, since='2026-09-01', **env):
        with mock.patch.object(dp, '_MdnSession', _FakeSession), \
                mock.patch.object(dp, 'MDN_MIN_ROWS', 1), \
                mock.patch.object(dp, 'MDN_WORKERS', 1), \
                mock.patch.object(dp, '_past_deadline', lambda: False), \
                mock.patch.object(dp.time, 'sleep'), \
                mock.patch.dict(os.environ, env):
            return dp.fetch_madison_wi(since_date=since)

    def test_a_run_ships_the_window_and_only_in_scope_places(self):
        out = self._run()
        self.assertEqual([(r['name'], r['inspection_date'], r['risk_score'], r.get('followup_status'))
                          for r in out],
                         [('Maple Leaf Diner #12', '2026-10-06', 98, None),
                          ('Maple Leaf Diner #12', '2026-10-20', None, 'violations_corrected'),
                          ('Aspen Elementary School', '2026-11-03', 100, None)])
        self.assertEqual(out[2]['facility_kind'], 'school')
        self.assertEqual((out[2]['city'], out[2]['zip']), ('Waunakee', '53597'))
        self.assertEqual(out[0]['metro'], 'Madison')
        self.assertNotIn(dp.MDN_SOURCE, dp._FRESHNESS_HOLDS)
        self.assertNotIn(dp.MDN_GROUP, dp._GROUP_STATUS)
        # the motel and the licence under a person's name are never opened
        opened = {t for page, t in _FakeSession.opened if page == 'Estab.aspx'}
        self.assertEqual(opened, {'LICFDD-2020-00001', 'LICFDD-2021-00002'})

    def test_an_unread_list_holds_and_reports_an_error(self):
        _FakeSession.fail = {'list'}
        self.assertEqual(self._run(), [])
        self.assertEqual(dp._GROUP_STATUS[dp.MDN_GROUP][0], 'error')
        self.assertIn(dp.MDN_SOURCE, dp._FRESHNESS_HOLDS)

    def test_a_short_list_raises(self):
        with mock.patch.object(dp, '_MdnSession', _FakeSession), mock.patch.object(dp.time, 'sleep'):
            with self.assertRaises(RuntimeError):
                dp.fetch_madison_wi(since_date='2026-09-01')

    def test_an_unread_place_holds_and_the_others_ship(self):
        _FakeSession.fail = {'LICFDD-2020-00001'}
        out = self._run()
        self.assertEqual([r['name'] for r in out], ['Aspen Elementary School'])
        self.assertEqual(dp._GROUP_STATUS[dp.MDN_GROUP][0], 'error')
        self.assertIn(dp.MDN_SOURCE, dp._FRESHNESS_HOLDS)

    def test_another_establishments_page_is_unread(self):
        sess = _FakeSession()
        place = {'id': 'LICFDD-2020-00001', 'listed': 'Maple Leaf Diner 13'}
        with self.assertRaises(dp._MdnUnread):
            dp._mdn_open_place(sess, place)
        with self.assertRaises(dp._MdnUnread) as ctx:
            dp._mdn_open_place(sess, {'id': 'LICFDD-2099-00001', 'listed': 'Nowhere Cafe'})
        self.assertEqual(str(ctx.exception), 'no search lists it')

    def test_kinds_only_reads_only_the_tagged_kitchens(self):
        out = self._run(since='2022-01-01', BACKFILL_KINDS_ONLY='1', BACKFILL_UNTIL_DATE='2026-12-31')
        self.assertEqual({r['name'] for r in out}, {'Aspen Elementary School'})

    def test_a_backfill_chunk_ends_at_its_until_date(self):
        out = self._run(since='2022-01-01', BACKFILL_UNTIL_DATE='2025-12-31')
        self.assertEqual([(r['inspection_date'], r['risk_score']) for r in out], [('2025-03-01', 94)])
        self.assertNotIn(dp.MDN_SOURCE, dp._FRESHNESS_HOLDS)


class VisitPageTests(unittest.TestCase):

    def test_a_visit_is_read_in_both_views_and_checked(self):
        _FakeSession.places = SITE
        sess = _FakeSession()
        hist = _history_page('Maple Leaf Diner #12', SITE[0]['visits'])
        visit = dp._mdn_history(hist)[1]
        counts, rows, pri = dp._mdn_visit(sess, hist, visit)
        self.assertEqual(counts, (2, 3))
        self.assertEqual([t for t, _ in rows], [COLD[0], FLOOR[0], SINK[0]])
        self.assertEqual([t for t, _ in pri], [COLD[0], SINK[0]])
        self.assertEqual(dp._mdn_visit(sess, hist, visit, want_rows=False), ((2, 3), None, None))

    def test_another_visits_page_is_unread(self):
        _FakeSession.places = SITE
        hist = _history_page('Maple Leaf Diner #12', SITE[0]['visits'])
        visit = dict(dp._mdn_history(hist)[1], shown='10/7/2026')
        with self.assertRaises(dp._MdnUnread):
            dp._mdn_visit(_FakeSession(), hist, visit)

    def test_rows_that_do_not_number_the_count_are_unread(self):
        short = [dict(SITE[0], visits=[_site_visit(200, 'Routine Inspection', '10/6/2026',
                                                   rows=[COLD, FLOOR, SINK], pri=[COLD, SINK])])]

        class Short(_FakeSession):
            places = short

            def open(self, page_name, page, target, extra=None):
                if page_name == 'Violation.aspx':
                    return _violation_page('Routine Inspection on 10/6/2026', [COLD, FLOOR], 2, shown_all=True)
                return super().open(page_name, page, target, extra)

        hist = _history_page('Maple Leaf Diner #12', short[0]['visits'])
        with self.assertRaises(dp._MdnUnread):
            dp._mdn_visit(Short(), hist, dp._mdn_history(hist)[0])


class RegistrationTests(unittest.TestCase):

    def test_the_source_is_tier_fixed_for_the_reader(self):
        self.assertIn(dp.MDN_SOURCE, jev_reader.SOURCE_TIER_SOURCES)
        self.assertEqual(jev_reader.tier_policy(dp.MDN_SOURCE), 'fixed')

    def test_on_the_sunday_list(self):
        path = os.path.join(os.path.dirname(__file__), '..', '.github', 'workflows', 'refresh-data.yml')
        with open(path) as f:
            wf = f.read()
        self.assertIn('madison', re.search(r'SUNDAY="([^"]*)"', wf).group(1).split())

    def test_followups_are_stored_against_the_search_page(self):
        self.assertIn(dp.MDN_SEARCH_PAGE, dp.FOLLOWUP_DATASET_URLS)
        path = os.path.join(os.path.dirname(__file__), '..', 'functions', '_lib', 'followups.js')
        with open(path) as f:
            self.assertIn(f"'{dp.MDN_SEARCH_PAGE}'", f.read())
        rec = dp._mdn_followup(PLACE, _visit(210, 'Re-Inspection', '10/20/2026'), 'violations_corrected')
        row = dp._d1_followup_row('abc123', rec)
        self.assertIn("'violations_corrected'", row)
        self.assertIn(f"'{dp.MDN_SEARCH_PAGE}'", row)

    def test_the_official_link_is_listed_as_a_search_page(self):
        path = os.path.join(os.path.dirname(__file__), '..', 'src', 'officialLink.js')
        with open(path) as f:
            self.assertIn(f"'{dp.MDN_SEARCH_PAGE}'", f.read())


if __name__ == '__main__':
    unittest.main()
