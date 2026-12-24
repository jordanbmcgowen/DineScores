"""Tacoma-Pierce County WA: the lookup's permits, a facility's visits and the
report PDFs into records (rows in the shape the PDF reader gives and pages
in the site's markup; made-up places and people)."""
import collections
import logging
import re
import unittest
from unittest import mock

import dinescores_pipeline as P

TICK, BOX = '\xfe', 'o'


def page1(date='11/02/2026', total=40, red=40, repeat=0, ticks=None, name="Example Sushi",
          location='100 EXAMPLE AVE, Tacoma WA 98402', short=False):
    """Page 1 of the form. ticks: {item: 'cdi' | 'repeat' | 'both'}."""
    ticks = ticks or {}
    rows = [
        [(-31, 19, True, 'Food Establishment Inspection Report'), (-31, 253, False, 'Page 1 of 5')],
        [(-48, 28, False, 'Facility ID: '), (-48, 68, False, ' FA0000001')],
        [(-62, 27, False, 'Program ID:'), (-62, 71, False, '  FEP2026-00001')],
        [(-79, 24, False, 'NAME OF ES'), (-79, 24, False, 'TABLISHMENT'), (-79, 184, False, 'LOC'),
         (-79, 184, False, 'ATION'), (-79, 410, False, 'PROGRAM IDENTIFIER')],
        [(-87, 24, True, name), (-87, 188, True, location)],
        [(-126, 24, False, 'D'), (-126, 24, False, 'ATE'), (-126, 83, False, 'TIME IN'),
         (-126, 219, False, 'TOTAL POINTS'), (-126, 284, False, 'RED POINTS'), (-126, 352, False, 'REPE'),
         (-126, 352, False, 'AT RED'), (-126, 475, False, 'Inspection ID:')],
        [(-136, 24, True, date), (-136, 83, True, ' 2:00 pm'), (-136, 168, True, '60 min'),
         (-136, 236, True, f' {total} '), (-136, 298, True, f' {red} '), (-136, 368, True, f' {repeat} '),
         (-136, 485, True, ' 941414')],
    ]
    if short:
        return rows
    y = -214.0
    for item in range(1, 51):
        left = item <= 15 or 28 <= item <= 39
        x = 21 if left else 310
        mark = ticks.get(item, '')
        rows.append([(y, x, False, str(item)), (y, x + 85, False, f'Title of item {item}'),
                     (y + 2, 254 if left else 542, False, TICK if mark in ('cdi', 'both') else BOX),
                     (y + 2, 272 if left else 559, False, TICK if mark in ('repeat', 'both') else BOX)])
        y -= 20 if item not in (15, 27, 39) else -330 if item == 15 else 60
        if item == 15:
            y = -214.0
        elif item == 27:
            y = -545.0
        elif item == 39:
            y = -545.0
    rows.append([(-734, 25, False, 'Person in Charge: '), (-734, 99, False, 'Pat Example'),
                 (-734, 482, False, 'Date:'), (-734, 510, False, date)])
    rows.append([(-748, 25, False, 'Regulatory'), (-748, 25, False, ' Authority'), (-748, 102, False, 'Sam Inspector'),
                 (-748, 481, False, 'Follow-up Needed?   '), (-748, 547, False, 'YES')])
    rows.append([(-757, 66, False, 'Phone: (253) 555-0100'), (-757, 156, False, 'Email: sinspector@example.org')])
    return rows


def entry(y, code, title, points, paragraphs, split=False):
    """One cited item on an observations page: its head row and its
    paragraphs (each a list of lines)."""
    head = [(y, 31, True, code[:1]), (y, 31, True, code[1:])] if split else [(y, 31, True, code)]
    if title:
        head.append((y, 65, True, ' ' + title))
    if points is not None:
        head.append((y, 565, False, f' {points}'))
    rows = [head]
    y -= 17
    for para in paragraphs:
        for line in para:
            rows.append([(y, 65, False, line)])
            y -= 10.5
        y -= 11
    return rows, y - 6


def observations(entries, temps=(), comments=(), compliance=False):
    rows = [[(-23, 230, True, 'OBSE'), (-23, 230, True, 'RVATIONS AND CORRECTIVE ACTIONS')],
            [(-35, 32, True, 'Item')],
            [(-40, 169, True, 'Violations cited in this report must be corrected within the time frames specified'),
             (-40, 553, True, 'Points')],
            [(-45, 26, True, 'Number')]]
    y = -60.0
    if temps:
        rows.append([(y, 29, True, 'TEMP'), (y, 65, True, 'Temperature Observed')])
        y -= 17
        for line in temps:
            rows.append([(y, 65, False, line)])
            y -= 10.5
        y -= 12
    for code, title, points, paragraphs, *rest in entries:
        got, y = entry(y, code, title, points, paragraphs, split=bool(rest and rest[0]))
        rows += got
    rows.append([(y, 21, True, 'Inspection Comments:')])
    y -= 19
    rows.append([(y, 21, False, 'Purpose: '),
                 (y, 52, False, 'To conduct a food safety inspection in accordance with WAC Chapter '),
                 (y, 274, False, '246-215.')])
    y -= 21
    for line in comments:
        rows.append([(y, 21, False, line)])
        y -= 10.5
    pages = [rows]
    if compliance:
        pages.append([[(-32, 246, True, 'Compliance Schedule')],
                      [(-62, 235, True, 'OBSE'), (-62, 235, True, 'RVATIONS AND CORRECTIVE ACTIONS')],
                      [(-133, 29, False, '0600'), (-133, 70, True, '0600 Adequate handwashing facilities.'),
                       (-133, 532, True, '12/01/2026')],
                      [(-147, 68, False, 'A copy of the open item that must not ship twice.')],
                      [(-320, 26, True, 'Inspec'), (-320, 26, True, 'tor'), (-320, 80, False, 'Sam Inspector')],
                      [(-340, 26, True, 'Email:'), (-340, 80, False, 'sinspector@example.org')]])
    return pages


SUSHI = [
    ('1300', 'Food contact surfaces cleaned and sanitized; no cross contamination.', 15,
     [['Observed employee handle raw beef with gloves before touching cooked squash with the same', 'gloves.'],
      ['Food contact surfaces and utensils must be used and sanitized to not cause cross contamination.'],
      ['Employee discarded gloves and washed hands.']]),
    ('1900', 'No room temperature storage; proper use of time as a control.', 25,
     [['Observed cooked salmon on the counter at 60F.'],
      ['Room temperature storage of TCS food is not permitted.'],
      ['Salmon discarded.']]),
]


def report(entries=SUSHI, total=40, red=40, ticks=None, **kw):
    obs = {k: kw.pop(k) for k in ('temps', 'comments', 'compliance') if k in kw}
    return [page1(total=total, red=red, ticks=ticks, **kw)] + observations(entries, **obs)


PLACE = {'permit': 'FEP2026-00001', 'name': 'Example Sushi', 'address': '100 Example Ave', 'city': 'Tacoma',
         'zip': '98402', 'kind': '', 'label': ''}


class ReportTest(unittest.TestCase):
    def test_header_entries_and_boxes(self):
        rep, why = P._tpc_report(pages=report(ticks={13: 'cdi', 19: 'both'}))
        self.assertEqual(why, '')
        self.assertEqual((rep['name'], rep['date'], rep['total'], rep['red']), ('Example Sushi', '2026-11-02', 40, 40))
        self.assertEqual([(e['item'], e['points']) for e in rep['entries']], [(13, 15), (19, 25)])
        self.assertEqual(rep['ticks'], {13: {'cdi'}, 19: {'cdi', 'repeat'}})
        self.assertEqual(len(rep['entries'][0]['paras']), 3)

    def test_lines_put_the_rule_and_the_fix_after_the_finding(self):
        rep, _ = P._tpc_report(pages=report(ticks={13: 'cdi', 19: 'both'}))
        lines, notes = P._tpc_lines(rep)
        self.assertEqual([v[1] for v in lines], ['priority', 'priority'])
        self.assertEqual(lines[0][2],
                         '13: Observed employee handle raw beef with gloves before touching cooked squash with the '
                         'same gloves. Corrective action: Food contact surfaces and utensils must be used and '
                         'sanitized to not cause cross contamination. Employee discarded gloves and washed hands. '
                         'Corrected on site.')
        self.assertTrue(lines[1][2].endswith('Salmon discarded. Corrected on site. Repeat violation.'))
        self.assertEqual(notes, [])
        # the rule's sentence is not read as a finding
        self.assertNotIn('must be used', P.finding_text(lines[0][2]))

    def test_people_and_contacts_are_never_read(self):
        rep, _ = P._tpc_report(pages=report(comments=['- Keep sinks stocked with soap and paper towels.'],
                                            compliance=True))
        lines, notes = P._tpc_lines(rep)
        text = ' '.join(v[2] for v in lines + notes)
        for word in ('Pat Example', 'Sam Inspector', 'example.org', '555-0100', 'must not ship twice'):
            self.assertNotIn(word, text)
        self.assertEqual([n[2] for n in notes], ['Keep sinks stocked with soap and paper towels.'])
        self.assertEqual(len(lines), 2)                 # the compliance schedule's copy is not a third item

    def test_a_blue_item_is_core_and_points_must_add_up(self):
        entries = SUSHI + [('4100', 'Warewashing facilities properly installed, maintained, used.', 5,
                            [['Observed no test strips for the sanitizer.']])]
        rep, why = P._tpc_report(pages=report(entries, total=45, red=40))
        self.assertEqual(why, '')
        lines, _ = P._tpc_lines(rep)
        self.assertEqual([v[1] for v in lines], ['priority', 'priority', 'core'])
        rep, why = P._tpc_report(pages=report(entries, total=50, red=40))
        self.assertIsNone(rep)
        self.assertIn('do not add up', why)
        rep, why = P._tpc_report(pages=report(entries, total=45, red=45))
        self.assertIsNone(rep)

    def test_a_code_drawn_in_two_runs_a_wrapped_title_and_a_code_with_no_title(self):
        wrapped = ('0100', 'PIC present, demonstrates knowledge and performs duties; certified manager on staff unless',
                   5, [['During inspection, no certificate could be provided.']])
        pages = report([('2110', 'Proper cold holding temperatures (5 pts if 42F to 45F).', 5,
                         [['Observed cooked potato at 45F in the prep cooler.']], True),
                        wrapped,
                        ('2500', '', 10, [['Sanitizer greater than 200 parts per million chlorine.'],
                                          ['Sanitizer remixed.']])], total=20, red=20)
        # the wrapped title's second line, bold, right under the head row
        obs = pages[1]
        at = next(i for i, row in enumerate(obs) if any(t == '0100' for _y, _x, _b, t in row))
        y = obs[at][0][0]
        obs.insert(at + 1, [(y - 9.7, 65, True, 'exempt.')])
        rep, why = P._tpc_report(pages=pages)
        self.assertEqual(why, '')
        self.assertEqual([(e['item'], e['points']) for e in rep['entries']], [(21, 5), (1, 5), (25, 10)])
        self.assertTrue(rep['entries'][1]['title'].endswith('unless exempt'))
        lines, _ = P._tpc_lines(rep)
        self.assertEqual(lines[1][2], '1: During inspection, no certificate could be provided.')
        self.assertEqual(lines[2][2], '25: Sanitizer greater than 200 parts per million chlorine. '
                                      'Corrective action: Sanitizer remixed.')

    def test_an_entry_with_no_words_ships_its_title_never_a_pest_or_sewage_title(self):
        pages = report([('3200', 'Insects, rodents, animals not present; entrance controlled.', 5, []),
                        ('4500', 'Sewage, wastewater properly disposed.', 5, []),
                        ('4300', 'Nonfood-contact surfaces maintained and clean.', 3, [])], total=13, red=0)
        rep, why = P._tpc_report(pages=pages)
        self.assertEqual(why, '')
        lines, _ = P._tpc_lines(rep)
        self.assertEqual([v[2] for v in lines], ['32: Insects, rodents, and animals not present',
                                                 '45: Wastewater properly disposed',
                                                 '43: Nonfood-contact surfaces maintained and clean'])
        for v in lines:
            self.assertFalse(P.has_active_pest_or_sewage(v[2]), v[2])

    def test_temperatures_are_one_note_that_never_counts_and_standard_sentences_are_not_notes(self):
        pages = report(temps=['Walk in cooler: beef 38F, chicken 38F', 'Rice cooker: rice 140F'],
                       comments=['Due to 35 or more red points, a follow-up inspection will be conducted for the '
                                 'red item violations noted in this inspection report. A fee of $240 will be '
                                 'assessed by mail for all follow-up inspections.',
                                 'Notes:', '- Use separate tongs for each type of raw meat.'])
        rep, why = P._tpc_report(pages=pages)
        self.assertEqual(why, '')
        _lines, notes = P._tpc_lines(rep)
        self.assertEqual(notes[0][:2], [P.NOTE_CATEGORY, P.NOTE_TIER_ON_CITED])
        self.assertEqual(notes[0][2], 'Temperatures recorded: Walk in cooler: beef 38F, chicken 38F; '
                                      'Rice cooker: rice 140F')
        self.assertEqual([n[2] for n in notes[1:]], ['Use separate tongs for each type of raw meat.'])
        self.assertEqual(notes[1][1], P.NOTE_TIER)

    def test_the_short_form_of_a_closure_reads_too(self):
        first = page1(total=10, red=10, date='04/16/2025', short=True)
        first.append([(-165, 169, False, 'Violations cited in this report must be corrected within the time frames '
                                         'specified. '), (-165, 553, False, 'Points')])
        rows, _y = entry(-185.0, '06', 'Adequate hand washing facilities.', 10,
                         [['Observed no hot running water at the restroom hand sinks.'],
                          ['Facility is required to close until a preopening inspection is conducted.']])
        first += rows
        first.append([(-720, 25, False, 'Person in Charge: '), (-720, 95, False, 'Pat')])
        rep, why = P._tpc_report(pages=[first])
        self.assertEqual(why, '')
        self.assertEqual((rep['date'], rep['total'], [e['item'] for e in rep['entries']]), ('2025-04-16', 10, [6]))

    def test_unread_shapes(self):
        self.assertEqual(P._tpc_report(pages=[[]])[1], 'no text (a scan)')
        other = [[[(-31, 19, True, 'Compliance Order')]]]
        self.assertEqual(P._tpc_report(pages=other[0:1])[1], 'not the food inspection form')
        blank = [page1(date='')] + observations(SUSHI)
        self.assertEqual(P._tpc_report(pages=blank)[1], 'no date or points in the header')
        self.assertEqual(P._tpc_report(pdf=b'not a pdf')[0], None)


def facility_page(visits, total=None, next_target=None):
    """A facility page in the site's markup."""
    grid = 'ctl00_PlaceHolderMain_inspectionPreviousItemList_gdvPreviousInspectionList'
    rows = [f'<span>Showing 1-{len(visits)} of {total or len(visits)}</span>', '<h1>Food Facility Details</h1>']
    for n, (day, kind, result, insp) in enumerate(visits, 2):
        rows.append(
            f'<tr><td><span id="{grid}_ctl{n:02d}_lblInspectionDate">{day}</span></td>'
            f'<td><span id="{grid}_ctl{n:02d}_lblInspectionTypeText"><a id="x" href="javascript:void(0);" '
            f"onclick=\"Show('y');return false;\" class='NotShowLoading'>{kind}</a></span></td>"
            f'<td><span id="{grid}_ctl{n:02d}_lblInspectionResult"><a id="1" href="javascript:void(0);">'
            f'{result}</a></span></td>'
            f'<td><span id="{grid}_ctl{n:02d}_lblInspectionID">{insp}</span></td></tr>')
    if next_target:
        rows.append('<a class="aca_simple_text font11px" href="javascript:__doPostBack(&#39;'
                    + next_target + '&#39;,&#39;&#39;)">Next &gt;</a>')
    return '<input type="hidden" name="__VIEWSTATE" value="abc" />' + '\n'.join(rows)


NEXT = 'ctl00$PlaceHolderMain$inspectionPreviousItemList$gdvPreviousInspectionList$ctl13$ctl04'


class PageTest(unittest.TestCase):
    def test_rows_total_and_next(self):
        page = facility_page([('09/15/2026', 'Routine Inspection', 'Meets TPCHD Minimum Health Standards', '769134'),
                              ('12/18/2024', 'Routine Inspection- F&amp;CS', 'A REINSPECTION IS REQUIRED', '303760')],
                             total=20, next_target=NEXT)
        visits, total, nxt = P._tpc_page(page)
        self.assertEqual(visits, [('2026-09-15', 'Routine Inspection', 'Meets TPCHD Minimum Health Standards', '769134'),
                                  ('2024-12-18', 'Routine Inspection- F&CS', 'A REINSPECTION IS REQUIRED', '303760')])
        self.assertEqual((total, nxt), (20, NEXT))
        self.assertEqual(P._tpc_page(facility_page([]))[1:], (0, None))

    def test_a_facility_is_paged_back_to_the_window(self):
        new = [(f'{m:02d}/10/2026', 'Routine Inspection', 'Meets TPCHD Minimum Health Standards', f'9{m:02d}')
               for m in range(12, 2, -1)]
        old = [('02/10/2026', 'Routine Inspection', 'Meets TPCHD Minimum Health Standards', '902'),
               ('01/10/2025', 'Routine Inspection- F&amp;CS', 'MEETS TPCHD MINIMUM HEALTH STANDARDS', '801')]
        asked = []

        class Answer:
            status_code = 200

            def __init__(self, text):
                self.text = text

        s = P._TpcSession()
        s.get = lambda url, **kw: asked.append('get') or Answer(facility_page(new, total=12, next_target=NEXT))
        s.post = lambda url, data, **kw: asked.append(data['__EVENTTARGET']) or Answer(facility_page(old, total=12))
        visits = s.facility('PR0000001', '2026-01-01')
        self.assertEqual(len(visits), 12)
        self.assertEqual(asked, ['get', NEXT])
        # a window the first page already covers asks for nothing more
        asked.clear()
        self.assertEqual(len(s.facility('PR0000001', '2026-06-01')), 10)
        self.assertEqual(asked, ['get'])


def row(name, program='1021 - 26-74 Seats FE', permit='PR0000001',
        address='2325 TACOMA AVE S                Tacoma WA 98402', city='Tacoma', zip_code='98402'):
    return {'Business Name': name, 'Business Name 2': program, 'License Number': permit, 'Address': address,
            'City': city, 'Zip': zip_code, '': ''}


class PlaceTest(unittest.TestCase):
    def test_names(self):
        for raw, want in (('NOSY NIF (THE)', ('The Nosy Nif', '')),
                          ("RICKY J'S BAR & RESTAURANT - FE", ("Ricky J's Bar & Restaurant", '')),
                          ("RICKY J'S BAR & RESTAURANT - BAR", ("Ricky J's Bar & Restaurant", 'Bar')),
                          ('MCKENNA MARKET - DELI', ('McKenna Market', 'Deli')),
                          ('HONG KONG MARKET - SOUTH HILL - MEAT - MEAT', ('Hong Kong Market - South Hill', 'Meat')),
                          ("BRANK'S BBQ - FE - SIP 2027", ("Brank's BBQ", '')),
                          ('BIG BOYS FILIPINO FOOD - TPCHD #0422', ('Big Boys Filipino Food', '')),
                          ('PUERTO VALLARTA - GRAHAM', ('Puerto Vallarta - Graham', '')),
                          ("Musashi's Express", ("Musashi's Express", ''))):
            self.assertEqual(P._tpc_name(raw), want, raw)

    def test_a_restaurant_and_its_lounge_share_the_place(self):
        a, _ = P._tpc_place(row('EXAMPLE GRILL'))
        b, _ = P._tpc_place(row('EXAMPLE GRILL', program='1027 - Cocktail Lounge (Part of permitted FE)',
                                permit='PR0000002'))
        self.assertEqual((a['name'], a['address'], a['city'], a['zip'], a['label']),
                         ('Example Grill', '2325 Tacoma Ave S', 'Tacoma', '98402', ''))
        self.assertEqual((b['name'], b['address'], b['label']), ('Example Grill', '2325 Tacoma Ave S', 'Cocktail Lounge'))

    def test_scope(self):
        for name, program, why in (
                ('EXAMPLE TACO TRUCK', '1019 - Mobile Food Unit - High Risk', 'not a restaurant (program)'),
                ('EXAMPLE CATERING', '1001 - Caterer: Not part of Food Establishment', 'not a restaurant (program)'),
                ('EXAMPLE FOOD BANK', '1050 - Foodbank', 'not a restaurant (program)'),
                ('EXAMPLE CAFE', '', 'not a restaurant (program)'),
                ('7-ELEVEN #16318F', '1004 - Grocery 1-2 Checkstands', 'a fuel, convenience or liquor store by name'),
                ('EXAMPLE STADIUM - STAND #1', '1020 - 0-25 Seats FE', None),
                ('EXAMPLE HS STUDENT STORE/CONCESSIONS', '2001 - School Kitchen', None),
                ('EXAMPLE HS STUDENT STORE', '2001 - School Kitchen', "a school's stand or store")):
            place, got = P._tpc_place(row(name, program=program))
            self.assertIsNone(place, name)
            if why:
                self.assertEqual(got, why, name)
        self.assertIsNone(P._tpc_place(row('EXAMPLE CAFE', address='PO BOX 226                Roy WA 98580'))[0])
        self.assertIsNone(P._tpc_place(row('EXAMPLE CAFE', address='WA'))[0])

    def test_stadium_is_a_neighbourhood_and_schools_ship_tagged(self):
        place, why = P._tpc_place(row('ACE SUSHI @STADIUM THRIFTWAY', program='1020 - 0-25 Seats FE'))
        self.assertEqual(why, '')
        self.assertEqual(place['name'], 'Ace Sushi @Stadium Thriftway')
        school, why = P._tpc_place(row('STADIUM HIGH SCHOOL', program='2001 - School Kitchen'))
        self.assertEqual((why, school['kind']), ('', 'school'))
        care, _ = P._tpc_place(row('EXAMPLE GARDENS', program='1071 - Highly Susceptible Populations 26-74 Seats'))
        self.assertEqual(care['kind'], 'care')

    def test_a_mistyped_zip_is_left_out(self):
        self.assertEqual(P._tpc_place(row('EXAMPLE CAFE', zip_code='28409'))[0]['zip'], '')


ROUTINE = ('2026-11-02', 'Routine Inspection', 'A Reinspection is Required', '941414')


REAL_REPORT = P._tpc_report


def text_of(path):
    with open(path, encoding='utf-8') as f:
        return f.read()


def read(**kw):
    rep, why = REAL_REPORT(pages=report(**kw))
    assert rep is not None, why
    return rep


class RecordsTest(unittest.TestCase):
    def records(self, visits, reports, place=PLACE, start='2026-01-01', until='2026-12-31'):
        skipped = collections.Counter()
        return P._tpc_place_records(place, visits, reports, start, until, skipped), skipped

    def test_a_routine_visit_ships_the_departments_points(self):
        recs, _ = self.records([ROUTINE], {'941414': read()})
        rec = recs[0]
        self.assertEqual((rec['risk_score'], rec['original_score'], rec['inspection_date']), (60, 40, '2026-11-02'))
        self.assertEqual((rec['priority_violations'], rec['core_violations'], rec['total_violations']), (2, 0, 2))
        self.assertEqual((rec['inspection_type'], rec['results']), ('Routine', 'A Reinspection is Required'))
        self.assertEqual(rec['source_id'], 'tpc_941414')
        self.assertEqual(rec['source_url'],
                         'https://aca-prod.accela.com/TPCHD/GET_INSP_DOCHandler.ashx?AltId=FEP2026-00001&InspId=941414')
        self.assertEqual((rec['source'], rec['state'], rec['metro']), (P.TPC_SOURCE, 'WA', ''))
        self.assertNotIn('facility_kind', rec)

    def test_a_lounge_permit_says_so_in_the_visit_type_and_old_results_are_typed_one_way(self):
        lounge = dict(PLACE, label='Cocktail Lounge', kind='school')
        old = ('2025-02-11', 'Routine Inspection- F&CS', 'MEETS TPCHD MINIMUM HEALTH STANDARDS', '77')
        recs, _ = self.records([old], {'77': read(date='02/11/2025')}, place=lounge, start='2025-01-01')
        self.assertEqual(recs[0]['inspection_type'], 'Routine (Cocktail Lounge)')
        self.assertEqual(recs[0]['results'], 'Meets TPCHD minimum health standards')
        self.assertEqual(recs[0]['facility_kind'], 'school')

    def test_a_closure_is_an_f_unless_it_was_a_fire(self):
        closed = ('2026-04-16', 'Other Inspection', 'FSE IS CLOSED UNTIL APPROVED TO REOPEN BY TPCHD', '5')
        water = read(entries=[('0600', 'Adequate hand washing facilities.', 10,
                               [['Observed no hot running water at the restroom hand sinks.']])],
                     total=10, red=10, date='04/16/2026')
        recs, _ = self.records([closed], {'5': water})
        self.assertEqual((recs[0]['risk_score'], recs[0]['results'], recs[0]['original_score']), (65, 'Closed', 10))
        fire = read(entries=[('4800', 'Physical facilities properly installed, maintained, cleaned.', 2,
                              [['Facility closed due to a kitchen fire overnight.']])],
                    total=2, red=0, date='04/16/2026')
        recs, skipped = self.records([closed], {'5': fire})
        self.assertEqual(recs, [])
        self.assertEqual(skipped['a closure for a fire or building work'], 1)
        routine_fire = ('2026-04-16', 'Routine Inspection', 'FACILITY CLOSED', '5')
        recs, _ = self.records([routine_fire], {'5': fire})
        self.assertEqual((recs[0]['risk_score'], recs[0]['results']), (98, 'Facility closed'))

    def test_reopening_after_a_closure_and_a_pre_opening_of_a_new_place(self):
        closed = ('2026-04-16', 'Other Inspection', 'FSE IS CLOSED UNTIL APPROVED TO REOPEN BY TPCHD', '5')
        reopened = ('2026-04-17', 'Pre-Opening (Closure) F&CS w/chg', 'MEETS TPCHD MINIMUM HEALTH STANDARDS', '6')
        new_place = ('2026-07-20', 'Pre-Opening Inspection With Charge', 'Meets TPCHD Minimum Health Standards', '7')
        water = read(entries=[('0600', 'Adequate hand washing facilities.', 10, [['No hot water.']])],
                     total=10, red=10, date='04/16/2026')
        recs, skipped = self.records([closed, reopened, new_place], {'5': water})
        self.assertEqual([r.get('followup_status') for r in recs], [None, 'cleared_to_reopen'])
        self.assertEqual((recs[1]['risk_score'], recs[1]['violations']), (None, []))   # the records file needs both
        follow = recs[1]
        self.assertEqual((follow['inspection_date'], follow['source_url']), ('2026-04-17', P.TPC_LOOKUP))
        self.assertIn(follow['source_url'], P.FOLLOWUP_DATASET_URLS)
        self.assertEqual(skipped['a pre-opening visit'], 1)

    def test_reinspections_and_visits_that_are_not_graded(self):
        clean = read(entries=[], total=0, red=0, date='11/17/2026')
        open_items = read(entries=[('1900', 'No room temperature storage.', 25, [['Salmon at 60F again.']])],
                          total=25, red=25, date='11/17/2026')
        again = ('2026-11-17', 'Reinspection With Charge', 'Meets TPCHD Minimum Health Standards', '8')
        still = ('2026-11-17', 'Reinspection With Charge', 'A Reinspection is Required', '9')
        other = ('2026-11-18', 'Compliance Order Inspection', 'Not Applicable', '10')
        coming = ('2026-12-20', 'Routine Inspection', 'Scheduled', '11')
        recs, skipped = self.records([again, still, other, coming], {'8': clean, '9': open_items})
        self.assertEqual([(r['followup_status'], r['inspection_date']) for r in recs],
                         [('violations_corrected', '2026-11-17')])
        self.assertEqual(skipped['a reinspection with items still open'], 1)
        self.assertEqual(skipped['not graded: compliance order inspection'], 1)

    def test_what_needs_its_report(self):
        visits = [ROUTINE,
                  ('2026-11-17', 'Reinspection With Charge', 'Meets TPCHD Minimum Health Standards', '8'),
                  ('2026-11-18', 'Compliance Order Inspection', 'Not Applicable', '10'),
                  ('2026-04-16', 'Other Inspection', 'FSE IS CLOSED UNTIL APPROVED TO REOPEN BY TPCHD', '5'),
                  ('2026-04-17', 'Pre-Opening (Closure) F&CS w/chg', 'NOT APPLICABLE', '6'),
                  ('2026-12-20', 'Routine Inspection', 'Scheduled', '11'),
                  ('2024-03-01', 'Routine Inspection- F&CS', 'MEETS TPCHD MINIMUM HEALTH STANDARDS', '1')]
        self.assertEqual([v[3] for v in P._tpc_wanted(visits, '2026-01-01', '2026-12-31')], ['941414', '8', '5'])


class FakeSession:
    blocked = False
    permits_rows = None
    visits = {}
    pdfs = {}
    asked = []

    def permits(self):
        if FakeSession.blocked:
            raise P._DnvBlocked('HTTP 403')
        return FakeSession.permits_rows

    def facility(self, permit, since):
        FakeSession.asked.append(permit)
        got = FakeSession.visits.get(permit, [])
        if isinstance(got, Exception):
            raise got
        return got

    def report(self, permit, insp):
        got = FakeSession.pdfs.get(insp, b'')
        if isinstance(got, Exception):
            raise got
        return got


class FetchTest(unittest.TestCase):
    def setUp(self):
        logging.disable(logging.CRITICAL)
        self.addCleanup(logging.disable, logging.NOTSET)
        filler = [row(f'EXAMPLE TRUCK {n}', program='1019 - Mobile Food Unit - High Risk', permit=f'PR9{n:06d}')
                  for n in range(P.TPC_MIN_PERMITS)]
        FakeSession.permits_rows = filler + [
            row('EXAMPLE SUSHI', permit='FEP2026-00001'),
            row('EXAMPLE DINER', permit='PR0000002', address='5 MAIN ST                Puyallup WA 98371',
                city='Puyallup', zip_code='98371'),
            row('EXAMPLE PUB', permit='PR0000003')]
        FakeSession.blocked, FakeSession.asked = False, []
        FakeSession.visits = {
            'FEP2026-00001': [ROUTINE],
            'PR0000002': [('2026-11-05', 'Routine Inspection', 'Meets TPCHD Minimum Health Standards', '22'),
                          ('2025-01-05', 'Routine Inspection- F&CS', 'MEETS TPCHD MINIMUM HEALTH STANDARDS', '21')],
            'PR0000003': []}
        FakeSession.pdfs = {'941414': b'sushi', '22': b'diner'}
        self.reports = {b'sushi': (read(), ''), b'diner': (read(entries=[], total=0, red=0, date='11/05/2026'), '')}
        self.holds, self.window_holds, self.status = [], [], []
        for name, fake in (('_TpcSession', FakeSession),
                           ('_tpc_report', lambda data: self.reports.get(data, (None, 'no text (a scan)'))),
                           ('_hold_freshness', lambda src, day, counted=True, key='', advance=False:
                            self.holds.append((day, counted, key))),
                           ('_hold_window_start', lambda src, start, counted=True, key='', advance=False:
                            self.window_holds.append((start, counted, key))),
                           ('_set_group_status', lambda group, status, detail='': self.status.append(status)),
                           ('_note_source_lag', lambda group, newest: None),
                           ('_past_deadline', lambda: False),
                           ('TPC_DELAY', 0)):
            patcher = mock.patch.object(P, name, fake)
            patcher.start()
            self.addCleanup(patcher.stop)
        self.sleep = mock.patch.object(P.time, 'sleep', lambda s: None)
        self.sleep.start()
        self.addCleanup(self.sleep.stop)

    def test_a_window_of_visits(self):
        recs = P.fetch_tacoma_pierce(since_date='2026-11-01')
        self.assertEqual(sorted(FakeSession.asked), ['FEP2026-00001', 'PR0000002', 'PR0000003'])
        self.assertEqual([(r['name'], r['inspection_date'], r['risk_score'], r['city']) for r in recs],
                         [('Example Sushi', '2026-11-02', 60, 'Tacoma'), ('Example Diner', '2026-11-05', 100, 'Puyallup')])
        self.assertEqual((self.holds, self.window_holds, self.status), ([], [], []))

    def test_a_report_that_does_not_download_holds_its_day_and_one_the_site_lacks_does_not(self):
        FakeSession.pdfs = {'941414': RuntimeError('timeout'), '22': b''}
        recs = P.fetch_tacoma_pierce(since_date='2026-11-01')
        self.assertEqual(recs, [])
        self.assertEqual(self.holds, [('2026-11-02', True, 'report:941414')])
        self.assertEqual(self.status, ['error'])

    def test_a_facility_that_does_not_open_holds_the_window(self):
        FakeSession.visits['PR0000002'] = RuntimeError('HTTP 500')
        recs = P.fetch_tacoma_pierce(since_date='2026-11-01')
        self.assertEqual([r['name'] for r in recs], ['Example Sushi'])
        self.assertEqual([(c, k) for _s, c, k in self.window_holds], [(True, 'permit:PR0000002')])
        self.assertEqual(self.status, ['error'])

    def test_a_refusal_ships_nothing_and_is_not_counted(self):
        FakeSession.blocked = True
        self.assertEqual(P.fetch_tacoma_pierce(since_date='2026-11-01'), [])
        self.assertEqual(self.status, ['blocked'])
        self.assertEqual([(c, k) for _s, c, k in self.window_holds], [(False, 'list')])
        FakeSession.blocked = False
        FakeSession.visits['PR0000002'] = P._DnvBlocked('HTTP 403 challenge')
        P.fetch_tacoma_pierce(since_date='2026-11-01')
        self.assertEqual(self.status[-1], 'blocked')

    def test_the_readers_own_clock_leaves_the_rest_for_the_next_run(self):
        # a run its own clock cuts is not a failure: no hold, no status, a note, and a mark
        fresh = {'sources': {}}
        with mock.patch.object(P, '_FRESHNESS', fresh), mock.patch.object(P, 'TPC_MAX_MINUTES', -1), \
                mock.patch.object(P, 'TPC_WORKERS', 1), mock.patch.dict(P._GROUP_NOTES, {}, clear=True):
            self.assertEqual(P.fetch_tacoma_pierce(since_date='2026-11-01'), [])
            self.assertEqual((FakeSession.asked, self.holds, self.window_holds, self.status), ([], [], [], []))
            self.assertEqual(fresh['sources'][P.TPC_SOURCE]['round_at'], 'FEP2026-00001')
            self.assertIn('0 of 3 facilities reached', P._GROUP_NOTES[P.TPC_GROUP])
        # the next run starts at the mark and, going all the way round, clears it
        fresh['sources'][P.TPC_SOURCE]['round_at'] = 'PR0000002'
        with mock.patch.object(P, '_FRESHNESS', fresh), mock.patch.object(P, 'TPC_WORKERS', 1):
            recs = P.fetch_tacoma_pierce(since_date='2026-11-01')
        self.assertEqual(FakeSession.asked, ['PR0000002', 'PR0000003', 'FEP2026-00001'])
        self.assertEqual(len(recs), 2)
        self.assertNotIn('round_at', fresh['sources'][P.TPC_SOURCE])

    def test_a_history_chunk_reads_its_slice_to_the_runs_own_deadline(self):
        fresh = {'sources': {}}
        with mock.patch.object(P, '_FRESHNESS', fresh), mock.patch.object(P, 'TPC_MAX_MINUTES', -1), \
                mock.patch.object(P, '_backfill_until', lambda prefix='': '2026-12-24'), \
                mock.patch.dict(P.os.environ, {'FACILITY_SLICE': '1/2'}):
            recs = P.fetch_tacoma_pierce(since_date='2026-11-01')
        # every second facility from the second (the list is in permit order), whatever the reader's clock
        self.assertEqual(FakeSession.asked, ['PR0000002'])
        self.assertEqual([r['name'] for r in recs], ['Example Diner'])
        self.assertEqual(fresh, {'sources': {}})                        # a chunk leaves no mark

    def test_a_short_permit_list_raises(self):
        FakeSession.permits_rows = FakeSession.permits_rows[-40:]
        with self.assertRaises(RuntimeError):
            P.fetch_tacoma_pierce(since_date='2026-11-01')

    def test_a_report_dated_another_day_is_unread(self):
        self.reports[b'sushi'] = (read(date='09/02/2026'), '')
        recs = P.fetch_tacoma_pierce(since_date='2026-11-01')
        self.assertEqual([r['name'] for r in recs], ['Example Diner'])
        self.assertEqual(self.holds, [])


class RegistrationTest(unittest.TestCase):
    def test_scheduled_on_thursdays_and_dispatched(self):
        workflow = text_of('.github/workflows/refresh-data.yml')
        thursday = re.search(r'THURSDAY="([^"]+)"', workflow).group(1).split()
        self.assertIn('tacoma', thursday)
        source = text_of('dinescores_pipeline.py')
        self.assertIn("(('tacoma', 'tacomapierce', 'piercecounty'), TPC_GROUP, fetch_tacoma_pierce)", source)

    def test_the_points_are_the_departments_and_the_score_is_never_recomputed(self):
        import jev_reader
        self.assertIn(P.TPC_SOURCE, jev_reader.SOURCE_TIER_SOURCES)
        self.assertNotIn(P.TPC_SOURCE, jev_reader.SCORE_FROM_TIERS_SOURCES)
        self.assertIn(f"'{P.TPC_SOURCE}': POINTS", text_of('src/officialScore.js'))

    def test_follow_ups_link_a_page_the_site_knows(self):
        self.assertIn(P.TPC_LOOKUP, text_of('functions/_lib/followups.js'))
        self.assertIn(P.TPC_LOOKUP, text_of('src/officialLink.js'))


if __name__ == '__main__':
    unittest.main()
