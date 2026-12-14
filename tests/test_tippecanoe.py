"""Tippecanoe County IN (the county's own Restaurant Inspection Finder): the
page readers, the wording rules, the scoring on the county's counts, the
names and the crawl.

No network. Every page is markup built here with the site's element ids, and
the site's session rule (a findings page answers only inside the cookie
session that opened its establishment) is simulated. Every place, address,
establishment number and inspector's sentence below is made up; the form's
item titles and the county's ordinance notice are the department's own text.
"""
import html
import json
import os
import re
import sys
import unittest
from unittest import mock

sys.path.insert(0, os.path.join(os.path.dirname(__file__), '..'))

import dinescores_pipeline as dp  # noqa: E402
import jev_reader  # noqa: E402

ROOT = os.path.join(os.path.dirname(__file__), '..')

TYPES = {'All': '0', 'Food Service': '3', 'Retail Food Market': '7', 'Mobile Food': '9'}
STATUSES = {'All': '0', 'Open': '1', 'Closed': '2', 'New This Year': '4'}
CLEAN = 'No Violations at Time of Inspection'
NOTICE = 'You have been assessed a warning as per Tippecanoe County Ordinance 2020-01-CM: '
COLD_TITLE = 'Proper cold holding temperatures. '
PEST_TITLE = 'Insects, rodents, & animals not present. '


def _text(*parts):
    with open(os.path.join(*parts), encoding='utf-8') as f:
        return f.read()


# --- the site's pages -----------------------------------------------------

def _hidden(state='vs'):
    return ('<input type="hidden" name="__VIEWSTATE" id="__VIEWSTATE" value="%s" />'
            '<input type="hidden" name="__VIEWSTATEGENERATOR" id="__VIEWSTATEGENERATOR" value="0A1B2C3D" />'
            % state)


def _select(name, options):
    return '<select name="%s" id="%s">%s</select>' % (
        name, name, ''.join(f'<option value="{v}">{html.escape(k)}</option>' for k, v in options.items()))


def _pager(grid, cols, page, pages):
    """The grid's own pager row: a table inside the last row."""
    links = ''.join(f'<td><span>{n}</span></td>' if n == page else
                    f'<td><a href="javascript:__doPostBack(&#39;{grid}&#39;,&#39;Page${n}&#39;)">{n}</a></td>'
                    for n in range(1, pages + 1))
    return f'<tr class="pager"><td colspan="{cols}"><table><tr>{links}</tr></table></td></tr>'


def _search_page(rows=None, page=1, pages=1, label=True, empty=False):
    """The search form; with rows, its result grid. `empty` is the answer to
    a search that matched nothing: the grid's header alone, "Page 1 of 1"."""
    grid = ''
    if empty:
        grid = ('<span id="lblPageCount"><b>Page 1 of 1</b></span><div><table id="gvEstablishments"><tr>'
                + ''.join(f'<th scope="col">{h}</th>' for h in (
                    'View', 'Est. #', 'Name', 'Address', 'City', 'ST', 'Zip', 'Type', 'Opened', 'Status'))
                + '</tr></table></div>')
    elif rows:
        body = ''.join(
            '<tr><td><a href="Inspections.aspx?establishment_id=%s">View</a></td>%s</tr>' % (
                p['id'], ''.join(f'<td>{html.escape(str(c))}</td>' for c in (
                    p['number'], p['name'], p['street'], p['city'], p.get('state', 'IN'), p['zip'], p['type'],
                    '01/02/2015', p.get('status', 'Open'))))
            for p in rows)
        head = '<tr>' + ''.join(f'<th scope="col">{h}</th>' for h in (
            '&nbsp;', 'Est. #', 'Name', 'Address', 'City', 'ST', 'Zip', 'Type', 'Opened', 'Status')) + '</tr>'
        grid = ('<table id="gvEstablishments">' + head + body
                + (_pager('gvEstablishments', 10, page, pages) if pages > 1 else '') + '</table>'
                + (f'<span id="lblPageCount">Page {page} of {pages}</span>' if label else ''))
    return ('<html><body><form method="post" action="./RestaurantSearch.aspx">' + _hidden(f'list{page}')
            + _select('cboEstablishmentType', TYPES) + _select('cboEstablishmentStatus', STATUSES)
            + '<select name="cboCity"><option value="0">All</option></select>'
            + '<input type="text" name="txtEstNameSearch" /><input type="text" name="txtAddressSearch" />'
            + '<input type="submit" name="btnSearch" value="Search" id="btnSearch" />' + grid
            + '</form></body></html>')


def _place_head(place):
    return ('<span id="lblEstablishmentName">%s</span><span id="lblEstablishmentNumber">Establishment #%s</span>'
            '<span id="lblAddress">%s</span>' % (html.escape(place['name']), place['number'],
                                                html.escape(place['street'])))


def _place_page(place, visits=None, page=1, pages=1, total=None):
    visits = place['visits'] if visits is None else visits
    total = len(place['visits']) if total is None else total
    head = '<tr>' + ''.join(f'<th scope="col">{h}</th>' for h in (
        '&nbsp;', 'Inspection Date', 'Inspection Type', 'Event Type', 'Priority', 'Priority Foundation', 'Core',
        'No Violations')) + '</tr>'
    body = ''.join(
        '<tr><td><a href="Violations.aspx?inspection_id=%s">View</a></td>%s</tr>' % (
            v['id'], ''.join(f'<td>{html.escape(str(c)) or "&nbsp;"}</td>' for c in (
                v['date'], v['type'], v.get('event', 'Regular'), v['p'], v['pf'], v['c'], int(bool(v.get('clean'))))))
        for v in visits)
    grid = ('<table id="gvInspections">' + head + body
            + (_pager('gvInspections', 8, page, pages) if pages > 1 else '') + '</table>') if total else ''
    return ('<html><body><form method="post">' + _hidden(f'place{page}') + _place_head(place)
            + f'<span id="lblInspectionCount">{total} INSPECTION RECORDS</span>'
            + f'<span id="lblPageCount">Page {page} of {pages}</span>' + grid + '</form></body></html>')


def _visit_page(place, visit, rows=None, page=1, pages=1, total=None):
    rows = visit['rows'] if rows is None else rows
    total = len(visit['rows']) if total is None else total
    head = '<tr>' + ''.join(f'<th scope="col">{h}</th>' for h in (
        'Line #', 'Sec #', 'Violation/Narrative', 'Warning', 'Fine', 'Repeat')) + '</tr>'
    body = ''.join('<tr>' + ''.join(f'<td>{html.escape(str(c)) or "&nbsp;"}</td>' for c in _six(r)) + '</tr>'
                   for r in rows)
    grid = ('<table id="gvViolations">' + head + body
            + (_pager('gvViolations', 6, page, pages) if pages > 1 else '') + '</table>') if total else ''
    return ('<html><body><form method="post">' + _hidden(f'visit{page}') + _place_head(place)
            + f'<span id="lblInspectionDate">{visit["date"]}</span>'
            + f'<span id="lblViolationsCount">{total} INSPECTION DETAILS</span>'
            + f'<span id="lblPageCount">Page {page} of {pages}</span>' + grid + '</form></body></html>')


def _six(row):
    row = tuple(row)
    return row + ('',) * (6 - len(row))


def _visit(vid, date, kind, p=0, pf=0, c=0, rows=None, clean=None, event='Regular'):
    rows = [(0, '', CLEAN)] if rows is None else rows
    clean = (not (p or pf or c) and rows == [(0, '', CLEAN)]) if clean is None else clean
    return {'id': str(vid), 'date': date, 'type': kind, 'event': event, 'p': p, 'pf': pf, 'c': c, 'clean': clean,
            'rows': rows}


def _place(pid, name, street='12 Alder St', city='Lafayette', zip_code='47901', kind='Food Service',
           status='Open', visits=(), state='IN'):
    return {'id': str(pid), 'number': f'{100000 + pid}-{pid % 10}', 'name': name, 'street': street, 'city': city,
            'state': state, 'zip': zip_code, 'type': kind, 'status': status, 'visits': list(visits)}


class _Response:
    def __init__(self, status, text=''):
        self.status_code, self.text = status, text


class _Session:
    def __init__(self, site):
        self.site, self.headers, self.opened = site, {}, None

    def get(self, url, headers=None, timeout=None):
        return self.site.answer(self, 'GET', url, None, headers or {})

    def post(self, url, data=None, headers=None, timeout=None):
        return self.site.answer(self, 'POST', url, dict(data or {}), headers or {})


class _Site:
    """The finder: a list, a page per establishment, and a findings page that
    answers only in the session that opened its establishment."""

    def __init__(self, places, list_rows=100, grid_rows=50):
        self.places = {p['id']: p for p in places}
        self.list_rows, self.grid_rows = list_rows, grid_rows
        self.log, self.sessions, self.fail = [], [], {}
        self.list_label = True

    def session(self):
        s = _Session(self)
        self.sessions.append(s)
        return s

    def asked(self, kind, key=None, method=None):
        return [e for e in self.log if e[1] == kind and (key is None or e[2] == str(key))
                and (method is None or e[0] == method)]

    def _slice(self, rows, n, size):
        pages = max(1, -(-len(rows) // size))
        return rows[(n - 1) * size:n * size], pages

    def answer(self, session, method, url, data, headers):
        if url == dp.TIPP_SEARCH_PAGE:
            kind, key = 'list', None
        elif url.startswith(dp.TIPP_PLACE_URL.format('')):
            kind, key = 'place', url.rsplit('=', 1)[1]
        elif url.startswith(dp.TIPP_VISIT_URL.format('')):
            kind, key = 'visit', url.rsplit('=', 1)[1]
        else:
            return _Response(404, 'Not Found')
        self.log.append((method, kind, key, data, self.sessions.index(session), headers.get('Referer', '')))
        for k in ((kind, key), kind):
            rule = self.fail.get(k)
            if rule is not None:
                r = rule(session, method, data) if callable(rule) else _Response(rule, 'Server Error')
                if r is not None:
                    return r
        return getattr(self, '_' + kind)(session, method, key, data)

    def _page_number(self, data, grid):
        if data is None:
            return 1
        if data.get('__VIEWSTATE') is None or data.get('__EVENTTARGET') != grid:
            return None
        return int(data['__EVENTARGUMENT'].split('$')[1])

    def _list(self, session, method, _key, data):
        if method == 'GET':
            return _Response(200, _search_page())
        t, s = data.get('cboEstablishmentType'), data.get('cboEstablishmentStatus')
        if t not in TYPES.values() or s not in STATUSES.values() or data.get('__VIEWSTATE') is None:
            return _Response(500, 'Server Error')              # an option's text, or no view state
        if data.get('__EVENTTARGET') == '':
            if 'btnSearch' not in data:
                return _Response(500, 'Server Error')
            n = 1
        else:
            n = self._page_number(data, 'gvEstablishments')
            if n is None or 'btnSearch' in data:
                return _Response(500, 'Server Error')
        rows = [p for p in self.places.values() if TYPES[p['type']] == t and STATUSES[p['status']] == s]
        if not rows:
            return _Response(200, _search_page(empty=True))     # the header alone under "Page 1 of 1"
        got, pages = self._slice(rows, n, self.list_rows)
        return _Response(200, _search_page(got, n, pages, label=self.list_label))

    def _place(self, session, _method, key, data):
        place = self.places.get(key)
        if place is None:
            return _Response(500, 'Server Error')
        n = self._page_number(data, 'gvInspections')
        if n is None:
            return _Response(500, 'Server Error')
        session.opened = key
        got, pages = self._slice(place['visits'], n, self.grid_rows)
        return _Response(200, _place_page(place, got, n, pages))

    def _visit(self, session, _method, key, data):
        found = [(p, v) for p in self.places.values() for v in p['visits'] if v['id'] == key]
        if not found or session.opened != found[0][0]['id']:
            return _Response(500, 'Server Error')              # cold, or another establishment's session
        place, visit = found[0]
        n = self._page_number(data, 'gvViolations')
        if n is None:
            return _Response(500, 'Server Error')
        got, pages = self._slice(visit['rows'], n, self.grid_rows)
        return _Response(200, _visit_page(place, visit, got, n, pages))


COLD = (22, '189', COLD_TITLE + 'Found sliced tomatoes at 47 F in the prep cooler.', '', '', 'Yes')
TOWELS = (10, '134', NOTICE + 'Found no paper towels at the hand sink by the grill.', 'Yes', '', '')
FLOOR = (55, '430', 'Observed grease on the floor under the fryer.')
PEST_BARE = (38, '412', PEST_TITLE.strip())
LABELS = (37, '302', 'Found unlabeled squeeze bottles at the deli counter.')


def _county():
    return _Site([
        _place(101, 'Alder Street Diner', visits=[
            _visit(9001, '11/10/2026', 'Routine', p=1, pf=1, c=2, rows=[COLD, TOWELS, FLOOR, PEST_BARE]),
            _visit(9002, '11/20/2026', 'Follow-up to Routine'),
            _visit(9003, '09/01/2026', 'Routine'),
            _visit(9004, '11/25/2026', 'Complaint'),
        ]),
        _place(102, 'Birch Elementary School', '40 Birch Ave', 'West Lafayette', '47906', visits=[
            _visit(9011, '11/12/2026', 'Routine'),
        ]),
        _place(103, 'Cedar Market', '7 Cedar Rd', 'Lafayette', '47905', kind='Retail Food Market',
               status='New This Year', visits=[
                   _visit(9021, '12/01/2026', 'Routine from Complaint', pf=1, rows=[LABELS]),
               ]),
        _place(104, 'Dogwood Express Mart', '9 Dogwood Dr', kind='Retail Food Market', visits=[
            _visit(9031, '11/15/2026', 'Routine'),
        ]),
        _place(105, 'Elm Taco Truck', '1 Elm Ct', kind='Mobile Food', visits=[
            _visit(9041, '11/16/2026', 'Routine'),
        ]),
        _place(106, 'Fir Grill', '3 Fir Ln', status='Closed', visits=[
            _visit(9051, '11/17/2026', 'Routine'),
        ]),
    ])


class _Clock(dp.datetime):
    """2026-12-14, the day these fixtures are dated around."""

    @classmethod
    def now(cls, tz=None):
        return cls(2026, 12, 14, 9, 0, 0)


# --- the page readers -----------------------------------------------------

class Pages(unittest.TestCase):

    def test_the_forms_options_are_read_by_their_values(self):
        page = _search_page()
        self.assertEqual(dp._tipp_options(page, 'cboEstablishmentType')['Food Service'], '3')
        self.assertEqual(dp._tipp_options(page, 'cboEstablishmentStatus')['New This Year'], '4')
        self.assertEqual(dp._tipp_options(page, 'cboNoSuchSelect'), {})
        form = dp._tipp_form(page)
        self.assertEqual((form['__VIEWSTATE'], form['__EVENTTARGET'], form['__EVENTARGUMENT']), ('list1', '', ''))

    def test_a_list_row(self):
        rows = dp._tipp_list_rows(_search_page([_place(101, 'Alder Street Diner', '12 Alder St.', zip_code='47901-1234')]))
        self.assertEqual(rows, [{'id': '101', 'number': '100101-1', 'name': 'Alder Street Diner',
                                 'street': '12 Alder St', 'city': 'Lafayette', 'state': 'IN', 'zip': '47901',
                                 'type': 'Food Service', 'status': 'Open'}])

    def test_a_zip_that_is_not_one_is_left_blank(self):
        self.assertEqual(dp._tipp_list_rows(_search_page([_place(101, 'Alder Street Diner', zip_code='N/A')]))[0]['zip'], '')

    def test_a_list_row_of_another_shape_is_unread(self):
        page = _search_page([_place(101, 'Alder Street Diner')]).replace('<td>Lafayette</td>', '')
        with self.assertRaises(dp._TippUnread):
            dp._tipp_list_rows(page)

    def test_a_grid_is_its_own_rows_not_its_pager(self):
        place = _county().places['101']
        head, rows = dp._tipp_grid(_place_page(place, place['visits'][:2], 1, 2), 'gvInspections')
        self.assertEqual(head[1:4], ['Inspection Date', 'Inspection Type', 'Event Type'])
        self.assertEqual(len(rows), 2)
        self.assertEqual(dp._tipp_grid('<html></html>', 'gvInspections'), (None, []))

    def test_counts_and_labels(self):
        place = _county().places['101']
        page = _place_page(place)
        self.assertEqual(dp._tipp_count(page, 'lblInspectionCount'), 4)
        self.assertEqual(dp._tipp_label(page, 'lblEstablishmentNumber'), 'Establishment #100101-1')
        self.assertIsNone(dp._tipp_label(page, 'lblNoSuchLabel'))
        self.assertIsNone(dp._tipp_count(page, 'lblEstablishmentName'))

    def test_visits(self):
        place = _county().places['101']
        visits = dp._tipp_visits(dp._tipp_grid(_place_page(place), 'gvInspections')[1])
        self.assertEqual(visits[0], {'id': '9001', 'date': '2026-11-10', 'type': 'Routine', 'event': 'Regular',
                                     'p': 1, 'pf': 1, 'c': 2, 'clean': False})
        self.assertEqual([(v['type'], v['clean']) for v in visits[1:]],
                         [('Follow-up to Routine', True), ('Routine', True), ('Complaint', True)])

    def test_a_visit_row_that_does_not_read_is_unread(self):
        place = _place(101, 'Alder Street Diner', visits=[_visit(9001, 'last Tuesday', 'Routine')])
        with self.assertRaises(dp._TippUnread):
            dp._tipp_visits(dp._tipp_grid(_place_page(place), 'gvInspections')[1])
        place = _place(101, 'Alder Street Diner', visits=[_visit(9001, '11/10/2026', 'Routine', p='two')])
        with self.assertRaises(dp._TippUnread):
            dp._tipp_visits(dp._tipp_grid(_place_page(place), 'gvInspections')[1])

    def test_findings(self):
        place = _county().places['101']
        rows = dp._tipp_grid(_visit_page(place, place['visits'][0]), 'gvViolations')[1]
        got = dp._tipp_findings(rows)
        self.assertEqual(got[0], (22, '189', COLD[2], False, False, True))
        self.assertEqual(got[1][3:], (True, False, False))
        self.assertEqual(got[2], (55, '430', FLOOR[2], False, False, False))

    def test_a_findings_row_that_does_not_read_is_unread(self):
        place = _place(101, 'Alder Street Diner')
        for row in ((22, '189', 'Found milk at 50 F.', 'Maybe'), ('A', '189', 'Found milk at 50 F.')):
            visit = _visit(9001, '11/10/2026', 'Routine', p=1, rows=[row])
            with self.assertRaises(dp._TippUnread):
                dp._tipp_findings(dp._tipp_grid(_visit_page(place, visit), 'gvViolations')[1])


# --- the inspector's words --------------------------------------------------

class Words(unittest.TestCase):

    def test_the_form_title_typed_before_the_words_is_cut(self):
        self.assertEqual(dp._tipp_words(22, COLD[2]), 'Found sliced tomatoes at 47 F in the prep cooler.')

    def test_the_ordinance_notice_is_cut(self):
        self.assertEqual(dp._tipp_words(10, TOWELS[2]), 'Found no paper towels at the hand sink by the grill.')
        self.assertEqual(dp._tipp_words(22, NOTICE + COLD_TITLE + 'Found milk at 50 F.'), 'Found milk at 50 F.')

    def test_a_title_alone_is_no_words(self):
        self.assertEqual(dp._tipp_words(38, PEST_TITLE), '')
        self.assertEqual(dp._tipp_words(38, 'Insects, rodents, & animals not present'), '')

    def test_a_short_rule_heading_before_the_words_is_cut(self):
        self.assertEqual(dp._tipp_words(55, 'Cleanability of floors, walls and ceilings. ' + FLOOR[2]), FLOOR[2])

    def test_a_sentence_that_reports_something_is_kept(self):
        text = 'The floor drain was clogged. Observed standing water by the mop sink.'
        self.assertEqual(dp._tipp_words(55, text), text)
        text = 'Section 4-101.11: Observed a cracked cutting board.'
        self.assertEqual(dp._tipp_words(47, text), text)

    def test_words_with_nothing_to_cut_ship_as_typed(self):
        self.assertEqual(dp._tipp_words(55, '  Observed   grease on the floor under the fryer. '), FLOOR[2])


class Lines(unittest.TestCase):

    def _lines(self, rows, p=0, pf=0):
        return dp._tipp_lines([(r[0], r[1], r[2], r[3] == 'Yes', r[4] == 'Yes', r[5] == 'Yes')
                               for r in map(_six, rows)], p, pf)

    def test_the_countys_counts_go_to_the_rows_whose_item_is_usually_most_severe(self):
        lines, notes = self._lines([FLOOR, PEST_BARE, TOWELS, COLD], p=1, pf=1)
        self.assertEqual([(line[1], line[2]) for line in lines], [
            ('core', '55: Observed grease on the floor under the fryer.'),
            ('core', '38: Insects, rodents, and animals not present.'),
            ('priority_foundation', '10: Found no paper towels at the hand sink by the grill. Warning issued.'),
            ('priority', '22: Found sliced tomatoes at 47 F in the prep cooler. Repeat violation.'),
        ])
        self.assertEqual(notes, [])

    def test_more_priority_rows_than_priority_items_take_the_next_rows(self):
        lines, _ = self._lines([FLOOR, LABELS], p=2)
        self.assertEqual([line[1] for line in lines], ['priority', 'priority'])
        lines, _ = self._lines([FLOOR, COLD], p=0, pf=0)
        self.assertEqual([line[1] for line in lines], ['core', 'core'])

    def test_plumbing_is_core_unless_the_words_name_backflow(self):
        leak = (51, '350', 'Observed a leak at the three-compartment sink drain line.')
        gap = (51, '350', 'Found no backflow prevention device on the mop sink faucet.')
        lines, _ = self._lines([gap, leak], p=1)
        self.assertEqual([line[1] for line in lines], ['priority', 'core'])
        lines, _ = self._lines([leak, gap], p=1)
        self.assertEqual([line[1] for line in lines], ['core', 'priority'])

    def test_every_mark_is_said_once(self):
        row = (22, '189', 'Found milk at 50 F. Repeat violation.', 'Yes', 'Yes', 'Yes')
        lines, _ = self._lines([row], p=1)
        self.assertEqual(lines[0][2], '22: Found milk at 50 F. Repeat violation. Warning issued. Fine assessed.')

    def test_a_pest_title_alone_is_no_sighting(self):
        """The form's title names every pest; with no words of the inspector's
        the row ships in the registered wording: pest chip, no F."""
        lines, _ = self._lines([PEST_BARE])
        self.assertEqual(lines[0][2], '38: ' + dp.MHD_PEST_ITEM_TITLE + '.')
        self.assertFalse(dp.has_active_pest_or_sewage(dp.build_violation_text(lines)))
        self.assertEqual(jev_reader.cited_pest_item(dp.MHD_PEST_ITEM_TITLE), 'pests_unspecified')

    def test_the_inspectors_own_pest_words_reach_the_text_rule(self):
        lines, _ = self._lines([(38, '412', PEST_TITLE + 'Observed fresh mouse droppings under the dish machine.')])
        self.assertEqual(lines[0][2], '38: Observed fresh mouse droppings under the dish machine.')
        self.assertTrue(dp.has_active_pest_or_sewage(dp.build_violation_text(lines)))

    def test_a_sewage_title_alone_is_reworded(self):
        lines, _ = self._lines([(52, '376', 'Sewage & waste water properly disposed.')])
        self.assertEqual(lines[0][2], '52: Wastewater properly disposed.')
        self.assertFalse(dp.has_active_pest_or_sewage(dp.build_violation_text(lines)))

    def test_a_row_with_no_words_ships_its_title_or_its_section(self):
        lines, _ = self._lines([(23, '191', ''), (99, '500', ''), (98, '', '')])
        self.assertEqual([line[2] for line in lines],
                         ['23: Proper date marking and disposition.', '99: 410 IAC 7-26-500.', '98: Food Code violation.'])

    def test_the_clean_row_is_nothing_and_any_other_row_zero_is_a_note(self):
        lines, notes = self._lines([(0, '', CLEAN)])
        self.assertEqual((lines, notes), ([], []))
        lines, notes = self._lines([(0, '', 'Discussed the date marking of opened deli meats with the manager.')])
        self.assertEqual(lines, [])
        self.assertEqual([(n[0], n[2]) for n in notes],
                         [(dp.NOTE_CATEGORY, 'Discussed the date marking of opened deli meats with the manager.')])

    def test_a_long_narrative_is_kept_whole(self):
        words = 'Observed ' + 'debris under the cook line and ' * 60 + 'the fryer.'
        lines, _ = self._lines([(55, '430', words)])
        self.assertEqual(lines[0][2], '55: ' + words)


# --- records ----------------------------------------------------------------

def _findings(rows):
    return [(r[0], r[1], r[2], r[3] == 'Yes', r[4] == 'Yes', r[5] == 'Yes') for r in map(_six, rows)]


def _listed(place):
    out = dict(place, ship_name=dp._tipp_name(place['name']))
    out['kind'] = dp.institution_kind(out['ship_name'], '', 'IN')
    return out


def _seen(visit):
    """A visit as the establishment's page lists it."""
    return {'id': visit['id'], 'date': dp._tipp_day(visit['date']), 'type': visit['type'], 'event': visit['event'],
            'p': visit['p'], 'pf': visit['pf'], 'c': visit['c'], 'clean': visit['clean']}


class Records(unittest.TestCase):

    def setUp(self):
        self.place = _listed(_county().places['101'])

    def _record(self, visit, **kw):
        return dp._tipp_record(self.place, _seen(visit), _findings(visit['rows']), **kw)

    def test_a_routine_visit_is_scored_on_the_countys_counts(self):
        rec, why = self._record(_visit(9001, '11/10/2026', 'Routine', p=1, pf=1, c=2,
                                       rows=[COLD, TOWELS, FLOOR, PEST_BARE]))
        self.assertEqual(why, '')
        self.assertEqual((rec['risk_score'], rec['original_score']), (91, None))
        self.assertEqual((rec['priority_violations'], rec['priority_foundation_violations'], rec['core_violations'],
                          rec['total_violations']), (1, 1, 2, 4))
        self.assertEqual((rec['name'], rec['address'], rec['city'], rec['state'], rec['zip']),
                         ('Alder Street Diner', '12 Alder St', 'Lafayette', 'IN', '47901'))
        self.assertEqual((rec['inspection_date'], rec['inspection_type'], rec['source'], rec['metro']),
                         ('2026-11-10', 'Routine', dp.TIPP_SOURCE, ''))
        self.assertEqual(rec['source_id'], 'tipp_9001')
        self.assertEqual(rec['source_url'], dp.TIPP_PLACE_URL.format('101'))
        self.assertEqual(len(rec['violations']), 4)
        self.assertNotIn('followup_status', rec)

    def test_a_clean_visit_is_a_hundred(self):
        rec, _ = self._record(_visit(9003, '09/01/2026', 'Routine'))
        self.assertEqual((rec['risk_score'], rec['violations'], rec['total_violations']), (100, [], 0))

    def test_a_visit_with_no_findings_and_no_clean_mark_ships_nothing(self):
        """Zero counts with no row and no No Violations flag is a visit nobody
        finished typing up: never a clean 100."""
        rec, why = self._record(_visit(9005, '11/10/2026', 'Routine', rows=[], clean=False))
        self.assertIsNone(rec)
        self.assertEqual(why, 'a visit with no findings and no clean mark')

    def test_the_lists_flag_or_the_clean_row_is_proof_enough(self):
        rec, _ = self._record(_visit(9005, '11/10/2026', 'Routine', rows=[], clean=True))
        self.assertEqual(rec['risk_score'], 100)
        rec, _ = self._record(_visit(9005, '11/10/2026', 'Routine', rows=[(0, '', CLEAN)], clean=False))
        self.assertEqual(rec['risk_score'], 100)

    def test_a_routine_visit_from_a_complaint_is_graded(self):
        rec, _ = self._record(_visit(9021, '12/01/2026', 'Routine from Complaint', pf=1, rows=[LABELS]))
        self.assertEqual((rec['risk_score'], rec['inspection_type']), (98, 'Routine from Complaint'))
        self.assertEqual(rec['violations'][0][1], 'priority_foundation')

    def test_rows_that_do_not_number_the_counts_are_unread(self):
        visit = _visit(9001, '11/10/2026', 'Routine', p=1, pf=1, c=2, rows=[COLD, FLOOR])
        with self.assertRaises(dp._TippUnread):
            self._record(visit)

    def test_given_up_it_ships_on_the_countys_counts(self):
        visit = _visit(9001, '11/10/2026', 'Routine', p=1, pf=1, c=2, rows=[COLD, FLOOR])
        rec, _ = self._record(visit, counts_only=True)
        self.assertEqual((rec['risk_score'], rec['total_violations']), (91, 4))
        self.assertEqual([line[1] for line in rec['violations']], ['priority', 'priority_foundation'])

    def test_a_follow_up_that_finds_everything_corrected(self):
        rec, why = self._record(_visit(9002, '11/20/2026', 'Follow-up to Routine'))
        self.assertEqual(why, '')
        self.assertEqual((rec['followup_status'], rec['results']), ('violations_corrected', 'Violations corrected'))
        self.assertEqual((rec['risk_score'], rec['violations']), (None, []))
        self.assertEqual(rec['source_url'], dp.TIPP_SEARCH_PAGE)
        self.assertIn(rec['source_url'], dp.FOLLOWUP_DATASET_URLS)

    def test_a_follow_up_with_a_note_and_nothing_cited_is_corrected_too(self):
        rec, _ = self._record(_visit(9002, '11/20/2026', 'Follow-up to Routine', clean=False,
                                     rows=[(0, '', 'All items from the routine inspection are corrected.')]))
        self.assertEqual(rec['followup_status'], 'violations_corrected')

    def test_any_other_follow_up_ships_nothing(self):
        rec, why = self._record(_visit(9002, '11/20/2026', 'Follow-up to Routine', c=1, rows=[FLOOR]))
        self.assertEqual((rec, why), (None, 'a follow-up with items still open'))

    def test_visits_that_are_not_inspections_of_the_kitchen_ship_nothing(self):
        for kind in ('Complaint', 'Pre-Opening', 'Follow-up to Complaint', 'Regular Temporary',
                     'Misc. Investigation', ''):
            rec, why = self._record(_visit(9004, '11/25/2026', kind))
            self.assertIsNone(rec, kind)
            self.assertEqual(why, f"a '{kind or 'blank'}' visit")

    def test_the_score_never_goes_below_zero(self):
        visit = _visit(9001, '11/10/2026', 'Routine', p=25, rows=[COLD] * 25)
        self.assertEqual(self._record(visit)[0]['risk_score'], 0)

    def test_kitchens_are_tagged(self):
        school = _listed(_county().places['102'])
        rec, _ = dp._tipp_record(school, _seen(school['visits'][0]), _findings(school['visits'][0]['rows']))
        self.assertEqual((rec['facility_kind'], rec['facility_type']), ('school', 'Food Service'))


# --- names ------------------------------------------------------------------

class Names(unittest.TestCase):

    def test_the_trade_name_ships(self):
        self.assertEqual(dp._tipp_name('Gum Tree Holdings LLC dba Gum Tree Grill'), 'Gum Tree Grill')
        self.assertEqual(dp._tipp_name('Juniper  Bakery Inc.'), 'Juniper Bakery')

    def test_names_that_ship(self):
        for name, kind in (('Alder Street Diner', 'Food Service'), ('Cedar Market', 'Retail Food Market'),
                           ('Birch Elementary School', 'Food Service'), ('Pine Care Center', 'Food Service'),
                           ('Juniper Bakery Inc.', 'Retail Food Market')):
            self.assertEqual(dp._tipp_name_out(name, kind), '', name)

    def test_names_left_out(self):
        for name, kind, why in (
                ('Maple, Robin', 'Food Service', "filed under a person's name"),
                ('Hazel County Jail', 'Food Service', 'a jail, pantry or stand by name'),
                ('Oak Church', 'Food Service', 'a hall or church kitchen by name'),
                ('Elm Inn & Suites', 'Food Service', 'a hotel or shop by name'),
                ('Larch Catering', 'Food Service', 'not a restaurant by name'),
                ('Dogwood Express Mart', 'Retail Food Market', 'a fuel, convenience or liquor store by name'),
                ('X', 'Food Service', 'no name')):
            self.assertEqual(dp._tipp_name_out(name, kind), why, name)

    def test_the_retail_rule_is_for_retail_markets_only(self):
        self.assertEqual(dp._tipp_name_out('Dogwood Express Mart', 'Food Service'), '')

    def test_kinds(self):
        self.assertEqual(dp.institution_kind('Birch Elementary School', '', 'IN'), 'school')
        self.assertEqual(dp.institution_kind('Pine Care Center', '', 'IN'), 'care')


# --- the site's answers -----------------------------------------------------

class Requests(unittest.TestCase):

    def _session(self, answers):
        answers = list(answers)
        session = mock.Mock()
        session.get.side_effect = lambda *a, **k: answers.pop(0)
        session.post.side_effect = lambda *a, **k: answers.pop(0)
        return session

    def _ask(self, answers, **kw):
        with mock.patch.object(dp.time, 'sleep'), mock.patch.object(dp, '_past_deadline', lambda: False):
            return dp._tipp_request(self._session(answers), dp.TIPP_SEARCH_PAGE, 'btnSearch', **kw)

    def test_a_page_with_its_marker_is_the_page(self):
        self.assertIn('btnSearch', self._ask([_Response(200, _search_page())]))

    def test_a_refusal_is_a_block_and_is_not_retried(self):
        for status in (401, 403):
            with self.assertRaises(dp._TippBlocked):
                self._ask([_Response(status, 'Forbidden')])

    def test_a_challenge_page_is_a_block(self):
        with self.assertRaises(dp._TippBlocked):
            self._ask([_Response(200, '<html><title>Just a moment...</title></html>')])

    def test_a_server_error_is_tried_again(self):
        self.assertIn('btnSearch', self._ask([_Response(502, 'Bad Gateway'), _Response(200, _search_page())]))
        with self.assertRaises(dp._TippUnread) as e:
            self._ask([_Response(502, 'Bad Gateway')] * dp.TIPP_RETRIES)
        self.assertEqual(str(e.exception), 'HTTP 502')
        self.assertTrue(dp.TIPP_OUTAGE_RE.match(str(e.exception)))

    def _list(self, answer):
        with mock.patch.object(dp.time, 'sleep'), mock.patch.object(dp, '_past_deadline', lambda: False):
            return dp._tipp_list(self._session([_Response(200, _search_page()), _Response(200, answer)]),
                                 'Food Service', 'New This Year')

    def test_a_search_that_matches_nothing_is_an_empty_list(self):
        # The live answer: the grid's header alone under "Page 1 of 1".
        self.assertEqual(self._list(_search_page(empty=True)), [])
        self.assertEqual(self._list(_search_page()), [])         # or no grid at all

    def test_an_empty_first_page_of_several_is_unread(self):
        page = _search_page(empty=True).replace('Page 1 of 1', 'Page 1 of 3')
        with self.assertRaises(dp._TippUnread) as e:
            self._list(page)
        self.assertEqual(str(e.exception), 'list page 1 shows no row')

    def test_grid_rows_with_no_link_are_not_an_empty_list(self):
        page = _search_page([_place(101, 'Alder Street Diner')]).replace('Inspections.aspx?establishment_id=', 'Est.aspx?id=')
        with self.assertRaises(dp._TippUnread):
            self._list(page)

    def test_a_findings_page_that_answers_500_lost_its_session(self):
        with self.assertRaises(dp._TippSessionLost):
            self._ask([_Response(500, 'Server Error')], session_page=True)

    def test_another_page_is_not_an_outage(self):
        with self.assertRaises(dp._TippUnread) as e:
            self._ask([_Response(200, '<html>maintenance</html>')] * dp.TIPP_RETRIES)
        self.assertEqual(str(e.exception), 'HTTP 200, not the page asked for')
        self.assertFalse(dp.TIPP_OUTAGE_RE.match(str(e.exception)))

    def test_what_counts_as_the_site_not_answering(self):
        for why in ('HTTP 500', 'HTTP 503', 'findings pages answer HTTP 500', 'ReadTimeout', 'ConnectionError',
                    'no answer'):
            self.assertTrue(dp.TIPP_OUTAGE_RE.match(why), why)
        for why in ("another establishment's page", 'HTTP 404', 'a visit row that does not read',
                    '3 gvInspections rows, the page counts 4'):
            self.assertFalse(dp.TIPP_OUTAGE_RE.match(why), why)

    def test_the_requests_name_the_site_not_a_person(self):
        session = dp._tipp_session()
        self.assertEqual(session.headers['User-Agent'], dp.NOMINATIM_USER_AGENT)
        self.assertNotIn('@', session.headers['User-Agent'])


# --- the crawl ----------------------------------------------------------------

class Fetch(unittest.TestCase):

    def setUp(self):
        dp._FRESHNESS_HOLDS.pop(dp.TIPP_SOURCE, None)
        dp._GROUP_STATUS.pop(dp.TIPP_GROUP, None)
        dp._GROUP_NOTES.pop(dp.TIPP_GROUP, None)

    tearDown = setUp

    def _fetch(self, site, since='2026-10-25', limit=None, env=None, deadline=lambda: False, **consts):
        consts = dict({'TIPP_MIN_PLACES': 1, 'TIPP_WORKERS': 1}, **consts)
        clean = {k: v for k, v in os.environ.items()
                 if k not in ('BACKFILL_UNTIL_DATE', 'BACKFILL_KINDS_ONLY', 'TIPP_UNTIL_DATE')}
        with mock.patch.object(dp, '_tipp_session', site.session), \
                mock.patch.object(dp, '_past_deadline', deadline), \
                mock.patch.object(dp, 'datetime', _Clock), \
                mock.patch.object(dp.time, 'sleep'), \
                mock.patch.multiple(dp, **consts), \
                mock.patch.dict(os.environ, dict(clean, **(env or {})), clear=True):
            return dp.fetch_tippecanoe(since_date=since, limit=limit)

    def _holds(self):
        return dp._FRESHNESS_HOLDS.get(dp.TIPP_SOURCE, {})

    def test_ships_the_visits_in_the_window(self):
        site = _county()
        out = self._fetch(site)
        self.assertEqual([(r['name'], r['inspection_date'], r['inspection_type']) for r in out],
                         [('Alder Street Diner', '2026-11-10', 'Routine'),
                          ('Birch Elementary School', '2026-11-12', 'Routine'),
                          ('Alder Street Diner', '2026-11-20', 'Follow-up to Routine'),
                          ('Cedar Market', '2026-12-01', 'Routine from Complaint')])
        self.assertEqual([r['risk_score'] for r in out], [91, 100, None, 98])
        self.assertEqual(out[1]['facility_kind'], 'school')
        self.assertEqual(out[2]['followup_status'], 'violations_corrected')
        self.assertEqual((out[3]['city'], out[3]['zip'], out[3]['facility_type']),
                         ('Lafayette', '47905', 'Retail Food Market'))
        self.assertNotIn(dp.TIPP_GROUP, dp._GROUP_STATUS)
        self.assertEqual(self._holds(), {})

    def test_the_search_posts_option_values_and_the_pages_own_button(self):
        site = _county()
        self._fetch(site)
        posts = site.asked('list', method='POST')
        self.assertEqual([(d['cboEstablishmentType'], d['cboEstablishmentStatus']) for _m, _k, _key, d, _s, _r in posts],
                         [('3', '1'), ('3', '4'), ('7', '1'), ('7', '4')])
        for _m, _k, _key, data, _s, referer in posts:
            self.assertEqual((data['btnSearch'], data['__EVENTTARGET'], data['__VIEWSTATE']), ('Search', '', 'list1'))
            self.assertEqual(referer, dp.TIPP_SEARCH_PAGE)

    def test_only_open_food_places_that_ship_by_name_are_opened(self):
        site = _county()
        with self.assertLogs(dp.log, 'INFO') as logs:
            self._fetch(site)
        self.assertEqual(sorted({e[2] for e in site.asked('place')}), ['101', '102', '103'])
        text = '\n'.join(logs.output)
        self.assertIn('4 establishments listed, 3 in scope (1 left out)', text)
        self.assertIn('1 a fuel, convenience or liquor store by name', text)

    def test_each_establishment_is_read_in_a_session_of_its_own(self):
        site = _county()
        self._fetch(site)
        by_place = {e[2]: e[4] for e in site.asked('place')}
        self.assertEqual(len(set(by_place.values())), 3)
        for _m, _k, key, _d, session, referer in site.asked('visit'):
            owner = [p['id'] for p in site.places.values() if any(v['id'] == key for v in p['visits'])][0]
            self.assertEqual(session, by_place[owner])
            self.assertEqual(referer, dp.TIPP_PLACE_URL.format(owner))

    def test_only_visits_in_the_window_that_may_ship_are_opened(self):
        site = _county()
        with self.assertLogs(dp.log, 'INFO') as logs:
            self._fetch(site)
        self.assertEqual(sorted(e[2] for e in site.asked('visit')), ['9001', '9002', '9011', '9021'])
        self.assertIn("visits that ship nothing: 1 a 'Complaint' visit", '\n'.join(logs.output))

    def test_a_weekly_window_reaches_back_thirty_days(self):
        site = _county()
        out = self._fetch(site, since='2026-12-10')
        self.assertEqual([r['inspection_date'] for r in out], ['2026-11-20', '2026-12-01'])

    def test_no_window_reads_from_the_first_day_online(self):
        site = _county()
        site.places['101']['visits'].append(_visit(9006, '07/01/2025', 'Routine'))
        out = self._fetch(site, since=None)
        self.assertEqual([r['inspection_date'] for r in out][:2], ['2026-09-01', '2026-11-10'])
        self.assertEqual(min(r['inspection_date'] for r in out), '2026-09-01')
        self.assertEqual(site.asked('visit', 9006), [])

    def test_a_backfill_chunk_ends_at_its_until_date_and_holds_nothing(self):
        site = _county()
        site.fail[('visit', '9011')] = lambda *_a: _Response(200, '<html>maintenance</html>')
        out = self._fetch(site, since='2026-09-01', env={'BACKFILL_UNTIL_DATE': '2026-11-15'})
        self.assertEqual([r['inspection_date'] for r in out], ['2026-09-01', '2026-11-10'])
        self.assertEqual(self._holds(), {})
        self.assertNotIn(dp.TIPP_GROUP, dp._GROUP_NOTES)

    def test_a_kitchens_only_chunk_opens_only_the_kitchens(self):
        site = _county()
        out = self._fetch(site, env={'BACKFILL_KINDS_ONLY': '1', 'BACKFILL_UNTIL_DATE': '2026-12-31'})
        self.assertEqual([r['name'] for r in out], ['Birch Elementary School'])
        self.assertEqual(sorted({e[2] for e in site.asked('place')}), ['102'])

    def test_a_test_run_opens_a_few_places(self):
        site = _county()
        out = self._fetch(site, since=None, limit=1, TIPP_TEST_PLACES=2)
        self.assertEqual(sorted({e[2] for e in site.asked('place')}), ['101', '102'])
        self.assertEqual(len(out), 1)
        self.assertNotIn(dp.TIPP_GROUP, dp._GROUP_NOTES)

    def test_a_list_and_a_grid_are_read_across_their_pages(self):
        site = _county()
        site.list_rows = site.grid_rows = 2
        for n in range(107, 110):
            site.places[str(n)] = _place(n, f'Grove Cafe #{n}', f'{n} Grove St', visits=[
                _visit(9100 + n, '11/18/2026', 'Routine')])
        with self.assertLogs(dp.log, 'INFO') as logs:
            out = self._fetch(site, TIPP_PAGE_ROWS=2)
        self.assertEqual(len(out), 7)
        pages = [d['__EVENTARGUMENT'] for _m, _k, _key, d, _s, _r in site.asked('list', method='POST')
                 if d['__EVENTTARGET'] == 'gvEstablishments']
        self.assertEqual(pages, ['Page$2', 'Page$3'])
        self.assertEqual([d['__EVENTARGUMENT'] for _m, _k, _key, d, _s, _r in site.asked('place', 101, 'POST')],
                         ['Page$2'])
        self.assertEqual([d['__EVENTARGUMENT'] for _m, _k, _key, d, _s, _r in site.asked('visit', 9001, 'POST')],
                         ['Page$2'])
        self.assertIn('2 paged grids', '\n'.join(logs.output))

    def test_a_full_page_with_no_page_label_is_unread(self):
        site = _county()
        site.list_rows, site.list_label = 2, False
        out = self._fetch(site, TIPP_PAGE_ROWS=2)
        self.assertEqual(out, [])
        self.assertEqual(dp._GROUP_STATUS[dp.TIPP_GROUP][0], 'error')
        self.assertEqual(list(self._holds().values()), [(True, False)])

    def test_a_refused_list_ships_nothing_and_holds_uncounted(self):
        site = _county()
        site.fail['list'] = 403
        self.assertEqual(self._fetch(site), [])
        self.assertEqual(dp._GROUP_STATUS[dp.TIPP_GROUP][0], 'blocked')
        self.assertEqual(list(self._holds().values()), [(False, False)])
        self.assertEqual(len(site.asked('list')), 1)
        self.assertEqual(site.asked('place'), [])

    def test_a_list_the_site_does_not_answer_is_an_outage_not_a_failed_run(self):
        site = _county()
        site.fail['list'] = 503
        self.assertEqual(self._fetch(site), [])
        self.assertEqual(dp._GROUP_STATUS[dp.TIPP_GROUP][0], 'error')
        self.assertEqual(list(self._holds().values()), [(False, False)])

    def test_a_form_without_its_options_raises(self):
        site = _county()
        site.fail['list'] = lambda _s, method, _d: _Response(
            200, _search_page().replace('Retail Food Market', 'Retail Store')) if method == 'GET' else None
        with self.assertRaises(RuntimeError) as e:
            self._fetch(site)
        self.assertIn("no 'Retail Food Market'", str(e.exception))

    def test_a_short_list_raises(self):
        with self.assertRaises(RuntimeError) as e:
            self._fetch(_county(), TIPP_MIN_PLACES=dp.TIPP_MIN_PLACES)
        self.assertIn('only 4 establishments listed', str(e.exception))

    def test_a_findings_page_that_lost_its_session_is_read_again_in_a_new_one(self):
        site = _county()
        lost = []

        def once(session, _method, _data):
            if not lost:
                lost.append(session)
                return _Response(500, 'Server Error')

        site.fail[('visit', '9001')] = once
        out = self._fetch(site)
        self.assertEqual(len(out), 4)
        self.assertEqual(len({e[4] for e in site.asked('place', 101)}), 2)
        self.assertNotIn(dp.TIPP_GROUP, dp._GROUP_STATUS)
        self.assertEqual(self._holds(), {})

    def test_findings_pages_that_never_answer_hold_their_establishment(self):
        site = _county()
        site.fail[('visit', '9001')] = 500
        with self.assertLogs(dp.log, 'WARNING') as logs:
            out = self._fetch(site)
        self.assertEqual([r['name'] for r in out], ['Birch Elementary School', 'Cedar Market'])
        self.assertEqual(dp._GROUP_STATUS[dp.TIPP_GROUP][0], 'error')
        self.assertEqual(list(self._holds().items()), [(next(iter(self._holds())), (True, False))])
        self.assertTrue(next(iter(self._holds())).endswith('|place:101'))
        self.assertIn('1 findings pages answer HTTP 500', '\n'.join(logs.output))

    def test_another_establishments_page_is_unread(self):
        site = _county()
        other = site.places['102']
        site.fail[('place', '101')] = lambda *_a: _Response(200, _place_page(other))
        out = self._fetch(site)
        self.assertNotIn('Alder Street Diner', [r['name'] for r in out])
        self.assertEqual(dp._GROUP_STATUS[dp.TIPP_GROUP][0], 'error')
        self.assertEqual(site.asked('visit', 9001), [])

    def test_a_visit_whose_rows_are_not_its_counts_is_held_and_the_rest_ship(self):
        site = _county()
        site.places['101']['visits'][0]['rows'] = [COLD, FLOOR]
        site.places['101']['visits'][0]['c'] = 2
        place, visit = site.places['101'], site.places['101']['visits'][0]
        site.fail[('visit', '9001')] = lambda s, *_a: (
            _Response(200, _visit_page(place, visit, total=2)) if s.opened == '101' else None)
        with self.assertLogs(dp.log, 'WARNING') as logs:
            out = self._fetch(site)
        self.assertEqual([r['source_id'] for r in out], ['tipp_9011', 'tipp_9002', 'tipp_9021'])
        self.assertEqual(dp._GROUP_STATUS[dp.TIPP_GROUP], ('error', '0 establishments and 1 visits unread'))
        self.assertEqual(self._holds(), {'2026-11-10|9001': (True, False)})
        self.assertIn('1 2 rows, the county counts 4', '\n'.join(logs.output))

    def test_given_up_such_a_visit_ships_on_the_countys_counts(self):
        site = _county()
        site.places['101']['visits'][0]['rows'] = [COLD, FLOOR]
        with mock.patch.object(dp, '_hold_given_up', lambda source, day, key='': (source, day, key) == (
                dp.TIPP_SOURCE, '2026-11-10', '9001')), self.assertLogs(dp.log, 'INFO') as logs:
            out = self._fetch(site)
        rec = [r for r in out if r['source_id'] == 'tipp_9001'][0]
        self.assertEqual((rec['risk_score'], rec['total_violations'], len(rec['violations'])), (91, 4, 2))
        self.assertNotIn(dp.TIPP_GROUP, dp._GROUP_STATUS)
        self.assertEqual(self._holds(), {})
        self.assertIn("1 visits shipped on the county's counts", '\n'.join(logs.output))

    def test_a_visit_nobody_typed_up_ships_nothing_and_is_no_failure(self):
        site = _county()
        site.places['102']['visits'] = [_visit(9011, '11/12/2026', 'Routine', rows=[], clean=False)]
        with self.assertLogs(dp.log, 'INFO') as logs:
            out = self._fetch(site)
        self.assertNotIn('Birch Elementary School', [r['name'] for r in out])
        self.assertIn('1 a visit with no findings and no clean mark', '\n'.join(logs.output))
        self.assertNotIn(dp.TIPP_GROUP, dp._GROUP_STATUS)
        self.assertEqual(self._holds(), {})

    def test_a_refusal_mid_run_stops_the_run(self):
        site = _county()
        site.fail[('place', '102')] = 403
        out = self._fetch(site)
        self.assertEqual({r['name'] for r in out}, {'Alder Street Diner'})
        self.assertEqual(dp._GROUP_STATUS[dp.TIPP_GROUP][0], 'blocked')
        self.assertEqual(site.asked('place', 103), [])
        self.assertEqual(len(site.asked('place', 102)), 1)
        self.assertTrue(self._holds() and all(not counted for counted, _adv in self._holds().values()))

    def test_a_site_that_stops_answering_ends_the_run_and_counts_against_nobody(self):
        site = _county()
        for n in range(107, 112):
            site.places[str(n)] = _place(n, f'Grove Cafe #{n}', f'{n} Grove St', visits=[
                _visit(9100 + n, '11/18/2026', 'Routine')])
        for n in (102, 103, 107, 108, 109, 110, 111):
            site.fail[('place', str(n))] = 502
        with self.assertLogs(dp.log, 'WARNING') as logs:
            out = self._fetch(site, TIPP_OUTAGE_MIN=3)
        self.assertEqual({r['name'] for r in out}, {'Alder Street Diner'})
        self.assertEqual(sorted({e[2] for e in site.asked('place')}), ['101', '102', '103', '107'])
        status, note = dp._GROUP_STATUS[dp.TIPP_GROUP]
        self.assertEqual(status, 'error')
        self.assertIn("the county's site stopped answering (HTTP 502)", note)
        self.assertIn('3 establishments unread and 4 not tried', note)
        self.assertTrue(all(not counted for counted, _adv in self._holds().values()))
        self.assertEqual(len(self._holds()), 4)
        self.assertIn('held, not counted', '\n'.join(logs.output))

    def test_a_few_failures_between_answers_are_counted(self):
        site = _county()
        site.fail[('place', '102')] = 502
        out = self._fetch(site, TIPP_OUTAGE_MIN=2)
        self.assertEqual({r['name'] for r in out}, {'Alder Street Diner', 'Cedar Market'})
        self.assertEqual(dp._GROUP_STATUS[dp.TIPP_GROUP], ('error', '1 establishments and 0 visits unread'))
        self.assertEqual([counted for counted, _adv in self._holds().values()], [True])

    def test_the_deadline_cuts_the_run_without_counting(self):
        site = _county()
        self.assertEqual(self._fetch(site, deadline=lambda: True), [])
        self.assertEqual(dp._GROUP_STATUS[dp.TIPP_GROUP][0], 'skipped')
        self.assertEqual(site.asked('place'), [])
        self.assertEqual([counted for counted, _adv in self._holds().values()], [False])

    def test_visits_that_do_not_read_raise_when_they_are_most_of_a_run(self):
        """A count with no row under it on visit after visit is a changed
        page, not a bad report: nothing ships on it."""
        site = _Site([_place(n, f'Grove Cafe #{n}', f'{n} Grove St', visits=[
            _visit(9100 + n, '11/18/2026', 'Routine', p=1, rows=[(0, '', CLEAN)], clean=False)])
            for n in range(107, 110)])
        with self.assertRaises(RuntimeError) as e:
            self._fetch(site, TIPP_UNREAD_ERROR_MIN=2)
        self.assertIn('3 of 3 visits', str(e.exception))

    def test_a_few_such_visits_among_many_do_not_raise(self):
        site = _county()
        site.places['102']['visits'][0]['p'] = 1                  # counts one row, shows the clean row
        out = self._fetch(site, TIPP_UNREAD_ERROR_MIN=1)
        self.assertEqual(len(out), 3)
        self.assertEqual(dp._GROUP_STATUS[dp.TIPP_GROUP], ('error', '0 establishments and 1 visits unread'))

    def test_a_clean_weekly_run_leaves_the_posting_lag_note(self):
        site = _county()
        with mock.patch.object(dp, '_note_source_lag') as note:
            self._fetch(site)
        note.assert_called_once_with(dp.TIPP_GROUP, '2026-12-01')


# --- wiring -------------------------------------------------------------------

class Wiring(unittest.TestCase):

    def test_the_source_is_scored_on_the_countys_own_counts(self):
        self.assertIn(dp.TIPP_SOURCE, jev_reader.SOURCE_TIER_SOURCES)
        self.assertIn(dp.TIPP_SOURCE, jev_reader.SOURCE_TIER_SCORE_SOURCES)
        self.assertEqual(jev_reader.score_policy(dp.TIPP_SOURCE), 'source_tiers')
        self.assertEqual(jev_reader.tier_policy(dp.TIPP_SOURCE), 'fixed')

    def test_the_slug_runs_on_sundays(self):
        wf = _text(ROOT, '.github', 'workflows', 'refresh-data.yml')
        self.assertIn('tippecanoe', re.search(r'SUNDAY="([^"]*)"', wf).group(1).split())
        for other in ('MIDWEEK', 'THURSDAY'):
            self.assertNotIn('tippecanoe', re.search(other + r'="([^"]*)"', wf).group(1).split())
        src = _text(dp.__file__)
        self.assertIn("(('tippecanoe', 'lafayettein'), TIPP_GROUP, fetch_tippecanoe)", src)
        self.assertNotIn("'lafayette',", src[src.index("(('tippecanoe'"):][:80])

    def test_a_follow_up_links_the_search_page_everywhere(self):
        self.assertIn(dp.TIPP_SEARCH_PAGE, dp.FOLLOWUP_DATASET_URLS)
        for path in (('functions', '_lib', 'followups.js'), ('src', 'officialLink.js')):
            self.assertIn(dp.TIPP_SEARCH_PAGE, _text(ROOT, *path), path)

    def test_the_audit_knows_the_sites_marks_and_the_notice(self):
        sys.path.insert(0, os.path.join(ROOT, 'scripts'))
        import source_qa
        line = '22: Found milk at 50 F. Warning issued. Fine assessed. Repeat violation.'
        self.assertEqual(' '.join(source_qa.SITE_MARK_RE.sub('', line).split()), '22: Found milk at 50 F.')
        unit = {'unit': 'tippecanoe', 'kind': 'source', 'labels': [dp.TIPP_SOURCE]}
        got = source_qa.strip_marks(NOTICE + 'Found milk at 50 F.', unit, source_qa.load_allowlist())
        self.assertEqual(got, 'Found milk at 50 F.')
        entry = json.loads(_text(ROOT, 'data', 'qa', 'allowlist.json'))['strip']['tippecanoe'][0]
        self.assertTrue(entry['reason'])

    def test_no_name_is_defined_twice(self):
        src = _text(dp.__file__)
        self.assertEqual(len(re.findall(r'^def fetch_tippecanoe\(', src, re.M)), 1)
        self.assertEqual(len(re.findall(r'^TIPP_SOURCE = ', src, re.M)), 1)

    def test_these_fixtures_name_nobody(self):
        text = _text(__file__)
        self.assertEqual(re.findall(r'[\w.+-]+@(?!example\.org)[\w-]+\.[a-z]{2,}', text), [])
        self.assertEqual(re.findall(r'\(\s*\d{3}\s*\)\s*\d{3}-\d{4}', text), [])


if __name__ == '__main__':
    unittest.main()
