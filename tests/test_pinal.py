"""Pinal County AZ: the county's food inspection search and report pages.

The search pages and the report pages are built here in the site's own
markup with made-up places and findings; nothing is fetched.
"""
import html
import json
import os
import re
import sys
import unittest
from datetime import datetime, timedelta
from unittest import mock

sys.path.insert(0, os.path.join(os.path.dirname(__file__), '..'))
import dinescores_pipeline as dp
import jev_reader

GRID = 'gvRatingClass'
TITLES = {38: 'Insects, rodents, &amp; animals not present',
          47: 'Food &amp; non-food contact surfaces cleanable',
          51: 'Plumbing installed; proper backflow devices',
          52: 'Sewage &amp; waste water properly disposed',
          55: 'Physical facilities installed, maintained, &amp; clean'}


# ── the search page ──────────────────────────────────────────────────────

def hidden(stamp):
    return ''.join(f'<input type="hidden" name="{n}" id="{n}" value="{n.strip("_").lower()}-{stamp}" />'
                   for n in ('__VIEWSTATE', '__VIEWSTATEGENERATOR', '__EVENTVALIDATION'))


def select(name, values, chosen=''):
    opts = ''.join('<option%s value="%s">%s</option>' % (' selected="selected"' if v == chosen else '', v, v.title())
                   for v in values)
    return f'<select name="{name}" onchange="javascript:setTimeout(1)" id="{name}" class="form-control">{opts}</select>'


def form(stamp, rating=True, classes=('E', 'S', 'N', 'U'), years=('2026', '2025')):
    out = ('<form method="post" action="./foodinspection-search.aspx" id="form1">' + hidden(stamp)
           + select('ddlSearchType', ('-Select-', 'CITY/TOWN', 'RATING CLASS'), 'RATING CLASS' if rating else ''))
    if rating:
        out += (select('ddlRatingClass', ('-Select-',) + tuple(classes))
                + select('ddlRatingClassYear', ('-Select-',) + tuple(years))
                + '<input type="submit" name="btnRatingClass" value="Search" id="btnRatingClass" class="btn" />')
    return out


def listed(ident, name, day, rating='E', street='1234 N ABC ST', town='CASA GRANDE'):
    return {'id': f'{ident}.0000', 'name': name, 'day': day, 'rating': rating, 'street': street, 'town': town}


def row_html(r):
    return (f'<tr onClick="javascript:window.location=&#39;/Search/FoodInspection-Details.aspx?id={r["id"]}&#39;;"'
            f' style="cursor:pointer;">\n<td><a href="FoodInspection-Details.aspx?id={r["id"]}">'
            f'{html.escape(r["name"])}</a></td><td>{r["day"]}</td><td>{r["rating"]}</td>'
            f'<td>{r["street"]}</td><td>{r["town"]}</td>\n</tr>')


def pager(page, pages, grid=GRID):
    """The grid's pager as the site prints it: the ten pages around the one
    shown, '...' for the ten before and the ten after."""
    def link(number, text):
        return f'<td><a href="javascript:__doPostBack(&#39;{grid}&#39;,&#39;Page${number}&#39;)">{text}</a></td>'
    first = (page - 1) // 10 * 10 + 1
    cells = [link(first - 1, '...')] if first > 1 else []
    for n in range(first, min(first + 9, pages) + 1):
        cells.append(f'<td><span>{n}</span></td>' if n == page else link(n, n))
    if first + 9 < pages:
        cells.append(link(first + 10, '...'))
    return '<tr><td colspan="5"><table><tr>' + ''.join(cells) + '</tr></table></td></tr>'


def result_page(rows, page=1, pages=1, grid=GRID, stamp=1):
    if not rows:
        return form(stamp) + '</form>'
    return (form(stamp) + f'<div><table class="table table-condensed" cellspacing="0" rules="all" border="1" id="{grid}">'
            '<tr class="grid-header"><th scope="col">Establishment</th><th scope="col">Date</th>'
            '<th scope="col">Rating</th><th scope="col">Address</th><th scope="col">City</th></tr>'
            + ''.join(row_html(r) for r in rows) + (pager(page, pages, grid) if pages > 1 else '')
            + '</table></div></form>')


# ── an inspection's page ─────────────────────────────────────────────────

def pos(item):
    """The grid row that holds a form item (item 47 is rows 47 and 48)."""
    return item if item <= 47 else item + 1


def grid_rows(marks=None, suffixes=None):
    """The form's 57 rows; marks: {row: (status, corrected box, repeat box)}."""
    out = []
    for p, suffix in enumerate(suffixes or dp.PNL_GRID_SUFFIXES, 1):
        status, cos, repeat = (marks or {}).get(p, ('In' if p <= dp.PNL_RISK_ROWS else '', '', ''))
        item = p if p <= 47 else (47 if p == 48 else p - 1)
        out.append(f'<div class="row"><div class="col-1"><div class="detail"><span id="lblCompliance{suffix}">'
                   f'{status}</span></div></div><div class="col"><p>{TITLES.get(item, f"Form item {item}")}</p></div>'
                   f'<div class="col-1"><div class="detail"><span id="lblCOS{suffix}">{cos}</span></div></div>'
                   f'<div class="col-1"><div class="detail"><span id="lblRepeat{suffix}">{repeat}</span></div></div>'
                   '</div>')
    return '\n'.join(out)


def table(cited):
    if not cited:
        return ''
    return ('<div><table class="table table-responsive" cellspacing="0" cellpadding="10" id="gvObsCorActions">'
            '<tr><th scope="col">Item#</th><th scope="col">Violation Description</th></tr>'
            + ''.join(f'<tr><td>{head}</td><td>{html.escape(cell)}</td></tr>' for head, cell in cited)
            + '</table></div>')


def report(name='COPPER KETTLE CAFE LLC', address='1234 N ABC ST CASA GRANDE 85122', typ='Eating Establishment',
           rating='E', day='11/03/26', purpose='Routine', marks=None, cited=(), comments='', temps='', drop=(),
           suffixes=None):
    labels = [('Establishment', html.escape(name)), ('Address', address), ('Phone', '(520) 555-0100'),
              ('PermitHolder', 'KETTLE HOLDINGS LLC'), ('EstType', html.escape(typ)), ('RiskViolations', '0'),
              ('RepeatViolations', '0'), ('Rating', rating), ('Date', day), ('TimeIn', '10:00 AM'),
              ('TimeOut', '11:00 AM'), ('PermitNum', 'XX-0000'), ('Purpose', purpose), ('RiskCategory', '3')]
    head = ''.join(f'<div class="details-title">{k}</div><div class="detail"><span id="lbl{k}">{v}</span></div>'
                   for k, v in labels if k not in drop)
    return (f'<html><body><form id="form1">{hidden(0)}{head}{grid_rows(marks, suffixes)}{table(cited)}'
            f'<div class="details-title">Comments</div><div class="detail"><span id="lblComments">{comments}</span>'
            f'</div><div class="details-title">Temperatures</div><div class="detail"><span id="lblTempObs">{temps}'
            '</span></div></form></body></html>')


RULE = ('(A) Except during preparation, cooking, or cooling, TIME/TEMPERATURE CONTROL FOR SAFETY FOOD shall be '
        'maintained:\n(2) At 5ºC (41ºF) or less.')
COLD = ('*22', '3-501.16 (A)(2)\t Time/Temperature Control for Safety Food, Hot and Cold Holding (P)\n' + RULE
        + '\nObserved cut melon in the salad cooler at 47 F. PIC moved the melon to the walk-in.')
TOWELS = ('10', '6-301.12\t Hand Drying Provision (Pf)\n(Pf) Observed no paper towels at the bar hand sink.')
FLOOR = ('55', '6-501.12 (A)\t Cleaning, Frequency and Restrictions (C)\n'
               'Observed grease and food debris on the floor under the fryers.')
OUT = ('Out', '', '')


def parsed(**kw):
    return dp._pnl_page(report(**kw))


def lines_of(cited, marks=None):
    return dp._pnl_lines(parsed(cited=cited, marks=marks))


def one_line(cell, marks=None):
    return lines_of([cell], marks)[0][0][1:]


# ── the listing ──────────────────────────────────────────────────────────

class ListingPageTests(unittest.TestCase):

    def test_a_result_row_is_an_inspection(self):
        rows = dp._pnl_rows(result_page([listed(1663481, 'OCOTILLO BAR & GRILL', '11/03/26', 'S', '77 E MAIN ST',
                                                'FLORENCE'),
                                         listed(1663482, 'COPPER KETTLE CAFE LLC', '12/09/26')]))
        self.assertEqual(rows[0], {'id': '1663481.0000', 'listed': 'OCOTILLO BAR & GRILL', 'date': '2026-11-03',
                                   'rating': 'S', 'street': '77 E MAIN ST', 'town': 'FLORENCE'})
        self.assertEqual([r['id'] for r in rows], ['1663481.0000', '1663482.0000'])

    def test_the_header_and_the_pager_are_not_rows(self):
        page = result_page([listed(n, f'PLACE {n}', '11/03/26') for n in range(1, 11)], 1, 3)
        self.assertEqual(len(dp._pnl_rows(page)), 10)
        self.assertEqual(dp.PNL_PAGER_RE.search(page).group(1), GRID)

    def test_a_day_reads_in_either_year_form(self):
        self.assertEqual(dp._pnl_day('12/09/26'), '2026-12-09')
        self.assertEqual(dp._pnl_day(' 1/5/2026 '), '2026-01-05')
        self.assertEqual(dp._pnl_day(''), '')
        self.assertEqual(dp._pnl_day('pending'), '')

    def test_the_form_lists_its_classes_and_years(self):
        page = form(1)
        self.assertEqual(dp._pnl_options(page, 'ddlRatingClass'), ['-Select-', 'E', 'S', 'N', 'U'])
        self.assertEqual(dp._pnl_options(page, 'ddlRatingClassYear'), ['-Select-', '2026', '2025'])
        self.assertEqual(dp._pnl_options(form(1, rating=False), 'ddlRatingClass'), [])

    def test_the_hidden_fields_are_read_for_the_postback(self):
        self.assertEqual(dp._pnl_hidden(form(7)), {'__VIEWSTATE': 'viewstate-7',
                                                   '__VIEWSTATEGENERATOR': 'viewstategenerator-7',
                                                   '__EVENTVALIDATION': 'eventvalidation-7'})


class _Answer:
    def __init__(self, status=200, text=''):
        self.status_code, self.text = status, text


class CheckTests(unittest.TestCase):

    def test_the_page_asked_for_is_its_text(self):
        self.assertEqual(dp._pnl_check(_Answer(200, 'x __VIEWSTATE y'), '__VIEWSTATE'), 'x __VIEWSTATE y')

    def test_a_refusal_is_blocked(self):
        for status in (401, 403):
            with self.assertRaises(dp._PnlBlocked):
                dp._pnl_check(_Answer(status, '__VIEWSTATE'), '__VIEWSTATE')

    def test_a_challenge_page_is_blocked(self):
        for text in ('<title>Access Denied</title>', '<script src="/_Incapsula_Resource"></script>',
                     'Please complete the CAPTCHA'):
            with self.assertRaises(dp._PnlBlocked):
                dp._pnl_check(_Answer(200, text), '__VIEWSTATE')

    def test_any_other_page_is_unread(self):
        for answer in (_Answer(500, 'Server Error'), _Answer(200, '<html>Site maintenance</html>'), _Answer(200, '')):
            with self.assertRaises(dp._PnlUnread):
                dp._pnl_check(answer, '__VIEWSTATE')


# ── the site, as the search session sees it ──────────────────────────────

class _Site:
    """The county's site: what each rating class and year lists, ten rows a
    page, and each listed inspection's page."""

    def __init__(self, lists, pages=None, classes=('E', 'S', 'N', 'U'), years=('2026', '2025')):
        self.lists, self.pages = lists, pages or {}
        self.classes, self.years = classes, years
        self.posts, self.opened, self.sessions = [], [], 0
        self.fail, self.stale = {}, set()
        self.stamp = 0

    def session(self):
        self.sessions += 1
        return _Wire(self)

    def bad(self, key):
        """The status to answer a call with, when it is set to fail."""
        todo = self.fail.get(key)
        return todo.pop(0) if todo else None

    def result(self, cls, year, number):
        rows = self.lists.get((cls, year), [])
        self.stamp += 1
        return result_page(rows[(number - 1) * 10:number * 10], number, max(1, -(-len(rows) // 10)),
                           stamp=self.stamp)

    def get_report(self, url, headers=None, timeout=None):
        if not url.startswith(dp.PNL_REPORT_URL):
            raise AssertionError(url)
        if 'Cookie' in (headers or {}):
            raise AssertionError('a report page is asked for without a session')
        ident = url[len(dp.PNL_REPORT_URL):]
        self.opened.append(ident)
        status = self.bad(ident)
        if status:
            return _Answer(status, 'Server Error')
        row = next(r for rows in self.lists.values() for r in rows if r['id'] == ident)
        kw = dict(name=row['name'], day=row['day'], rating=row['rating'],
                  address=f"{row['street']} {row['town']} 85122")
        kw.update(self.pages.get(ident, {}))
        return _Answer(200, report(**kw))


class _Wire:
    """A requests.Session on the search page: it answers a postback as the
    site does, from the fields posted."""

    def __init__(self, site):
        self.site, self.headers, self.last = site, {}, None

    def _answer(self, text):
        self.last = re.search(r'name="__VIEWSTATE" id="__VIEWSTATE" value="([^"]*)"', text).group(1)
        return _Answer(200, text)

    def get(self, url, timeout=None):
        site = self.site
        if url != dp.PNL_SEARCH_URL:
            raise AssertionError(url)
        site.posts.append('GET')
        status = site.bad('get')
        if status:
            return _Answer(status, 'Access Denied' if status == 403 else 'Server Error')
        site.stamp += 1
        return self._answer(form(site.stamp, rating=False))

    def post(self, url, data=None, timeout=None):
        site = self.site
        if url != dp.PNL_SEARCH_URL or data.get('__VIEWSTATE') != self.last or '__EVENTVALIDATION' not in data:
            raise AssertionError('not a postback of the page before')
        if data.get('__EVENTTARGET') == 'ddlSearchType':
            if data.get('ddlSearchType') != 'RATING CLASS':
                raise AssertionError(data)
            site.posts.append('FORM')
            site.stamp += 1
            return self._answer(form(site.stamp, classes=site.classes, years=site.years))
        cls, year = data['ddlRatingClass'], data['ddlRatingClassYear']
        if data.get('btnRatingClass') == 'Search':
            number = 1
        elif data.get('__EVENTTARGET') == GRID and 'btnRatingClass' not in data:
            number = int(re.fullmatch(r'Page\$(\d+)', data['__EVENTARGUMENT']).group(1))
        else:
            raise AssertionError(data)
        site.posts.append((cls, year, number))
        status = site.bad((cls, year, number))
        if status:
            return _Answer(status, 'Server Error')
        return self._answer(site.result(cls, year, 1 if (cls, year, number) in site.stale else number))


def many(n, start=1, day='11/03/26', rating='E'):
    return [listed(start + i, f'PLACE {start + i} CAFE', day, rating, f'{start + i} W ELM ST') for i in range(n)]


class SessionTests(unittest.TestCase):

    def _with(self, site):
        return mock.patch.object(dp.requests, 'Session', site.session), mock.patch.object(dp.time, 'sleep')

    def test_opening_asks_for_the_rating_class_form(self):
        site = _Site({})
        a, b = self._with(site)
        with a, b as sleep:
            page = dp._PnlSearch().open()
        self.assertEqual(site.posts, ['GET', 'FORM'])
        self.assertIn('ddlRatingClass', page)
        sleep.assert_called_once_with(dp.PNL_DELAY)       # a pause before each postback

    def test_a_class_is_read_page_by_page_in_the_grids_order(self):
        site = _Site({('E', '2026'): many(25)})
        a, b = self._with(site)
        with a, b:
            rows = dp._pnl_class_rows('E', '2026')
        self.assertEqual([r['id'] for r in rows], [f'{n}.0000' for n in range(1, 26)])
        self.assertEqual(site.posts, ['GET', 'FORM', ('E', '2026', 1), ('E', '2026', 2), ('E', '2026', 3)])
        self.assertEqual(site.sessions, 1)

    def test_the_pager_is_followed_past_each_ten_pages(self):
        site = _Site({('E', '2026'): many(213)})
        a, b = self._with(site)
        with a, b:
            rows = dp._pnl_class_rows('E', '2026')
        self.assertEqual(len(rows), 213)
        self.assertEqual(site.posts[2:], [('E', '2026', n) for n in range(1, 23)])

    def test_a_class_of_one_page_or_none_has_no_pager(self):
        site = _Site({('S', '2026'): many(4, rating='S')})
        a, b = self._with(site)
        with a, b:
            self.assertEqual(len(dp._pnl_class_rows('S', '2026')), 4)
            self.assertEqual(dp._pnl_class_rows('U', '2026'), [])

    def test_a_page_that_lists_nothing_new_is_unread(self):
        site = _Site({('E', '2026'): many(25)})
        site.stale = {('E', '2026', 2)}
        a, b = self._with(site)
        with a, b, self.assertRaises(dp._PnlUnread):
            dp._pnl_class_rows('E', '2026')

    def test_a_page_that_does_not_answer_is_unread(self):
        site = _Site({('E', '2026'): many(25)})
        site.fail = {('E', '2026', 3): [500]}
        a, b = self._with(site)
        with a, b, self.assertRaises(dp._PnlUnread):
            dp._pnl_class_rows('E', '2026')

    def test_a_dropped_connection_is_unread(self):
        class Dead:
            headers = {}

            def get(self, url, timeout=None):
                raise dp.requests.ConnectionError('reset')
        with mock.patch.object(dp.requests, 'Session', Dead), self.assertRaises(dp._PnlUnread):
            dp._PnlSearch().open()

    def test_a_test_run_stops_after_its_pages(self):
        site = _Site({('E', '2026'): many(45)})
        a, b = self._with(site)
        with a, b:
            rows = dp._pnl_class_rows('E', '2026', max_pages=2)
        self.assertEqual(len(rows), 20)
        self.assertNotIn(('E', '2026', 3), site.posts)

    def test_a_class_past_the_page_limit_is_unread(self):
        site = _Site({('E', '2026'): many(45)})
        a, b = self._with(site)
        with a, b, mock.patch.object(dp, 'PNL_MAX_PAGES', 3), self.assertRaises(dp._PnlUnread):
            dp._pnl_class_rows('E', '2026')

    def test_the_listing_is_every_class_of_every_year(self):
        site = _Site({('E', '2025'): many(12, 1, '12/30/25'), ('E', '2026'): many(3, 100),
                      ('S', '2026'): many(2, 200, rating='S'), ('N', '2026'): many(1, 300, rating='N')})
        a, b = self._with(site)
        with a, b, mock.patch.object(dp, '_past_deadline', lambda: False):
            rows, cut = dp._pnl_listing()
        self.assertFalse(cut)
        self.assertEqual(len(rows), 18)
        searched = [p[:2] for p in site.posts if isinstance(p, tuple) and p[2] == 1]
        self.assertEqual(searched, [(c, y) for y in ('2025', '2026') for c in ('E', 'S', 'N', 'U')])
        self.assertEqual(site.sessions, 9)                # the form, then a session a class and year

    def test_an_inspection_listed_twice_is_listed_once(self):
        twice = many(3)
        site = _Site({('E', '2025'): twice, ('E', '2026'): twice + many(2, 50)})
        a, b = self._with(site)
        with a, b, mock.patch.object(dp, '_past_deadline', lambda: False):
            rows, _cut = dp._pnl_listing()
        self.assertEqual(len(rows), 5)

    def test_a_class_that_fails_once_is_read_again(self):
        site = _Site({('S', '2026'): many(14, rating='S')})
        site.fail = {('S', '2026', 2): [500]}
        a, b = self._with(site)
        with a, b, mock.patch.object(dp, '_past_deadline', lambda: False):
            rows, cut = dp._pnl_listing()
        self.assertEqual((len(rows), cut), (14, False))
        self.assertEqual(site.posts.count(('S', '2026', 1)), 2)

    def test_a_class_that_fails_twice_leaves_the_listing_unread(self):
        site = _Site({('S', '2026'): many(14, rating='S')})
        site.fail = {('S', '2026', 2): [500, 500]}
        a, b = self._with(site)
        with a, b, mock.patch.object(dp, '_past_deadline', lambda: False), self.assertRaises(dp._PnlUnread):
            dp._pnl_listing()

    def test_a_form_with_no_class_or_year_is_unread(self):
        for site in (_Site({}, classes=()), _Site({}, years=())):
            a, b = self._with(site)
            with a, b, self.assertRaises(dp._PnlUnread):
                dp._pnl_listing()

    def test_the_deadline_cuts_the_listing(self):
        site = _Site({('E', '2026'): many(3)})
        a, b = self._with(site)
        with a, b, mock.patch.object(dp, '_past_deadline', lambda: True):
            self.assertEqual(dp._pnl_listing(), ([], True))
        self.assertEqual(site.posts, ['GET', 'FORM'])

    def test_a_refused_search_page_is_blocked(self):
        site = _Site({})
        site.fail = {'get': [403]}
        a, b = self._with(site)
        with a, b, self.assertRaises(dp._PnlBlocked):
            dp._pnl_listing()


class ReportDownloadTests(unittest.TestCase):

    def _get(self, site):
        return (mock.patch.object(dp.requests, 'get', site.get_report), mock.patch.object(dp.time, 'sleep'),
                mock.patch.object(dp.requests, 'Session', side_effect=AssertionError('no session')))

    def test_a_report_page_is_a_get_with_no_session(self):
        site = _Site({('E', '2026'): many(1)})
        a, b, c = self._get(site)
        with a, b, c:
            self.assertIn('lblEstablishment', dp._pnl_get_page('1.0000'))
        self.assertEqual(site.opened, ['1.0000'])

    def test_a_page_that_fails_is_asked_again(self):
        site = _Site({('E', '2026'): many(1)})
        site.fail = {'1.0000': [500, 502]}
        a, b, c = self._get(site)
        with a, b, c:
            self.assertIn('lblEstablishment', dp._pnl_get_page('1.0000'))
        self.assertEqual(len(site.opened), 3)

    def test_a_page_that_never_answers_is_unread(self):
        site = _Site({('E', '2026'): many(1)})
        site.fail = {'1.0000': [500] * 9}
        a, b, c = self._get(site)
        with a, b, c, self.assertRaises(dp._PnlUnread):
            dp._pnl_get_page('1.0000')
        self.assertEqual(len(site.opened), dp.PNL_TRIES)

    def test_a_refusal_is_not_asked_again(self):
        site = _Site({('E', '2026'): many(1)})
        site.fail = {'1.0000': [403] * 9}
        a, b, c = self._get(site)
        with a, b, c, self.assertRaises(dp._PnlBlocked):
            dp._pnl_get_page('1.0000')
        self.assertEqual(len(site.opened), 1)


# ── an inspection's page ─────────────────────────────────────────────────

class PageTests(unittest.TestCase):

    def test_the_labels_are_read(self):
        page = parsed(name='OCOTILLO BAR & GRILL', typ='Eating & Drinking Establishment', rating='s',
                      day='11/03/26', comments='First line.<br />Second line.', temps='Walk-in: 38F\nReach-in: 40F')
        self.assertEqual((page['name'], page['type'], page['rating'], page['date'], page['purpose']),
                         ('OCOTILLO BAR & GRILL', 'Eating & Drinking Establishment', 'S', '2026-11-03', 'Routine'))
        self.assertEqual(page['address'], '1234 N ABC ST CASA GRANDE 85122')
        self.assertEqual(page['comments'], 'First line.\nSecond line.')
        self.assertEqual(page['temps'], 'Walk-in: 38F\nReach-in: 40F')
        self.assertEqual((page['cells'], page['other']), ([], []))

    def test_a_page_without_a_label_it_needs_is_not_the_form(self):
        for label in ('Establishment', 'Address', 'EstType', 'Rating', 'Date', 'Purpose'):
            with self.assertRaises(dp._PnlShape):
                parsed(drop=(label,))

    def test_the_grid_rows_are_the_forms_items(self):
        marks, titles = dp._pnl_grid(report(marks={pos(22): ('Out-Corrected', '', ''), pos(10): ('Out', '', 'X'),
                                                   pos(52): ('X', '', ''), 48: ('X', 'X', '')}))
        self.assertEqual(len(marks), 56)
        self.assertEqual(marks[22], {'out': True, 'corrected': True, 'repeat': False})
        self.assertEqual(marks[10], {'out': True, 'corrected': False, 'repeat': True})
        self.assertEqual(marks[52], {'out': True, 'corrected': False, 'repeat': False})
        self.assertEqual(marks[47], {'out': True, 'corrected': True, 'repeat': False})   # its second row
        self.assertEqual(marks[1], {'out': False, 'corrected': False, 'repeat': False})
        self.assertEqual(titles[55], 'Physical facilities installed, maintained, & clean')
        self.assertEqual(titles[56], 'Form item 56')

    def test_out_repeat_and_the_unmarked_rows(self):
        marks, _ = dp._pnl_grid(report(marks={pos(16): ('Out-Repeat', '', ''), 3: ('N/A', '', ''), 4: ('N/O', '', ''),
                                              5: ('-Select-', '', '')}))
        self.assertEqual(marks[16], {'out': True, 'corrected': False, 'repeat': True})
        self.assertFalse(any(marks[i]['out'] for i in (3, 4, 5)))

    def test_both_boxes_of_a_good_retail_row_say_nothing(self):
        marks, _ = dp._pnl_grid(report(marks={pos(55): ('X', 'X', 'X'), pos(22): ('Out', 'X', 'X')}))
        self.assertEqual(marks[55], {'out': True, 'corrected': False, 'repeat': False})
        self.assertEqual(marks[22], {'out': True, 'corrected': True, 'repeat': True})     # a risk-factor row

    def test_a_mark_the_reader_does_not_know_is_not_the_form(self):
        with self.assertRaises(dp._PnlShape):
            dp._pnl_grid(report(marks={7: ('Pending', '', '')}))

    def test_other_rows_are_not_the_form(self):
        with self.assertRaises(dp._PnlShape):
            dp._pnl_grid(report(suffixes=dp.PNL_GRID_SUFFIXES[:-1]))
        with self.assertRaises(dp._PnlShape):
            dp._pnl_grid(report(suffixes=dp.PNL_GRID_SUFFIXES[:-1] + (110,)))

    def test_the_table_is_the_items_written_up(self):
        cells, other = dp._pnl_table(report(cited=[COLD, TOWELS, ('', 'A remark under no item.'), ('', '')]))
        self.assertEqual([item for item, _ in cells], [22, 10])
        self.assertTrue(cells[0][1].startswith('3-501.16 (A)(2) Time/Temperature Control'))
        self.assertEqual(cells[0][1].count('\n'), 3)        # the cell's lines are kept
        self.assertEqual(other, ['A remark under no item.'])

    def test_an_item_the_form_does_not_have_is_not_the_form(self):
        with self.assertRaises(dp._PnlShape):
            dp._pnl_table(report(cited=[('57', 'Observed something.')]))

    def test_a_page_with_nothing_written_up_has_no_table(self):
        self.assertEqual(dp._pnl_table(report()), ([], []))


class CitationTests(unittest.TestCase):

    def test_a_citation_is_section_paragraphs_title_and_tier(self):
        cite = dp._pnl_citation('3-501.16 (A)(2) Time/Temperature Control for Safety Food, Hot and Cold Holding (P) '
                                'Cut melon in the salad cooler measured 47 F.')
        self.assertEqual(cite, {'section': '3-501.16', 'code': '3-501.16(A)(2)',
                                'title': 'Time/Temperature Control for Safety Food, Hot and Cold Holding',
                                'tiers': ['priority'], 'words': 'Cut melon in the salad cooler measured 47 F.'})

    def test_several_printed_tiers_are_all_kept(self):
        cite = dp._pnl_citation('4-601.11 (A) Equipment, Food-Contact Surfaces, Nonfood-Contact Surfaces, and '
                                'Utensils (Pf, C)')
        self.assertEqual((cite['code'], cite['tiers'], cite['words']),
                         ('4-601.11(A)', ['priority_foundation', 'core'], ''))

    def test_a_lone_bracket_is_a_paragraph_when_the_food_code_has_one(self):
        cite = dp._pnl_citation('6-501.12 (C)')
        self.assertEqual((cite['code'], cite['tiers']), ('6-501.12(C)', []))

    def test_a_title_may_hold_a_dash(self):
        cite = dp._pnl_citation('5-205.11 Using a Handwashing Sink - Operation and Maintenance (Pf)')
        self.assertEqual((cite['title'], cite['tiers']),
                         ('Using a Handwashing Sink - Operation and Maintenance', ['priority_foundation']))

    def test_words_right_after_the_section_are_the_inspectors(self):
        cite = dp._pnl_citation('2-301.14 Observed a cook handle raw chicken and then lettuce without washing hands.')
        self.assertEqual((cite['title'], cite['words']),
                         ('', 'Observed a cook handle raw chicken and then lettuce without washing hands.'))

    def test_a_short_tail_with_no_tier_is_a_title(self):
        cite = dp._pnl_citation('4-602.13 Nonfood-Contact Surfaces')
        self.assertEqual((cite['title'], cite['tiers'], cite['words']), ('Nonfood-Contact Surfaces', [], ''))

    def test_a_line_that_cites_nothing_is_no_citation(self):
        self.assertIsNone(dp._pnl_citation('Observed dust on the fan guards.'))
        self.assertIsNone(dp._pnl_citation('(2) At 5ºC (41ºF) or less.'))

    def test_a_cell_is_split_at_each_citation_after_words(self):
        cell = COLD[1].replace('\t', ' ') + ('\n4-601.11 (C) Equipment, Food-Contact Surfaces, Nonfood-Contact '
                                             'Surfaces, and Utensils (C)\nObserved grease on the sides of the fryer.')
        first, second = dp._pnl_blocks(cell)
        self.assertEqual([c['code'] for c in first['cites']], ['3-501.16(A)(2)'])
        self.assertEqual(dp._pnl_own_words(first['words']),
                         'Observed cut melon in the salad cooler at 47 F. PIC moved the melon to the walk-in.')
        self.assertEqual(dp._pnl_own_words(second['words']), 'Observed grease on the sides of the fryer.')

    def test_two_citations_in_a_row_share_the_words_under_them(self):
        block, = dp._pnl_blocks('3-501.16 (A)(1) Hot Holding (P)\n3-501.16 (A)(2) Cold Holding (P)\n'
                                'Observed soup at 120 F and cut melon at 47 F.')
        self.assertEqual([c['code'] for c in block['cites']], ['3-501.16(A)(1)', '3-501.16(A)(2)'])

    def test_a_cell_that_cites_nothing_is_one_block(self):
        block, = dp._pnl_blocks('Observed dust on the fan guards.\nObserved a torn door gasket.')
        self.assertEqual((block['cites'], len(block['words'])), ([], 2))

    def test_the_pasted_rule_is_not_the_inspectors_words(self):
        self.assertEqual(dp._pnl_own_words(RULE.split('\n') + ['Observed sliced ham at 46 F.']),
                         'Observed sliced ham at 46 F.')
        self.assertEqual(dp._pnl_own_words(['FOOD shall be protected from contamination by storing it in a clean,',
                                            'dry location where it is not exposed to splash or dust.',
                                            'Observed boxes of fries on the floor of the walk-in freezer.']),
                         'Observed boxes of fries on the floor of the walk-in freezer.')

    def test_words_typed_in_capitals_are_kept(self):
        self.assertEqual(dp._pnl_own_words(['NO SOAP AT THE HAND SINK IN THE KITCHEN']),
                         'NO SOAP AT THE HAND SINK IN THE KITCHEN')

    def test_filler_and_links_are_cut_from_the_words(self):
        self.assertEqual(dp._pnl_own_words(['Observed a box of raw chicken above lettuce. Thank you.',
                                            'Information regarding accredited programs may be found at '
                                            'https://example.org/programs .']),
                         'Observed a box of raw chicken above lettuce.')
        self.assertEqual(dp._pnl_own_words(['(Pf) Observed no paper towels at the bar hand sink.']),
                         'Observed no paper towels at the bar hand sink.')


class LineTests(unittest.TestCase):

    def test_a_line_is_the_item_the_section_and_the_inspectors_words(self):
        self.assertEqual(one_line(COLD), ['priority', '22: 3-501.16(A)(2) Observed cut melon in the salad cooler '
                                                      'at 47 F. PIC moved the melon to the walk-in.'])
        self.assertEqual(one_line(TOWELS),
                         ['priority_foundation', '10: 6-301.12 Observed no paper towels at the bar hand sink.'])
        self.assertEqual(one_line(FLOOR), ['core', '55: 6-501.12(A) Observed grease and food debris on the floor '
                                                   'under the fryers.'])

    def test_the_rule_and_its_title_never_ship_beside_the_words(self):
        text = one_line(COLD)[1]
        self.assertNotIn('shall', text)
        self.assertNotIn('Hot and Cold Holding', text)

    def test_the_grids_marks_are_said_in_words(self):
        self.assertTrue(one_line(COLD, {pos(22): ('Out-Corrected', '', '')})[1]
                        .endswith('to the walk-in. Corrected on site.'))
        self.assertTrue(one_line(TOWELS, {pos(10): ('Out', '', 'X')})[1].endswith('hand sink. Repeat violation.'))
        both = one_line(TOWELS, {pos(10): ('Out', 'X', 'X')})[1]
        self.assertTrue(both.endswith('hand sink. Corrected on site. Repeat violation.'))

    def test_a_mark_the_words_already_say_is_said_once(self):
        cell = ('22', '3-501.16 (A)(2) Cold Holding (P)\nObserved cut melon at 47 F; corrected by discarding it.')
        self.assertEqual(one_line(cell, {pos(22): ('Out-Corrected', '', '')})[1].lower().count('correct'), 1)

    def test_of_several_printed_tiers_the_food_codes_for_the_paragraph_wins(self):
        head = 'Equipment, Food-Contact Surfaces, Nonfood-Contact Surfaces, and Utensils (Pf, C)'
        self.assertEqual(one_line(('16', f'4-601.11 (A) {head}\nObserved dried food on the slicer blade.'))[0],
                         'priority_foundation')
        self.assertEqual(one_line(('47', f'4-601.11 (C) {head}\nObserved grease on the sides of the fryer.'))[0],
                         'core')

    def test_with_no_tier_printed_the_food_codes_or_the_items_stands(self):
        self.assertEqual(one_line(('55', '6-501.12 (C)\nObserved dust on the ceiling vents above the prep table.')),
                         ['core', '55: 6-501.12(C) Observed dust on the ceiling vents above the prep table.'])
        self.assertEqual(one_line(('47', 'Observed dust on the fan guards in the walk-in cooler.')),
                         ['core', '47: Observed dust on the fan guards in the walk-in cooler.'])
        self.assertEqual(one_line(('22', 'Observed sliced ham in the reach-in cooler at 46 F.'))[0], 'priority')

    def test_plumbing_is_core_unless_the_words_name_backflow(self):
        self.assertEqual(one_line(('51', 'Observed a leak under the mop sink in the back room.'))[0], 'core')
        self.assertEqual(one_line(('51', 'Observed no backflow preventer on the hose bib by the mop sink.'))[0],
                         'priority')

    def test_next_to_no_words_ship_with_the_sections_title(self):
        self.assertEqual(one_line(('47', '4-602.13 Nonfood-Contact Surfaces\nSee above.'))[1],
                         '47: 4-602.13 Nonfood-Contact Surfaces. See above.')
        self.assertEqual(one_line(('10', '6-301.12 Hand Drying Provision (Pf)'))[1],
                         '10: 6-301.12 Hand Drying Provision')
        self.assertEqual(one_line(('47', ''))[1], '47: Food & non-food contact surfaces cleanable')

    def test_a_pest_or_sewage_title_never_ships(self):
        pest = one_line(('38', '6-501.111 Controlling Pests (Pf)'))
        self.assertEqual(pest, ['priority_foundation', f'38: {dp.MHD_PEST_ITEM_TITLE}'])
        self.assertFalse(dp.has_active_pest_or_sewage(pest[1]))
        sewage = one_line(('52', '5-402.13 Conveying Sewage (P)'))
        self.assertEqual(sewage, ['priority', '52: Wastewater properly disposed'])
        self.assertFalse(dp.has_active_pest_or_sewage(sewage[1]))
        elsewhere = one_line(('55', '6-501.111 Controlling Pests (Pf)'))[1]
        self.assertEqual(elsewhere, '55: 6-501.111 Physical facilities installed, maintained, & clean')
        self.assertFalse(dp.has_active_pest_or_sewage(elsewhere))

    def test_the_registered_pest_wording_keeps_its_marks_out(self):
        text = one_line(('38', '6-501.111 Controlling Pests (Pf)'), {pos(38): ('X', 'X', '')})[1]
        self.assertEqual(text, f'38: {dp.MHD_PEST_ITEM_TITLE}')

    def test_the_inspectors_own_pest_words_ship(self):
        text = one_line(('38', '6-501.111 Controlling Pests (Pf)\nObserved rodent droppings on the dry storage '
                               'shelves and behind the ice machine.'))[1]
        self.assertEqual(text, '38: 6-501.111 Observed rodent droppings on the dry storage shelves and behind the '
                               'ice machine.')
        self.assertTrue(dp.has_active_pest_or_sewage(text))

    def test_each_item_counts_once_at_its_most_severe(self):
        two = ('47', '4-601.11 (A) Equipment (Pf)\nObserved dried food on the can opener blade.\n'
                     '4-601.11 (C) Equipment (C)\nObserved grease on the sides of the fryer.')
        lines, pv, pfv, cv = lines_of([COLD, two, FLOOR, ('55', 'Observed a broken floor tile by the back door.')])
        self.assertEqual((len(lines), pv, pfv, cv), (5, 1, 1, 1))
        self.assertEqual([line[1] for line in lines],
                         ['priority', 'priority_foundation', 'core', 'core', 'core'])

    def test_nothing_written_up_is_no_line(self):
        self.assertEqual(lines_of([]), ([], 0, 0, 0))


class NoteTests(unittest.TestCase):

    def _notes(self, **kw):
        return [n[1:] for n in dp._pnl_notes(parsed(**kw))]

    def test_a_comment_is_a_note_that_may_count(self):
        notes = dp._pnl_notes(parsed(comments='The walk-in cooler door gasket is torn and needs replacing.'))
        self.assertEqual(notes, [[dp.NOTE_CATEGORY, dp.NOTE_TIER,
                                  'The walk-in cooler door gasket is torn and needs replacing.']])

    def test_each_line_of_the_comments_is_its_own_note(self):
        self.assertEqual(self._notes(comments='Ice machine has mold on the baffle.<br>Hood filters are due for '
                                              'cleaning.'),
                         [[dp.NOTE_TIER, 'Ice machine has mold on the baffle.'],
                          [dp.NOTE_TIER, 'Hood filters are due for cleaning.']])

    def test_the_countys_standard_sentences_are_not_notes(self):
        self.assertEqual(self._notes(comments=(
            'All staff shall maintain healthy behaviors and wash hands often.\n'
            'In an effort to lower the risk of food borne illness, please review the handouts provided.\n'
            'Any changes made to the menu must be approved by this office.\n'
            'No violations - thank you.\nThank you for your time.\nHappy Holidays!')), [])

    def test_contacts_and_links_are_cut_from_a_note(self):
        note, = self._notes(comments='Send the pest control invoice to pat@example.com or call 520-555-0100. '
                                     'See https://example.org/pests for the handout.')
        self.assertNotIn('@', note[1])
        self.assertNotIn('555-0100', note[1])
        self.assertNotIn('example.org', note[1])

    def test_the_temperature_box_is_one_note_that_is_never_counted(self):
        self.assertEqual(self._notes(temps='Walk-in: ambient 38F\nSanitizer 200 ppm quat'),
                         [[dp.NOTE_TIER_ON_CITED, 'Temperatures recorded: Walk-in: ambient 38F; Sanitizer 200 ppm '
                                                  'quat']])

    def test_a_remark_or_a_danger_zone_reading_in_the_box_may_count(self):
        self.assertEqual(self._notes(temps='Walk-in: ambient 38F\nReach-in: beans = 48F on the top shelf\n'
                                           'Observed mold in the ice machine.'),
                         [[dp.NOTE_TIER, 'Reach-in: beans = 48F on the top shelf'],
                          [dp.NOTE_TIER, 'Observed mold in the ice machine.'],
                          [dp.NOTE_TIER_ON_CITED, 'Temperatures recorded: Walk-in: ambient 38F']])

    def test_a_table_row_under_no_item_is_read_like_the_box(self):
        self.assertEqual(self._notes(cited=[('', 'Observed a torn gasket on the reach-in cooler door.')]),
                         [[dp.NOTE_TIER, 'Observed a torn gasket on the reach-in cooler door.']])

    def test_notes_cost_nothing_by_themselves(self):
        page = parsed(comments='Ice machine has mold on the baffle.')
        self.assertEqual(dp.calc_risk_score(dp._pnl_notes(page))[0], 100)


# ── names, towns, scope ──────────────────────────────────────────────────

class NameTests(unittest.TestCase):

    def test_legal_suffixes_go(self):
        self.assertEqual(dp._pnl_name('COPPER KETTLE CAFE LLC', 'Casa Grande'), ('Copper Kettle Cafe', ''))

    def test_a_stores_counter_is_the_store(self):
        self.assertEqual(dp._pnl_name('DESERT BLOOM MARKET - DELI', 'Eloy'), ('Desert Bloom Market', 'Deli'))
        self.assertEqual(dp._pnl_name('MESA VERDE FOODS #12 - Bakery', 'Eloy'), ('Mesa Verde Foods #12', 'Bakery'))

    def test_a_brands_counter_and_a_bar_keep_their_names(self):
        self.assertEqual(dp._pnl_name('DESERT BLOOM MARKET - STARBUCKS', 'Eloy'),
                         ('Desert Bloom Market - Starbucks', ''))
        self.assertEqual(dp._pnl_name('OCOTILLO BAR & GRILL - BAR', 'Florence'), ('Ocotillo Bar & Grill - Bar', ''))

    def test_the_town_typed_after_a_dash_goes(self):
        self.assertEqual(dp._pnl_name('SAGUARO GRILL - CG', 'Casa Grande'), ('Saguaro Grill', ''))
        self.assertEqual(dp._pnl_name('SAGUARO GRILL - Casa Grande', 'Casa Grande'), ('Saguaro Grill', ''))
        self.assertEqual(dp._pnl_name('MESA VERDE FOODS #12 - BAKERY - STV', 'San Tan Valley'),
                         ('Mesa Verde Foods #12', 'Bakery'))
        self.assertEqual(dp._pnl_name('SAGUARO GRILL - CG', 'Florence'), ('Saguaro Grill - Cg', ''))

    def test_a_dash_inside_a_name_stays(self):
        self.assertEqual(dp._pnl_name('TACO-RITO', 'Eloy'), ('Taco-Rito', ''))


class TownTests(unittest.TestCase):

    def test_a_listed_town_is_the_countys_town(self):
        self.assertEqual(dp._pnl_town('CASA GRANDE'), 'Casa Grande')
        self.assertEqual(dp._pnl_town('SAN TAN VALLEY'), 'San Tan Valley')
        self.assertEqual(dp._pnl_town(' QUEEN  CREEK '), 'Queen Creek')

    def test_a_typing_slip_reads_as_the_town_it_nearly_spells(self):
        self.assertEqual(dp._pnl_town('Casa Grnade'), 'Casa Grande')

    def test_a_town_outside_the_list_stays_as_typed(self):
        self.assertEqual(dp._pnl_town('Sacaton'), 'Sacaton')

    def test_a_blank_town_is_read_off_the_pages_address(self):
        self.assertEqual(dp._pnl_town('', '9 N PINAL AVE APACHE JUNCTION 85120'), 'Apache Junction')
        self.assertEqual(dp._pnl_town('', '12 W Elm St San Tan Valley AZ 85140'), 'San Tan Valley')
        self.assertEqual(dp._pnl_town('', '12 W Elm St, Florence, AZ 85132-1234'), 'Florence')
        self.assertEqual(dp._pnl_town('', '5 E 1st St Eloy'), 'Eloy')
        self.assertEqual(dp._pnl_town('', '12 W Elm St'), '')
        self.assertEqual(dp._pnl_town('', '40 W Plaza'), '')


class ScopeTests(unittest.TestCase):

    def test_restaurants_ship_by_name(self):
        for name in ('Copper Kettle Cafe', 'Cactus Inn Bar & Grill', 'Moose Lodge Kitchen', 'Mesa Verde Catering'):
            self.assertEqual(dp._pnl_name_out(name), '', name)

    def test_names_that_ship_nothing(self):
        for name, why in (('Pinal County Jail', 'a jail, pantry or stand by name'),
                          ('Community Food Pantry', 'a jail, pantry or stand by name'),
                          ('Sunrise Chevron', 'not a restaurant by name'),
                          ('Quick Stop Liquor', 'not a restaurant by name'),
                          ('Walgreens 555', 'not a restaurant by name'),
                          ('Elks Lodge 1234', 'a hall or church kitchen by name'),
                          ('First Baptist Church', 'a hall or church kitchen by name'),
                          ('Saguaro High School Culinary Arts', 'a stand, class, fuel centre or wholesaler by name'),
                          ('Renaissance Faire Turkey Legs', 'a stand, class, fuel centre or wholesaler by name'),
                          ('Little League Snack Shack', 'a stand, class, fuel centre or wholesaler by name'),
                          ('Dollar General 1234', 'a hotel or shop by name'),
                          ('Big Lots', 'a hotel or shop by name'),
                          ('A', 'no name')):
            self.assertEqual(dp._pnl_name_out(name), why, name)

    def test_kitchens_with_a_kind_ship(self):
        for name, kind in (('Desert Sky Elementary School', 'school'), ('Desert Rose Assisted Living', 'care')):
            self.assertEqual(dp._pnl_name_out(name), '', name)
            self.assertEqual(dp.institution_kind(name, '', 'AZ'), kind)

    def test_the_establishment_type_decides_what_ships(self):
        for typ in ('Eating Establishment', 'Eating & Drinking Establishment', 'Drinking Establishment', 'Bakery',
                    'Retail Outlet', 'eating  establishment'):
            self.assertEqual(dp._pnl_type_out(typ, 'Copper Kettle Cafe'), '', typ)
        for typ in ('Mobile Food Unit', 'Seasonal', 'Food Processor', 'Temporary Event', 'Caterer', 'Commissary',
                    'Concession Stand', 'Vending'):
            self.assertEqual(dp._pnl_type_out(typ, 'Copper Kettle Cafe'), f'type {typ}')
        self.assertEqual(dp._pnl_type_out('', 'Copper Kettle Cafe'), 'type (none)')
        self.assertEqual(dp._pnl_type_out('Swimming Pool', 'Copper Kettle Cafe'), 'type Swimming Pool')

    def test_a_kitchen_ships_by_its_kind_whatever_the_type(self):
        self.assertEqual(dp._pnl_type_out('School', 'Desert Sky'), '')
        self.assertEqual(dp._pnl_type_out('Day Care', 'Tiny Tots Day Care'), '')
        self.assertEqual(dp._pnl_type_out('Institution', 'Desert Rose Assisted Living'), '')
        self.assertEqual(dp.institution_kind('Desert Sky', 'School', 'AZ'), 'school')


ROW = {'id': '1663481.0000', 'listed': 'COPPER KETTLE CAFE LLC', 'date': '2026-11-03', 'rating': 'E',
       'street': '1234 N ABC ST', 'town': 'CASA GRANDE'}


def record(row=ROW, **kw):
    place, why = dp._pnl_place(row)
    if place is None:
        raise AssertionError(why)
    return dp._pnl_record(place, row, parsed(**kw))


class PlaceRecordTests(unittest.TestCase):

    def test_a_listed_row_is_a_place(self):
        self.assertEqual(dp._pnl_place(ROW), ({'name': 'Copper Kettle Cafe', 'counter': '',
                                               'street': '1234 N Abc St', 'city': 'Casa Grande'}, ''))
        self.assertEqual(dp._pnl_place(dict(ROW, listed='PINAL COUNTY JAIL')),
                         (None, 'a jail, pantry or stand by name'))
        self.assertEqual(dp._pnl_place(dict(ROW, street=' ')), (None, 'no street'))

    def test_a_clean_routine_visit(self):
        rec, why = record()
        self.assertEqual(why, '')
        self.assertEqual({k: rec[k] for k in ('name', 'address', 'city', 'state', 'zip', 'inspection_date',
                                              'risk_score', 'original_score', 'total_violations', 'violations',
                                              'inspection_type', 'results', 'source', 'source_url', 'source_id',
                                              'metro', 'facility_type', 'facility_kind')},
                         {'name': 'Copper Kettle Cafe', 'address': '1234 N Abc St', 'city': 'Casa Grande',
                          'state': 'AZ', 'zip': '85122', 'inspection_date': '2026-11-03', 'risk_score': 100,
                          'original_score': None, 'total_violations': 0, 'violations': [],
                          'inspection_type': 'Routine', 'results': 'Excellent', 'source': dp.PNL_SOURCE,
                          'source_url': dp.PNL_REPORT_URL + '1663481.0000', 'source_id': 'pinal_1663481',
                          'metro': '', 'facility_type': 'Eating Establishment', 'facility_kind': ''})

    def test_the_score_is_the_items_written_up(self):
        rec, _ = record(rating='S', cited=[COLD, TOWELS, FLOOR],
                        marks={pos(22): ('Out-Corrected', '', ''), pos(10): OUT, pos(55): ('X', '', '')},
                        comments='Ice machine has mold on the baffle.')
        self.assertEqual((rec['risk_score'], rec['priority_violations'], rec['priority_foundation_violations'],
                          rec['core_violations'], rec['total_violations']), (92, 1, 1, 1, 3))
        self.assertEqual(rec['results'], 'Satisfactory')
        self.assertEqual([v[1] for v in rec['violations']],
                         ['priority', 'priority_foundation', 'core', dp.NOTE_TIER])

    def test_needs_improvement_is_a_c_at_best(self):
        rec, _ = record(rating='N', cited=[COLD], marks={pos(22): OUT})
        self.assertEqual((rec['risk_score'], rec['results']), (dp.VERDICT_CONDITIONAL_RISK_CAP, 'Needs Improvement'))
        self.assertEqual(rec['priority_violations'], 1)
        low, _ = record(rating='N', marks={pos(i): OUT for i in (16, 22, 23, 15, 13, 10, 8)},
                        cited=[(str(i), 'Observed sliced ham in the reach-in cooler at 46 F.')
                               for i in (16, 22, 23, 15, 13, 10, 8)])
        self.assertLess(low['risk_score'], dp.VERDICT_CONDITIONAL_RISK_CAP)      # a cap only lowers

    def test_unacceptable_is_an_f(self):
        rec, _ = record(rating='U', cited=[('52', 'Observed sewage backing up from the floor drain by the '
                                                  'dish machine.')], marks={pos(52): ('X', '', '')})
        self.assertEqual((rec['risk_score'], rec['results']), (dp.VERDICT_FAIL_RISK_CAP, 'Unacceptable'))

    def test_a_fire_with_no_hazard_does_not_cap(self):
        rec, _ = record(rating='U', comments='Facility closed after a kitchen fire damaged the hood.')
        self.assertEqual(rec['risk_score'], 100)
        rec, _ = record(rating='U', comments='Facility closed after a kitchen fire damaged the hood.<br>'
                                             'Sewage was backing up from the floor drain.')
        self.assertEqual(rec['risk_score'], dp.VERDICT_FAIL_RISK_CAP)

    def test_excellent_and_satisfactory_cap_nothing(self):
        for rating in ('E', 'S'):
            self.assertEqual(record(rating=rating, cited=[FLOOR], marks={pos(55): ('X', '', '')})[0]['risk_score'], 99)

    def test_a_counter_is_in_the_visit_type(self):
        row = dict(ROW, listed='DESERT BLOOM MARKET - DELI')
        rec, _ = record(row, name='DESERT BLOOM MARKET - DELI', typ='Retail Outlet')
        self.assertEqual((rec['name'], rec['inspection_type']), ('Desert Bloom Market', 'Routine (Deli)'))

    def test_a_school_kitchen_ships_tagged(self):
        row = dict(ROW, listed='DESERT SKY ELEMENTARY SCHOOL')
        rec, _ = record(row, name='DESERT SKY ELEMENTARY SCHOOL', typ='School')
        self.assertEqual((rec['facility_kind'], rec['facility_type']), ('school', 'School'))

    def test_a_blank_listed_town_is_the_pages(self):
        row = dict(ROW, town='')
        self.assertEqual(record(row, address='1234 N ABC ST COOLIDGE 85128')[0]['city'], 'Coolidge')
        self.assertEqual(record(row, address='1234 N ABC ST'), (None, 'no town'))

    def test_the_zip_is_the_pages(self):
        self.assertEqual(record(address='1234 N ABC ST CASA GRANDE 85122-4410')[0]['zip'], '85122')
        self.assertEqual(record(address='1234 N ABC ST CASA GRANDE')[0]['zip'], '')

    def test_only_routine_visits_ship(self):
        self.assertEqual(record(purpose='Follow-Up'), (None, 'a follow-up'))
        self.assertEqual(record(purpose='Complaint'), (None, 'a complaint'))
        self.assertEqual(record(purpose=''), (None, 'a visit of no stated purpose'))
        self.assertEqual(record(purpose='Routine Inspection')[1], '')

    def test_a_type_out_of_scope_ships_nothing(self):
        self.assertEqual(record(typ='Mobile Food Unit'), (None, 'type Mobile Food Unit'))

    def test_a_kitchens_only_read_ships_only_kinds(self):
        with mock.patch.dict(os.environ, {'BACKFILL_KINDS_ONLY': '1', 'BACKFILL_UNTIL_DATE': '2026-12-31'}):
            self.assertEqual(record(), (None, 'no kind (a kitchens-only read)'))

    def test_another_days_or_places_page_is_not_the_listed_visit(self):
        for kw in (dict(day='11/04/26'), dict(name='RED FOX CAFE'), dict(rating='Q')):
            with self.assertRaises(dp._PnlShape):
                record(**kw)

    def test_the_listed_name_and_the_pages_differ_only_in_punctuation(self):
        self.assertEqual(record(name='Copper Kettle Cafe, LLC')[1], '')

    def test_an_item_marked_out_must_be_written_up(self):
        with self.assertRaises(dp._PnlShape):
            record(rating='S', marks={pos(22): OUT})
        rec, _ = record(rating='S', cited=[COLD])            # written up under an item left in: it counts
        self.assertEqual(rec['risk_score'], 95)

    def test_nobodys_name_or_number_ships(self):
        rec, _ = record(rating='S', cited=[COLD], marks={pos(22): OUT},
                        comments='Spoke with Maria Lopez (manager) at 520-555-0100 about the cooler.')
        said = json.dumps(rec)
        for private in ('555-0100', 'KETTLE HOLDINGS', 'Kettle Holdings', 'XX-0000', 'Maria', 'Lopez'):
            self.assertNotIn(private, said)


# ── a run ────────────────────────────────────────────────────────────────

def _site():
    lists = {
        ('E', '2025'): [listed(900, 'COPPER KETTLE CAFE LLC', '12/30/25'),
                        listed(901, 'COPPER KETTLE CAFE LLC', '12/30/24')],
        ('E', '2026'): [listed(1004, 'COPPER KETTLE CAFE LLC', '08/04/26'),
                        listed(1001, 'COPPER KETTLE CAFE LLC', '11/03/26'),
                        listed(1002, 'DESERT SKY ELEMENTARY SCHOOL', '11/05/26', 'E', '50 W SCHOOL RD', 'MARICOPA'),
                        listed(1003, 'PINAL COUNTY JAIL', '11/06/26', 'E', '971 N JASON LOPEZ CIR', 'FLORENCE')],
        ('S', '2026'): [listed(1005, 'SAGUARO GRILL - CG', '11/10/26', 'S', '77 E MAIN ST'),
                        listed(1006, 'TACO WAGON', '11/12/26', 'S', '9 S ARIZONA BLVD', 'COOLIDGE')],
        ('N', '2026'): [listed(1007, 'MESA VERDE FOODS #12 - DELI', '11/17/26', 'N', '900 N PINAL AVE',
                               'FLORENCE')],
    }
    pages = {
        '1002.0000': dict(typ='School'),
        '1005.0000': dict(cited=[COLD, FLOOR], marks={pos(22): ('Out-Corrected', '', ''), pos(55): ('X', '', '')}),
        '1006.0000': dict(typ='Mobile Food Unit'),
        '1007.0000': dict(typ='Retail Outlet', cited=[COLD], marks={pos(22): OUT}),
    }
    return _Site(lists, pages)


class FetchTests(unittest.TestCase):

    def setUp(self):
        dp._FRESHNESS_HOLDS.pop(dp.PNL_SOURCE, None)
        dp._GROUP_STATUS.pop(dp.PNL_GROUP, None)
        self.site = _site()

    def _run(self, since='2026-11-01', limit=None, deadline=lambda: False, min_rows=1, **env):
        site = self.site
        with mock.patch.object(dp.requests, 'Session', site.session), \
                mock.patch.object(dp.requests, 'get', site.get_report), \
                mock.patch.object(dp, 'PNL_MIN_ROWS', min_rows), \
                mock.patch.object(dp, 'PNL_WORKERS', 1), \
                mock.patch.object(dp, '_past_deadline', deadline), \
                mock.patch.object(dp.time, 'sleep'), \
                mock.patch.dict(os.environ, env):
            return dp.fetch_pinal(since_date=since, limit=limit)

    def test_a_run_ships_the_routine_visits_in_its_window(self):
        out = self._run()
        self.assertEqual([(r['name'], r['inspection_date'], r['inspection_type'], r['results'], r['risk_score'])
                          for r in out],
                         [('Copper Kettle Cafe', '2026-11-03', 'Routine', 'Excellent', 100),
                          ('Desert Sky Elementary School', '2026-11-05', 'Routine', 'Excellent', 100),
                          ('Saguaro Grill', '2026-11-10', 'Routine', 'Satisfactory', 94),
                          ('Mesa Verde Foods #12', '2026-11-17', 'Routine (Deli)', 'Needs Improvement', 79)])
        self.assertEqual((out[1]['facility_kind'], out[1]['city'], out[1]['address']),
                         ('school', 'Maricopa', '50 W School Rd'))
        self.assertEqual(out[2]['violations'][0][1:],
                         ['priority', '22: 3-501.16(A)(2) Observed cut melon in the salad cooler at 47 F. PIC moved '
                                      'the melon to the walk-in. Corrected on site.'])
        self.assertEqual(out[3]['source_url'], dp.PNL_REPORT_URL + '1007.0000')
        # the jail and the visits outside the window are never opened; the truck is, and ships nothing
        self.assertEqual(sorted(self.site.opened), ['1001.0000', '1002.0000', '1005.0000', '1006.0000', '1007.0000'])
        self.assertNotIn(dp.PNL_SOURCE, dp._FRESHNESS_HOLDS)
        self.assertNotIn(dp.PNL_GROUP, dp._GROUP_STATUS)

    def test_the_window_never_starts_later_than_the_reread(self):
        now = datetime.now()
        recent = (now - timedelta(days=dp.PNL_REREAD_DAYS - 5)).strftime('%m/%d/%y')
        older = (now - timedelta(days=dp.PNL_REREAD_DAYS + 5)).strftime('%m/%d/%y')
        year = now.strftime('%Y')
        self.site = _Site({('E', year): [listed(1, 'COPPER KETTLE CAFE LLC', recent),
                                         listed(2, 'COPPER KETTLE CAFE LLC', older)]}, years=(year,))
        out = self._run(since=now.strftime('%Y-%m-%d'))
        self.assertEqual([r['source_id'] for r in out], ['pinal_1'])

    def test_no_window_starts_before_the_history_floor(self):
        out = self._run(since='2020-01-01')
        self.assertEqual(min(r['inspection_date'] for r in out), '2025-12-30')
        self.assertNotIn('901.0000', self.site.opened)

    def test_a_backfill_chunk_ends_at_its_until_date(self):
        out = self._run(since='2025-01-01', BACKFILL_UNTIL_DATE='2026-08-31')
        self.assertEqual([r['inspection_date'] for r in out], ['2025-12-30', '2026-08-04'])
        self.assertEqual(sorted(self.site.opened), ['1004.0000', '900.0000'])

    def test_a_kitchens_only_read_opens_only_the_tagged_kitchens(self):
        out = self._run(since='2025-01-01', BACKFILL_KINDS_ONLY='1', BACKFILL_UNTIL_DATE='2026-12-31')
        self.assertEqual([r['name'] for r in out], ['Desert Sky Elementary School'])
        self.assertEqual(self.site.opened, ['1002.0000'])

    def test_a_refused_search_is_blocked_and_holds_the_window(self):
        self.site.fail = {'get': [403] * 9}
        self.assertEqual(self._run(), [])
        self.assertEqual(dp._GROUP_STATUS[dp.PNL_GROUP][0], 'blocked')
        self.assertIn(dp.PNL_SOURCE, dp._FRESHNESS_HOLDS)
        self.assertEqual(self.site.opened, [])

    def test_an_unread_list_is_an_error_and_holds_the_window(self):
        self.site.fail = {('S', '2026', 1): [500] * 9}
        self.assertEqual(self._run(), [])
        self.assertEqual(dp._GROUP_STATUS[dp.PNL_GROUP][0], 'error')
        self.assertIn(dp.PNL_SOURCE, dp._FRESHNESS_HOLDS)
        self.assertEqual(self.site.opened, [])               # a partial list ships nothing

    def test_a_class_that_fails_once_costs_nothing(self):
        self.site.fail = {('S', '2026', 1): [500]}
        self.assertEqual(len(self._run()), 4)
        self.assertNotIn(dp.PNL_GROUP, dp._GROUP_STATUS)

    def test_the_deadline_cuts_the_list_and_nothing_ships(self):
        self.assertEqual(self._run(deadline=lambda: True), [])
        self.assertEqual(dp._GROUP_STATUS[dp.PNL_GROUP][0], 'skipped')
        self.assertIn(dp.PNL_SOURCE, dp._FRESHNESS_HOLDS)

    def test_the_deadline_cuts_the_pages_and_the_read_ones_ship(self):
        calls = iter([False] * 9 + [True] * 99)       # the listing's eight checks and the first page's
        out = self._run(deadline=lambda: next(calls))
        self.assertEqual(len(out), 1)
        self.assertEqual(dp._GROUP_STATUS[dp.PNL_GROUP][0], 'skipped')
        self.assertIn(dp.PNL_SOURCE, dp._FRESHNESS_HOLDS)

    def test_a_short_list_raises(self):
        with self.assertRaises(RuntimeError):
            self._run(min_rows=50)
        self.assertEqual(self.site.opened, [])

    def test_a_refused_report_page_blocks_the_rest(self):
        self.site.fail = {'1002.0000': [403] * 9}
        out = self._run()
        self.assertEqual([r['source_id'] for r in out], ['pinal_1001'])
        self.assertEqual(dp._GROUP_STATUS[dp.PNL_GROUP][0], 'blocked')
        self.assertEqual(self.site.opened, ['1001.0000', '1002.0000'])       # the others are not tried
        self.assertIn(dp.PNL_SOURCE, dp._FRESHNESS_HOLDS)

    def test_an_unread_report_page_holds_and_the_others_ship(self):
        self.site.fail = {'1005.0000': [500] * 9}
        out = self._run()
        self.assertEqual([r['source_id'] for r in out], ['pinal_1001', 'pinal_1002', 'pinal_1007'])
        self.assertEqual(dp._GROUP_STATUS[dp.PNL_GROUP][0], 'error')
        self.assertIn(dp.PNL_SOURCE, dp._FRESHNESS_HOLDS)

    def test_a_page_that_is_not_the_form_is_counted_and_never_held(self):
        self.site.pages['1005.0000'] = dict(name='RED FOX CAFE')
        self.site.pages['1007.0000'] = dict(typ='Retail Outlet', marks={pos(22): OUT})
        out = self._run()
        self.assertEqual([r['source_id'] for r in out], ['pinal_1001', 'pinal_1002'])
        self.assertNotIn(dp.PNL_SOURCE, dp._FRESHNESS_HOLDS)
        self.assertNotIn(dp.PNL_GROUP, dp._GROUP_STATUS)

    def test_many_pages_that_do_not_read_raise(self):
        for ident in ('1001.0000', '1002.0000', '1005.0000'):
            self.site.pages[ident] = dict(suffixes=dp.PNL_GRID_SUFFIXES[:-1])
        with mock.patch.object(dp, 'PNL_UNREAD_ERROR_MIN', 3), self.assertRaises(RuntimeError):
            self._run()
        self.setUp()
        self.site.fail = {ident: [500] * 9 for ident in ('1001.0000', '1002.0000', '1005.0000')}
        with mock.patch.object(dp, 'PNL_UNREAD_ERROR_MIN', 3), self.assertRaises(RuntimeError):
            self._run()

    def test_a_test_run_reads_two_pages_a_class_and_a_sample(self):
        self.site = _Site({('E', '2026'): many(45), ('S', '2026'): many(12, 500, rating='S')})
        with mock.patch.object(dp, 'PNL_TEST_VISITS', 4):
            out = self._run(since=None, limit=3, min_rows=10 ** 6)
        self.assertEqual(len(out), 3)
        self.assertEqual(len(self.site.opened), 4)
        self.assertNotIn(('E', '2026', 3), self.site.posts)
        self.assertIn(('E', '2026', 2), self.site.posts)

    def test_an_inspection_ships_once(self):
        self.site.lists[('E', '2025')].append(self.site.lists[('E', '2026')][1])
        out = self._run()
        self.assertEqual([r['source_id'] for r in out].count('pinal_1001'), 1)
        self.assertEqual(self.site.opened.count('1001.0000'), 1)


class RegistrationTests(unittest.TestCase):

    def test_the_source_is_tier_fixed_for_the_reader(self):
        self.assertIn(dp.PNL_SOURCE, jev_reader.SOURCE_TIER_SOURCES)
        self.assertEqual(jev_reader.tier_policy(dp.PNL_SOURCE), 'fixed')

    def test_on_the_sunday_list(self):
        path = os.path.join(os.path.dirname(__file__), '..', '.github', 'workflows', 'refresh-data.yml')
        with open(path) as f:
            wf = f.read()
        self.assertIn('pinal', re.search(r'SUNDAY="([^"]*)"', wf).group(1).split())

    def test_the_slugs_run_the_fetcher(self):
        with open(dp.__file__) as f:
            self.assertIn("(('pinal', 'pinalcounty'), PNL_GROUP, fetch_pinal)", f.read())

    def test_the_ratings_caps_are_the_settled_ones(self):
        self.assertEqual(dp.PNL_RATING_CAPS, {'N': dp.VERDICT_CONDITIONAL_RISK_CAP, 'U': dp.VERDICT_FAIL_RISK_CAP})
        self.assertEqual(set(dp.PNL_RATINGS), {'E', 'S', 'N', 'U'})

    def test_a_record_links_its_own_report(self):
        self.assertTrue(dp.PNL_REPORT_URL.startswith('https://app1.pinal.gov/'))
        self.assertTrue(record()[0]['source_url'].endswith('FoodInspection-Details.aspx?id=1663481.0000'))


if __name__ == '__main__':
    unittest.main()
