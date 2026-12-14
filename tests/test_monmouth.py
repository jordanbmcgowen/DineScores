"""Monmouth County NJ (the county Health Department's town-by-town list and
its report PDFs, New Jersey's form F-35 filled in as a PDF form): the form
reader, the scoring, the words, the names, the list and the crawl.

No network. Every report is a PDF form built here with the field names the
reader expects, and every page is markup built here in the site's layout.
Every place, address, establishment id and sentence below is made up.
"""
import html
import os
import re
import sys
import unittest
from datetime import datetime, timezone
from email.utils import formatdate, parsedate_to_datetime
from unittest import mock

ROOT = os.path.join(os.path.dirname(__file__), '..')
sys.path.insert(0, ROOT)
sys.path.insert(0, os.path.join(ROOT, 'scripts'))

import dinescores_pipeline as dp  # noqa: E402
import jev_reader  # noqa: E402
import source_qa  # noqa: E402


# --- a report PDF form ------------------------------------------------------

def _esc(text):
    return text.replace('\\', '\\\\').replace('(', '\\(').replace(')', '\\)')


def form_pdf(fields, hidden=(), pages=1):
    """A PDF whose AcroForm holds `fields` ({'name', 'value', 'type', 'on',
    'rect', 'page'}), each a widget on its page, plus `hidden` fields that no
    page shows (the county's form keeps the owner's details that way)."""
    objs = [None, None]
    page_nums = []
    for _ in range(pages):
        objs.append(None)
        page_nums.append(len(objs))
    annots = {p: [] for p in page_nums}
    for f in list(fields) + [dict(h, hidden=True) for h in hidden]:
        page = page_nums[f.get('page', 0)]
        parts = [b'/Type /Annot /Subtype /Widget', b'/FT /' + f.get('type', 'Tx').encode(),
                 b'/T (' + _esc(f['name']).encode('latin-1') + b')']
        if f.get('type') == 'Btn':
            state = b'/Yes' if f.get('on') else b'/Off'
            parts += [b'/V ' + state, b'/AS ' + state]
        elif f.get('value') is not None:
            parts.append(b'/V (' + _esc(f['value']).encode('cp1252').replace(b'\n', b'\\n') + b')')
        x0, y0, x1, y1 = f.get('rect', (0, 0, 10, 10))
        parts.append(b'/Rect [%g %g %g %g]' % (x0, y0, x1, y1))
        parts.append(b'/P %d 0 R' % page)
        objs.append(b'<< ' + b' '.join(parts) + b' >>')
        if not f.get('hidden'):
            annots[page].append(len(objs))
    all_fields = b' '.join(b'%d 0 R' % n for n in range(len(page_nums) + 3, len(objs) + 1))
    objs[0] = b'<< /Type /Catalog /Pages 2 0 R /AcroForm << /Fields [' + all_fields + b'] >> >>'
    objs[1] = b'<< /Type /Pages /Count %d /Kids [%s] >>' % (
        len(page_nums), b' '.join(b'%d 0 R' % p for p in page_nums))
    for p in page_nums:
        objs[p - 1] = b'<< /Type /Page /Parent 2 0 R /MediaBox [0 0 612 792] /Annots [%s] >>' % (
            b' '.join(b'%d 0 R' % n for n in annots[p]))
    out, offsets = bytearray(b'%PDF-1.6\n'), []
    for n, obj in enumerate(objs, 1):
        offsets.append(len(out))
        out += b'%d 0 obj\n' % n + obj + b'\nendobj\n'
    xref = len(out)
    out += b'xref\n0 %d\n0000000000 65535 f \n' % (len(objs) + 1)
    for off in offsets:
        out += b'%010d 00000 n \n' % off
    out += b'trailer\n<< /Size %d /Root 1 0 R >>\nstartxref\n%d\n%%%%EOF\n' % (len(objs) + 1, xref)
    return bytes(out)


def grid(date='4/2/2026', activity='Initial', evaluation='Satisfactory', zip_code='07701',
         out=(), cos=(), rows=(), extra=(), hidden=()):
    """Form F-35 with its 52-item grid: risk factor items (1-24) have IN /
    OUT / ... / COS boxes, the others OUT and COS; `rows` are the written-up
    lines (item, citation, words)."""
    fields = [{'name': 'Date', 'value': date, 'rect': (400, 700, 480, 712)},
              {'name': 'Activity Type', 'value': activity, 'rect': (100, 700, 200, 712)},
              {'name': 'Evaluation', 'value': evaluation, 'type': 'Ch', 'rect': (210, 700, 380, 712)},
              {'name': 'Zip Code', 'value': zip_code, 'rect': (500, 700, 560, 712)}]
    for item in range(1, 53):
        risk = item <= 24
        for box in range(1, (5 if risk else 2) + 1):
            on = ((item in out and box == (2 if risk else 1))
                  or (item in cos and box == (5 if risk else 2))
                  or (risk and item not in out and box == 1))
            fields.append({'name': f'Check Box {item}.{box}', 'type': 'Btn', 'on': on,
                           'rect': (20 + box * 12, 690 - item * 8, 28 + box * 12, 696 - item * 8)})
    y = 250
    for n, (item, cite, words) in enumerate(rows):
        for col, (value, rect) in enumerate(((item, (30, y, 70, y + 12)), (cite, (72, y, 130, y + 12)),
                                            (words, (135, y, 580, y + 12)))):
            if value:
                fields.append({'name': f'Text20.{n}.{col}', 'value': value, 'rect': rect, 'page': 0})
        y -= 14
    return form_pdf(fields + list(extra), hidden=hidden)


SAMPLE_ROWS = [('14', '4.6(c)', 'Slicer blade has dried food debris on it.'),
               ('32', '', ''),
               ('47', '5.4', ''),
               ('', 'Notes', ''),
               ('', '', 'All refrigeration units at 41F or below.')]


def sample(**kw):
    kw.setdefault('out', (14, 32, 47))
    kw.setdefault('cos', (14,))
    kw.setdefault('rows', SAMPLE_ROWS)
    return grid(**kw)


def short_form():
    """The one-page form some inspectors use: a rating dropdown and rows of
    citation and remark, no grid."""
    return form_pdf([
        {'name': 'Date', 'value': 'April 2nd 2026', 'rect': (400, 700, 480, 712)},
        {'name': 'Dropdown2', 'value': 'Conditionally Satisfactory', 'type': 'Ch', 'rect': (210, 700, 380, 712)},
        {'name': 'NJAC 824Row1', 'value': '3.5(f)', 'rect': (30, 500, 75, 512)},
        {'name': 'REMARKS R  Repeat violation from previous inspectionRow1',
         'value': 'Sliced tomatoes at 48F on the sandwich line.', 'rect': (80, 500, 580, 512)},
        {'name': 'NJAC 824Row2', 'value': '6.2k', 'rect': (30, 486, 75, 498)},
        {'name': 'REMARKS R  Repeat violation from previous inspectionRow2',
         'value': 'Fresh mouse droppings on the floor under the dry storage shelves.',
         'rect': (80, 486, 580, 498)}])


def narrative_form():
    return form_pdf([
        {'name': 'Date', 'value': '4/6/26', 'rect': (400, 700, 480, 712)},
        {'name': 'Item NoRow1', 'value': '7', 'rect': (30, 500, 70, 512)},
        {'name': 'RemarksRow1', 'value': 'No soap at the hand sink in the kitchen.', 'rect': (80, 500, 580, 512)},
        {'name': 'RemarksRow2', 'value': 'Pre-operational inspection. Approved to open.',
         'rect': (80, 486, 580, 498)}])


class FormFields(unittest.TestCase):

    def test_only_the_fields_a_page_shows_are_read(self):
        pdf = sample(hidden=[{'name': 'Owner Name', 'value': 'Made Up Person'}])
        fields = dp._pdf_form_fields(pdf)
        names = [f['name'] for f in fields]
        self.assertEqual(len(fields), 188)
        self.assertNotIn('Owner Name', names)
        self.assertNotIn('Made Up Person', [f.get('value') for f in fields])
        self.assertEqual(next(f['value'] for f in fields if f['name'] == 'Text20.0.2'),
                         'Slicer blade has dried food debris on it.')

    def test_the_audit_reads_the_values_a_page_shows(self):
        pdf = sample(hidden=[{'name': 'Owner Name', 'value': 'Made Up Person'}])
        text = source_qa.pdf_text(pdf, dp)
        self.assertIn('Slicer blade has dried food debris on it.', text)
        self.assertIn('All refrigeration units at 41F or below.', text)
        self.assertNotIn('Made Up Person', text)
        self.assertEqual(source_qa.pdf_text(b'%PDF-1.4 nothing', dp), '')

    def test_the_audit_counts_the_certificate_line_as_the_sites_wording(self):
        self.assertTrue(source_qa.OWN_WORDING_RE.search(dp.MONM_CERT_LINE))


class ReportReader(unittest.TestCase):

    def test_the_grid_form(self):
        report, why = dp._monm_report(sample())
        self.assertEqual(why, '')
        self.assertEqual(report['family'], 'grid')
        self.assertEqual((report['date'], report['activity'], report['evaluation'], report['zip']),
                         ('2026-04-02', 'initial', 'Satisfactory', '07701'))
        self.assertEqual(report['out'], {14, 32, 47})
        self.assertEqual(report['cos'], {14})
        self.assertEqual(report['rows'], SAMPLE_ROWS)

    def test_the_short_form(self):
        report, why = dp._monm_report(short_form())
        self.assertEqual(why, '')
        self.assertEqual((report['family'], report['date'], report['activity'], report['evaluation'], report['zip']),
                         ('short', '2026-04-02', '', 'Conditionally Satisfactory', ''))
        self.assertEqual(report['out'], set())
        self.assertEqual(report['rows'], [('', '3.5(f)', 'Sliced tomatoes at 48F on the sandwich line.'),
                                          ('', '6.2k', 'Fresh mouse droppings on the floor under the dry '
                                                       'storage shelves.')])

    def test_the_narrative_form_and_a_pre_opening_visit(self):
        report, why = dp._monm_report(narrative_form())
        self.assertEqual(why, '')
        self.assertEqual((report['family'], report['date'], report['activity']), ('narrative', '2026-04-06', 'preop'))
        self.assertEqual(report['rows'], [('7', '', 'No soap at the hand sink in the kitchen.'),
                                          ('', '', 'Pre-operational inspection. Approved to open.')])

    def test_what_is_not_read(self):
        self.assertEqual(dp._monm_report(form_pdf([{'name': 'FACILITY', 'value': 'Made Up Swim Club',
                                                    'rect': (1, 1, 9, 9)}])), (None, dp.MONM_POOL_WHY))
        self.assertEqual(dp._monm_report(grid(rows=[('', '', 'Swimming pool inspection per N.J.A.C. 8:26.')])),
                         (None, dp.MONM_POOL_WHY))
        self.assertEqual(dp._monm_report(form_pdf([])), (None, dp.MONM_SCAN_WHY))
        self.assertEqual(dp._monm_report(b'<html>nope</html>'), (None, dp.MONM_SCAN_WHY))
        self.assertEqual(dp._monm_report(form_pdf([{'name': 'Something', 'value': 'x', 'rect': (1, 1, 9, 9)}])),
                         (None, 'a form the reader does not know'))

    def test_dates(self):
        for text, day in (('4/2/2026', '2026-04-02'), ('04-02-26', '2026-04-02'),
                          ('April 2nd 2026', '2026-04-02'), ('', ''), ('next week', '')):
            self.assertEqual(dp._monm_date(text), day, text)


class Grading(unittest.TestCase):

    def test_each_item_marked_or_written_up_counts_once(self):
        report, _ = dp._monm_report(sample())
        violations, counts, score = dp._monm_grade(report)
        self.assertEqual(violations, [
            ['unclassified', 'priority', 'Slicer blade has dried food debris on it. Corrected on site.'],
            ['pest_control', 'core', 'Insects, rodents, and animals not present'],
            ['water_sewage', 'priority', 'Wastewater properly disposed'],
            ['note', 'note-on-cited', 'All refrigeration units at 41F or below.']])
        self.assertEqual(tuple(counts), (2, 0, 1))
        self.assertEqual(score, 89)

    def test_the_short_forms_citations_give_the_items(self):
        report, _ = dp._monm_report(short_form())
        violations, counts, score = dp._monm_grade(report)
        self.assertEqual(violations, [
            ['unclassified', 'priority', 'Sliced tomatoes at 48F on the sandwich line.'],
            ['pest_control', 'core', 'Fresh mouse droppings on the floor under the dry storage shelves.']])
        self.assertEqual((tuple(counts), score), ((1, 0, 1), 94))

    def test_a_clean_grid_scores_100(self):
        report, _ = dp._monm_report(grid())
        violations, counts, score = dp._monm_grade(report)
        self.assertEqual((violations, tuple(counts), score), ([], (0, 0, 0), 100))


class Words(unittest.TestCase):

    def test_the_inspectors_words(self):
        cases = [
            # a sentence that says no pest was seen never reaches the pest rule
            ('No evidence of insect or rodent activity observed.', 'No evidence of pest activity observed.'),
            ('No rodent or insect activity observed at the time of inspection.',
             'No pest activity observed at the time of inspection.'),
            ('No evidnce of rodents or insects.', 'No evidnce of pests.'),
            ('Rodents were not observed during this inspection.', 'Pests were not observed during this inspection.'),
            # a way in is not a pest seen
            ('Rear door has a gap at the bottom that could allow insect or rodent entry.',
             'Rear door has a gap at the bottom that could allow pest entry.'),
            ('Keep rear door closed to prevent the entry of rodents and insects.',
             'Keep rear door closed to prevent the entry of pests.'),
            # what was seen stays as written
            ('Mouse droppings observed along the wall near the rear door gap, allowing rodent entry.',
             'Mouse droppings observed along the wall near the rear door gap, allowing rodent entry.'),
            ('Fresh mouse droppings observed under the dish machine.',
             'Fresh mouse droppings observed under the dish machine.'),
            ('Hood suppression certificate expired 2/2026.', 'Hood suppression certificate expired 2/2026.'),
            ('Temperatures taken with a calibrated thermocouple.',
             'Temperatures taken with a calibrated thermocouple.'),
            ('Kitchen:', 'Kitchen:'),
            # a manager's certificate is one line, never the holder's name
            ('ServSafe certificate expired 3/2025.', dp.MONM_CERT_LINE),
            ('No certified food protection manager on site at the time of inspection.', dp.MONM_CERT_LINE),
            # contacts and the inspector's name
            ('Send photos of the repair to inspector.sample@example.org when complete.',
             'Send photos of the repair to [email] when complete.'),
            ('Inspector Jordan Example conducted the inspection.', 'Inspector conducted the inspection.'),
            # marks
            ('Sanitizer bucket at 0 ppm, COS', 'Sanitizer bucket at 0 ppm. Corrected on site.'),
            ('COS - Raw chicken stored over lettuce in walk-in.',
             'Raw chicken stored over lettuce in walk-in. Corrected on site.'),
            ('R - No test strips for the sanitizer.', 'No test strips for the sanitizer. Repeat violation.'),
            ('No test strips for the sanitizer (R)', 'No test strips for the sanitizer. Repeat violation.'),
            ('WALK-IN COOLER DOOR GASKET TORN. REPLACE GASKET.', 'Walk-in cooler door gasket torn. Replace gasket.'),
        ]
        for text, want in cases:
            self.assertEqual(dp._monm_words(text)[0], want, text)
        self.assertTrue(dp._monm_words('Sanitizer bucket at 0 ppm, COS')[1])
        self.assertFalse(dp._monm_words('R - No test strips for the sanitizer.')[1])

    def test_what_never_ships(self):
        for text, why in (('Pat Example ServSafe exp 4/12/2027', 'dropped'),
                          ('Pat Example expires 5/1/2028', 'dropped'),
                          ('Sam Sample - Exp. 06/30/2027', 'dropped'),
                          ('Jordan Example, REHS', 'dropped'),
                          ('Owner: Pat Example, phone: 732-555-0142', 'dropped'),
                          ('Satisfactory placard issued.', 'boiler'),
                          ('All violations shall be corrected immediately.', 'boiler'),
                          ('See page 2.', 'boiler'),
                          ('"Food employees shall wash their hands as specified under 2.3(b)."', 'rule')):
            self.assertEqual(dp._monm_words(text), ('', False, why), text)


class Names(unittest.TestCase):

    def test_names(self):
        cases = [
            (('SUNRISE DINER LLC', '12 MAIN ST'), ('Sunrise Diner', '', '')),
            (('Harbor Light Cafe (seasonal)', '4 Ocean Ave'), ('Harbor Light Cafe (seasonal)', '', '')),
            (('Shore Liquors & Deli', '3 Broad St'), ('Shore Liquors & Deli', '', '')),
            (('Seaside Inn Hotel', '7 Beach Rd'), ('Seaside Inn Hotel', '', '')),
        ]
        for args, want in cases:
            self.assertEqual(dp._monm_name(*args), want, args)

    def test_kinds(self):
        for raw, kind in (('Maple Elementary School', 'school'), ('Township High School (Mid)', 'school'),
                          ('Pine Rehab Center', 'care'), ('Grace Church Preschool', 'childcare')):
            name, got, why = dp._monm_name(raw, '9 School Rd')
            self.assertEqual((got, why), (kind, ''), raw)

    def test_left_out(self):
        for raw, address, why in (
                ('Lakeside Day Camp', '1 Camp Rd', 'not a restaurant by name'),
                ('Shore Liquors', '3 Broad St', 'not a restaurant by name'),
                ('First Aid Squad', '2 Elm St', 'not a restaurant by name'),
                ('Corner Pharmacy', '11 Oak St', 'not a restaurant by name'),
                ('Grace Church', '5 Hill Rd', 'not a restaurant by name'),
                ('Snack Stand at Field 3', '6 Park Rd', 'not a restaurant by name'),
                ('Tasty Truck', 'Mobile Vendor', 'no street address (a stand, a mobile vendor or a P.O. box)'),
                ('Blue Wave Grill', 'PO Box 12', 'no street address (a stand, a mobile vendor or a P.O. box)'),
                ('Bay Catering', '5 Bay Ave', 'catering only'),
                ('Reel Cinema', '2 Film St', 'a gym, cinema or theatre'),
                ('', '1 A St', 'no name')):
            self.assertEqual(dp._monm_name(raw, address)[2], why, raw)

    def test_zip(self):
        for town, typed, want in (('Red Bank', '', '07701'), ('Red Bank', '07701', '07701'),
                                  ('Red Bank', '07702', '07701'), ('Howell Township', '07727', '07727'),
                                  ('Howell Township', '08527', '07731'), ('Middletown Township', '07748', '07748'),
                                  ('Middletown Township', '', '')):
            self.assertEqual(dp._monm_zip(town, typed), want, (town, typed))


# --- the town-by-town list ----------------------------------------------------

def search_page(towns):
    opts = ''.join(f'<option value="{v}">{html.escape(label)}</option>' for v, label, _rows in towns)
    return ('<html><body><form method="post" action="./RestaurantInspection.aspx">'
            '<input type="hidden" name="__VIEWSTATE" id="__VIEWSTATE" value="dGVzdA==" />'
            '<input type="hidden" name="__VIEWSTATEGENERATOR" id="__VIEWSTATEGENERATOR" value="ABC123" />'
            '<input type="hidden" name="__EVENTVALIDATION" id="__EVENTVALIDATION" value="ZXY=" />'
            '<input name="ctl00$ContentPlaceHolder1$RestaurantGrid1$EstablishmentName" type="text" '
            'id="EstablishmentName" class="form-control" />'
            '<select name="ctl00$ContentPlaceHolder1$RestaurantGrid1$MunicipalityID" id="MunicipalityID" '
            'class="form-control"><option value="">-- Select --</option>' + opts + '</select></form></body></html>')


def list_page(town, rows):
    """A town's result page: rows of (name, address, rating, M/D/YYYY, id)."""
    if not rows:
        return search_page([]) + '<p>No results found.</p>'
    parts = [search_page([]), "<table class=\"table\"><tr><td colspan='4' bgcolor='#DADADA'>"
                              f"<strong>{html.escape(town)}</strong></td></tr>"]
    for name, address, rating, day, rid in rows:
        parts.append(
            f"<tr><td>&nbsp;</td><td width='247'><strong>{html.escape(name)}</strong></td>"
            f"<td width='255' colspan='2' nowrap>{html.escape(address)}</td></tr>\n"
            f"<tr><td>&nbsp;</td><td width='247'>{rating}</td><td width='255' colspan='2' nowrap>{day}</td></tr>\n"
            f"<tr><td width='28' class='InspBottomLine'>&nbsp;</td><td colspan='3' class='InspBottomLine'>"
            f'<a href="SansReports/{rid}/report.pdf">View Inspection Report</a></td></tr>')
    return ''.join(parts) + '</table>'


class ListPage(unittest.TestCase):

    def test_rows(self):
        town, rows = dp._monm_list_page(list_page('Red Bank', [
            ('SUNRISE DINER LLC', '12 MAIN ST', 'Satisfactory', '12/1/2026', '101'),
            ('Harbor Light Cafe', '4 OCEAN AVE', 'Incomplete', '', '102'),
            ('Cedar Bagels', '9 BROAD ST', 'Conditionally Satisfactory', '11/20/2026', '103')]))
        self.assertEqual(town, 'Red Bank')
        self.assertEqual([(r['name'], r['address'], r['rating'], r['rating_word'], r['date'], r['rid']) for r in rows],
                         [('SUNRISE DINER LLC', '12 MAIN ST', 'Satisfactory', 'Satisfactory', '2026-12-01', '101'),
                          ('Harbor Light Cafe', '4 OCEAN AVE', '', 'Incomplete', '', '102'),
                          ('Cedar Bagels', '9 BROAD ST', 'Conditionally Satisfactory',
                           'Conditionally Satisfactory', '2026-11-20', '103')])

    def test_a_town_another_department_inspects(self):
        self.assertEqual(dp._monm_list_page(list_page('Long Branch', [])), ('', []))

    def test_a_layout_change_never_reads_as_a_short_list(self):
        with self.assertRaises(ValueError):
            dp._monm_list_page('<html>a new layout</html>')
        page = list_page('Red Bank', [('Sunrise Diner', '12 MAIN ST', 'Satisfactory', '12/1/2026', '101')])
        with self.assertRaises(ValueError):
            dp._monm_list_page(page + '<a href="SansReports/102/report.pdf">View Inspection Report</a>')
        with self.assertRaises(ValueError):
            dp._monm_list_page(page.replace("bgcolor='#DADADA'", "bgcolor='#FFFFFF'"))


# --- what a listed visit and its file stand for -------------------------------

def _rep(date, activity='initial', evaluation='Satisfactory'):
    return {'date': date, 'activity': activity, 'evaluation': evaluation}


TODAY = '2026-12-14'


def _plan(listed, rating, status, report, why, modified):
    return [(p['detail'], p['date'], p['when'], p['evaluation'], p['link'])
            for p in dp._monm_plan(listed, rating, status, report, why, modified, TODAY)]


class Plans(unittest.TestCase):

    def test_the_listed_visits_report(self):
        self.assertEqual(_plan('2026-12-01', 'Satisfactory', 'fresh', _rep('2026-11-30'), '', '2026-12-02'),
                         [(True, '2026-12-01', '2026-12-01', 'Satisfactory', 'pdf')])
        # the worse of the list's rating and the report's
        self.assertEqual(_plan('2026-12-01', 'Conditionally Satisfactory', 'fresh', _rep('2026-11-30'), '',
                               '2026-12-02'),
                         [(True, '2026-12-01', '2026-12-01', 'Conditionally Satisfactory', 'pdf')])

    def test_a_scan_ships_the_rating(self):
        # written for the visit: at once, linked to the file
        self.assertEqual(_plan('2026-12-10', 'Satisfactory', 'fresh', None, dp.MONM_SCAN_WHY, '2026-12-10'),
                         [(False, '2026-12-10', '2026-12-10', 'Satisfactory', 'pdf')])
        # an older file: the visit waits for its report, then ships on its rating
        self.assertEqual(_plan('2026-12-10', 'Satisfactory', 'fresh', None, dp.MONM_SCAN_WHY, '2026-06-01'), [])
        self.assertEqual(_plan('2026-11-20', 'Satisfactory', 'fresh', None, dp.MONM_SCAN_WHY, '2026-06-01'),
                         [(False, '2026-11-20', '2026-11-20', 'Satisfactory', 'search')])
        self.assertEqual(_plan('2026-11-20', 'Satisfactory', 'unchanged', None, '', ''),
                         [(False, '2026-11-20', '2026-11-20', 'Satisfactory', 'search')])
        self.assertEqual(_plan('2026-12-10', 'Satisfactory', 'missing', None, '', ''), [])
        # no rating on the list: nothing to ship
        self.assertEqual(_plan('2026-11-20', '', 'fresh', None, dp.MONM_SCAN_WHY, '2026-11-21'), [])

    def test_an_earlier_report(self):
        # in a file written before the listed day: an earlier visit, and the listed one on its rating
        self.assertEqual(_plan('2026-11-20', 'Satisfactory', 'fresh', _rep('2026-08-01'), '', '2026-08-03'),
                         [(True, '2026-08-01', '2026-08-01', 'Satisfactory', 'pdf'),
                          (False, '2026-11-20', '2026-11-20', 'Satisfactory', 'search')])
        # in a file written after it: the list's day is the filing day
        self.assertEqual(_plan('2026-11-20', 'Satisfactory', 'fresh', _rep('2026-10-01'), '', '2026-11-21'),
                         [(True, '2026-10-01', '2026-11-20', 'Satisfactory', 'pdf')])

    def test_a_later_reinspection(self):
        for day in ('2026-11-25', '2026-11-23'):
            self.assertEqual(_plan('2026-11-20', 'Unsatisfactory', 'fresh',
                                   _rep(day, 'reinspection', 'Satisfactory'), '', '2026-11-26'),
                             [(True, day, day, 'Satisfactory', 'pdf'),
                              (False, '2026-11-20', '2026-11-20', 'Unsatisfactory', 'search')])

    def test_what_ships_nothing(self):
        self.assertEqual(_plan('2026-11-20', 'Satisfactory', 'fresh', None, dp.MONM_POOL_WHY, '2026-11-20'), [])
        self.assertEqual(_plan('2026-11-20', 'Satisfactory', 'fresh', _rep('2026-11-20', 'preop'), '',
                               '2026-11-21'), [])

    def test_a_date_that_cannot_be_right_counts_as_none(self):
        for report in (_rep(''), _rep('2027-01-05')):
            self.assertEqual(_plan('2026-11-20', 'Satisfactory', 'fresh', report, '', '2026-11-21'),
                             [(True, '2026-11-20', '2026-11-20', 'Satisfactory', 'pdf')])


class Records(unittest.TestCase):
    ROW = {'town': 'Red Bank', 'name': 'SUNRISE DINER LLC', 'address': '12 MAIN ST', 'rating': 'Satisfactory',
           'rating_word': 'Satisfactory', 'date': '2026-12-01', 'rid': '101'}

    def test_a_graded_report(self):
        report, _ = dp._monm_report(sample(zip_code='07702'))
        plan = {'detail': True, 'date': '2026-12-01', 'when': '2026-12-01', 'evaluation': 'Satisfactory',
                'link': 'pdf'}
        rec = dp._monm_record(self.ROW, 'Sunrise Diner', '', plan, report)
        self.assertEqual((rec['name'], rec['address'], rec['city'], rec['state'], rec['zip']),
                         ('Sunrise Diner', '12 Main St', 'Red Bank', 'NJ', '07701'))
        self.assertEqual((rec['risk_score'], rec['priority_violations'], rec['priority_foundation_violations'],
                          rec['core_violations'], rec['total_violations']), (89, 2, 0, 1, 3))
        self.assertEqual((rec['inspection_type'], rec['results'], rec['original_score']),
                         ('Initial Inspection', 'Satisfactory', None))
        self.assertEqual(rec['source_url'], dp.MONM_REPORT_URL.format('101'))
        self.assertEqual(rec['source_id'], 'monm_20261201_101')
        self.assertNotIn('facility_kind', rec)
        # the county's rating caps the lines
        rec = dp._monm_record(self.ROW, 'Sunrise Diner', '', dict(plan, evaluation='Unsatisfactory'), report)
        self.assertEqual(rec['risk_score'], dp.VERDICT_FAIL_RISK_CAP)
        rec = dp._monm_record(self.ROW, 'Sunrise Diner', '', dict(plan, evaluation='Conditionally Satisfactory'),
                              report)
        self.assertEqual(rec['risk_score'], dp.VERDICT_CONDITIONAL_RISK_CAP)

    def test_a_visit_shipped_on_its_rating(self):
        plan = {'detail': False, 'date': '2026-11-20', 'when': '2026-11-20',
                'evaluation': 'Conditionally Satisfactory', 'link': 'search'}
        rec = dp._monm_record(self.ROW, 'Sunrise Diner', 'school', plan, None)
        self.assertEqual((rec['risk_score'], rec['violations'], rec['total_violations']), (75, [], 0))
        self.assertEqual((rec['inspection_type'], rec['results']), ('Inspection', 'Conditionally Satisfactory'))
        self.assertEqual((rec['source_url'], rec['zip'], rec['facility_kind']), (dp.MONM_SEARCH_URL, '07701', 'school'))
        self.assertEqual(dp.MONM_VERDICT_SCORE['Satisfactory'], 95)
        self.assertEqual(dp.MONM_VERDICT_SCORE['Unsatisfactory'], dp.VERDICT_FAIL_RISK_CAP)


# --- the crawl -----------------------------------------------------------------

class _Response:
    def __init__(self, status=200, text='', headers=None, content=None):
        self.status_code = status
        self.text = text
        self.headers = headers or {}
        self.content = content if content is not None else text.encode('latin-1', 'replace')


class _County:
    """The county's site: towns [(value, label, rows)], rows of (name,
    address, rating, M/D/YYYY, id), and files {id: (PDF, last written)}."""

    def __init__(self, towns, files):
        self.towns = towns
        self.files = files
        self.posts = []
        self.asked = []
        self.block_search = False
        self.block_reports = False
        self.broken_town = None
        self.fail_reports = set()

    def session_class(site):
        class _Session:
            def __init__(self):
                self.headers = {}

            def get(self, url, timeout=None):
                if site.block_search:
                    return _Response(403, 'Forbidden')
                return _Response(200, search_page(site.towns))

            def post(self, url, data=None, timeout=None):
                site.posts.append(dict(data))
                value = data[dp.MONM_FIELD + 'MunicipalityID']
                label, rows = next((t[1], t[2]) for t in site.towns if t[0] == value)
                if value == site.broken_town:
                    return _Response(200, '<html>a new layout</html>')
                return _Response(200, list_page(label, rows))
        return _Session

    def get(site, url, timeout=None, headers=None):
        rid = re.search(r'SansReports/(\d+)/report\.pdf', url).group(1)
        site.asked.append(rid)
        if site.block_reports:
            return _Response(403, 'Forbidden')
        if rid in site.fail_reports:
            return _Response(500, 'Server Error')
        if rid not in site.files:
            return _Response(404, 'Not Found')
        body, written = site.files[rid]
        since = (headers or {}).get('If-Modified-Since')
        if since and parsedate_to_datetime(since).date().isoformat() > written:
            return _Response(304)
        noon = datetime.strptime(written, '%Y-%m-%d').replace(hour=17, tzinfo=timezone.utc)
        return _Response(200, content=body, headers={'Last-Modified': formatdate(noon.timestamp(), usegmt=True)})


NOW = datetime(2026, 12, 14, 17, 0, tzinfo=timezone.utc).timestamp()


def _county():
    red_bank = [('SUNRISE DINER LLC', '12 MAIN ST', 'Satisfactory', '12/1/2026', '101'),
                ('Harbor Light Cafe', '4 OCEAN AVE', 'Conditionally Satisfactory', '11/20/2026', '102'),
                ('Maple Elementary School', '9 SCHOOL RD', 'Satisfactory', '11/25/2026', '103'),
                ('Shore Liquors', '3 BROAD ST', 'Satisfactory', '11/26/2026', '104')]
    howell = [('Tasty Truck', 'Mobile Vendor', 'Satisfactory', '11/27/2026', '201'),
              ('Blue Wave Grill', '5 ROUTE 9', 'Incomplete', '', '202'),
              # a pool's report filed under its snack bar's name
              ('Pine Grill', '8 LAKE RD', 'Satisfactory', '11/28/2026', '203'),
              ('Cedar Bagels', '9 BROAD ST', 'Satisfactory', '12/10/2026', '204'),
              # the county prints some rows twice, once not rated
              ('Cedar Bagels', '9 BROAD ST', 'Incomplete', '', '204')]
    files = {
        '101': (sample(date='11/30/2026'), '2026-12-02'),
        '102': (form_pdf([]), '2026-06-01'),
        '103': (grid(date='11/25/2026'), '2026-11-26'),
        '203': (form_pdf([{'name': 'FACILITY', 'value': 'Made Up Swim Club', 'rect': (1, 1, 9, 9)}]), '2026-11-28'),
        '204': (form_pdf([]), '2026-12-11'),
    }
    return _County([('1', 'Red Bank', red_bank), ('2', 'Long Branch', []), ('3', 'Howell Township', howell)], files)


class Fetch(unittest.TestCase):

    def setUp(self):
        dp._FRESHNESS_HOLDS.pop(dp.MONM_SOURCE, None)
        dp._GROUP_STATUS.pop(dp.MONM_GROUP, None)
        dp._GROUP_NOTES.pop(dp.MONM_GROUP, None)

    tearDown = setUp

    def _fetch(self, site, since='2026-11-01', limit=None, freshness=None):
        env = {k: v for k, v in os.environ.items()
               if k not in ('BACKFILL_UNTIL_DATE', 'MONM_UNTIL_DATE', 'BACKFILL_KINDS_ONLY')}
        with mock.patch.object(dp.requests, 'Session', site.session_class()), \
                mock.patch.object(dp.requests, 'get', site.get), \
                mock.patch.object(dp.time, 'time', lambda: NOW), \
                mock.patch.object(dp.time, 'sleep'), \
                mock.patch.object(dp, '_past_deadline', lambda: False), \
                mock.patch.object(dp, 'MONM_MIN_ROWS', 1), \
                mock.patch.object(dp, 'MONM_MIN_TOWNS', 1), \
                mock.patch.object(dp, 'MONM_WORKERS', 1), \
                mock.patch.object(dp, '_FRESHNESS', freshness), \
                mock.patch.dict(os.environ, env, clear=True):
            return dp.fetch_monmouth(since_date=since, limit=limit)

    def test_ships_the_visits_of_the_window(self):
        site = _county()
        fresh = {'sources': {}, 'groups': {}}
        out = self._fetch(site, freshness=fresh)
        self.assertEqual([(r['name'], r['inspection_date'], r['risk_score'], r['results'], r['source_url'])
                          for r in out],
                         [('Harbor Light Cafe', '2026-11-20', 75, 'Conditionally Satisfactory', dp.MONM_SEARCH_URL),
                          ('Maple Elementary School', '2026-11-25', 100, 'Satisfactory',
                           dp.MONM_REPORT_URL.format('103')),
                          ('Sunrise Diner', '2026-12-01', 89, 'Satisfactory', dp.MONM_REPORT_URL.format('101')),
                          ('Cedar Bagels', '2026-12-10', 95, 'Satisfactory', dp.MONM_REPORT_URL.format('204'))])
        self.assertEqual(out[1]['facility_kind'], 'school')
        self.assertEqual(out[2]['inspection_type'], 'Initial Inspection')
        self.assertEqual(out[0]['inspection_type'], 'Inspection')
        # every town asked once with the form's hidden fields; the liquor store and the truck never asked for
        self.assertEqual([p[dp.MONM_FIELD + 'MunicipalityID'] for p in site.posts], ['1', '2', '3'])
        self.assertEqual(site.posts[0]['__VIEWSTATE'], 'dGVzdA==')
        self.assertEqual(sorted(site.asked), ['101', '102', '103', '202', '203', '204'])
        self.assertNotIn(dp.MONM_GROUP, dp._GROUP_STATUS)
        self.assertNotIn(dp.MONM_SOURCE, dp._FRESHNESS_HOLDS)
        # the reports shipped whole are remembered
        self.assertEqual(fresh['sources'][dp.MONM_SOURCE]['detailed'], {'2026-11-25': '103', '2026-12-01': '101'})
        self.assertNotIn('history_loaded', fresh['sources'][dp.MONM_SOURCE])

    def test_a_graded_visit_never_turns_back_into_its_rating(self):
        site = _county()
        site.files['101'] = (form_pdf([]), '2026-12-02')      # the county replaced the form with a scan
        fresh = {'sources': {dp.MONM_SOURCE: {'group': dp.MONM_GROUP, 'detailed': {'2026-12-01': '101'}}},
                 'groups': {}}
        out = self._fetch(site, freshness=fresh)
        self.assertNotIn('Sunrise Diner', [r['name'] for r in out])
        site = _county()
        site.files['101'] = (form_pdf([]), '2026-12-02')
        out = self._fetch(site)
        self.assertIn(('Sunrise Diner', 95), [(r['name'], r['risk_score']) for r in out])

    def test_a_report_that_does_not_download_holds_its_day(self):
        site = _county()
        site.fail_reports.add('101')
        out = self._fetch(site)
        self.assertNotIn('Sunrise Diner', [r['name'] for r in out])
        self.assertEqual(set(dp._FRESHNESS_HOLDS[dp.MONM_SOURCE]), {'2026-12-01|101'})
        self.assertNotIn(dp.MONM_GROUP, dp._GROUP_STATUS)
        self.assertIn('did not download', dp._GROUP_NOTES[dp.MONM_GROUP])

    def test_a_site_that_stops_answering_holds_the_window_uncounted(self):
        site = _county()
        site.fail_reports.update(site.files)
        with mock.patch.object(dp, 'MONM_OUTAGE_MIN', 2):
            self._fetch(site)
        self.assertEqual(dp._GROUP_STATUS[dp.MONM_GROUP][0], 'error')
        holds = dp._FRESHNESS_HOLDS[dp.MONM_SOURCE]
        self.assertEqual([k.split('|')[1] for k in holds], ['reports'])
        self.assertEqual([counted for counted, _adv in holds.values()], [False])

    def test_a_refused_list_is_blocked(self):
        site = _county()
        site.block_search = True
        self.assertEqual(self._fetch(site), [])
        self.assertEqual(dp._GROUP_STATUS[dp.MONM_GROUP][0], 'blocked')
        self.assertEqual([counted for counted, _adv in dp._FRESHNESS_HOLDS[dp.MONM_SOURCE].values()], [False])
        self.assertEqual(site.asked, [])

    def test_refused_reports_stop_the_run(self):
        site = _county()
        site.block_reports = True
        self._fetch(site)
        self.assertEqual(dp._GROUP_STATUS[dp.MONM_GROUP][0], 'blocked')
        self.assertEqual(len(site.asked), 1)

    def test_a_town_list_that_does_not_read_raises(self):
        site = _county()
        site.broken_town = '3'
        with self.assertRaises(RuntimeError):
            self._fetch(site)

    def test_a_short_list_raises(self):
        site = _county()
        with mock.patch.object(dp, 'MONM_MIN_ROWS', 2000), self.assertRaises(RuntimeError):
            with mock.patch.object(dp.requests, 'Session', site.session_class()), \
                    mock.patch.object(dp.requests, 'get', site.get), \
                    mock.patch.object(dp.time, 'time', lambda: NOW), \
                    mock.patch.object(dp.time, 'sleep'), \
                    mock.patch.object(dp, '_past_deadline', lambda: False):
                dp.fetch_monmouth(since_date='2026-11-01')


class Wiring(unittest.TestCase):

    def test_the_source_is_scored_on_its_own_items(self):
        self.assertIn(dp.MONM_SOURCE, jev_reader.SOURCE_TIER_SOURCES)
        self.assertIn(dp.MONM_SOURCE, jev_reader.SOURCE_TIER_SCORE_SOURCES)

    def test_the_slug_runs_on_sundays(self):
        wf = _text(ROOT, '.github', 'workflows', 'refresh-data.yml')
        self.assertIn('monmouth', re.search(r'SUNDAY="([^"]*)"', wf).group(1).split())
        for other in ('MIDWEEK', 'THURSDAY'):
            self.assertNotIn('monmouth', re.search(other + r'="([^"]*)"', wf).group(1).split())
        self.assertIn("(('monmouth', 'monmouthnj'), MONM_GROUP, fetch_monmouth)", _text(dp.__file__))

    def test_a_visit_on_its_rating_links_the_search_page_and_says_why(self):
        self.assertIn(dp.MONM_SEARCH_URL, _text(ROOT, 'src', 'officialLink.js'))
        self.assertIn(dp.MONM_SOURCE, _text(ROOT, 'src', 'sourceNotes.js'))

    def test_no_name_is_defined_twice(self):
        src = _text(dp.__file__)
        self.assertEqual(len(re.findall(r'^def fetch_monmouth\(', src, re.M)), 1)
        self.assertEqual(len(re.findall(r'^MONM_SOURCE = ', src, re.M)), 1)

    def test_these_fixtures_name_nobody(self):
        text = _text(__file__)
        self.assertEqual(re.findall(r'[\w.+-]+@(?!example\.org)[\w-]+\.[a-z]{2,}', text), [])
        self.assertEqual([p for p in re.findall(r'\d{3}\D{0,2}\d{3}-\d{4}', text) if '555-01' not in p], [])


def _text(*path):
    with open(os.path.join(*path), encoding='utf-8') as f:
        return f.read()


if __name__ == '__main__':
    unittest.main()
