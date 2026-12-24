"""San Antonio since Metro Health's platform move (2026-11-16): the city's
weekly spreadsheets and the report PDF each row links (rows in the shape
the PDF reader gives; made-up places and people)."""
import io
import unittest
import zipfile
from unittest import mock

import dinescores_pipeline as P

GUID = '801442a2-0000-c61b-bcc3-f424d31fee2e'
LINK = 'https://accelainterface.sanantonio.gov/wsEHMediaRpt/api/InspRpt/%7B' + GUID.upper() + '%7D'


def page1(score, out=(), marks=None, purpose='2-Routine', date='12/4/2026', reinspection='N', drop=()):
    """Page 1 of the form: every item IN unless named in `out` (marked OUT) or
    `marks` ({item: 'no' | 'na' | 'out cos' | 'out repeat' ...})."""
    marks = dict(marks or {})
    for n in out:
        marks.setdefault(n, 'out')
    rows = [
        [(772.1, 220.0, False, 'Food & Environmental Health Services')],
        [(750.5, 215.0, False, 'Food Establishment Inspection Report')],
        [(726.1, 11.0, False, 'Date:'), (726.1, 69.0, False, 'Time In:'), (726.1, 187.0, False, 'License/Permit #'),
         (726.1, 274.0, False, 'Est. Type:'), (726.1, 369.0, False, 'Risk Category:')],
        ([(717.1, 11.0, False, date)] if date else []) + [(717.1, 69.0, False, '9:00 AM'), (717.1, 187.0, False, '1044466'),
                                                          (717.1, 274.0, False, 'REST - '), (717.1, 369.0, False, '3')],
        [(708.1, 274.0, False, 'RESTAURANT')],
        [(696.4, 31.0, False, 'Purpose of Inspection:')] + sum((
            ([(696.4, x - 15.0, False, 'X')] if label == purpose else []) + [(696.4, x, False, label)]
            for x, label in ((150.0, '1-Compliance'), (236.0, '2-Routine'), (310.0, '3-Field Investigation'),
                             (433.0, '4-Visit'), (490.0, '5-Other'))), []) + [(696.4, 537.0, False, 'TOTAL/SCORE')],
        [(682.0, 11.0, False, 'Establishment Name:'), (682.0, 169.0, False, 'Contact/Owner Name:')],
        [(673.0, 11.0, False, 'EXAMPLE MEAT MARKET # '), (673.0, 120.0, False, '2'), (673.0, 169.0, False, 'PAT EXAMPLE INC')],
        [(658.9, 11.0, False, 'Physical Address:'), (658.9, 169.0, False, 'City/County:'), (658.9, 274.0, False, 'Zip Code:'),
         (658.9, 324.0, False, 'Phone:'), (658.9, 449.0, False, 'Reinspection:')],
        [(655.1, 546.0, False, str(score))],
        [(649.9, 11.0, False, '403 EXAMPLE AV, #B'), (649.9, 169.0, False, 'SAN ANTONIO'), (649.9, 274.0, False, '78220'),
         (649.9, 324.0, False, '210-555-0100'), (649.9, 449.0, False, reinspection)],
    ]
    # the form's table rows pair an item of the left half with one of the right
    left = list(range(1, 12)) + list(range(21, 27)) + list(range(34, 41))
    right = list(range(12, 21)) + list(range(27, 34)) + list(range(41, 48))
    y = 576.9
    for k in range(max(len(left), len(right))):
        row, mark_row = [], []
        for side, items in enumerate((left, right)):
            if k >= len(items) or items[k] in drop:
                continue
            n = items[k]
            lx = P.SAMH_LABEL_X[side]
            if n in (1, 2, 27):                              # some numbers are drawn apart from their title
                row += [(y, lx, False, str(n)), (y, lx + 3.0, False, f'. Title of item {n}')]
            else:
                row.append((y, lx, False, f'{n}. Title of item {n}'))
            for what in (marks.get(n) or 'in').split():
                mx = next(x for x, w in P.SAMH_MARK_X[side] if w == what)
                mark_row.append((y - 3.9, mx, False, 'X'))
        rows += [row, mark_row]
        y -= 15.7
    rows.append([(68.8, 11.0, False, 'Received By: '), (69.7, 294.0, False, 'Print:')])
    rows.append([(58.8, 11.0, False, '(Signature)'), (60.7, 294.0, False, 'joe placeholder')])
    return [r for r in rows if r]


def page2(blocks, remarks=(), temps=()):
    rows = [
        [(772.1, 220.0, False, 'Food & Environmental Health Services')],
        [(750.5, 215.0, False, 'Food Establishment Inspection Report')],
        [(609.0, 11.0, False, 'Page 2 of 2')],
        [(586.0, 244.0, False, 'TEMPERATURE OBSERVATIONS')],
        [(573.0, 11.0, False, 'Item/Location'), (573.0, 139.0, False, 'Temp'), (573.0, 214.0, False, 'Item/Location'),
         (573.0, 339.0, False, 'Temp'), (573.0, 411.0, False, 'Item/Location'), (573.0, 529.0, False, 'Temp')],
    ]
    rows += list(temps)
    rows += [
        [(547.0, 219.0, False, 'OBSERVATIONS AND CORRECTIVE ACTIONS')],
        [(534.0, 34.0, False, 'Item'), (534.0, 77.0, False, 'AN INSPECTION OF YOUR ESTABLISHMENT HAS BEEN MADE, YOUR ATTENTION IS '
                                                             'DIRECTED TO THE CONDITIONS OBSERVED AND ')],
        [(525.0, 27.0, False, 'Number'), (525.0, 77.0, False, 'NOTED BELOW.')],
    ]
    y = 512.0
    for k, line in enumerate(remarks):
        rows.append([(y, 77.0, False, ('Remarks:  ' if not k else '') + line)])
        y -= 9.0
    y -= 9.0
    for item, lines in blocks:
        for k, line in enumerate(lines):
            row = [(y, 11.0, False, f'{item}.')] if not k else []
            pieces = line if isinstance(line, list) else [(77.0, line)]
            rows.append(row + [(y, x, False, t) for x, t in pieces])
            y -= 9.0
        y -= 4.0
    rows.append([(y - 10, 11.0, False, 'Received By:  '), (y - 10, 294.0, False, 'Print:'),
                 (y - 10, 455.0, False, 'Title: Person in Charge/Owner')])
    rows.append([(y - 20, 11.0, False, '(Signature)'), (y - 20, 294.0, False, 'joe placeholder')])
    rows.append([(y - 35, 11.0, False, 'Inspector:'), (y - 35, 294.0, False, 'Print')])
    rows.append([(y - 45, 11.0, False, '(Signature)'), (y - 45, 294.0, False, 'SAM INSPECTOR')])
    return rows


OUT = (2, 9, 21, 37, 39)             # 3 + 3 + 2 + 1 + 1 = 10
BLOCKS = [
    (2, [[(77.0, 'OBSERVED THE MEAT CASE COLD HOLD NOT KEEPING TEMPERATURES AT '), (376.0, '41'),
          (385.0, ' DEGREES OR BELOW. THE UNIT INSIDE HAD')],
         [(77.0, 'TEMPERATURES FROM '), (170.0, '50-80'), (190.0, ' DEGREES F.')],
         'ENSURE THE MEAT CASE IS NOT USED UNTIL REPAIRED',
         [(77.0, '3-501.16'), (108.0, '(A)('), (121.0, '2'), (126.0, ') Cold Hold (41°F/45°F or below)')]]),
    (9, ['OBSERVED RAW CHICKEN STORED DIRECTLY ON TOP OF DELI CHEESE INSIDE OF THE MEAT CASE. INSPECTOR EDUCATED MARIA GARCIA',
         'ON RAW ANIMAL STORAGE.',
         '3-302.11(A)(2) Food protected cross contamination separating types of raw animal food']),
    (21, ['OBSERVED THE MANAGER WITH AN EXPIRED FOOD MANAGERS CERTIFICATION', 'ENSURE THEY ARE CERTIFIED',
          '228.221(a)(4)(A) Certified Food Protection Manager Certification']),
    (39, ['*OBSERVED THE ICE SCOOP ON TOP OF THE ICE MACHINE.', '4-101.11 Materials that are used in the construction of utensils']),
    (1, ['CHICKEN COOLED FROM 135 TO 70 IN 90 MINUTES']),
]
REMARKS = ['A REINSPECTION OF THIS ESTABLISHMENT WILL BE REQUIRED ON OR AFTER 12/18/2026. ALL CORRECTIONS NEED TO BE MADE.',
           'A REINSPECTION FEE OF $150 WILL BE CHARGED AT TIME OF NEXT INSPECTION',
           'For any questions regarding this inspection report feel free to contact the Health Department at 210-555-0101.',
           '*POST THIS INSPECTION REPORT*']
TEMPS = [[(560.0, 11.0, False, 'EGGS/Refrigerator'), (560.0, 139.0, False, '37'), (560.0, 214.0, False, 'CHEESE/Walk-In Cooler'),
          (560.0, 339.0, False, '40'), (560.0, 411.0, False, 'NO HOT FOODS TO VERIFY/')]]
ROW = {'name': 'EXAMPLE MEAT MARKET # 2', 'address': '403 EXAMPLE AV, #B San Antonio, TX 78220', 'day': '2026-12-04',
       'score': 90, 'url': LINK, 'guid': GUID}


def report(score=90, out=OUT, blocks=BLOCKS, remarks=REMARKS, temps=TEMPS, **kw):
    return [page1(score, out, **kw), page2(blocks, remarks, temps)]


class ReportTest(unittest.TestCase):
    def test_reads_the_header_the_grid_and_the_words(self):
        rep = P._samh_report(pages=report(marks={2: 'out cos', 21: 'out repeat', 14: 'no', 16: 'na'}))
        self.assertEqual((rep['score'], rep['date'], rep['purpose'], rep['permit'], rep['etype'], rep['zip']),
                         (90, '2026-12-04', 'Routine', '1044466', 'REST - RESTAURANT', '78220'))
        self.assertEqual((rep['name'], rep['street']), ('EXAMPLE MEAT MARKET # 2', '403 EXAMPLE AV, #B'))
        self.assertEqual(rep['out'], [2, 9, 21, 37, 39])
        self.assertEqual(rep['marks'][2], {'out', 'cos'})
        self.assertEqual(rep['marks'][21], {'out', 'repeat'})
        self.assertEqual((rep['marks'][14], rep['marks'][16], rep['marks'][47]), ({'no'}, {'na'}, {'in'}))
        # the rule cited under the words is never among them
        self.assertEqual(rep['words'][2][-1], 'ENSURE THE MEAT CASE IS NOT USED UNTIL REPAIRED')
        self.assertEqual(rep['words'][21], ['OBSERVED THE MANAGER WITH AN EXPIRED FOOD MANAGERS CERTIFICATION',
                                            'ENSURE THEY ARE CERTIFIED'])
        self.assertEqual(rep['temps'], ['EGGS/Refrigerator 37 F', 'CHEESE/Walk-In Cooler 40 F'])
        # the owner, the phone and the signatures are never read
        self.assertNotIn('PAT EXAMPLE', repr(rep))
        self.assertNotIn('555-0100', repr(rep))
        self.assertNotIn('placeholder', repr(rep).lower())
        self.assertNotIn('SAM INSPECTOR', repr(rep))

    def test_a_report_is_read_only_when_the_marks_add_up(self):
        for pages, why in ((report(score=91), 'the items marked out do not add up to the score'),
                           (report(drop=(46,)), 'the grid of items does not read'),
                           (report(marks={5: 'in no'}), 'the grid of items does not read'),
                           ([[[(700.0, 60.0, False, 'NOTICE OF VIOLATION')]], []], 'not an inspection report')):
            with self.assertRaises(P._SamhUnread) as bad:
                P._samh_report(pages=pages)
            self.assertEqual(str(bad.exception), why)
        with self.assertRaises(P._SamhUnread):
            P._samh_report(pages=[])
        # an empty Date box is read as no date, never as unread
        self.assertEqual(P._samh_report(pages=report(date=''))['date'], '')


class RecordTest(unittest.TestCase):
    def record(self, **kw):
        row = dict(ROW, **kw.pop('row', {}))
        return P._samh_record(row, P._samh_report(pages=report(**kw)))

    def test_the_place_keeps_the_old_portals_spelling(self):
        rec = self.record()
        # the street without its unit, the city whatever the postal town: the id the old portal's records carry
        self.assertEqual((rec['name'], rec['address'], rec['city'], rec['state'], rec['zip']),
                         ('Example Meat Market # 2', '403 Example Av', 'San Antonio', 'TX', '78220'))
        self.assertEqual(P._samh_place({'name': "JOE'S TACOS", 'address': '8830 SW 410, 106 SAN ANTONIO, TX  78242'}),
                         ("Joe's Tacos", '8830 Sw 410', '78242'))
        self.assertEqual((rec['source'], rec['source_id'], rec['source_url']),
                         ('San Antonio Metro Health', 'sa_' + GUID, LINK))

    def test_the_citys_score_and_one_line_an_item(self):
        rec = self.record(marks={2: 'out cos', 21: 'out repeat'})
        self.assertEqual((rec['risk_score'], rec['original_score'], rec['inspection_type'], rec['inspection_date']),
                         (90, 90, 'Routine', '2026-12-04'))
        lines = [v for v in rec['violations'] if v[0] != 'note']
        self.assertEqual([v[1] for v in lines], ['priority', 'priority', 'priority_foundation', 'core', 'core'])
        self.assertEqual((rec['priority_violations'], rec['priority_foundation_violations'], rec['core_violations'],
                          rec['total_violations']), (2, 1, 2, 5))
        text = {int(v[2].split(':')[0]): v[2] for v in lines}
        # the pieces of a line keep their spacing; the instruction goes after the label; the grid's marks as words
        self.assertEqual(text[2], '2: OBSERVED THE MEAT CASE COLD HOLD NOT KEEPING TEMPERATURES AT 41 DEGREES OR BELOW. THE '
                                  'UNIT INSIDE HAD TEMPERATURES FROM 50-80 DEGREES F. Corrective action: ENSURE THE MEAT CASE '
                                  'IS NOT USED UNTIL REPAIRED. Corrected on site.')
        self.assertTrue(text[21].endswith('Corrective action: ENSURE THEY ARE CERTIFIED. Repeat violation.'))
        # a person named in capitals is taken out, the rule cited is never shipped
        self.assertIn('INSPECTOR EDUCATED STAFF ON RAW ANIMAL STORAGE', text[9])
        self.assertNotIn('GARCIA', repr(rec))
        self.assertFalse(any('3-302.11' in v[2] or '228.221' in v[2] for v in rec['violations']))
        # an item marked out with no words ships its title; a leading asterisk is no part of the words
        self.assertEqual(text[37], '37: Environmental contamination prevented')
        self.assertEqual(text[39], '39: OBSERVED THE ICE SCOOP ON TOP OF THE ICE MACHINE.')

    def test_notes(self):
        rec = self.record()
        notes = [v for v in rec['violations'] if v[0] == 'note']
        shown = [v[2] for v in notes]
        # words under an item the grid leaves IN, the inspector's remarks without the city's fee and contact sentences
        self.assertIn('1: CHICKEN COOLED FROM 135 TO 70 IN 90 MINUTES', shown)
        self.assertTrue(any(s.startswith('A REINSPECTION OF THIS ESTABLISHMENT WILL BE REQUIRED') for s in shown))
        self.assertFalse(any('$150' in s or '555-0101' in s or 'POST THIS' in s for s in shown))
        temps = [v for v in notes if v[2].startswith('Temperatures recorded')]
        self.assertEqual((temps[0][1], temps[0][2]),
                         (P.NOTE_TIER_ON_CITED, 'Temperatures recorded: EGGS/Refrigerator 37 F; CHEESE/Walk-In Cooler 40 F'))
        self.assertEqual(rec['results'], '')
        self.assertEqual(self.record(reinspection='Y')['results'], 'Reinspection required')

    def test_a_closure_is_an_f_and_a_warning_is_not(self):
        closed = self.record(remarks=['**Establishment is closed by order of Metro Health**',
                                      'Food license is suspended due to nonfunctioning warewashing facilities.'])
        self.assertEqual((closed['risk_score'], closed['original_score'], closed['results']), (65, 90, 'Closed'))
        warned = self.record(remarks=['Failure to comply may result in a reinspection fee, a notice of violation, citation, '
                                      'and/or closure.', 'Failure to pay may result in a temporary suspension of your permit.'])
        self.assertEqual((warned['risk_score'], warned['results']), (90, ''))
        fire = self.record(remarks=['Establishment is closed by order of Metro Health due to fire damage in the kitchen.'])
        self.assertEqual((fire['risk_score'], fire['results']), (90, ''))
        sewage = self.record(remarks=['The establishment is being closed due to a back up of sewage water in the building.',
                                      'The permit is suspended.'])
        self.assertEqual((sewage['risk_score'], sewage['results']), (65, 'Closed'))
        # a place found shut for the day is not closed by the department
        shut = self.record(remarks=['Establishment was closed to the general public at time of inspection.',
                                    'No food prep was being conducted.'])
        self.assertEqual((shut['risk_score'], shut['results']), (90, ''))

    def test_kinds_and_types(self):
        row = dict(ROW, name='EXAMPLE REHABILITATION CENTER')
        rep = P._samh_report(pages=report())
        self.assertEqual(P._samh_record(row, dict(rep, etype='NURS - NURSING HOME KITCHEN'))['facility_kind'], 'care')
        self.assertEqual(P._samh_record(ROW, dict(rep, etype='HOSP - CAFETERIA'))['facility_kind'], 'hospital')
        self.assertEqual(P._samh_record(dict(ROW, name='EXAMPLE ELEMENTARY SCHOOL'), None)['facility_kind'], 'school')
        self.assertEqual(P._samh_record(ROW, rep)['facility_kind'], '')
        for etype in ('WGRO - GROCERY WAREHOUSE/DISTRIB', 'CATR - CATERER/COMMISSAR', 'RBAK - FOOD MANUFACTURER', 'MOBL - MOBILE UNIT'):
            self.assertTrue(P.SAMH_SKIP_TYPE_RE.search(etype), etype)
        for etype in ('REST - RESTAURANT', 'RGRO - RETAIL GROCERY STORE', 'BAKE - BAKERY-ON PREMISE', 'FBAR - FULL SERVICE BAR'):
            self.assertFalse(P.SAMH_SKIP_TYPE_RE.search(etype), etype)

    def test_a_report_that_did_not_read_ships_the_score_alone(self):
        rec = P._samh_record(ROW, None)
        self.assertEqual((rec['risk_score'], rec['violations'], rec['total_violations'], rec['address']),
                         (90, [], 0, '403 Example Av'))

    def test_names_in_capitals(self):
        self.assertEqual(P._samh_unname('SPOKE WITH MANAGER JOSE ABOUT THE COOLER. JOSE STATED IT WAS SERVICED.'),
                         'SPOKE WITH MANAGER ABOUT THE COOLER. STAFF STATED IT WAS SERVICED.')
        self.assertEqual(P._samh_unname('PIC LUPITA HERNANDEZ DISCARDED THE RICE.'), 'PIC DISCARDED THE RICE.')
        self.assertEqual(P._samh_unname('TALKED TO MR. RODRIGUEZ ABOUT PEST CONTROL.'), 'TALKED TO STAFF ABOUT PEST CONTROL.')
        for plain in ('MANAGER STATED IT HAS BEEN HAVING ISSUE.', 'EMPLOYEE WAS EDUCATED ON GLOVE USE.',
                      'OBSERVED RAW CHICKEN STORED ABOVE SALSA. COOK MOVED THE CHICKEN.'):
            self.assertEqual(P._samh_unname(plain), plain)


def workbook(rows, header=('Establishment Name', 'Establishment Address ', 'Inspection Date', 'District', 'Total Score ', 'Link')):
    """A weekly spreadsheet: title rows, the header, a row per inspection with its link."""
    def cell(ref, value):
        return f'<c r="{ref}" t="inlineStr"><is><t>{value}</t></is></c>' if not isinstance(value, float) else f'<c r="{ref}"><v>{value}</v></c>'
    lines = ['<row r="1"><c r="A1" t="inlineStr"><is><t>Media Report</t></is></c></row>',
             '<row r="2"><c r="A2" t="inlineStr"><is><t>Inspection Start Date: 11/29/2026 and Inspection End Date: 12/5/2026</t></is></c></row>',
             '<row r="3">' + ''.join(cell(f'{c}3', h) for c, h in zip('ABCDEF', header)) + '</row>']
    links, rels = [], []
    for k, r in enumerate(rows, start=4):
        lines.append(f'<row r="{k}">' + ''.join(cell(f'{c}{k}', v) for c, v in zip('ABCDEF', r[:5] + ('LINK',))) + '</row>')
        if r[5]:
            links.append(f'<hyperlink ref="F{k}" r:id="rId{k}"/>')
            rels.append(f'<Relationship Id="rId{k}" Type="http://schemas.openxmlformats.org/officeDocument/2006/relationships/'
                        f'hyperlink" Target="{r[5]}" TargetMode="External"/>')
    ns = 'xmlns="http://schemas.openxmlformats.org/spreadsheetml/2006/main" xmlns:r="http://schemas.openxmlformats.org/officeDocument/2006/relationships"'
    buf = io.BytesIO()
    with zipfile.ZipFile(buf, 'w') as z:
        z.writestr('xl/workbook.xml', f'<workbook {ns}><sheets><sheet name="Sheet1" sheetId="1" r:id="rId1"/></sheets></workbook>')
        z.writestr('xl/_rels/workbook.xml.rels', '<Relationships xmlns="http://schemas.openxmlformats.org/package/2006/relationships">'
                   '<Relationship Id="rId1" Type="x" Target="worksheets/sheet1.xml"/></Relationships>')
        z.writestr('xl/worksheets/sheet1.xml', f'<worksheet {ns}><sheetData>{"".join(lines)}</sheetData>'
                   f'<hyperlinks>{"".join(links)}</hyperlinks></worksheet>')
        z.writestr('xl/worksheets/_rels/sheet1.xml.rels', '<Relationships xmlns="http://schemas.openxmlformats.org/package/2006/relationships">'
                   + ''.join(rels) + '</Relationships>')
    return buf.getvalue()


def link(n):
    return LINK.replace('801442A2', f'{n:08X}')


SHEET = [('EXAMPLE MEAT MARKET # 2', '403 EXAMPLE AV, #B San Antonio, TX  78220', 46360.4736, '21', '90', LINK),
         ('EXAMPLE DINER', '12 OAK ST San Antonio, TX  78205', 46357.5, '1', '100', link(2)),
         ('NO LINK CAFE', '5 ELM ST San Antonio, TX  78205', 46357.5, '1', '99', ''),
         ('EXAMPLE TAQUERIA', '77 PINE ST SAN ANTONIO, TX  78207', 46358.6, '5', '96', link(3))]


class SheetTest(unittest.TestCase):
    def test_rows_and_links(self):
        rows, unread = P._samh_sheet(workbook(SHEET))
        self.assertEqual(unread, 1)                       # the row with no link
        self.assertEqual(rows[0], {'name': 'EXAMPLE MEAT MARKET # 2', 'address': '403 EXAMPLE AV, #B San Antonio, TX 78220',
                                   'day': '2026-12-04', 'score': 90, 'url': LINK, 'guid': GUID})
        self.assertEqual([r['day'] for r in rows], ['2026-12-04', '2026-12-01', '2026-12-02'])
        with self.assertRaisesRegex(RuntimeError, 'lost a column'):
            P._samh_sheet(workbook(SHEET, header=('Establishment Name', 'Establishment Address', 'When', 'District', 'Score', 'Link')))

    def test_the_page_lists_the_weekly_files(self):
        page = ('<a href="https://sa.gov/files/assets/main/v/1/samhd/documents/health-data-statistics/fe/2026/1129-1205.xlsx">11/29/2026</a>'
                '<a href="/files/assets/main/v/2/samhd/documents/health-data-statistics/fe/2026/1227-0102.xlsx">x</a>'
                '<a href="/files/assets/main/v/1/samhd/documents/health-data-statistics/fe/2026/1101-1107.xlsx">x</a>'
                '<a href="/files/other/report.xlsx">no</a>')
        files = P._samh_files(page)
        self.assertEqual([(a, b) for a, b, _u in files], [('2026-11-01', '2026-11-07'), ('2026-11-29', '2026-12-05'),
                                                          ('2026-12-27', '2027-01-02')])     # a week across New Year
        self.assertTrue(files[2][2].startswith('https://www.sa.gov/files/assets/main/v/2/'))
        self.assertEqual(P._samh_files('<a href="/Home">nothing</a>'), [])


class FetchTest(unittest.TestCase):
    PAGE = '<a href="/files/x/fe/2026/1129-1205.xlsx">week</a><a href="/files/x/fe/2026/1101-1107.xlsx">old</a>'

    def run_fetch(self, since, pdfs, state=None, until='2026-12-24', sheet=SHEET, **kw):
        held = []
        freshness = {'sources': {P.SAMH_SOURCE: {'group': 'sanantonio', 'files': dict(state or {})}}}

        def get(session, url, binary=False):
            if url in P.SAMH_PAGES:
                return self.PAGE
            if url.endswith('.xlsx'):
                self.assertIn('1129-1205', url)           # the file from before the move is never opened
                return workbook(sheet)
            what = pdfs.get(url, 'missing')
            if what == 'missing':
                raise RuntimeError('HTTP 500')
            return what

        def read(pdf=None, pages=None):
            if pdf == b'%PDF-bad':
                raise P._SamhUnread('the grid of items does not read')
            return real(pages=PAGES[pdf])
        real = P._samh_report
        with mock.patch.object(P, '_samh_get', side_effect=get), mock.patch.object(P, '_samh_report', side_effect=read), \
                mock.patch.object(P, '_FRESHNESS', freshness), mock.patch.object(P.time, 'sleep'), \
                mock.patch.object(P, '_hold_freshness', side_effect=lambda *a, **k: held.append((a[1], k.get('key')))), \
                mock.patch.object(P, '_set_group_status') as status, mock.patch.object(P, 'SAMH_FILE_REACH_DAYS', 100000):
            recs, newest = P._samh_fetch(since, until, **kw)
        return recs, held, status, freshness['sources'][P.SAMH_SOURCE].get('files'), newest


PAGES = {b'%PDF-a': report(), b'%PDF-b': report(score=100, out=(), blocks=[], remarks=[], temps=[], date='12/1/2026'),
         b'%PDF-c': report(score=96, out=(1, 34), blocks=[(1, ['OBSERVED SOUP COOLING TOO SLOWLY'])], remarks=[], temps=[],
                           date='12/2/2026', purpose='1-Compliance')}


class FetchRunTest(FetchTest):
    def test_a_new_spreadsheet_ships_whole_and_is_remembered(self):
        pdfs = {LINK: b'%PDF-a', link(2): b'%PDF-b', link(3): b'%PDF-c'}
        with self.assertLogs(P.log, 'INFO') as logs:
            recs, held, status, files, newest = self.run_fetch('2026-12-04', pdfs)
        # the window starts on the 4th, but the file was never read: every row ships
        self.assertEqual([(r['name'], r['inspection_date'], r['risk_score']) for r in recs],
                         [('Example Diner', '2026-12-01', 100), ('Example Meat Market # 2', '2026-12-04', 90)])
        self.assertIn('not graded (Compliance)', '\n'.join(logs.output))
        self.assertEqual((files, newest, held), ({'2026-11-29': 3}, '2026-12-05', []))
        status.assert_not_called()

    def test_a_spreadsheet_read_before_ships_only_the_window(self):
        pdfs = {LINK: b'%PDF-a'}
        recs, held, _status, files, _n = self.run_fetch('2026-12-04', pdfs, state={'2026-11-29': 3})
        self.assertEqual([r['inspection_date'] for r in recs], ['2026-12-04'])
        # ... and whole again once it has grown
        recs, *_ = self.run_fetch('2026-12-04', {LINK: b'%PDF-a', link(2): b'%PDF-b', link(3): b'%PDF-c'}, state={'2026-11-29': 2})
        self.assertEqual(len(recs), 2)

    def test_a_report_that_does_not_download_holds_its_day_and_one_that_does_not_read_ships_the_score(self):
        pdfs = {LINK: b'%PDF-bad', link(3): b'%PDF-c'}                      # the diner's report answers HTTP 500
        with self.assertLogs(P.log, 'INFO') as logs:
            recs, held, status, files, _n = self.run_fetch('2026-11-16', pdfs)
        self.assertEqual([(r['name'], r['risk_score'], r['violations']) for r in recs], [('Example Meat Market # 2', 90, [])])
        self.assertIn('unread: the grid of items does not read', '\n'.join(logs.output))
        self.assertEqual(held, [('2026-12-01', 'report:' + GUID.replace('801442a2', '00000002'))])
        self.assertEqual(status.call_args[0][1], 'error')
        self.assertEqual(files, {})                                          # not remembered: the next run reads it again

    def test_a_score_that_is_not_the_spreadsheets_is_unread(self):
        sheet = [(SHEET[0][0], SHEET[0][1], SHEET[0][2], '21', '88', LINK)]
        with self.assertLogs(P.log, 'INFO') as logs:
            recs, *_ = self.run_fetch('2026-11-16', {LINK: b'%PDF-a'}, sheet=sheet)
        self.assertEqual((recs[0]['risk_score'], recs[0]['violations']), (88, []))
        self.assertIn('scores another number than the spreadsheet', '\n'.join(logs.output))


class DispatchTest(unittest.TestCase):
    def test_before_the_move_the_old_portal_and_after_it_the_weekly_reports(self):
        with mock.patch.object(P, '_sa_fetch_portal', return_value=[{'inspection_date': '2026-11-10'}]) as old, \
                mock.patch.object(P, '_samh_fetch', return_value=([{'inspection_date': '2026-12-04'}], '2026-12-05')) as new, \
                mock.patch.object(P, '_note_source_lag'):
            both = P.fetch_san_antonio(since_date='2026-11-05')
            self.assertEqual(len(both), 2)
            self.assertEqual(old.call_args[1]['until_date'], '2026-11-15')
            self.assertEqual(new.call_args[0][0], '2026-11-05')
            old.reset_mock(), new.reset_mock()
            P.fetch_san_antonio(since_date='2026-12-04')
            old.assert_not_called()
            new.assert_called_once()
            old.reset_mock(), new.reset_mock()
            P.fetch_san_antonio(since_date='2026-10-01', until_date='2026-10-31')
            new.assert_not_called()
            old.assert_called_once()

    def test_the_weekly_record_cap_is_not_a_test_run(self):
        # main() passes limit=50000 on every weekly run; read as "test run" it
        # asked for 12 of the 409 reports on the first catch-up (2026-12-24)
        with mock.patch.object(P, '_sa_fetch_portal', return_value=[]), \
                mock.patch.object(P, '_samh_fetch', return_value=([], '2026-12-05')) as new, \
                mock.patch.object(P, '_note_source_lag') as lag:
            P.fetch_san_antonio(since_date='2026-11-16', limit=50000)
            self.assertIsNone(new.call_args[1]['limit'])
            lag.assert_called_once()
            new.reset_mock(), lag.reset_mock()
            P.fetch_san_antonio(since_date='2026-11-16', limit=25)
            self.assertEqual(new.call_args[1]['limit'], 25)
            lag.assert_not_called()

    def test_a_weekly_run_that_starts_before_the_move_still_reads_both(self):
        with mock.patch.object(P, '_sa_fetch_portal', return_value=[]) as old, \
                mock.patch.object(P, '_samh_fetch', return_value=([], '2026-12-05')) as new, \
                mock.patch.object(P, '_note_source_lag'):
            P.fetch_san_antonio(since_date='2026-11-09', limit=50000)
            old.assert_called_once()
            new.assert_called_once()

    def test_the_reader_never_moves_the_citys_tiers(self):
        import jev_reader as jr
        self.assertEqual(jr.tier_policy(P.SAMH_SOURCE), 'fixed')
        self.assertEqual(jr.score_policy(P.SAMH_SOURCE, 90), 'official')


if __name__ == '__main__':
    unittest.main()
