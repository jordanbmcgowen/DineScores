"""Florida FDACS: the search page, the visit list and the report PDF (rows in
the PDF reader's shape) into records. Made-up places and people."""
import unittest
from unittest import mock

import dinescores_pipeline as P

SEARCH = ('<div><h3>Search Results</h3><table id="ctl00_cphMain_gvFoodEntity"><tr><th>FE Name</th></tr>'
          '<tr class="gridnormal"><td><a href="../Visit/VisitList.aspx?id=111">EXAMPLE MARKET # 12</a></td>'
          '<td>900001</td><td><span id="x_lblAddress">1 MAIN ST ORLANDO FL 32801</span></td><td>'
          '<span id="x_lblRating">Met Sanitation Inspection Requirements</span></td><td>'
          '<span id="x_lblinspectionDate">12/09/2026</span></td></tr>'
          '<tr class="gridalternate"><td><a href="../Visit/VisitList.aspx?id=222">VW EXAMPLE WATER</a></td>'
          '<td>900002</td><td><span id="x_lblAddress">2 MAIN ST ORLANDO FL 32801</span></td><td>'
          '<span id="x_lblRating">Focused Inspection</span></td><td>'
          '<span id="x_lblinspectionDate">12/09/2026</span></td></tr></table></div>')


def visits(name, address, ftype, rows):
    body = ''.join(f'<tr><td><a href="Default.aspx?id={v}" target="_blank">{v}</a></td><td>{d}</td><td>{s}</td></tr>'
                   for v, d, s in rows)
    return (f'<h2>Food Establishment (FE) Inspection Information</h2><p><span id="ctl00_cphMain_lblFEName" '
            f'style="font-weight:bold;">{name}</span><br /><span id="ctl00_cphMain_lblFEAddress">{address}</span><br />'
            f'<span id="ctl00_cphMain_lblFENumber">900001</span><br /><span id="ctl00_cphMain_lblFEType">{ftype}</span>'
            f'</p><table id="ctl00_cphMain_gvVisitList"><tr><th>Visit #</th></tr>{body}</table>')


def r(y, *cells):
    return [(y, x, False, t) for x, t in cells]


PAGE1 = [
    r(-60, (474, 'Visit #: 9999-1234-5678-90')),
    r(-70, (212, 'FOOD SAFETY INSPECTION REPORT'), (474, 'Bureau of Food Inspection')),
    r(-120, (18, 'Name:'), (60, 'Example Market # 12'), (396, 'Establishment #:'), (474, '900001')),
    r(-132, (18, 'Owner:'), (60, 'Example Holdings LLC'), (396, 'Date of Visit:'), (474, 'December 09, 2026')),
    r(-144, (18, 'Type:'), (60, 'Supermarket'), (396, 'Inspected By:'), (474, 'PAT EXAMPLE')),
    r(-156, (18, 'Address:'), (60, '1 Main ST Orlando, FL 32801-0001')),
    r(-170, (18, 'INSPECTION SUMMARY - Re-Inspection Required')),
    r(-182, (18, 'The following violations observed during the inspection must be corrected.')),
    r(-200, (18, 'OBSERVATIONS AND CORRECTIVE ACTIONS')),
    r(-220, (18, 'INSPECTION: RISK BASED')),
    r(-232, (18, 'Violation No.'), (84, 'Citation Description and Observation'), (519, 'Repeat'), (569, 'COS')),
    r(-244, (42, '20'), (84, 'Citation Description:'), (170, 'Cold held time/temperature control for safety food'),
      (575, 'x')),
    r(-256, (44, 'P'), (84, 'not maintained at 41°F or below. 3-501.16(A)(2) P')),
    r(-268, (84, 'Observation:'), (138, 'Deli case: sliced turkey at 52 F. COS, discarded by the')),
    r(-280, (84, 'person in charge.')),
    r(-292, (84, 'Initial if all stated observations have been corrected: COS')),
    r(-304, (42, '20'), (84, 'Citation Description:'), (170, 'Hot held food not maintained at 135°F.'), (575, 'o')),
    r(-316, (44, 'P'), (84, 'Observation:'), (138, 'Hot case: chicken at 120 F.')),
    r(-330, (18, 'Print Date: 12/10/2026')),
    r(-340, (18, 'Page 1 of 2')),
]
PAGE2 = [
    r(-40, (42, '24'), (84, 'Citation Description:'), (170, 'No written procedures for vomitus clean-up.'),
      (534, 'Y'), (575, 'o')),
    r(-52, (43, 'Pf'), (84, 'Observation:'), (138, 'No written procedure. Guidance provided.')),
    r(-64, (18, 'INSPECTION: GRP')),
    r(-76, (42, '47'), (84, 'Citation Description:'), (170, 'Nonfood-contact surface not clean. 4-602.13'), (575, 'o')),
    r(-88, (84, 'Observation:'), (138, 'Grease on fryer cabinet doors.')),
    r(-100, (42, '99'), (534, 'Y'), (575, 'o')),
    r(-112, (84, 'Citation Description:'), (170, 'The food establishment permit is not conspicuously displayed.')),
    r(-124, (84, 'Observation:'), (138, 'Permit not displayed.')),
    r(-136, (18, 'INSPECTION: HEMP RETAIL')),
    r(-148, (42, '75'), (84, 'Citation Description:'), (170, 'Hemp extract label missing batch number.'), (575, 'o')),
    r(-160, (84, 'Observation:'), (138, 'Hemp gummies without a batch number. Stop Sale order issued.')),
    r(-172, (18, 'COMMENTS')),
    r(-184, (18, 'When citations have been corrected and initialed, an electronic copy may be emailed to x.')),
    r(-196, (18, 'Walk-in cooler was being serviced during the visit.')),
    r(-208, (18, 'A copy of this report has been provided to the person in charge.')),
    r(-220, (336, 'SAM EXAMPLE, MANAGER')),
    r(-330, (18, 'Print Date: 12/10/2026')),
    r(-340, (18, 'Page 2 of 2')),
]
SUPPLEMENTAL = [
    r(-60, (147, 'FOOD SAFETY INSPECTION SUPPLEMENTAL REPORT')),
    r(-80, (18, 'Supplemental Key #:'), (156, '1')),
    r(-340, (18, 'Page 1 of 2')),
]


class FdacsTest(unittest.TestCase):
    def test_rows_and_entity(self):
        rows, full = P._fdacs_rows(SEARCH)
        self.assertEqual([x['id'] for x in rows], ['111', '222'])
        self.assertFalse(full)
        self.assertEqual(P._fdacs_rows('<p>Search Results No Data Found</p>'), ([], False))
        ent = P._fdacs_entity(visits('EXAMPLE MARKET # 12', '1 Main ST, Orlando, FL 32801 (Orange  County)',
                                     'Supermarket', [('9999123456789', '12/9/2026', 'Re-Inspection Required')]))
        self.assertEqual((ent['street'], ent['city'], ent['zip'], ent['county'], ent['type']),
                         ('1 Main ST', 'Orlando', '32801', 'Orange', 'Supermarket'))
        self.assertEqual(ent['visits'], [('9999123456789', '2026-12-09', 'Re-Inspection Required')])
        self.assertTrue(P.FDACS_GRADED_RE.match('Re-Inspection Required'))
        self.assertTrue(P.FDACS_GRADED_RE.match('Met Sanitation Inspection Requirements - Check-back Needed'))
        self.assertTrue(P.FDACS_GRADED_RE.match('Operating Without a Valid Food Permit; Re-Inspection Required'))
        self.assertFalse(P.FDACS_GRADED_RE.match('Focused Inspection'))
        self.assertFalse(P.FDACS_GRADED_RE.match('Met Preoperational Inspection Requirements'))
        self.assertFalse(P.FDACS_GRADED_RE.match('Product Re-inspection Required'))

    def test_report(self):
        # the reader hands pages over out of order, the supplemental notice first
        with mock.patch.object(P, '_oc_pdf_text_rows', return_value=[SUPPLEMENTAL, PAGE2, PAGE1]):
            rep, why = P._fdacs_report(b'%PDF', '99991234567890')
        self.assertEqual(why, '')
        self.assertEqual((rep['day'], rep['summary'], rep['type']), ('2026-12-09', 'Re-Inspection Required', 'Supermarket'))
        self.assertEqual([(i['section'], i['item'], i['tier'], i['cos'], i['repeat']) for i in rep['items']], [
            ('RISK BASED', 20, 'priority', True, False), ('RISK BASED', 20, 'priority', False, False),
            ('RISK BASED', 24, 'priority_foundation', False, True), ('GRP', 47, 'core', False, False),
            ('GRP', 99, 'core', False, True), ('HEMP RETAIL', 75, 'core', False, False)])
        self.assertEqual(rep['items'][0]['words'], 'Deli case: sliced turkey at 52 F. COS, discarded by the person in charge.')
        place, why = P._fdacs_place(P._fdacs_entity(visits(
            'EXAMPLE MARKET # 12', '1 Main ST, Orlando, FL 32801 (Orange  County)', 'Supermarket', [])))
        rec = P._fdacs_record(place, '99991234567890', rep)
        # item 20 once (priority), 24 priority foundation, 47 core: 100 - 5 - 2 - 1
        self.assertEqual(rec['risk_score'], 92)
        self.assertEqual((rec['priority_violations'], rec['priority_foundation_violations'], rec['core_violations']),
                         (1, 1, 1))
        lines = [v[2] for v in rec['violations'] if v[0] != P.NOTE_CATEGORY]
        notes = [v[2] for v in rec['violations'] if v[0] == P.NOTE_CATEGORY]
        self.assertEqual(lines[0], '20: Deli case: sliced turkey at 52 F. COS, discarded by the person in charge. '
                                   'Corrected on site.')
        self.assertIn('24: No written procedure. Guidance provided. Repeat violation.', lines)
        self.assertTrue(any(n.startswith('99: Permit not displayed') for n in notes))
        self.assertTrue(any(n.startswith('75: Hemp gummies') for n in notes))
        self.assertTrue(any('Walk-in cooler was being serviced' in n for n in notes))
        self.assertFalse(any('EXAMPLE' in v[2] or 'emailed' in v[2] for v in rec['violations']))
        self.assertEqual((rec['name'], rec['address'], rec['city'], rec['state'], rec['zip']),
                         ('Example Market # 12', '1 Main St', 'Orlando', 'FL', '32801'))
        self.assertEqual(rec['source_url'], P.FDACS_REPORT + '99991234567890')
        self.assertEqual(rec['results'], 'Re-Inspection Required')

    def test_pages_must_number(self):
        with mock.patch.object(P, '_oc_pdf_text_rows', return_value=[PAGE1]):
            self.assertEqual(P._fdacs_report(b'%PDF', '')[1], 'pages that do not read')
        with mock.patch.object(P, '_oc_pdf_text_rows', return_value=[[]]):
            self.assertEqual(P._fdacs_report(b'%PDF', '')[1], 'a scanned report')

    def test_types(self):
        ent = {'name': 'X', 'street': '1 A St', 'city': 'Orlando', 'zip': '32801', 'county': 'Orange'}
        for ftype, ships in (('Supermarket', True), ('Convenience Store Limited FS', True), ('Retail Bakery', True),
                             ('Meat Market Retail', True), ('Minor Outlet w/Limited Food Service', True),
                             ('Specialty Food Shops', True), ('Vended Water', False), ('Specialty Shop - Hemp', False),
                             ('Cold Storage', False), ('Mobile Vendor (Free)', False), ('Coffee/Tea Processor', False),
                             ('Minor Outlet with Perishables', False)):
            got, why = P._fdacs_place(dict(ent, type=ftype))
            self.assertEqual(got is not None, ships, ftype)

    def test_fetch(self):
        form = ('<form><input type="hidden" name="__VIEWSTATE" value="v" /><select name="ctl00$cphMain$ddlCounty">'
                + ''.join(f'<option value="{i}">County{i}</option>' for i in range(1, 67))
                + '<option value="99">Orange</option></select></form>')
        pages = {
            P.FDACS_VISITS + '111': visits('EXAMPLE MARKET # 12', '1 Main ST, Orlando, FL 32801 (Orange  County)',
                                          'Supermarket', [('99991234567890', '12/9/2026', 'Re-Inspection Required'),
                                                          ('99991234567891', '12/1/2026', 'Focused Inspection')]),
        }

        class Resp:
            def __init__(self, text=b''):
                self.text = text if isinstance(text, str) else ''
                self.content = text if isinstance(text, bytes) else b''

        def fake_get(session, url, data=None):
            if url == P.FDACS_SEARCH:
                if data is None:
                    return Resp(form)
                return Resp(SEARCH if data['ctl00$cphMain$txtFromDate'] == '12/09/2026' else
                            '<p>Search Results No Data Found</p>')
            if url.startswith(P.FDACS_REPORT):
                return Resp(b'%PDF')
            return Resp(pages[url])

        with mock.patch.object(P, '_fdacs_get', side_effect=fake_get), \
                mock.patch.object(P, '_oc_pdf_text_rows', return_value=[PAGE2, PAGE1]), \
                mock.patch.dict('os.environ', {'BACKFILL_UNTIL_DATE': '2026-12-10'}):
            recs = P.fetch_fdacs(since_date='2026-12-08', counties=['Orange'])
        self.assertEqual([(r['name'], r['inspection_date'], r['risk_score']) for r in recs],
                         [('Example Market # 12', '2026-12-09', 92)])


if __name__ == '__main__':
    unittest.main()
