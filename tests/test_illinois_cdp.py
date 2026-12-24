"""Illinois county health departments on CDP's public site: table rows,
details pages, scope and scoring (pages built in the site's markup, made-up
places)."""
import unittest

import dinescores_pipeline as P

ROW_HEAD = ('<tr><td class="ttc" style="border-right:0px;text-align:center;vertical-align:middle;">'
            '<table cellpadding="0" cellspacing="0" border="0"><tr><td id="ctl00_PageContent_'
            'VW_PUBLIC_ESTINSPTableControlRepeater_{ctl}_colPDF" style="text-align:center;">'
            '<a id="x" href="javascript:__doPostBack(&#39;ctl00$PageContent$VW_PUBLIC_ESTINSPTableControl'
            'Repeater${ctl}$FullReportButton&#39;,&#39;&#39;)">Full Report</a></td></tr></table></td>'
            '<td class="ttc"><table><tr><td id="ctl00_PageContent_VW_PUBLIC_ESTINSPTableControlRepeater_{ctl}'
            '_colViolations"><a id="y" href="javascript:__doPostBack(&#39;ctl00$PageContent$VW_PUBLIC_'
            'ESTINSPTableControlRepeater${ctl}$ViewDetailsButton&#39;,&#39;&#39;)">Details</a></td></tr>'
            '</table></td>')


def _row(ctl, date, number, name, address, types, inspector='Pat Example', counts=('', '', '')):
    cells = [f'{date} ', f'{number}<br />\n{name}', '<br />\n'.join(address), '<br />\n'.join(types)]
    out = ROW_HEAD.format(ctl=ctl)
    out += ''.join(f'<td class="ttc" style="text-align:left;">{c}</td>' for c in cells)
    out += (f'<td id="ctl00_PageContent_VW_PUBLIC_ESTINSPTableControlRepeater_{ctl}_colInspector" '
            f'class="ttc" style="text-align:left;">{inspector}</td>')
    for key, val in zip(('Repeat', 'Risk', 'GoodRetail'), counts):
        out += (f'<td id="ctl00_PageContent_VW_PUBLIC_ESTINSPTableControlRepeater_{ctl}_{key}Td" class="ttc" '
                f'style="text-align:center;"><span style="white-space:nowrap;">\n{val or "&nbsp;"}</span>\n </td>')
    return out + '</tr>'


TABLE = ('<table><tr><th><a id="ctl00_PageContent_INSP_TYPELabel">Inspection Type</a></th></tr>'
         + _row('ctl00', '12/21/2026', '167-1', 'EXAMPLE GRILL', ['100 N. MAIN STREET', 'SPRINGFIELD&nbsp;IL&nbsp;62701'],
                ['Original', 'Restaurant'], counts=('', '1', '2'))
         + _row('ctl01', '12/20/2026', '167-2', 'Sample Diner', ['200 East Oak Ave', 'Unit 4', 'Pekin IL 61554'],
                ['1st Re-Inspect', 'Restaurant'])
         + _row('ctl02', '12/19/2026', '167-3', 'Taco Truck Example', ['300 W Elm St', 'Peoria IL 61602'],
                ['Routine', 'Mobile Unit'])
         + _row('ctl03', '12/18/2026', '167-4', 'Faith Church Kitchen', ['400 S First St', 'Lincoln IL 62656'],
                ['Routine', 'Church'])
         + _row('ctl04', '12/17/2026', '167-5', 'Example Foods', ['P O BOX 9', 'PORTAGE WI 53901'],
                ['Routine', 'Restaurant'])
         + '</table>')

UNTYPED = _row('ctl00', '12/18/2026', '103-1', 'Red Example Restaurant',
               ['1130 Example Rd.', 'Dixon IL 61021'], ['Restaurant'], counts=('', '1', '1'))


def _vrow(n, item, title, comment):
    return (f'<tr id="ctl00_PageContent_VW_INSP_VIOLTableControlRepeater_ctl{n:02d}_critvio">\n'
            f'<td class="ttc" style="text-align:center;">{item}</td>\n'
            f'<td class="ttc"><table border="0" cellpadding="0" cellspacing="0"><tr><td>{title}</td></tr></table></td>\n'
            f'<td class="ttc" style="width:700px; word-wrap:break-word;">{comment}</td>\n</tr>\n')


def _details(name, date, comments, rows):
    return ('<td>Establishment and Inspection Information </td><table><tr><td class="fls">Name</td><td>'
            f'<table><tr><td class="dfv">{name}</td><td class="fls">Type</td><td class="dfv">Restaurant</td></tr>'
            '</table></td></tr><tr><td class="fls">Inspection Date</td>'
            f'<td class="dfv">{date}</td></tr><tr id="ctl00_PageContent_violcommrow"> <td class="fls" '
            f'style="vertical-align:top;">Comments</td> <td class="dfv" style="width:300px">{comments}</td></tr>'
            '</table><td class="dht"> Violations for this Inspection </td><table id="VW_INSP_VIOLTableControlGrid">'
            '<tr class="tch"><th>Violation Code</th></tr>'
            + ''.join(_vrow(i, *r) for i, r in enumerate(rows))
            + '</table><input type="hidden" name="ctl00$PageContent$VW_INSP_VIOLTableControl_PostbackTracker" />')


DETAILS = _details('EXAMPLE GRILL', '12/21/2026',
                   'Smoke free Illinois education: AS OF JANUARY 1, 2008, THE SMOKE-FREE ILLINOIS ACT REQUIRES IT. '
                   'Digital thermometer present. Kitchen was observed with a strong odor of sewage near the mop sink.',
                   [(16, 'Food-contact surfaces; cleaned and sanitized.',
                     '4-602.11(A)(1) Observed the ice machine baffle with a pink residue. (A) Except as specified '
                     'in (F), EQUIPMENT FOOD-CONTACT SURFACES and UTENSILS shall be cleaned. Clean the baffle.'),
                    (49, 'Non-food contact surfaces clean.',
                     '1ST REPEAT: Observed grease on the fryer cabinet. Clean as needed. 4-602.13 [C]'),
                    (49, 'Non-food contact surfaces clean.', 'Dust on the shelf above the prep table.'),
                    (51, 'Plumbing installed; proper backflow devices.',
                     '5-205.15 Observed a slow leak under the hand sink. Repair the leak.')])


class IllinoisCdpTest(unittest.TestCase):

    def test_table_rows(self):
        rows = {r['ctl']: r for r in P._ilc_rows(TABLE)}
        r = rows['ctl00']
        self.assertEqual((r['date'], r['number'], r['name']), ('2026-12-21', '167-1', 'EXAMPLE GRILL'))
        self.assertEqual((r['street'], r['city'], r['state'], r['zip']),
                         ('100 N. MAIN STREET', 'SPRINGFIELD', 'IL', '62701'))
        self.assertEqual((r['itype'], r['etype']), ('Original', 'Restaurant'))
        self.assertEqual(r['counts'], {'Repeat': 0, 'Risk': 1, 'GoodRetail': 2})
        self.assertTrue(r['details'])
        self.assertNotIn('Pat Example', repr(r))         # the inspector is never read
        self.assertEqual(rows['ctl01']['street'], '200 East Oak Ave Unit 4')

    def test_untyped_department(self):
        r = P._ilc_rows(UNTYPED)[0]
        self.assertEqual((r['itype'], r['etype']), ('', 'Restaurant'))
        self.assertEqual(P._ilc_scope(r), ('Red Example Restaurant', ''))

    def test_scope(self):
        rows = {r['ctl']: r for r in P._ilc_rows(TABLE)}
        self.assertEqual(P._ilc_scope(rows['ctl00']), ('Example Grill', ''))
        self.assertEqual(P._ilc_scope(rows['ctl01']), (None, 'not a routine visit'))
        self.assertEqual(P._ilc_scope(rows['ctl02'])[0], None)
        self.assertEqual(P._ilc_scope(rows['ctl03'])[0], None)
        self.assertEqual(P._ilc_scope(rows['ctl04']), (None, 'an address outside Illinois'))

    def test_routine_types(self):
        for t in ('Routine', 'Regular', 'Original', 'Regular/Routine', 'Routine 3', 'Routine & 1st Re-Inspect',
                  'Routine and Complaint', 'Original and Complaint'):
            self.assertTrue(P.ILC_ROUTINE_RE.match(t), t)
        for t in ('1st Re-inspect', 'Re-Inspection', 'Follow-up', 'Complaint Investigation (non-FBI)',
                  'Administrative Follow-Up', 'Opening', 'Spot Check', 'Licensure', 'Final - New'):
            self.assertFalse(P.ILC_ROUTINE_RE.match(t), t)

    def test_details_page(self):
        rep = P._ilc_report(DETAILS)
        self.assertEqual((rep['name'], rep['date']), ('EXAMPLE GRILL', '2026-12-21'))
        self.assertEqual([r[0] for r in rep['rows']], [16, 49, 49, 51])
        self.assertTrue(rep['rows'][0][2].startswith('4-602.11(A)(1) Observed'))

    def test_counts_match_lines_or_items(self):
        rows = P._ilc_report(DETAILS)['rows']
        self.assertTrue(P._ilc_counts_match(rows, {'Repeat': 0, 'Risk': 1, 'GoodRetail': 3}))   # lines
        self.assertTrue(P._ilc_counts_match(rows, {'Repeat': 0, 'Risk': 1, 'GoodRetail': 2}))   # items
        self.assertFalse(P._ilc_counts_match(rows, {'Repeat': 0, 'Risk': 0, 'GoodRetail': 2}))
        self.assertTrue(P._ilc_counts_match(rows, None))

    def test_lines(self):
        rows = P._ilc_report(DETAILS)['rows']
        cat, tier, text = P._ilc_line(*rows[0])
        self.assertEqual(tier, 'priority')               # 4-602.11(A)(1): the Food Code's tier
        self.assertIn('pink residue', text)
        self.assertNotIn('shall', text)                  # the rule's text is cut
        _, tier, text = P._ilc_line(*rows[1])
        self.assertEqual(tier, 'core')                   # the department's [C]
        self.assertIn('Repeat violation', text)
        self.assertNotIn('1ST', text)
        _, tier, _ = P._ilc_line(*rows[3])
        self.assertEqual(tier, 'core')                   # plumbing with no backflow is core
        _, tier, text = P._ilc_line(38, 'Insects, rodents, and animals not present.', '')
        self.assertEqual(text, 'Insects, rodents, and animals not present')
        _, tier, _ = P._ilc_line(58, 'Allergen awareness training for CFPM', 'No allergen training certificate.')
        self.assertEqual(tier, 'core')

    def test_record_scores_each_item_once(self):
        row = {r['ctl']: r for r in P._ilc_rows(TABLE)}['ctl00']
        loc = ('/ILENVPBL/ESTABLISHMENT/ShowViolationTablePage.aspx?ESTABLISHMENT=1&ESTTST_CTY=x'
               '&VIOLATION_INSPECTION=9&INSPECTION_NN=9')
        rec = P._ilc_record(row, 'Sangamon County Department of Public Health', 'Example Grill', '', loc, '9',
                            P._ilc_report(DETAILS))
        # 16 priority (5), 49 core once (1), 51 core (1)
        self.assertEqual(rec['risk_score'], 93)
        self.assertEqual(rec['source'], 'Sangamon County Department of Public Health (IL)')
        self.assertEqual(rec['source_id'], 'ilc_9')
        self.assertEqual((rec['address'], rec['city'], rec['zip']), ('100 N. Main Street', 'Springfield', '62701'))
        notes = [v[2] for v in rec['violations'] if v[0] == P.NOTE_CATEGORY]
        self.assertEqual(len(notes), 1)
        self.assertNotIn('Smoke', notes[0])
        self.assertIn('sewage', notes[0])
        self.assertEqual(rec['total_violations'], 4)


PA_TABLE = ('<table><tr><th><a id="ctl00_PageContent_INSP_TYPELabel">Inspection Type</a></th></tr>'
            + _row('ctl00', '12/21/2026', 'FS-1', 'Example Hoagies', ['100 Example Ave', 'Glen Mils&nbsp;PA&nbsp;19342'],
                   ['Routine', 'Take Out only Facility'], counts=('', '1', '0'))
            + _row('ctl01', '12/20/2026', 'FS-2', 'Example Middle School', ['200 Example Rd', 'Media PA 19063'],
                   ['Routine', 'School Food Facility with Private Vendor'])
            + _row('ctl02', '12/19/2026', 'FS-3', 'Example Taco Truck', ['300 Example St', 'Chester PA 19013'],
                   ['Routine', 'Mobile Food Facility'])
            + _row('ctl03', '12/18/2026', 'FS-4', 'Example Fire Company', ['400 Example St', 'Folcroft PA 19032'],
                   ['Routine', 'Tax Exempt Food Facility'])
            + _row('ctl04', '12/17/2026', 'FS-5', 'Example Catering', ['500 Example St', 'Trainer PA 19061'],
                   ['Routine', 'Commissary/Caterer'])
            + _row('ctl05', '12/16/2026', 'FS-6', 'Example Diner', ['600 Example St', 'Wilmington DE 19801'],
                   ['Routine', 'Food Facility < 50 Seats'])
            + '</table>')

PA_DETAILS = _details('EXAMPLE HOAGIES', '12/21/2026',
                      'This facility does not sell shellfish. This facility has a basement. '
                      'Closure Order: Due to imminent health hazards the establishment must discontinue operation. '
                      'The establishment cannot operate until approved by the Department to resume operations.',
                      [(38, 'Insects, rodents, and animals not present.',
                        'Observed live roaches under the prep table. Corrective action: PIC called pest control.')])


class DelawareCountyPaTest(unittest.TestCase):

    def test_scope(self):
        rows = {r['ctl']: r for r in P._ilc_rows(PA_TABLE)}
        site = P.DCPA_SITE
        self.assertEqual(P._ilc_scope(rows['ctl00'], site), ('Example Hoagies', ''))
        self.assertEqual(P._ilc_scope(rows['ctl01'], site), ('Example Middle School', 'school'))
        self.assertEqual(P._ilc_scope(rows['ctl02'], site), (None, 'establishment type Mobile Food Facility'))
        self.assertEqual(P._ilc_scope(rows['ctl03'], site)[0], None)
        self.assertEqual(P._ilc_scope(rows['ctl04'], site)[0], None)
        self.assertEqual(P._ilc_scope(rows['ctl05'], site), (None, 'an address outside Pennsylvania'))
        # Illinois keeps its own rules: a PA row is outside Illinois
        self.assertEqual(P._ilc_scope(rows['ctl00']), (None, 'an address outside Illinois'))

    def test_record(self):
        row = {r['ctl']: r for r in P._ilc_rows(PA_TABLE)}['ctl00']
        loc = ('/ILENVPBL/ESTABLISHMENT/ShowViolationTablePage.aspx?ESTABLISHMENT=2&ESTTST_CTY=np3R3XE8q8w%3d'
               '&VIOLATION_INSPECTION=7&INSPECTION_NN=7')
        rec = P._ilc_record(row, P.DCPA_SITE['dept'], 'Example Hoagies', '', loc, '7',
                            P._ilc_report(PA_DETAILS), P.DCPA_SITE)
        self.assertEqual(rec['source'], 'Delaware County Health Department (PA)')
        self.assertEqual((rec['state'], rec['metro'], rec['city']), ('PA', 'Philadelphia', 'Glen Mills'))
        self.assertEqual(rec['results'], 'Closed')       # the closure order caps the visit
        self.assertEqual(rec['risk_score'], P.VERDICT_FAIL_RISK_CAP)
        notes = ' '.join(v[2] for v in rec['violations'] if v[0] == P.NOTE_CATEGORY)
        self.assertNotIn('shellfish', notes)
        self.assertNotIn('basement', notes)
        self.assertIn('discontinue operation', notes)

    def test_closure_for_a_fire_does_not_cap(self):
        row = {r['ctl']: r for r in P._ilc_rows(PA_TABLE)}['ctl00']
        details = _details('EXAMPLE HOAGIES', '12/21/2026',
                           'Closure Order: the establishment must discontinue operation due to fire damage.', [])
        rec = P._ilc_record(row, P.DCPA_SITE['dept'], 'Example Hoagies', '', 'x', '8',
                            P._ilc_report(details), P.DCPA_SITE)
        self.assertEqual((rec['results'], rec['risk_score']), ('', 100))


if __name__ == '__main__':
    unittest.main()
