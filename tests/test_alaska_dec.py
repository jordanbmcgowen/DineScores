"""Alaska DEC (adec.safefoodinspection.com): result rows, the violations
postback and the 50-item report, built in the site's layout with made-up
places. No network."""
import os
import sys
import unittest

sys.path.insert(0, os.path.join(os.path.dirname(__file__), '..'))
import dinescores_pipeline as dp  # noqa: E402


def _row(name, addr, day, typ, ctl, count, past=()):
    link = ('<a onclick="lnkViolations_OnClientClick(this);" href="javascript:WebForm_DoPostBackWithOptions('
            'new WebForm_PostBackOptions(&quot;ctl00$MainContent$gvInspections$%s$lnkViolations&quot;, &quot;&quot;,'
            ' true, &quot;&quot;, &quot;&quot;, false, true))">%s</a>'
            % (ctl, f'Violation(s) {count}' if count else ''))
    past_html = ''
    for k, (pday, ptyp, pcount) in enumerate(past):
        pctl = f'{ctl}$gvPastInspections$ctl{k + 2:02d}'
        plink = ('<a onclick="x" href="javascript:WebForm_DoPostBackWithOptions(new WebForm_PostBackOptions('
                 '&quot;ctl00$MainContent$gvInspections$%s$lnkViolations&quot;, &quot;&quot;, true))">'
                 'Violation(s) %d</a>' % (pctl, pcount)) if pcount else ''
        past_html += ('<tr class="GridItem" NonFormattedNameAddress="x">'
                      f'<td align="center">{pday}</td><td align="center" style="width:10%;">{ptyp}</td>'
                      f'<td align="center">{plink}</td><td align="center">'
                      f'<input type="image" name="ctl00$MainContent$gvInspections${pctl}$btnInspectionReport" />'
                      '</td></tr>')
    return ('<tr class="GridItem" NonFormattedNameAddress="x">\n\t<td style="width:20%;">\n'
            f'   {name}<BR><div style="font-size:9px; font-style:italic">{addr} </div>'
            ' <div style="font-size:9px; font-style:italic">907-555-0100 </div>\n'
            f'</td><td align="center" style="width:10%;">{day}</td><td align="center" style="width:10%;">{typ}</td>'
            f'<td align="center" style="width:10%;">0</td><td align="center" style="width:10%;">{link}</td>'
            '<td align="center" style="width:3%;">'
            f'<input type="image" name="ctl00$MainContent$gvInspections${ctl}$btnInspectionReport" /></td>'
            '<td style="width:10%;"><table class="Grid">'
            '<tr class="GridHeader"><th>Most Recent Inspection</th></tr>'
            f'{past_html}</table></td></tr>')


VIOLATIONS = """<span id="MainContent_lblHeader">Inspection Violations: 11/24/2026</span>
<span id="MainContent_rptViolations_lblRegulatorCodeType_0" class="x">31.222(a)(8)</span>
<span id="MainContent_rptViolations_lblCodeExplanation_0">Code Explanation</span>
<div class="y">[Food Protected from Cross-Contamination] Food is protected from contamination by separating.</div>
<span id="MainContent_rptViolations_lblCommentsHeader_0">Inspector Comments</span><br/>
-- Raw eggs were stored above a tray of ready-to-eat salad. Moved during the inspection.</div>
<span id="MainContent_rptViolations_lblRegulatorCodeType_1" class="x">31.330(a)</span>
<span id="MainContent_rptViolations_lblCodeExplanation_1">Code Explanation</span>
<div class="y">[Food Worker Cards] Each food worker employed in the establishment holds a valid card.</div>
<span id="MainContent_rptViolations_lblCommentsHeader_1">Inspector Comments</span><br/>
</div>
"""


def _cells(y, *pairs):
    return [(y, x, False, t) for x, t in pairs]


def _report_pages(cited=((3, '31.330(a)'), (12, '31.222(a)(8)')), counts=(2, 0), optype='FF-1 Food Service',
                  comment=('Staff were preparing lunch. Contact the office at 907-555-0100 with questions.',),
                  out=(3, 12), cos=(12,)):
    p0 = [
        _cells(751, (209, 'Food Establishment Inspection')),
        _cells(739, (177, 'Alaska Department of Environmental Conservation')),
        _cells(692, (21, 'Permit ID'), (165, 'Establishment Name'), (453, 'Type of Operation')),
        _cells(685, (21, '7001'), (165, 'Northern Lights Diner'), (453, optype)),
        _cells(625, (21, 'Responsible Party'), (165, 'Email'), (453, 'Person in Charge')),
        _cells(618, (21, 'Someone'), (165, 'owner@example.com'), (453, 'Pat Example')),
        _cells(653, (21, 'Physical Location'), (453, 'Telephone')),
        _cells(645, (21, '123'), (40, ' Example RD'), (453, '(907) 555-0100')),
        _cells(637, (21, 'Fairbanks, AK '), (56, '99701')),
        _cells(604, (21, 'Purpose of Inspection'), (363, 'Permit Posted')),
        _cells(596, (21, 'Routine'), (363, 'Yes')),
        _cells(522, (21, 'Compliance Status'), (264, 'COS'), (291, 'R'), (309, 'Compliance Status')),
    ]
    y = 500
    for item in range(1, 14):
        status = 'Out' if item in out else 'In'
        row = [(21, str(item)), (36, status), (58, f'Item {item} title')]
        if item in cos:
            row.append((264, 'X'))
        p0.append(_cells(y, *row))
        y -= 18
    y = 500
    for item in range(14, 26):
        p0.append(_cells(y, (309, str(item)), (325, 'Out' if item in out else 'N/A'), (348, f'Item {item}')))
        y -= 18
    p1 = [
        _cells(593, (21, 'Compliance Status'), (246, 'COS'), (272, 'R')),
        _cells(563, (21, '26'), (58, 'Adequate equipment'), (291, '37'), (329, 'In-use utensils')),
        _cells(241, (210, 'N'), (217, 'UMBER OF '), (262, 'R'), (269, 'ISK '), (285, 'F'), (291, 'ACTOR /  '),
               (328, 'I'), (331, 'NTERVENTIONS: '), (399, str(counts[0]))),
        _cells(230, (222, 'N'), (229, 'UMBER OF '), (274, 'G'), (282, 'OOD '), (302, 'R'), (309, 'ETAIL '),
               (335, 'P'), (341, 'RACTICES: '), (387, str(counts[1]))),
        _cells(211, (230, 'OBSERVATIONS AND CORRECTIVE ACTIONS')),
    ]
    y = 200
    p1.append(_cells(y, (34, 'Item Number'), (97, 'Violation of Code'), (162, 'Violations cited in this report')))
    p1.append(_cells(y - 8, (311, '18 AAC 31.900(e).')))
    y -= 20
    for item, section in cited:
        p1.append(_cells(y, (161, f'[Rule {item}] The operator shall keep insects and rodents out.')))
        p1.append(_cells(y - 8, (51, str(item)), (106, section), (543, '12/1/2026')))
        p1.append(_cells(y - 20, (165, f'Observed item {item} out of compliance.')))
        y -= 34
    p2 = [_cells(763, (22, 'Inspection Published Comment:'))]
    y = 740
    for line in comment:
        p2.append(_cells(y, (22, line)))
        y -= 12
    p2.append(_cells(600, (29, 'Visit Date'), (71, 'Received By (Printed Name)'), (316, 'Inspected By')))
    p2.append(_cells(590, (21, '11/24/2026'), (68, 'Pat Example'), (291, 'Ivy Inspector')))
    return [p0, p1, p2]


ROW = {'name': 'NORTHERN LIGHTS DINER', 'address': '123 Example RD  Fairbanks, AK 99701', 'visits': []}


class AlaskaDecTest(unittest.TestCase):
    def test_rows(self):
        page = ('<table>' + _row('NORTHERN LIGHTS DINER', '123 Example RD  Fairbanks, AK 99701', '11/24/2026',
                                 'Routine', 'ctl02', 2, past=[('04/17/2025', 'Routine', 1),
                                                              ('03/01/2024', 'Follow-Up - LOC', 0)])
                + _row('BIRCH CAFE', '9 Spruce ST  Juneau, AK 99801', '11/20/2026', 'Routine', 'ctl03', 0)
                + '</table>')
        rows = dp._adec_rows(page)
        self.assertEqual(len(rows), 2)
        self.assertEqual(rows[0]['name'], 'NORTHERN LIGHTS DINER')
        self.assertEqual(rows[0]['address'], '123 Example RD  Fairbanks, AK 99701')
        day, typ, btn, vt, n = rows[0]['visits'][0]
        self.assertEqual((day, typ, n), ('2026-11-24', 'Routine', 2))
        self.assertTrue(btn.endswith('ctl02$btnInspectionReport') and vt.endswith('ctl02$lnkViolations'))
        self.assertEqual([(v[0], v[4]) for v in rows[0]['visits'][1:]], [('2025-04-17', 1), ('2024-03-01', 0)])
        self.assertEqual(rows[0]['visits'][2][3], '')
        self.assertEqual(rows[1]['visits'][0][3:], ('', 0))
        self.assertNotIn('907', str(rows))

    def test_violations(self):
        day, viol = dp._adec_violations(VIOLATIONS)
        self.assertEqual(day, '2026-11-24')
        self.assertEqual([v[0] for v in viol], ['31.222(a)(8)', '31.330(a)'])
        self.assertTrue(viol[0][2].startswith('Raw eggs were stored'))
        self.assertTrue(viol[1][1].startswith('[Food Worker Cards]'))
        self.assertEqual(viol[1][2], '')

    def test_report(self):
        rep = dp._adec_report(pages=_report_pages())
        self.assertEqual(rep['form'], 'Food Establishment Inspection')
        self.assertEqual((rep['permit'], rep['optype'], rep['purpose']), ('7001', 'FF-1 Food Service', 'Routine'))
        self.assertEqual(rep['counts'], (2, 0))
        self.assertEqual(rep['cited'], [(3, '31.330(a)'), (12, '31.222(a)(8)')])
        self.assertEqual(rep['status'][3], 'Out')
        self.assertEqual(rep['cos'], {12})
        self.assertTrue(rep['comment'][0].startswith('Staff were preparing lunch'))
        self.assertNotIn('Pat Example', ' '.join(rep['comment']))
        self.assertEqual(rep['name'], 'Northern Lights Diner')
        self.assertEqual(rep['day'], '2026-11-24')
        self.assertEqual((rep['street'], rep['town'], rep['zip']), ('123 Example RD', 'Fairbanks', '99701'))
        # each block: the rule's paragraph, then the inspector's words
        self.assertEqual([(o[0], o[1], o[3]) for o in rep['obs']],
                         [(3, '31.330(a)', 'Observed item 3 out of compliance.'),
                          (12, '31.222(a)(8)', 'Observed item 12 out of compliance.')])
        self.assertTrue(rep['obs'][0][2].startswith('[Rule 3]'))
        self.assertNotIn('Ivy', str(rep))
        self.assertNotIn('(907)', str(rep))   # the telephone cell

    def test_record(self):
        rep = dp._adec_report(pages=_report_pages())
        day, viol = dp._adec_violations(VIOLATIONS)
        self.assertEqual(dp._adec_unread(rep, viol, 2), '')
        rec, why = dp._adec_record(ROW, '2026-11-24', rep, viol, dp.ADEC_URL)
        self.assertEqual(why, '')
        self.assertEqual((rec['name'], rec['address'], rec['city'], rec['zip'], rec['state']),
                         ('Northern Lights Diner', '123 Example Rd', 'Fairbanks', '99701', 'AK'))
        # the list's order is not the report's: lines pair by section
        cited = [v for v in rec['violations'] if v[0] != dp.NOTE_CATEGORY]
        self.assertTrue(cited[0][2].startswith('3: Food Worker Cards'))
        self.assertIn('Raw eggs were stored', cited[1][2])
        self.assertIn('Moved during the inspection', cited[1][2])
        # item 3 (food worker cards) is core; 12 (FDA 15, food separated) priority
        self.assertEqual([v[1] for v in cited], ['core', 'priority'])
        self.assertEqual(rec['risk_score'], 100 - 5 - 1)
        self.assertEqual(rec['source_id'], 'adec_7001_20261124')
        notes = [v for v in rec['violations'] if v[0] == dp.NOTE_CATEGORY]
        self.assertEqual(len(notes), 1)
        self.assertNotIn('907', notes[0][2])

    def test_unread_and_scope(self):
        rep = dp._adec_report(pages=_report_pages(counts=(1, 0)))
        day, viol = dp._adec_violations(VIOLATIONS)
        self.assertIn('counts', dp._adec_unread(rep, viol, 2))
        rep = dp._adec_report(pages=_report_pages())
        self.assertIn('number the link', dp._adec_unread(rep, viol, 3))
        rep = dp._adec_report(pages=_report_pages(optype='FF-4 Labor Camp Food Service'))
        self.assertIsNone(dp._adec_record(ROW, '2026-11-24', rep, viol, dp.ADEC_URL)[0])
        rep = dp._adec_report(pages=_report_pages(optype='FE-1 School Food Service'))
        rec, _ = dp._adec_record(dict(ROW, name='EXAMPLE MIDDLE SCHOOL KITCHEN'), '2026-11-24', rep, viol,
                                 dp.ADEC_URL)
        self.assertEqual(rec['facility_kind'], 'school')
        rep = dp._adec_report(pages=_report_pages(optype='FF-2 Church/Institution Food Service'))
        self.assertIsNone(dp._adec_record(dict(ROW, name='FIRST LODGE HALL'), '2026-11-24', rep, viol,
                                          dp.ADEC_URL)[0])

    def test_preoperational(self):
        rep = dp._adec_report(pages=_report_pages(cited=(), counts=(0, 0), out=(), cos=(),
                                                  comment=('For the pre-operational inspection, there was no food.',)))
        rec, why = dp._adec_record(ROW, '2026-11-24', rep, [], dp.ADEC_URL)
        self.assertIsNone(rec)
        self.assertIn('pre-operational', why)

    def test_past_visit_reads_the_report(self):
        rep = dp._adec_report(pages=_report_pages())
        viol = [(code, rule, words) for _i, code, rule, words in rep['obs']]
        self.assertEqual(dp._adec_unread(rep, viol, 2), '')
        rec, _ = dp._adec_record(ROW, '2026-11-24', rep, viol, dp.ADEC_URL)
        cited = [v[2] for v in rec['violations'] if v[0] != dp.NOTE_CATEGORY]
        self.assertEqual(cited[0], '3: Observed item 3 out of compliance.')
        # the rule's words (insects and rodents) never reach a line
        self.assertNotIn('rodents', ' '.join(cited))

    def test_carried_row(self):
        cited = ((1, '31.325(a)'), (11, '31.420(b)'), (11, '31.420(b)'))
        rep = dp._adec_report(pages=_report_pages(cited=cited, out=(1, 11), cos=()))
        self.assertEqual(rep['cited'], [(1, '31.325(a)'), (11, '31.420(b)')])


if __name__ == '__main__':
    unittest.main()
