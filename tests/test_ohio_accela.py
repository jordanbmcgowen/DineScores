"""Ohio health districts on the state's Accela site: the HEA 5302 report
read from rows in the PDF reader's shape, scope and scoring (made-up places
and people)."""
import collections
import unittest

import dinescores_pipeline as P

C, B = P.OHA_CHECK, P.OHA_BOX


def _status(y, x0, item, checked, title, col=0):
    """A grid row: the item number, its IN / OUT / N/A boxes, the title."""
    xs = (29.2, 49.8, 79.3) if col == 0 else (338.8, 364.0, 390.0)
    labels = ('IN', 'OUT', 'N/A')
    row = [(y, 14.5 if col == 0 else 325.6, False, str(item))]
    for x, label in zip(xs, labels):
        row.append((y, x, False, C if label == checked else B))
        row.append((y, x + 8.1, False, label + '  '))
    row.append((y, 105.7 if col == 0 else 393.3, False, title))
    return row


PAGE1 = [
    [(770.1, 273.7, True, 'State of Ohio')],
    [(755.4, 226.2, True, 'Food Inspection Report')],
    [(703.4, 12.8, True, 'Name of facility'), (703.4, 255.0, True, 'Check one'),
     (703.4, 395.6, True, 'License Number'), (703.4, 492.6, True, 'Date')],
    [(694.4, 12.8, False, 'Example Grill'), (694.4, 395.6, False, '2500-PFFL-19-000001'),
     (694.4, 492.6, False, '10/06/2026')],
    [(691.1, 255.0, False, C), (691.1, 263.1, False, 'FSO    '), (691.1, 288.4, False, B), (691.1, 296.6, False, 'RFE')],
    [(678.1, 12.8, True, 'Address'), (678.1, 255.0, True, 'City/State/Zip Code')],
    [(669.1, 12.8, False, '100 EXAMPLE RD'), (669.1, 255.0, False, 'Reynoldsburg OH 43068')],
    [(658.1, 11.8, True, 'License holder'), (658.1, 253.9, True, 'Inspection Time'),
     (658.1, 491.5, True, 'Category/Descriptive')],
    [(649.1, 11.8, False, 'Pat Owner'), (649.1, 491.5, False, 'Commercial FSO < 25,000 ')],
    [(640.1, 491.5, False, 'sq. ft. - Risk Level III')],
    [(631.1, 11.8, True, 'Type of inspection (check all that apply)')],
    [(622.1, 11.8, False, C), (622.1, 19.9, False, 'Standard     '), (622.1, 63.5, False, B),
     (622.1, 71.6, False, 'Critical Control Point (FSO)  ')],
    [(613.1, 11.8, False, B), (613.1, 19.9, False, 'Foodborne   '), (613.1, 65.3, False, B),
     (613.1, 72.7, False, '30 Day ')],
    [(592.1, 134.1, True, 'FOODBORNE ILLNESS RISK FACTORS AND PUBLIC HEALTH INTERVENTIONS')],
] + [_status(560 - 12 * i, 0, i, 'OUT' if i == 22 else 'IN', f'Item {i} title') for i in range(1, 30)] \
  + [_status(560 - 12 * (i - 29), 0, i, 'N/A', f'Item {i} title', col=1) for i in range(30, 38)] \
  + [[(29.6, 12.8, False, 'HEA 5302B Ohio Department of Health (04/24)')]]

PAGE2 = [
    [(770.1, 273.7, True, 'State of Ohio')],
    [(726.1, 12.8, True, 'Name of Facility'), (726.1, 337.8, True, 'Type of Inspection'), (726.1, 516.5, True, 'Date')],
    [(717.1, 12.8, False, 'Example Grill'), (717.1, 337.8, False, 'Standard'), (717.1, 516.5, False, '10/06/2026')],
] + [_status(690 - 12 * (i - 38), 0, i,
             'OUT' if i == 45 else 'IN',
             'Insects, rodents, and animals not present/outer' if i == 45 else f'Item {i} title') for i in range(38, 54)] \
  + [_status(690 - 12 * (i - 54), 1, i, 'OUT' if i == 56 else 'IN', f'Item {i} title', col=1)
     for i in range(54, 67)] \
  + [
    [(302.7, 216.7, True, 'Observations and Corrective Actions')],
    [(271.3, 12.8, True, 'Item No.'), (271.3, 52.4, True, 'Code Section'), (271.3, 129.2, True, 'Priority Level'),
     (271.3, 190.6, True, 'Comment'), (271.3, 553.6, True, 'COS'), (271.3, 584.2, True, 'R')],
    [(257.3, 12.8, False, '22'), (257.3, 52.4, False, '3.4(F)(1)(b)'), (257.3, 129.2, False, 'C'),
     (257.3, 190.6, False, '3717-1-03.4(F)(1)(b) TCS foods not being cold held at the proper temperature. '),
     (257.4, 558.7, False, C), (257.4, 583.6, False, B)],
    [(248.3, 190.6, False, 'Observation: Sliced tomatoes at '), (248.3, 300.0, False, '50'),
     (248.3, 310.0, False, '\u00b0F in the prep cooler. Jordan Example stated the cooler was new.')],
    [(239.3, 190.6, False, 'Correction: Keep TCS food at 41\u00b0F or below.')],
    [(220.0, 12.8, False, '22'), (220.0, 52.4, False, '3.4(F)(1)(b)'), (220.0, 129.2, False, 'C'),
     (220.0, 190.6, False, '3717-1-03.4(F)(1)(b) TCS foods not being cold held. Cut melon at 48\u00b0F.'),
     (220.0, 558.7, False, B), (220.0, 583.6, False, C)],
    [(200.0, 12.8, False, '35'), (200.0, 52.4, False, 'VII'), (200.0, 129.2, False, 'C'),
     (200.0, 190.6, False, 'SEE ITEM #22'), (200.0, 558.7, False, B), (200.0, 583.6, False, B)],
    [(180.0, 12.8, False, 'THIS IS A STANDARD INSPECTION. Kitchen was very clean.')],
    [(171.0, 12.8, False, 'Manager Certification in food safety: Jordan Example')],
    [(167.5, 12.8, True, 'Person in Charge'), (167.5, 514.2, True, 'Date:')],
    [(158.5, 12.8, False, 'Jordan Example'), (158.5, 514.2, False, '10/06/2026')],
    [(29.6, 12.8, False, 'HEA 5302B Ohio Department of Health (04/24)')],
]


class OhioAccelaReportTest(unittest.TestCase):

    def setUp(self):
        self.rep = P._oha_report(pages=[PAGE1, PAGE2])

    def test_header(self):
        r = self.rep
        self.assertEqual((r['name'], r['licence'], r['date']), ('Example Grill', '2500-PFFL-19-000001', '2026-10-06'))
        self.assertEqual((r['street'], r['city'], r['zip']), ('100 EXAMPLE RD', 'Reynoldsburg', '43068'))
        self.assertEqual(r['category'], 'Commercial FSO < 25,000 sq. ft. - Risk Level III')
        self.assertEqual(r['types'], ['Standard'])
        self.assertNotIn('Pat Owner', repr(r))              # the licence holder is never read

    def test_grid_and_rows(self):
        r = self.rep
        self.assertEqual(len(r['grid']), 66)
        self.assertEqual(sorted(i for i, s in r['grid'].items() if s.startswith('OUT')), [22, 45, 56])
        self.assertEqual([it['item'] for it in r['items']], [22, 22, 35])
        self.assertTrue(r['items'][0]['cos'])
        self.assertTrue(r['items'][1]['repeat'])
        self.assertTrue(r['stopped'])
        self.assertEqual(P._oha_unread(r, '2500-PFFL-19-000001'), '')
        self.assertEqual(P._oha_unread(r, '2500-PFFL-19-000002'), "another licence's report")

    def test_lines_and_score(self):
        lines, pv, cv = P._oha_lines(self.rep)
        texts = [v[2] for v in lines]
        # one code section cited twice counts once (priority); 45 and 56 are
        # marked OUT with no row: their titles at the item's usual tier
        self.assertEqual(pv + cv, 3)
        self.assertTrue(texts[0].startswith('22: 3717-1-03.4(F)(1)(b)'))
        self.assertIn('Corrective action: Keep TCS food', texts[0])
        self.assertIn('Corrected on site', texts[0])
        self.assertNotIn('Jordan', texts[0])
        self.assertIn('Repeat violation', texts[1])
        self.assertEqual(lines[2][:2], [P.NOTE_CATEGORY, P.NOTE_TIER_ON_CITED])     # item 35 restates 22
        self.assertIn('45: Insects, rodents, and animals not present', texts)

    def test_record(self):
        skipped = collections.Counter()
        recs = P._oha_records('FRANKLINCPH', '2500-PFFL-19-000001', 'EXAMPLE GRILL', [self.rep], 'a=1', skipped)
        self.assertEqual(len(recs), 1)
        r = recs[0]
        self.assertEqual((r['name'], r['address'], r['city'], r['state']),
                         ('Example Grill', '100 Example Rd', 'Reynoldsburg', 'OH'))
        self.assertEqual((r['source'], r['metro']), ('Franklin County Public Health (OH)', 'Columbus'))
        _, pv, cv = P._oha_lines(self.rep)
        self.assertEqual((pv, cv), (1, 2))                   # 22 critical; 45 and 56 core by their form items
        self.assertEqual(r['risk_score'], 100 - 5 * pv - cv)
        notes = ' '.join(v[2] for v in r['violations'] if v[0] == P.NOTE_CATEGORY and v[1] != P.NOTE_TIER_ON_CITED)
        self.assertIn('very clean', notes)
        self.assertNotIn('STANDARD INSPECTION', notes)
        self.assertNotIn('Jordan', notes)                     # the manager certification line never ships
        self.assertTrue(r['source_url'].startswith('https://aca-prod.accela.com/FRANKLINCPH/Cap/CapDetail.aspx?'))

    def test_followup_and_scope(self):
        rep = dict(self.rep, types=['Follow up'], items=[], grid={i: 'IN' for i in range(1, 67)})
        recs = P._oha_records('WARRENCNTYHD', 'N1', 'Example Grill', [rep], 'a=1', collections.Counter())
        self.assertEqual(recs[0]['followup_status'], 'violations_corrected')
        self.assertIn(recs[0]['source_url'], P.FOLLOWUP_DATASET_URLS)
        open_items = dict(self.rep, types=['Follow up'])
        skipped = collections.Counter()
        self.assertEqual(P._oha_records('WARRENCNTYHD', 'N1', 'Example Grill', [open_items], 'a=1', skipped), [])
        packaged = dict(self.rep, category='Commercial RFE < 25,000 sq. ft. - Risk Level I')
        self.assertEqual(P._oha_place(packaged, 'Example Mart')[0], None)
        self.assertEqual(P._oha_place(self.rep, 'Example Grill - MKT')[0], None)
        school = dict(self.rep, category='Non-Commercial FSO < 25,000 sq. ft. - Risk Level IV')
        self.assertEqual(P._oha_place(school, 'Example Middle School')[0]['kind'], 'school')
        self.assertEqual(P._oha_place(school, 'Example Lodge Kitchen')[0], None)

    def test_report_files(self):
        files = [('/Food_Inspection_HEA5302A_280_20261006_111239.pdf', 'Final Inspection Report', '10/06/2026', 'p', 't1'),
                 ('Food_Inspection_HEA5302A_280_20261006_120000.pdf', 'Final Inspection Report', '10/06/2026', 'p', 't2'),
                 ('20251008 Five Guys', 'Final Inspection Report', '10/08/2025', 'p', 't3'),
                 ('Floor Plan.pdf', 'Floor Plan', '09/15/2025', 'p', 't4')]
        wanted, other = P._oha_report_files(files, '2026-01-01', '9999-12-31')
        self.assertEqual([w[0] for w in wanted], ['2026-10-06', '2026-10-06'])
        self.assertEqual(other, 1)

    def test_closure_rule(self):
        self.assertFalse(P.OHA_CLOSED_RE.search('Discussed with PIC that the bag of sugar must remain closed between uses.'))
        self.assertFalse(P.OHA_CLOSED_RE.search('The facility was closed for the holiday.'))
        self.assertTrue(P.OHA_CLOSED_RE.search('The facility is hereby closed until hot water is restored.'))
        self.assertTrue(P.OHA_CLOSED_RE.search('Food service operation license has been suspended.'))

    def test_one_followup_a_day(self):
        a = dict(self.rep, types=['Follow up'], items=[], grid={}, notes=['All items corrected.'])
        b = dict(a, notes=['Re-checked the cooler.'])
        recs = P._oha_records('WARRENCNTYHD', 'N1', 'Example Grill', [a, b], 'a=1', collections.Counter())
        self.assertEqual(len(recs), 1)


if __name__ == '__main__':
    unittest.main()
