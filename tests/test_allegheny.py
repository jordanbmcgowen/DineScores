"""Allegheny County PA: report rows into records (rows in the shape the PDF
reader gives, made-up places and people)."""
import collections
import unittest

import dinescores_pipeline as P

HEADER = [
    (755.1, 158.6, True, 'ALLEGHENY COUNTY HEALTH DEPARTMENT'),
]
TITLES = {
    1: 'Food Source/Condition', 2: 'Cooking Temperatures', 3: 'Consumer Advisory', 4: 'Reheating Temperatures',
    5: 'Cooling Food', 6: 'Hot Holding Temperatures', 7: 'Cold Holding Temperatures',
    8: 'Facilities to Maintain Temperature', 9: 'Date Marking of Food', 10: 'Probe-Type Thermometers',
    11: 'Cross-Contamination Prevention', 12: 'Employee Health', 13: 'Employee Personal Hygiene',
    14: 'Cleaning and Sanitization', 15: 'Water Supply', 16: 'Waste Water Disposal', 17: 'Plumbing',
    18: 'Handwashing Facilities', 19: 'Pest Management', 20: 'Toxic Items',
    21: 'Certified Food Protection Manager', 22: 'Demonstration of Knowledge',
    23: 'Contamination Prevention - Food, Utensils and Equipment',
    24: 'Fabrication, Design, Installation and Maintenance', 25: 'Toilet Room', 26: 'Garbage and Refuse',
    27: 'Floors', 28: 'Walls and ceilings', 29: 'Lighting', 30: 'Ventilation', 31: 'Dressing rooms and Locker rooms',
    32: 'General Premises', 33: 'Administrative',
}
STATUS_X = {'S': 338.8, 'NA': 358.3, 'NO': 379.0, 'V': 400.6}
RISK_X = {'high': 437.6, 'medium': 468.8, 'low': 495.1, 'imminent': 536.2}


def page1(marks, date='3/12/2026', purpose='Comprehensive', klass='4', category='211-Restaurant without Liquor',
          totals=None):
    """marks: {category: (status, [risk])}; unmarked categories are S."""
    rows = [HEADER]
    rows.append([(668.0, 45.2, True, 'Client ID:'), (668.0, 122.6, False, '202501010001'),
                 (668.0, 290.0, True, 'Client Name:  '), (668.0, 350.0, False, 'Example Noodle Bar')])
    rows.append([(654.5, 45.2, True, 'Address:'), (654.5, 122.6, False, '123 EXAMPLE AVE '),
                 (654.5, 388.0, True, 'Inspection Date:')] + ([(654.5, 471.7, False, date)] if date else []))
    rows.append([(641.7, 45.2, True, 'City:'), (641.7, 122.6, False, 'MC KEES ROCKS'), (641.7, 232.1, True, 'State: '),
                 (641.7, 259.6, False, 'PA'), (641.7, 310.9, True, 'Zip:'), (641.7, 331.3, False, '15136'),
                 (641.7, 388.0, True, 'Purpose:'), (641.7, 471.7, False, purpose)])
    rows.append([(629.0, 45.2, True, 'Municipality:'), (629.0, 122.6, False, 'STOWE '), (629.0, 232.1, True, 'Inspector: '),
                 (629.0, 278.1, False, 'Pat Inspector'), (629.0, 388.0, True, 'Permit Exp. Date:'),
                 (629.0, 471.7, False, '1/31/2027')])
    rows.append([(619.0, 122.6, False, 'TOWNSHIP')])
    rows.append([(614.7, 45.2, True, 'Category Code:'), (614.7, 122.6, False, category),
                 (614.7, 388.0, True, 'Priority Code:'), (614.7, 471.7, False, '1')])
    rows.append([(602.0, 45.2, True, 'Re-Inspection:'), (602.0, 232.1, True, 'Re-Inspection Date:'),
                 (602.0, 388.0, True, 'Class:'), (602.0, 471.7, False, klass)])
    sums = [collections.Counter(), collections.Counter()]
    y = 560.0
    for n in range(1, 34):
        status, risks = marks.get(n, ('S', []))
        row = [(y, 58.7 if n < 10 else 54.5, False, str(n)), (y, 66.9, False, TITLES[n])]
        if status:
            row.append((y, STATUS_X[status], True, 'X'))
        for r in risks:
            row.append((y, RISK_X[r], True, 'X'))
        rows.append(row)
        section = sums[0 if n <= 25 else 1]
        if status:
            section[status] += 1
        section.update(risks)
        y -= 12.4
        if n == 25:
            rows.append(total_row(y, sums[0], totals[0] if totals else None))
            y -= 20
    rows.append(total_row(y, sums[1], totals[1] if totals else None))
    rows.append([(21.3, 45.2, False, 'Client # '), (21.3, 81.9, False, '202501010001'),
                 (21.3, 280.0, False, 'Page 1 of 2'), (21.3, 497.8, False, '202603120033')])
    return rows


def total_row(y, counts, override=None):
    counts = dict(counts, **(override or {}))
    xs = [('D', 318.7), ('S', 336.7), ('NA', 358.5), ('NO', 379.2), ('V', 400.8), ('high', 437.6),
          ('medium', 468.8), ('low', 495.3), ('imminent', 536.2)]
    return [(y, x, True, str(counts.get(k, 0))) for k, x in xs]


def page2(blocks, placard='Inspected & Permitted', notes=None):
    rows = [HEADER, [(667.7, 220.4, True, 'I N S P E C T I O N    D E T A I L S')],
            [(652.4, 44.2, True, 'Inspector Name:'), (652.4, 126.1, False, 'Pat Inspector'),
             (652.4, 338.3, True, 'Balance Amount:'), (652.4, 423.6, False, '$0.00')],
            [(638.4, 44.2, True, 'Placarding:')] + ([(638.4, 126.1, False, placard)] if placard else [])
            + [(638.4, 338.3, True, 'Contact:'), (638.4, 423.6, False, 'Sam Owner')]]
    y = 600.0
    for n, lines in blocks:
        rows.append([(y, 45.2, True, 'Violation:'), (y, 154.4, True, str(n)), (y, 166.9, True, TITLES[n])])
        y -= 14
        rows.append([(y, 45.2, True, 'Comments:'), (y, 154.4, False, lines[0])])
        for line in lines[1:]:
            y -= 10
            rows.append([(y, 154.4, False, line)])
        y -= 14
        rows.append([(y, 45.2, True, 'Food Code Section(s):'), (y, 154.4, False, '332')])
        y -= 14
        rows.append([(y, 45.2, True, 'Corrective Action:'), (y, 154.4, False, 'Remove rodents and droppings.')])
        y -= 20
    rows.append([(y, 45.2, True, 'OTHER ASSESSMENT OBSERVATIONS AND COMMENTS')])
    for label, lines in (notes or {}).items():
        y -= 14
        rows.append([(y, 45.4, True, label)])
        for line in lines:
            y -= 12
            rows.append([(y, 45.4, False, line)])
    rows.append([(21.3, 45.2, False, 'Client # '), (21.3, 81.9, False, '202501010001'),
                 (21.3, 280.0, False, 'Page 2 of 2'), (21.3, 497.8, False, '202603120033')])
    return rows


MARKS = {7: ('V', ['high']), 14: ('V', ['high', 'low']), 19: ('V', ['medium']), 28: ('V', ['low']), 3: ('NA', [])}
BLOCKS = [
    (7, ['*HIGH RISK***', '- Cut tomatoes in the prep cooler measured 48 F. Discarded.']),
    (14, ['*HIGH RISK***  *LOW RISK*', '*HIGH RISK***', '-Slicer blade soiled with dried food.',
          '*LOW RISK*', '-Test strips not provided for the 3', '-compartment sink. *REPEAT VIOLATION*',
          '- Shelving in the walk-in is soiled.']),
    (19, ['*MEDIUM RISK**', '- Rodent droppings observed in the following places:', '> under the dish machine',
          '> behind the fryer']),
    (28, ['*LOW RISK*', '- Hole in the ceiling above the mop sink, call Sam Owner at 412-555-0100.']),
]
NOTES = {'Satisfactory Observations:': ['Walk-in cooler at 38 F.'],
         'General Comments:': ['Facility shall receive pest control within 7 days. Reinspection will occur on or',
                               'after 3/22/26. Owner reports the dish machine was serviced last week.']}
PERMIT = ('202501010001', 'Example Noodle Bar', '123 EXAMPLE AV MC KEES ROCKS PA 15136')


def build(marks=MARKS, blocks=BLOCKS, **kw):
    placard = kw.pop('placard', 'Inspected & Permitted')
    notes = kw.pop('notes', NOTES)
    return [page1(marks, **kw), page2(blocks, placard=placard, notes=notes)]


def records(pages_list):
    reps = []
    for pages in pages_list:
        rep, why = P._achd_report(pages=pages)
        assert rep is not None and not why, why
        reps.append(rep)
    skipped = collections.Counter()
    return P._achd_place_records(reps, PERMIT[1], PERMIT[2], 'capID1=X1', skipped), skipped


class AlleghenyReportTest(unittest.TestCase):
    def test_reads_the_grid_blocks_and_placard(self):
        rep, why = P._achd_report(pages=build())
        self.assertEqual(why, '')
        self.assertEqual(rep['date'], '2026-03-12')
        self.assertEqual(rep['purpose'], 'Comprehensive')
        self.assertEqual(rep['class'], '4')
        self.assertEqual(rep['placard'], 'Inspected & Permitted')
        self.assertEqual(rep['number'], '202603120033')
        self.assertEqual(rep['grid'][14][1:], (['V'], ['high', 'low']))
        self.assertEqual([b['item'] for b in rep['blocks']], [7, 14, 19, 28])
        # the inspector and the contact are never read
        self.assertNotIn('Pat Inspector', repr(rep))
        self.assertNotIn('Sam Owner', repr({k: v for k, v in rep.items() if k != 'blocks'}))

    def test_scores_each_category_once_per_risk(self):
        (rec,), _ = records([build()])
        # high 7, high 14, medium 19, low 14, low 28: 100 - 10 - 2 - 2
        self.assertEqual(rec['risk_score'], 86)
        self.assertEqual((rec['priority_violations'], rec['priority_foundation_violations'], rec['core_violations']),
                         (2, 1, 2))
        lines = [v for v in rec['violations'] if v[0] != P.NOTE_CATEGORY]
        self.assertEqual([v[1] for v in lines], ['priority', 'priority', 'core', 'core', 'priority_foundation', 'core'])
        self.assertIn('14: Test strips not provided for the 3-compartment sink. Repeat violation.', [v[2] for v in lines])
        self.assertIn('19: Rodent droppings observed in the following places: under the dish machine; '
                      'behind the fryer', [v[2] for v in lines])
        # contacts and names go
        self.assertFalse(any('412-555' in v[2] or 'Sam Owner' in v[2] or '[phone]' in v[2] for v in rec['violations']))
        self.assertIn('28: Hole in the ceiling above the mop sink.', [v[2] for v in lines])
        self.assertEqual(rec['source_id'], 'achd_202603120033')
        self.assertEqual(rec['source_url'], P.ACHD_BASE + 'Cap/CapDetail.aspx?capID1=X1')

    def test_place_comes_from_the_permit(self):
        (rec,), _ = records([build()])
        self.assertEqual((rec['name'], rec['address'], rec['city'], rec['state'], rec['zip'], rec['metro']),
                         ('Example Noodle Bar', '123 Example Ave', 'McKees Rocks', 'PA', '15136', 'Pittsburgh'))

    def test_notes_without_demands(self):
        (rec,), _ = records([build()])
        notes = [v[2] for v in rec['violations'] if v[0] == P.NOTE_CATEGORY]
        self.assertIn('Satisfactory: Walk-in cooler at 38 F.', notes)
        self.assertTrue(any('dish machine was serviced' in n for n in notes))
        self.assertFalse(any('pest control within' in n or 'Reinspection will' in n for n in notes))

    def test_placards_cap(self):
        (alert,), _ = records([build(placard='Consumer Alert')])
        self.assertEqual((alert['risk_score'], alert['results']), (79, 'Consumer Alert'))
        (closed,), _ = records([build(placard='Ordered to Close', purpose='Reinspection')])
        self.assertEqual((closed['risk_score'], closed['results']), (65, 'Closed'))
        (follow,), _ = records([build(placard='Follow Up Required')])
        self.assertEqual(follow['risk_score'], 86)

    def test_followups(self):
        clean = build(marks={7: ('S', [])}, blocks=[], purpose='Reinspection', date='3/20/2026')
        (rec,), _ = records([clean])
        self.assertEqual(rec['followup_status'], 'violations_corrected')
        self.assertEqual(rec['source_url'], P.ACHD_SEARCH)
        recs, skipped = records([build(purpose='Reinspection', date='3/20/2026')])
        self.assertEqual(recs, [])
        self.assertEqual(skipped['not graded (Reinspection)'], 1)
        closed = build(placard='Ordered to Close', purpose='Reinspection')
        reopened = build(marks={28: ('V', ['low'])}, blocks=[(28, ['*LOW RISK*', '- Hole in ceiling.'])],
                         purpose='Reinspection', date='3/16/2026')
        recs, _ = records([closed, reopened])
        self.assertEqual([r.get('followup_status') or r['results'] for r in recs], ['Closed', 'cleared_to_reopen'])

    def test_scope(self):
        recs, skipped = records([build(klass='2')])
        self.assertEqual(recs, [])
        self.assertEqual(skipped['packaged food only (class 1 or 2)'], 1)
        recs, skipped = records([build(category='707-Pool Snack Bar/No Liquor')])
        self.assertEqual(recs, [])
        recs, skipped = records([build(purpose='Complaint')])
        self.assertEqual(recs, [])
        (rec,), _ = records([build(category='651-School Full Service Kitchen')])
        self.assertEqual(rec['facility_kind'], 'school')
        self.assertEqual(P._achd_kind('Example Library Summer Lunch', '403-Child Food Service'), None)
        self.assertEqual(P._achd_kind('Little Sprouts Learning Center', '403-Child Food Service'), 'childcare')
        self.assertEqual(P._achd_kind('Example Personal Care Home', '411-Hospital/Other Institution'), 'care')
        self.assertEqual(P._achd_kind('Example County Jail', '411-Hospital/Other Institution'), None)

    def test_unread(self):
        rep, why = P._achd_report(pages=build(date=''))
        self.assertIsNone(rep)
        rep, why = P._achd_report(pages=build(blocks=BLOCKS[:3]))
        self.assertIn('blocks', why)
        rep, why = P._achd_report(pages=build(totals=({'V': 9}, None)))
        self.assertIn('total', why)

    def test_street_and_names(self):
        self.assertEqual(P._achd_street('4203 WILLIAM PENN HI'), '4203 William Penn Hwy')
        self.assertEqual(P._achd_street('801 E WARRINGTON AV'), '801 E Warrington Ave')
        self.assertEqual(P._achd_street('1162 BROOKLINE BO'), '1162 Brookline Blvd')
        self.assertEqual(P._achd_street('109 48TH ST'), '109 48th St')
        self.assertEqual(P._achd_street('202 MCCLURE ST'), '202 McClure St')
        self.assertEqual(P._achd_street('1500 WASHINGTON RD 3000'), '1500 Washington Rd 3000')
        self.assertEqual(P._achd_name_out('Example Church Brew Works'), '')
        self.assertTrue(P._achd_name_out('Sheetz Convenience Store #000'))
        self.assertTrue(P._achd_name_out('Example Food Pantry'))

    def test_permits_opened_and_files(self):
        self.assertTrue(P._achd_open({'Status': 'Active', 'Expiration Date': '1/31/2027'}, '2026-12-01'))
        self.assertTrue(P._achd_open({'Status': 'Out of Business', 'Expiration Date': '12/31/2026'}, '2026-12-01'))
        self.assertFalse(P._achd_open({'Status': 'Out of Business', 'Expiration Date': '12/31/2025'}, '2026-12-01'))
        self.assertFalse(P._achd_open({'Status': 'Withdrawn', 'Expiration Date': '12/31/2027'}, '2026-12-01'))
        files = [('FPREP_202501010001_012025_ABC.pdf', 'Final Inspection Report', '12/10/2025', 'p', 't1'),
                 ('/FoodSafety_Inspection_Report_567_20261201_101010.pdf', 'Final Inspection Report', '2026-12-01',
                  'p', 't2'),
                 ('FoodSafety_Inspection_Report_567_DIT_20261020_101010.pdf', 'Final Inspection Report', '2026-10-20',
                  'p', 't3'),
                 ('Comprehensive 12/2/2026', 'Final Inspection Report', '2026-12-02', 'p', 't4'),
                 ('menu.pdf', 'Menu', '2026-12-02', 'p', 't5')]
        got = [f[3] for f in P._achd_report_files(files, '2026-11-01', '9999-12-31')]
        self.assertEqual(got, ['t2', 't4'])

    def test_items(self):
        items = P._achd_items(['*MEDIUM RISK**  *LOW RISK*', '*MEDIUM RISK**', '-A', 'continued', '*LOW RIK*',
                               '- B *REPEAT VIOLATION*'])
        self.assertEqual(items, [('medium', 'A continued', False), ('low', 'B', True)])


if __name__ == '__main__':
    unittest.main()


class ReportDateTest(unittest.TestCase):
    """A report's own date must be a real date near its file stamp."""

    def test_dates(self):
        self.assertTrue(P._achd_date_fits('2026-03-20', '2026-03-24'))
        self.assertTrue(P._achd_date_fits('2026-03-20', '20260320'))
        self.assertFalse(P._achd_date_fits('1926-03-20', '2026-03-24'))
        self.assertFalse(P._achd_date_fits('2025-03-20', '2026-03-24'))
        self.assertFalse(P._achd_date_fits('2026-04-20', '2026-03-24'))
