"""Michigan Department of Agriculture (MiSafe): the list, the inspections
answer and the report, built in the site's layout with made-up places and
people. No network."""
import os
import sys
import unittest

sys.path.insert(0, os.path.join(os.path.dirname(__file__), '..'))
import dinescores_pipeline as dp  # noqa: E402


def _line(pg, y, x, text, size=10.0, runs=None):
    return (pg, -y, x, size, text, runs or [(x, x + 5 * len(text), text)])


def _report(items=(), clean=False, kind='Routine', day='11/18/2026', desc='Grocery store with deli and bakery.',
            comment=('Inspector Ivy Example discussed the deli with Pat Owner. Please contact 989-555-0100.',
                     'Coolers were all holding at 41F or below.')):
    ls = [
        _line(0, 733, 508, 'Inspection Number', 8.0),
        _line(0, 725, 152, 'FOOD ESTABLISHMENT EVALUATION REPORT', 12.5),
        _line(0, 722, 542, '901234'),
        _line(0, 713, 519, 'Inspection Date', 8.0),
        _line(0, 702, 525, day),
        _line(0, 623, 79, 'NORTHERN FRESH MARKET #12'),
        _line(0, 611, 79, '100 EXAMPLE AVE'),
        _line(0, 599, 79, 'BAY CITY, MI 48708'),
        _line(0, 584, 228, 'ESTABLISHMENT INFORMATION', 12.0),
        _line(0, 560, 45, 'License Number: FRE-000123 Phone Number: 989-555-0199'),
        _line(0, 532, 45, 'Establishment Description: ' + desc),
        _line(0, 500, 242, 'Training and Certifications'),
        _line(0, 463, 44, 'Certified Food Manager 123 Pat Owner 10/20/2024 10/20/2029'),
        _line(0, 434, 223, 'EVALUATION INFORMATION', 12.0),
        _line(0, 410, 44, f'Evaluation Type: {kind} Evaluation Date/Time In: {day} 08:50 AM'),
        _line(0, 368, 44, 'Person In Charge: Pat Owner'),
        _line(0, 339, 269, 'VIOLATIONS', 12.0),
    ]
    y = 320
    if clean:
        ls.append(_line(0, y, 44, 'No Violations Cited.'))
    else:
        ls.append(_line(0, y, 37, 'An evaluation has been conducted on this date. The following items were observed'))
        pg = 0
        for code, rule, status, obs, fix in items:
            ls.append(_line(pg, y - 20, 46, 'Citation Requirement'))
            ls.append(_line(pg, y - 32, 46, f'{code} {rule}', runs=[(46, 110, code), (127, 400, rule)]))
            ls.append(_line(pg, y - 44, 46, 'Corrected On Date Cited On Criticality Status'))
            ls.append(_line(pg, y - 56, 46, status))
            ls.append(_line(pg, y - 68, 46, 'Observation:'))
            ls.append(_line(pg, y - 80, 62, obs))
            if fix:
                ls.append(_line(pg, y - 92, 46, 'Correction Details:'))
                ls.append(_line(pg, y - 104, 62, fix))
            y -= 120
            if y < 120 and pg == 0:
                ls.append(_line(0, 49, 36, 'NORTHERN FRESH MARKET #12 Page 1 of 2', 8.0))
                ls.append(_line(1, 746, 36, 'Inspection Number Inspection Date', 8.0))
                ls.append(_line(1, 735, 36, f'901234 {day}'))
                pg, y = 1, 720
    ls.append(_line(1, 500, 247, 'EVALUATION COMMENT', 12.0))
    for k, c in enumerate(comment):
        ls.append(_line(1, 480 - 12 * k, 41, c))
    ls.append(_line(1, 300, 45, 'Report Provided To Delivery Method Signature'))
    ls.append(_line(1, 286, 45, 'Pat Owner Emailed'))
    return ls


ITEMS = (
    ('3-501.16(A)', 'Hot and cold holding - food shall be maintained cold', '11/19/2026 11/18/2026 Priority Corrected',
     'Potato salad in the deli case was at 50F.', 'Product was discarded.'),
    ('6-501.111', 'The premises shall be maintained free of insects, rodents', '02/16/2027 11/18/2026 Core Not Corrected',
     'Gaps under the back door.', ''),
    ('3-501.17(A)', 'Date marking', '11/18/2026 03/02/2024 Priority Foundation Corrected',
     "Nemo's Carrot Cakes in the bakery case had no date.", 'Dates were added.'),
    ('3-501.16(A)', 'Hot and cold holding', '11/19/2026 11/18/2026 Core Corrected',
     'Milk in the open cooler at 45F.', ''),
)
EST = ('123', '7-ELEVEN, INC. (A TEXAS CORPORATION) & EXAMPLE MART, INC.', '100 EXAMPLE AVE', 'BAY CITY',
       '48708-1234', 'BAY')


class MichiganAgTest(unittest.TestCase):
    def test_list_and_inspections(self):
        page = ('<span>Records found: 12</span><table>'
                + ''.join(f'<tr id="est-id-{n}"><td>{n}<input/></td><td>MARKET &amp; DELI {n}<input/></td>'
                          f'<td>{n} MAIN ST<input/></td><td>BAY CITY<input/></td><td>48708<input/></td>'
                          f'<td>BAY<input/></td><td><input/></td></tr>' for n in (11, 12)) + '</table>')
        rows = dp._miag_rows(page)
        self.assertEqual(rows[0], ('11', 'MARKET & DELI 11', '11 MAIN ST', 'BAY CITY', '48708', 'BAY'))
        ev = ('<table><tr><th>Establishment ID</th></tr><tr><td>11</td><td>MARKET</td><td>1 ST</td><td>X</td>'
              '<td>48708</td><td>BAY</td></tr><tr><th>Inspection ID</th></tr>'
              '<tr><td>555</td><td>Routine</td><td>11/18/2026</td><td><a href="/MiSafe/Default/DisplayReport/555">'
              '</a></td></tr><tr><td>12</td><td>OTHER</td><td>2 ST</td><td>X</td><td>48708</td><td>BAY</td></tr>'
              '</table>')
        self.assertEqual(dp._miag_inspections(ev), {'11': [('555', 'Routine', '2026-11-18')], '12': []})

    def test_report(self):
        rep = dp._miag_report(lines=_report(ITEMS))
        self.assertEqual((rep['id'], rep['day'], rep['type'], rep['licence']),
                         ('901234', '2026-11-18', 'Routine', 'FRE-000123'))
        self.assertEqual(rep['desc'], 'Grocery store with deli and bakery.')
        self.assertEqual(rep['unread'], '')
        self.assertEqual([i['code'] for i in rep['items']], ['3-501.16(A)', '6-501.111', '3-501.17(A)', '3-501.16(A)'])
        self.assertEqual([i['tier'] for i in rep['items']], ['priority', 'core', 'priority_foundation', 'core'])
        # the continuation page's number and date never join a citation
        self.assertNotIn('901234', ' '.join(i['code'] for i in rep['items']))
        # person in charge, certificate holder, report recipients: never read
        self.assertNotIn('Pat Owner', str(rep['items']) + rep['desc'] + rep['licence'])
        self.assertNotIn('Emailed', ' '.join(rep['comment']))

    def test_record(self):
        rep = dp._miag_report(lines=_report(ITEMS))
        rec, why = dp._miag_record(EST, '901234', 'Routine', '2026-11-18', rep, dp.MIAG_URL + '/DisplayReport/901234')
        self.assertEqual(why, '')
        self.assertEqual((rec['name'], rec['address'], rec['city'], rec['zip']),
                         ('7-Eleven', '100 Example Ave', 'Bay City', '48708'))
        # each section once at its most severe: 3-501.16(A) priority, 6-501.111 core, 3-501.17(A) PF
        self.assertEqual((rec['priority_violations'], rec['priority_foundation_violations'], rec['core_violations']),
                         (1, 1, 1))
        self.assertEqual(rec['risk_score'], 100 - 5 - 2 - 1)
        lines = [v[2] for v in rec['violations'] if v[0] != dp.NOTE_CATEGORY]
        self.assertEqual(lines[0], 'Food Code 3-501.16(A): Potato salad in the deli case was at 50F. '
                                   'Corrective action: Product was discarded.')
        self.assertIn("Nemo's Carrot Cakes", lines[2])
        self.assertTrue(lines[2].endswith('Corrected on site. Repeat violation.'))
        self.assertNotIn('rodents', ' '.join(lines))      # the rule's text never ships
        notes = [v[2] for v in rec['violations'] if v[0] == dp.NOTE_CATEGORY]
        self.assertEqual(notes, ['Coolers were all holding at 41F or below.'])

    def test_scope_and_followup(self):
        rep = dp._miag_report(lines=_report(clean=True, desc='Commercially processed pre-packaged foods only.'))
        self.assertIsNone(dp._miag_record(EST, '1', 'Routine', '2026-11-18', rep, '')[0])
        rep = dp._miag_report(lines=_report(clean=True, desc='Gas station with roller grill and hot case.'))
        rec, _ = dp._miag_record(EST, '1', 'Routine', '2026-11-18', rep, '')
        self.assertEqual(rec['risk_score'], 100)
        rep = dp._miag_report(lines=_report(clean=True, kind='Follow-Up'))
        rec, _ = dp._miag_record(EST, '2', 'Follow-Up', '2026-11-18', rep, '')
        self.assertEqual((rec['followup_status'], rec['source_url']), ('violations_corrected', dp.MIAG_URL))
        rep = dp._miag_report(lines=_report(clean=True, kind='Investigation'))
        self.assertIsNone(dp._miag_record(EST, '3', 'Investigation', '2026-11-18', rep, '')[0])
        self.assertTrue(dp._miag_scope('ABC LIQUOR', 'Deli and liquor store'))
        self.assertEqual(dp._miag_scope('KROGER #500', 'Migrated Data from LPS and Accela Systems'), '')
        self.assertTrue(dp._miag_scope('SMITH ENTERPRISES', 'Migrated Data from LPS and Accela Systems'))

    def test_unread(self):
        bad = dp._miag_report(lines=_report((('3-501.16(A)', 'Hot holding', 'garbled', 'x', ''),)))
        self.assertIn('criticality', bad['unread'])

    def test_visit_day(self):
        rep = {'id': '268507', 'day': '2026-05-07'}
        # the list dates a visit after its report: the report's day wins
        self.assertEqual(dp._miag_visit_day('2026-05-08', '268507', rep), '2026-05-07')
        self.assertEqual(dp._miag_visit_day('2026-05-07', '268507', rep), '2026-05-07')
        far = dict(rep, day='2026-02-01')
        self.assertEqual(dp._miag_visit_day('2026-05-08', '268507', far), '')
        # another inspection's report, or a report dated after the listing
        self.assertEqual(dp._miag_visit_day('2026-05-08', '268508', rep), '')
        self.assertEqual(dp._miag_visit_day('2026-05-06', '268507', rep), '')
        # no number printed: the dates must agree
        bare = {'id': '', 'day': '2026-05-07'}
        self.assertEqual(dp._miag_visit_day('2026-05-07', '268507', bare), '2026-05-07')
        self.assertEqual(dp._miag_visit_day('2026-05-08', '268507', bare), '')
        self.assertEqual(dp._miag_visit_day('2026-05-08', '268507', {'id': '268507', 'day': ''}), '')


if __name__ == '__main__':
    unittest.main()
