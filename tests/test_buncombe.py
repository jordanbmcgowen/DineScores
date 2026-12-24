"""Buncombe County NC (Asheville): the state's report form into records
(rows in the shape the PDF reader gives; made-up places and people)."""
import collections
import unittest
from unittest import mock

import dinescores_pipeline as P

TICK, BOX = 'ý', 'o'
DX = P.BNC_SIDE_DX


def page1(score, total, marks=None, date='08/20/2026', est='01011099999', kind='Inspection', drop=()):
    """Page 1 of the form. marks: {item: (status, factor or None, flags)};
    an item not named is IN with nothing taken."""
    marks = marks or {}
    rows = [
        [(747.6, 65.9, False, 'Food Establishment Inspection Report'), (749.1, 463.2, True, 'Score:'),
         (749.1, 494.1, False, score)],
        [(736.9, 66.6, True, 'Establishment Name:'), (736.9, 141.3, False, 'EXAMPLE CHOP HOUSE '),
         (736.9, 291.6, True, 'Establishment '), (736.9, 354.4, False, est)],
        [(728.4, 66.6, False, 'Location Address:'), (728.4, 131.0, False, '22 EXAMPLE ST'),
         (728.0, 370.1, False, TICK if kind == 'Inspection' else BOX), (728.4, 381.4, False, 'Inspection'),
         (728.0, 429.2, False, TICK if kind == 'Re-Inspection' else BOX), (728.4, 440.5, False, 'Re-Inspection')],
        [(719.4, 66.6, False, 'City:'), (719.4, 86.9, False, 'ASHEVILLE'), (719.4, 315.7, False, 'Date:')]
        + ([(719.4, 357.3, False, date)] if date else []) + [(719.4, 411.1, False, 'Status Code:'),
                                                           (719.4, 466.5, False, 'A-Active Facility')],
        [(710.4, 66.6, False, 'Zip:'), (710.4, 86.9, False, '28801'), (710.4, 315.7, False, 'Time In:'),
         (710.4, 358.7, False, '07:30 AM'), (710.4, 405.4, False, 'Time Out:'), (710.4, 466.1, False, '11:40 AM')],
        [(701.4, 66.6, False, 'Permittee:'), (701.4, 102.4, False, 'PAT EXAMPLE HOLDINGS, INC.')],
        [(692.4, 66.6, False, 'Telephone:'), (692.4, 109.6, False, '(828) 555-0100')],
        [(683.0, 137.4, False, TICK), (683.4, 146.7, False, 'Municipal/Community'), (683.0, 224.6, False, BOX)],
    ]
    for item in range(1, 57):
        if item in drop:
            continue
        side = 0 if item <= 29 else 1
        y = (614.0 - 19.0 * (item - 1)) if not side else (604.0 - 18.0 * (item - 30))
        dx = DX * side
        status, factor, flags = marks.get(item, ('IN', None, ''))
        row = [(y, 70.3 + dx, False, str(item)), (y + 3, 128.2 + dx, False, f'Title of item {item}')]
        for x, name in P.BNC_STATUS_X:
            row.append((y + 2, x + dx, False, TICK if name == status else BOX))
        for x, f in P.BNC_DEDUCT_X:
            row.append((y + 2, x + dx, False, TICK if factor == f else BOX))
        for x, name in P.BNC_FLAG_X:
            if name in flags:
                row.append((y + 1, x + dx, False, 'X'))
        rows.append(row)
        rows.append([(y - 5, 82.0 + dx, False, 'IN'), (y - 5, 91.0 + dx, False, 'OUT'),
                     (y - 5, 213.5 + dx, False, str(P.BNC_POINTS[item])), (y - 5, 238.0 + dx, False, '0')])
    rows.append([(75.0, 363.0, True, 'TOTAL DEDUCTIONS:'), (75.0, 454.0, True, total)])
    rows.append([(28.7, 155.2, False, 'North Carolina Department of Health & Human Services ')])
    rows.append([(8.0, 516.0, False, '1/2')])
    return rows


def page2(blocks, temps=(), kind='Inspection', date='08/20/2026', remarks=None, sign=True):
    """The comment addendum. blocks: [(item, [lines])], each block centred
    on its item number as the form draws it."""
    kinds = ['Visit', 'Verification', 'Name Change', 'Status Change', 'Pre-Opening Visit', 'Education Visit', 'Other']
    rows = [
        [(766.0, 126.0, False, 'Comment Addendum to Food Establishment Inspection Report')],
        [(733.5, 66.0, False, 'Location Address:'), (733.4, 336.6, False, TICK if kind == 'Inspection' else BOX),
         (733.8, 347.9, False, 'Inspection'), (733.4, 394.6, False, TICK if kind == 'Re-Inspection' else BOX),
         (733.8, 405.9, False, 'Re-Inspection')],
    ]
    y = 723.4
    for k in kinds:
        rows.append([(y, 336.6, False, TICK if k == kind else BOX), (y + 0.3, 347.9, False, k)])
        y -= 10.0
    rows.append([(643.0, 253.0, False, 'Temperature Observations')])
    rows.append([(629.0, 99.0, False, 'Item/Location'), (629.0, 196.0, False, 'Temp'), (629.0, 264.0, False, 'Item/Location'),
                 (629.0, 360.0, False, 'Temp'), (629.0, 428.0, False, 'Item/Location'), (629.0, 524.0, False, 'Temp')])
    rows.extend(temps)
    rows.append([(493.0, 233.0, False, 'Observations and Corrective Actions')])
    rows.append([(480.0, 95.0, False, 'Item')])
    rows.append([(475.0, 147.0, False, 'Violations cited in this report must be corrected within the time frames below, '
                                       'or as stated in sections 8-405.11 of the food code.')])
    rows.append([(471.0, 89.0, False, 'Number')])
    y = 458.0
    for block in list(blocks) + ([('Additional Notes', remarks)] if remarks else []):
        item, lines = block[0], block[1]
        ys = [y - 8.75 * i for i in range(len(lines))]
        # the number sits beside the middle of its block (block[2]: beside that line)
        mid = ys[block[2]] if len(block) > 2 else (ys[0] + ys[-1]) / 2
        placed = False
        for ly, line in zip(ys, lines):
            row = []
            if abs(ly - mid) < 0.01:
                row.append((ly - 0.4, 99.0 if item != 'Additional Notes' else 75.0, False, str(item)))
                placed = True
            pieces = line if isinstance(line, list) else [(143.0, line)]
            row += [(ly, x, False, t) for x, t in pieces]
            rows.append(row)
        if not placed:
            rows.append([(mid - 0.4, 99.0 if item != 'Additional Notes' else 75.0, False, str(item))])
        y = ys[-1] - 13.0
    rows.sort(key=lambda r: -r[0][0])
    if sign:
        rows.append([(y - 20, 65.0, False, 'Person in Charge (Print & Sign):'), (y - 20, 386.0, False, 'Verification Required Date:')])
        rows.append([(y - 44, 65.0, False, 'Regulatory Authority (Print & Sign):'), (y - 44, 386.0, False, 'REHS ID:'),
                     (y - 44, 424.0, False, '9999')])
        rows.append([(y - 58, 268.0, False, 'Sam Inspector'), (y - 58, 386.0, False, 'EHS Contact Phone #:'),
                     (y - 58, 465.0, False, '828-555-0101')])
    rows.append([(8.0, 516.0, False, '2/2')])
    return rows


MARKS = {
    10: ('OUT', 0.0, 'cdi'), 16: ('OUT', 0.5, 'cdi'), 22: ('OUT', 0.0, ''), 23: ('OUT', 0.5, 'cdi repeat'),
    38: ('OUT', 1.0, ''), 47: ('OUT', 1.0, 'repeat'), 14: ('NO', None, ''), 26: ('NA', None, ''),
}
# points taken: item 16 half of 3, item 23 half of 3, item 38 all 2, item 47 its 1 = 6.0
BLOCKS = [
    (10, [[(143.0, '5-205.11'), (171.0, ' (B) A handwashing sink may not be used for purposes other than handwashing Pf.')],
          'Observed hose from sanitizer system laying in the hand sink. CDI by the hose being removed.']),
    (16, [[(143.0, '4-601.11'), (171.0, '(A) Equipment food contact surfaces and utensils shall be clean to sight and touch. -Pf.')],
          'Observed build-up on can opener and sticker residue on pans. CDI, the pans were taken to the dish pit.',
          'Person in charge stated the can opener is cleaned nightly.']),
    (22, [[(143.0, '3-501.16'), (171.0, '(A)('), (185.0, '2'), (189.0, ') Maintain TCS foods in cold holding at '),
           (319.0, '41'), (327.0, 'F or less. Priority. Observed sliced cheese at '), (500.0, '43'), (508.0, ' F.')]]),
    (23, ['3-501.18Discard the food requiring date labels once the window has expired. Priority. Repeat.',
          'Observed garlic butter dated 7/9. CDI by the PIC discarding the foods.', 'R, VR.']),
    (47, ['Observed rusty racks in walk-in cold holding units. Repair or replace rusty racks.']),
    (40, ['No Violation: Observed one employee with an unrestrained beard net.']),
]
TEMPS = [
    [(616.0, 74.0, False, 'SAUSAGE (HOT HOLDING '), (616.0, 195.0, False, '138 °F'), (616.0, 248.0, False, 'MIXED FRUIT (WIC 1)'),
     (616.0, 361.0, False, '37 °F'), (616.0, 422.0, False, 'Chlorine (dish machine)'), (616.0, 523.0, False, '50ppm')],
    [(608.0, 105.0, False, 'CABINET)')],
    [(595.0, 85.0, False, 'Chicken/steak (hot hold)'), (595.0, 186.0, False, '147/141 °F')],
]
REMARKS = ['Inspection led by Sam Inspector, observed by Pat Trainee. Great job on improvements from',
           'last inspection. The grade card must remain visible and posted at all times.']
ROW = {'Record Number': '01011099999', 'Facility Name': 'EXAMPLE CHOP HOUSE, THE',
       'Address': '22 W 4TH ST, 2, ASEHVILLE NC 28801 United States'}


def build(score='94.0', total='6.0', marks=MARKS, blocks=BLOCKS, temps=TEMPS, remarks=REMARKS, **kw):
    p2 = {k: kw.pop(k) for k in ('sign',) if k in kw}
    return [page1(score, total, marks, **kw), page2(blocks, temps, kind=kw.get('kind', 'Inspection'), remarks=remarks, **p2)]


class BuncombeReportTest(unittest.TestCase):
    def test_reads_the_header_grid_and_blocks(self):
        rep = P._bnc_report(pages=build())
        self.assertEqual((rep['id'], rep['date'], rep['kind'], rep['score'], rep['total']),
                         ('01011099999', '2026-08-20', 'Inspection', 94.0, 6.0))
        self.assertEqual(rep['grid'][23], {'status': {'OUT'}, 'deduct': [0.5], 'flags': {'cdi', 'repeat'}})
        self.assertEqual(rep['grid'][14]['status'], {'NO'})
        self.assertEqual([n for n, _w in rep['blocks']], [10, 16, 22, 23, 47, 40])
        # a line's pieces keep their own spacing
        self.assertIn('3-501.16(A)(2) Maintain TCS foods in cold holding at 41F or less.', dict(rep['blocks'])[22])
        # a sentence that starts "Person in charge" is not the signature block
        self.assertIn('cleaned nightly', dict(rep['blocks'])[16])
        # the permittee, the telephone and the signatures are never read
        self.assertNotIn('Sam Inspector', repr({k: v for k, v in rep.items() if k != 'remarks'}))
        self.assertNotIn('PAT EXAMPLE', repr(rep))
        self.assertNotIn('555-01', repr(rep))

    def test_lines_notes_and_temperatures(self):
        rep = P._bnc_report(pages=build())
        lines, notes = P._bnc_lines(rep)
        text = {int(l[2].split(':')[0]): l for l in lines}
        self.assertEqual(sorted(text), [10, 16, 22, 23, 38, 47])
        self.assertEqual(text[10][2], '10: Observed hose from sanitizer system laying in the hand sink. '
                                      'Corrected during inspection: the hose being removed.')
        self.assertEqual(text[10][1], 'priority_foundation')
        self.assertEqual(text[22][1], 'priority')                       # the tier typed as a sentence
        self.assertEqual(text[22][2], '22: Observed sliced cheese at 43 F.')
        self.assertTrue(text[23][2].startswith('23: Observed garlic butter dated 7/9.'))
        self.assertTrue(text[23][2].endswith('Repeat violation.'))
        self.assertNotIn('R, VR', text[23][2])
        self.assertNotIn('Discard the food', text[23][2])               # the rule, glued to its section
        # an item marked OUT with no words: the registered pest wording, never a finding of its own
        self.assertEqual(text[38][2], '38: Insects, rodents, and animals not present')
        self.assertTrue(text[47][2].endswith('Repeat violation.'))      # the grid's R box
        shown = [n[2] for n in notes]
        # words under an item the grid leaves IN are an inspector's note
        self.assertIn('No Violation: Observed one employee with an unrestrained beard net.', shown)
        # who led the inspection and the grade card rule never ship
        self.assertIn('Great job on improvements from last inspection.', shown)
        self.assertFalse(any('Inspector' in n or 'Trainee' in n or 'grade card' in n for n in shown))
        temps = [n for n in notes if n[2].startswith('Temperatures recorded')]
        self.assertEqual(temps[0][1], P.NOTE_TIER_ON_CITED)
        self.assertEqual(temps[0][2], 'Temperatures recorded: Sausage (Hot Holding Cabinet) 138 F; '
                                      'Chicken/steak (hot hold) 147/141 F; Mixed Fruit (Wic 1) 37 F; '
                                      'Chlorine (dish machine) 50ppm')

    def test_record(self):
        marks = {**MARKS, 8: ('OUT', 1.0, ''), 30: ('OUT', 0.5, '')}        # 4 and 0.5 more
        rep = P._bnc_report(pages=build(score='89.5', total='10.5', marks=marks, kind='Re-Inspection'))
        place, why = P._bnc_place(ROW, 'Restaurant', '')
        self.assertEqual(why, '')
        rec = P._bnc_record(rep, place, 'Restaurant', '01011099999', 'capID1=X')
        self.assertEqual((rec['name'], rec['address'], rec['city'], rec['zip']),
                         ('The Example Chop House', '22 W 4th St #2', 'Asheville', '28801'))
        # the state's score, floored: an 89.5 is a B on the card and here
        self.assertEqual((rec['original_score'], rec['risk_score'], rec['results']), (89.5, 89, 'Grade B'))
        self.assertEqual(rec['inspection_type'], 'Restaurant (Re-Inspection)')
        self.assertEqual(rec['source_id'], 'bnc_01011099999_20260820_re')
        self.assertTrue(rec['source_url'].startswith(P.BNC_BASE + 'Cap/CapDetail.aspx?'))
        self.assertEqual(rec['total_violations'], 8)
        self.assertEqual(rec['metro'], 'Asheville')

    def test_unread_reports(self):
        with self.assertRaises(P._BncUnread) as scan:
            P._bnc_report(pages=[])
        self.assertTrue(scan.exception.scan)
        with self.assertRaises(P._BncUnread) as letter:
            P._bnc_report(pages=[[[(700.0, 60.0, False, 'REFERENCE: TRANSITIONAL PERMIT EXPIRES IN 90 DAYS')]]])
        self.assertTrue(letter.exception.scan)
        for kw, why in (({'score': '95.0', 'total': '5.0'}, 'the deductions ticked are not the total printed'),
                        ({'score': '95.0'}, 'the score is not 100 less the deductions'),
                        ({'drop': (5, 6, 7, 8, 9, 11, 12)}, 'the grid of items does not read')):
            with self.assertRaises(P._BncUnread) as bad:
                P._bnc_report(pages=build(**kw))
            self.assertEqual(str(bad.exception), why)
            self.assertFalse(bad.exception.scan)

    def test_older_layouts(self):
        # the grid's last row on page 2, and a cell's third line drawn over its second
        pages = build(drop=(29,), blocks=[(16, ['4-601.11; Pf; Observed residue on the slicer blade guard and',
                                                 [(143.0, 'on two knives stored as clean. Clean to sight and '),
                                                  (143.0, 'touch.')]], 1)],
                      marks={16: ('OUT', 0.5, '')}, score='98.5', total='1.5', remarks=None, temps=())
        pages[1].insert(1, [(741.0, 69.0, False, '29'), (743.0, 78.5, False, BOX), (743.0, 92.1, False, BOX),
                            (743.0, 104.3, False, TICK), (743.0, 209.0, False, BOX)])
        rep = P._bnc_report(pages=pages)
        self.assertEqual(rep['grid'][29]['status'], {'NA'})
        (line,), _notes = P._bnc_lines(rep)
        self.assertEqual(line[1], 'priority_foundation')
        self.assertEqual(line[2], '16: Observed residue on the slicer blade guard and on two knives stored as clean.')

    def test_an_empty_date_box_takes_the_file(self):
        rep = P._bnc_report(pages=build(date=''))
        self.assertEqual(rep['date'], '')
        self.assertTrue(rep['timed'])
        self.assertEqual(P._bnc_undated(rep, '07_01_2026', '2026-07-02'), '2026-07-01')
        self.assertEqual(P._bnc_undated(rep, '7-23-25', '2025-07-23'), '2025-07-23')
        self.assertEqual(P._bnc_undated(rep, '012603INSPECT', '2025-06-17'), '2025-06-17')    # the upload day
        self.assertEqual(P._bnc_undated(rep, '1/5/2026', '2026-07-02'), '2026-07-02')        # a date too old to be it
        self.assertEqual(P._bnc_undated(dict(rep, timed=False), 'INSPECT', '2026-07-02'), '')


class BuncombePlaceTest(unittest.TestCase):
    def test_towns(self):
        self.assertEqual(P._bnc_town('ASHEVILLE', '28806'), 'Asheville')
        self.assertEqual(P._bnc_town('ASEHVILLE', '28801'), 'Asheville')
        self.assertEqual(P._bnc_town('BUNCOMBE', '28704'), 'Arden')
        self.assertEqual(P._bnc_town('BUNCOMBE', '28801'), 'Asheville')
        self.assertEqual(P._bnc_town('BLACK MOUNTAIN', '28711'), 'Black Mountain')
        self.assertEqual(P._bnc_town('WOODFIN', '28804'), 'Woodfin')

    def test_scope_and_kinds(self):
        row = lambda name, address='5 OAK ST, ASHEVILLE NC 28801 United States': {'Facility Name': name, 'Address': address}
        self.assertEqual(P._bnc_place(row('EXAMPLE ELEMENTARY SCHOOL LUNCH ROOM'), 'Public School Lunchroom', 'school')[0]['kind'],
                         'school')
        self.assertEqual(P._bnc_place(row('EXAMPLE RETIREMENT CENTER'), 'Institutional Food Service', 'care')[0]['kind'], 'care')
        self.assertEqual(P._bnc_place(row('EXAMPLE DETENTION CENTER KITCHEN'), 'Institutional Food Service', 'care'),
                         (None, 'jail or shelter kitchen by name'))
        self.assertEqual(P._bnc_place(row('EXAMPLE DINER', 'ASHEVILLE NC'), 'Restaurant', ''), (None, 'no name or address'))
        place, _ = P._bnc_place(row('CEDRIC`S EXAMPLE TAVERN', '1640 HENDERSONVILLE RD, ASHEVILLE 28803 United States'),
                                'Restaurant', '')
        self.assertEqual((place['name'], place['address'], place['city']), ("Cedric's Example Tavern", '1640 Hendersonville Rd', 'Asheville'))


class BuncombeScheduleTest(unittest.TestCase):
    def test_it_runs_on_thursday_and_the_reader_keeps_the_states_score(self):
        import os
        import re
        import jev_reader as jr
        path = os.path.join(os.path.dirname(__file__), '..', '.github', 'workflows', 'refresh-data.yml')
        with open(path, encoding='utf-8') as fh:
            thursday = re.search(r'THURSDAY="([^"]+)"', fh.read()).group(1).split()
        self.assertIn('buncombe', thursday)
        self.assertEqual(jr.tier_policy(P.BNC_SOURCE), 'fixed')
        self.assertEqual(jr.score_policy(P.BNC_SOURCE, 94.5), 'official')


class FakeSession:
    """One permit's attachment list; files are named by hand."""
    attach_url = 'https://example.invalid/attachments'

    def __init__(self, files):
        self.files = files

    def record(self, number, start):
        if number not in self.files:
            raise RuntimeError('permit page HTTP 500')
        return 'capID1=' + number, [(name, number, day, 'page', name) for name, day, _what in self.files[number]]


class BuncombeFetchTest(unittest.TestCase):
    def run_fetch(self, files, roster, **kw):
        held = []
        pages = {}
        for number, entries in files.items():
            for name, _day, what in entries:
                pages[name] = what

        def download(_session, _page, target):
            what = pages[target]
            if what == 'lost':
                raise RuntimeError('attachment HTTP 500')
            if what == 'picture':
                return b'', 'other'
            return target.encode(), ''

        read = P._bnc_report

        def report(pdf):
            what = pages[pdf.decode()]
            return read(pages=[] if what == 'scan' else what)
        with mock.patch.object(P, '_bnc_roster', return_value=roster), \
                mock.patch.object(P, '_bnc_session', side_effect=lambda *a, **k: FakeSession(files)), \
                mock.patch.object(P, '_bnc_download', side_effect=download), \
                mock.patch.object(P, '_bnc_report', side_effect=report), \
                mock.patch.object(P, '_hold_freshness', side_effect=lambda *a, **k: held.append(('day', a[1], k.get('key')))), \
                mock.patch.object(P, '_hold_window_start', side_effect=lambda *a, **k: held.append(('start', a[1], k.get('key')))), \
                mock.patch.object(P, '_set_group_status') as status, \
                mock.patch.object(P, '_note_source_lag'), \
                mock.patch.object(P, 'BNC_MIN_RECORDS', 1), mock.patch.object(P.time, 'sleep'):
            recs = P.fetch_buncombe(**kw)
        return recs, held, status

    def test_window_is_by_upload_day_and_only_inspections_ship(self):
        other = build(est='01011088888')
        visit = build(kind='Verification')
        roster = [('01011099999', 'Restaurant', '', ROW),
                  ('01011077777', 'Restaurant', '', dict(ROW, **{'Record Number': '01011077777', 'Facility Name': 'EXAMPLE DINER'})),
                  ('01011066666', 'Restaurant', '', dict(ROW, **{'Record Number': '01011066666', 'Facility Name': 'GONE CAFE'}))]
        files = {
            '01011099999': [('8/20/26', '2026-08-21', build()), ('8_20_2026 copy', '2026-08-22', build()),
                            ('012603INSPECT', '2024-11-02', build(date='11/01/2024')),
                            ('EH_FL_TransitionalExpirationLetter_1.pdf', '2026-08-25', 'scan'),
                            ('scan0001', '2026-09-01', 'scan'), ('grade card.jpg', '2026-09-01', 'lost'), ('kitchen photo', '2026-09-01', 'picture'),
                            ('9/9/26', '2026-09-10', other), ('9/12/26', '2026-09-12', visit),
                            ('9/15/26', '2026-09-15', 'lost')],
            '01011077777': [('10/1/26', '2026-10-01', build(est='01011077777', date='10/01/2026', score='100.0', total='0.0',
                                                           marks={}, blocks=[], remarks=None, temps=()))],
        }
        with self.assertLogs(P.log, 'INFO') as logs:
            recs, held, status = self.run_fetch(files, roster, since_date='2026-08-01')
        self.assertEqual([(r['name'], r['inspection_date'], r['risk_score']) for r in recs],
                         [('The Example Chop House', '2026-08-20', 94), ('Example Diner', '2026-10-01', 100)])
        self.assertEqual(recs[1]['violations'], [])
        out = '\n'.join(logs.output)
        self.assertIn("another permit's report", out)
        self.assertIn('not an inspection (Verification)', out)
        self.assertIn('a picture of a report or another document', out)
        self.assertIn('a file that is not a PDF', out)
        # a file that did not download holds its day; a permit that did not open holds the window start
        self.assertIn(('day', '2026-09-15', 'report:01011099999:9/15/26'), held)
        self.assertTrue(any(h[0] == 'start' and h[2] == 'permit:01011066666' for h in held))
        self.assertEqual(status.call_args[0][1], 'error')


if __name__ == '__main__':
    unittest.main()
