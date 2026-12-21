"""Tests for the Wyoming Department of Agriculture's inspection site
(wda.safefoodinspection.com, the vendor's site Vermont and Iowa use). No
network and no saved file: the search grid is written here in the site's
markup and each report is a small PDF laid out the way the state's are (the
header, the 2013 FDA form's grid plus Wyoming's items 55-58, the cited items
with their C / NC, the comments on items not cited, the published comment
and the signatures), with made-up places and made-up people. The reports
name the permit holder, the person in charge and the inspector and print a
telephone; the fixtures carry made-up values in those places only to prove
they never ship."""
import json
import os
import sys
import threading
import unittest
from unittest import mock

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, ROOT)
import dinescores_pipeline as dp  # noqa: E402
import jev_reader  # noqa: E402
from tests.test_iowa import _pdf, result_page  # noqa: E402

PEOPLE = ('Zebulon Quarrington', 'Ottoline Fakenamely', 'Placeholder Holder', '3075550100')


def report(entries=(), out=None, cos=(), repeat=(), reason='Routine', date='12/9/2026', est='Food Service',
           title=('Retail Food', 'Inspection Report'), notes=(), comment=(), grid_items=58):
    """A report. entries: [(level, item, code, description, [word rows], due)];
    the grid marks out `out` (default: the cited items); notes: [(item, code,
    words)] on items not cited; comment: rows of the published comment."""
    out = {e[1] for e in entries} if out is None else set(out)
    p0 = [(476, 690, 'Page 1 of 2'), (223, 667, title[0]), (280, 667, title[1]),
          (40, 650, 'Wyoming Department of Agriculture'), (436, 650, 'Date: '), (455, 650, date),
          (40, 641, 'Consumer Health Services'), (436, 641, 'Time In: '), (464, 641, '1:00 PM'),
          (41, 610, 'Establishment: '), (93, 610, '99999'), (114, 610, 'FABLE CAFE'), (199, 610, 'Address: '),
          (232, 610, '100 Oak St'), (303, 610, 'City/State: '), (364, 610, 'Zip: '), (379, 610, '82001'),
          (480, 610, 'Telephone: '),
          (303, 602, 'Fableton'), (331, 602, ', '), (335, 602, 'WY'), (480, 602, PEOPLE[3]),
          (41, 590, 'License/Permit#:'), (199, 590, 'Permit Holder: '), (250, 590, PEOPLE[2]),
          (303, 590, 'Inspection '), (364, 590, 'Est. Type: '), (399, 590, est), (480, 590, 'Risk Category: '),
          (41, 582, ' 12345 - Retail Food License'), (303, 582, 'Reason: '), (333, 582, reason), (480, 582, 'Medium'),
          (180, 570, '(*) = Corrected on site during inspection')]
    left = [i for i in range(1, 29) if i <= grid_items]
    right = [i for i in range(29, 59) if i <= grid_items]
    for col, items in ((0, left), (1, right)):
        for n, item in enumerate(items):
            y = 540 - 9 * n
            status = 'OUT' if item in out else 'IN'
            if item in cos:
                status += ', (*)'
            if item in repeat:
                status += ', R'
            if col == 0:
                p0 += [(58 if item > 9 else 61, y, str(item)), (69, y, f'Left item {item}'), (276, y, status)]
            else:
                p0 += [(301, y, str(item)), (312, y, f'Right item {item}'), (522, y, status)]
    p1 = [(476, 690, 'Page 2 of 2'), (241, 669, 'Observations and Corrective Actions'),
          (172, 661, 'Violations cited in this report must be corrected'),
          (43, 649, 'Priority '), (82, 649, 'Item '), (113, 649, 'Violation of '), (178, 649, 'Code Description'),
          (263, 649, 'Inspector ID'), (319, 649, 'Inspection '), (418, 649, 'Comment'), (509, 649, 'Correct By '),
          (48, 641, 'Level'), (77, 641, 'Number'), (124, 641, 'Code'), (330, 641, 'Date'), (520, 641, 'Date')]
    y = 622
    for level, item, code, desc, words, due in entries:
        p1 += [(41, y, level), (76, y, str(item)), (109, y, code), (162, y, desc), (257, y, '424242'),
               (316, y, date), (364, y, words[0] if words else ''), (508, y, due)]
        for w in words[1:]:
            y -= 8
            p1.append((364, y, w))
        y -= 16
    p1 += [(246, y, 'Non Violation Comments'), (45, y - 12, 'Item Number'), (103, y - 12, 'Code Number'),
           (337, y - 12, 'Comment')]
    y -= 30
    for item, code, words in notes:
        p1 += [(39, y, str(item)), (97, y, code), (158, y, words)]
        y -= 16
    p1.append((39, y, 'Inspection Published Comment:'))
    for c in comment:
        y -= 10
        p1.append((39, y, c))
    y -= 14
    p1 += [(39, y, 'IN = Item is in compliance')]
    y -= 30
    p1 += [(56, y, 'Visit Date'), (99, y, 'Person In Charge'), (153, y, 'Person In Charge '), (285, y, 'Signature')]
    p1 += [(64, y - 12, date), (99, y - 12, PEOPLE[1]), (263, y - 12, PEOPLE[0])]
    return _pdf([p0, p1])


def grid_row(name, address, date, typ, n, past=()):
    past_rows = ''.join(
        f'<tr class="GridItem" NonFormattedNameAddress="{name}"><td align="center">{d}</td>'
        f'<td align="center" style="width:10%;">{t}</td><td align="center"></td><td align="center">'
        f'<input type="image" name="ctl00$MainContent$gvInspections$ctl{n:02d}$gvPastInspections$ctl{k + 2:02d}'
        f'$btnInspectionReport" /></td></tr>' for k, (d, t) in enumerate(past))
    return (f'<tr class="GridItem" NonFormattedNameAddress="{name} {address}">\n<td style="width:20%;">\n'
            f'{name}<BR><div style="font-size:9px">{address} </div> <div style="font-size:9px">{PEOPLE[3]} </div>\n'
            f'</td><td align="center" style="width:10%;">{date}</td><td align="center" style="width:10%;">{typ}</td>'
            f'<td align="center" style="width:7%;"><a>Violation(s) 1</a></td>'
            f'<td style="width:10%;">WDA</td>'
            f'<td align="center" style="width:3%;"><input type="image" name="ctl00$MainContent$gvInspections$ctl{n:02d}'
            f'$btnInspectionReport" /></td><td style="width:10%;"><table class="Grid"><tr class="GridHeader"><th>x</th></tr>'
            f'{past_rows}</table></td></tr>')


ROW = {'name': 'FABLE CAFE', 'address': '100 Oak St  Fableton, WY 82001', 'visits': []}


def record(pdf, day='2026-12-09', row=ROW):
    return dp._wda_record(row, day, dp._wda_report(pdf), dp.WDA_URL)


class ReportTests(unittest.TestCase):
    def test_routine_report_is_scored_on_its_printed_levels(self):
        pdf = report(entries=[('C', 20, '3-501.16(A)', 'Cold holding', ['Sliced ham held at 47 F in the', 'prep cooler.'], 'COS'),
                              ('C', 8, '5-205.11', 'Hand sink', ['Hand sink blocked by a mop bucket.'], '12/19/2026'),
                              ('NC', 47, '4-602.13', 'Non-food contact', ['Fryer cabinet sticky with grease.'], '12/19/2026'),
                              ('', 47, '4-601.11', 'Non-food contact', ['Shelving dusty above the grill.'], '12/19/2026')],
                     cos=(20,), repeat=(47,))
        rec, why, _dropped = record(pdf)
        self.assertEqual(why, '')
        # item 20 (2017 item 22, cold holding) is priority, item 8 (2017 10,
        # hand sink) priority foundation, item 47 core once: 100 - 5 - 2 - 1
        self.assertEqual((rec['priority_violations'], rec['priority_foundation_violations'], rec['core_violations']),
                         (1, 1, 1))
        self.assertEqual(rec['risk_score'], 92)
        texts = [v[2] for v in rec['violations']]
        self.assertEqual(texts[0], '20: Sliced ham held at 47 F in the prep cooler. Corrected on site.')
        self.assertTrue(texts[2].endswith('Repeat violation.'))
        self.assertEqual((rec['name'], rec['address'], rec['city'], rec['state'], rec['zip']),
                         ('Fable Cafe', '100 Oak St', 'Fableton', 'WY', '82001'))
        self.assertEqual(rec['source'], 'Wyoming Department of Agriculture')
        self.assertEqual(rec['source_id'], 'wda_12345_20261209')

    def test_people_and_the_telephone_never_ship(self):
        pdf = report(entries=[('NC', 47, '4-602.13', 'Non-food', ['Cabinet sticky.'], '')],
                     notes=[(20, '3-501.16', 'Walk-in cooler holding at 38 F.'),
                            (1, '2-102.11', 'Discussed sanitizer with Ottoline.')],
                     comment=['IIC Zebulon Quarrington conducted a routine inspection.',
                              'Sanitizer buckets were at 200 ppm. Call 307-555-0100 with questions.'])
        rec, _why, dropped = record(pdf)
        blob = json.dumps(rec)
        for p in PEOPLE + ('Ottoline', 'Zebulon', '555-0100'):
            self.assertNotIn(p, blob)
        notes = [v[2] for v in rec['violations'] if v[0] == 'note']
        self.assertIn('20: Walk-in cooler holding at 38 F.', notes)
        self.assertIn('Sanitizer buckets were at 200 ppm.', notes)
        self.assertGreaterEqual(dropped, 1)

    def test_clean_report_ships_at_100_and_the_survey_answer_is_not_a_note(self):
        rec, why, _d = record(report(notes=[(57, '9 CFR 381', 'Was surveillance conducted on meat/poultry? Yes')]))
        self.assertEqual(why, '')
        self.assertEqual(rec['risk_score'], 100)
        self.assertEqual(rec['violations'], [])

    def test_a_cited_pest_item_with_no_words_ships_the_registered_title(self):
        rec, _w, _d = record(report(entries=[('C', 36, '6-501.111', 'Pests', [''], '')]))
        self.assertEqual(rec['violations'][0][2], '36: Insects, rodents, and animals not present')
        self.assertIn('Insects, rodents, and animals not present', jev_reader.CITED_PEST_ITEM_TITLES)

    def test_a_report_that_does_not_cross_check_is_unread(self):
        with self.assertRaises(dp._WdaUnread):
            record(report(grid_items=20))
        with self.assertRaises(dp._WdaUnread):
            record(report(), day='2026-12-10')
        with self.assertRaises(dp._WdaUnread):
            record(report(entries=[('X', 47, '4-602.13', 'x', ['Dusty.'], '')]))

    def test_other_forms_types_visits_and_county_towns_ship_nothing(self):
        self.assertIsNone(record(report(title=('State Meat', 'Inspection Report')))[0])
        self.assertIsNone(record(report(est='Retail Pre-Packaged'))[0])
        self.assertIsNone(record(report(est='Indoor Pool, Hotel/Continental Breakfast'))[0])
        self.assertIsNone(record(report(reason='Complaint'))[0])
        casper = dict(ROW, address='100 Oak St  Casper, WY 82601')
        self.assertIsNone(record(report(), row=casper)[0])
        self.assertIsNotNone(record(report(est='Food Service, Convenience'))[0])

    def test_grid_and_entries_that_disagree_still_read(self):
        # item 20 marked out with no entry: a finding at its usual tier;
        # item 47 written up under a row left IN: counted
        rec, _w, _d = record(report(entries=[('NC', 47, '4-602.13', 'x', ['Shelves dusty.'], '')], out=(20,)))
        self.assertEqual(rec['risk_score'], 94)
        self.assertIn('20: Proper cold holding temperatures', [v[2] for v in rec['violations']])

    def test_closure_caps_at_65(self):
        rec, _w, _d = record(report(entries=[('C', 20, '3-501.16', 'x', ['Cooler at 55 F. Establishment closed until',
                                                                         'repaired.'], '')]))
        self.assertEqual(rec['risk_score'], 65)
        self.assertEqual(rec['results'], 'Closed')

    def test_source_is_scored_from_its_levels(self):
        self.assertIn(dp.WDA_SOURCE, jev_reader.SOURCE_TIER_SCORE_SOURCES)
        self.assertIn(dp.WDA_SOURCE, jev_reader.SOURCE_TIER_SOURCES)

    def test_the_word_list_is_there(self):
        self.assertGreater(len(dp._wda_vocab()), dp.WDA_VOCAB_MIN)
        self.assertTrue(dp._wda_named('Spoke with Ottoline about the cooler.'))
        self.assertTrue(dp._wda_named('Mark discussed date marking.'))
        self.assertFalse(dp._wda_named('Discussed date marking of TCS foods in the walk-in.'))


class GridTests(unittest.TestCase):
    def test_rows_read_the_latest_and_past_visits(self):
        page = result_page([grid_row('FABLE CAFE', '100 Oak St  Fableton, WY 82001', '12/09/2026', 'Routine', 2,
                                     past=[('06/03/2026', 'Review'), ('01/20/2026', 'Routine-HAV')])], 1)
        rows = dp._wda_rows(page)
        self.assertEqual([(d, t) for d, t, _b in rows[0]['visits']],
                         [('2026-12-09', 'Routine'), ('2026-06-03', 'Review'), ('2026-01-20', 'Routine-HAV')])
        self.assertEqual(rows[0]['address'], '100 Oak St  Fableton, WY 82001')
        self.assertNotIn(PEOPLE[3], json.dumps(rows))

    def test_chunks_cover_the_window_in_short_ranges(self):
        chunks = dp._wda_chunks('2026-11-01', '2026-12-21')
        self.assertEqual(chunks[0][0], '2026-11-01')
        self.assertEqual(chunks[-1][1], '2026-12-21')
        for a, b in chunks:
            self.assertLess((dp.datetime.strptime(b, '%Y-%m-%d') - dp.datetime.strptime(a, '%Y-%m-%d')).days,
                            dp.WDA_CHUNK_DAYS)

    def test_job_splits_a_full_search_and_reads_routine_reports(self):
        page = result_page([grid_row('FABLE CAFE', '100 Oak St  Fableton, WY 82001', '12/09/2026', 'Routine', 2,
                                     past=[('12/01/2026', 'Review'), ('01/20/2023', 'Routine')]),
                            grid_row('FABLE COUNTY JAIL', '1 Jail Rd  Fableton, WY 82001', '12/08/2026', 'Routine', 3)], 2)
        searched = []

        def fake_search(session, a, b):
            searched.append((a, b))
            return (dp.WDA_SEARCH_CAP, '') if (a, b) == ('2026-12-01', '2026-12-12') else (2, page)

        pdf = report(entries=[('C', 20, '3-501.16', 'x', ['Milk at 45F.'], 'COS')])

        def fake_post(session, data=None, url=dp.WDA_URL, binary=False):
            if binary:
                return pdf
            return "<script>window.open('/Common/ExternalFileViewer.aspx?ID=1&amp;Key=2')</script>"
        state = {'reports': 0, 'lock': threading.Lock()}
        with mock.patch.object(dp, '_wda_search', side_effect=fake_search), \
                mock.patch.object(dp, '_ia_post', side_effect=fake_post):
            res = dp._wda_job(('2026-12-01', '2026-12-12'), '2026-11-01', 0, state)
        self.assertEqual(len(searched), 3)
        self.assertEqual(res['failed'], '')
        self.assertEqual(len(res['records']), 2)        # one per half of the split; the jail left out
        self.assertEqual(res['records'][0]['risk_score'], 95)
        self.assertEqual(res['skipped']['not a routine visit'], 2)


if __name__ == '__main__':
    unittest.main()
