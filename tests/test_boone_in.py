"""Tests for the Boone County Health Department's (Indiana) inspection page
and report PDFs. No network and no saved file: the search page, the
admin-ajax answers and each report PDF are written here in the site's
layout (the header blocks, the findings table with the section, tier and
repeat columns at the left and the narrative beside them, the signatures
and the general comments), with made-up places and made-up people. The
county's reports and answers carry the owner's, the person in charge's and
the inspector's names and an e-mail; the fixtures carry made-up ones only to
prove they never ship."""
import base64
import json
import os
import sys
import unittest
from unittest import mock

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, ROOT)
import dinescores_pipeline as P  # noqa: E402


def _esc(text):
    return text.replace('\\', '\\\\').replace('(', '\\(').replace(')', '\\)').encode('cp1252')


def _pdf(pages):
    """pages: [[(x, y, text)]], y counted down from the top."""
    objs = [
        (1, b'<< /Type /Catalog /Pages 2 0 R >>'),
        (2, b'<< /Type /Pages /Kids [%s] /Count %d >>'
            % (b' '.join(b'%d 0 R' % (10 + 2 * i) for i in range(len(pages))), len(pages))),
        (5, b'<< /Type /Font /Subtype /Type1 /BaseFont /Helvetica /Encoding /WinAnsiEncoding >>'),
    ]
    for i, rows in enumerate(pages):
        content = b''
        for x, y, text in rows:
            content += b'BT\n/F1 10 Tf\n1 0 0 1 %.2f %.2f Tm\n(%s) Tj\nET\n' % (x, 780 - y, _esc(text))
        objs.append((10 + 2 * i, b'<< /Type /Page /Parent 2 0 R /MediaBox [0 0 612 792] /Contents %d 0 R '
                                 b'/Resources << /Font << /F1 5 0 R >> >> >>' % (11 + 2 * i)))
        objs.append((11 + 2 * i, b'<< /Length %d >>\nstream\n%s\nendstream' % (len(content), content)))
    out = b'%PDF-1.3\n'
    for num, obj in objs:
        out += b'%d 0 obj\n%s\nendobj\n' % (num, obj)
    return out + b'trailer\n<< /Root 1 0 R >>\n%%EOF\n'


def _finding(y, section, tier, title, comment, repeat='', cite_row=1):
    """Rows of one finding from y: its title, then 'Comment:' lines 13 apart;
    the section and tier sit beside comment line `cite_row`; (rows, next y)."""
    rows = [(182, y, title)]
    ly = y + 13
    for k, line in enumerate(comment):
        rows.append((182, ly, (' Comment: ' if k == 0 else '') + line))
        if k == cite_row - 1:
            rows += [(22, ly, f'410 IAC {section}'), (126 if tier != 'Core' else 121, ly, tier),
                     (513, ly, '12/19/2026')]
            if repeat:
                rows.append((161, ly, repeat))
        ly += 13
    return rows, ly + 5


def report(findings=(), purpose='Routine Inspection', day='11/19/2026', summary='auto',
           address='100 Oak Street Zionsville IN 46077', name='Fable Grill', permit='BCH-F-2026-0001',
           comments=('Spoke with Robin Placeholder about cooling.', 'Keep logs current. -CP'), page2=()):
    p1 = [(20, 40, 'Based on an inspection this day, the item(s) noted below identify violations of 410 IAC 7-24')]
    p1 += [(22, 85, 'Establishment Name:'), (254, 85, 'Telephone:'), (369, 85, 'Date of Inspection:'), (503, 85, 'ID#')]
    p1 += [(503, 97, permit), (22, 99, name), (254, 99, '(317) 555-0100'), (369, 99, day)]
    p1 += [(22, 117, 'Establishment Address:'), (22, 129, address)]
    p1 += [(22, 149, 'Owner:'), (369, 149, 'Follow-up:'), (503, 149, 'Release Date:')]
    p1 += [(22, 161, 'Robin Placeholder'), (369, 161, 'No')]
    p1 += [(22, 185, 'Owner\u2019s Address:'), (254, 185, 'Purpose:'), (369, 185, 'Summary of Violations:')]
    every = list(findings) + list(page2)
    if summary == 'auto':
        tiers = [f[1] for f in every]
        summary = (tiers.count('P'), tiers.count('PF'), tiers.count('Core'))
    p1 += [(22, 196, '9 Elm Road Avon IN 46123'), (254, 196, purpose),
           (369, 196, 'P %d     PF %d     Core %d     R 0' % summary)]
    p1 += [(22, 223, 'Person in Charge:'), (369, 223, 'Menu Type:'), (22, 235, 'Robin Placeholder'),
           (369, 235, 'Menu Type 3')]
    p1 += [(22, 260, 'Responsible Person\u2019s E-mail:'), (22, 271, 'robin@example.com')]
    p1 += [(22, 297, 'Certified Food Handler:'), (22, 309, 'Casey Placeholder')]
    p1 += [(127, 406, 'C'), (496, 406, 'To Be Corrected'), (45, 413, 'Section#'), (161, 413, 'R'),
           (309, 413, 'Narrative'), (123, 419, '/NC'), (533, 419, 'By')]
    y = 437
    for f in findings:
        rows, y = _finding(y, *f)
        p1 += rows
    p1 += [(537, 761, 'Page 1 Of 2')]
    p2, y = [], 15
    for f in page2:
        rows, y = _finding(y, *f)
        p2 += rows
    p2 += [(22, y + 20, 'Received by (name and title printed):'), (316, y + 20, 'Inspected by (name and title printed):'),
           (22, y + 33, 'Robin Placeholder (Manager)'), (316, y + 33, 'Casey Placeholder (Food Safety Specialist)'),
           (22, y + 54, 'Received by (signature):'), (316, y + 54, 'Inspected by (signature):'),
           (22, y + 118, 'CC:'), (207, y + 118, 'CC:'), (316, y + 118, 'CC:'), (22, y + 150, 'Comments: ')]
    y += 164
    for c in comments:
        p2.append((22, y, c))
        y += 13
    p2 += [(537, 761, 'Page 2 Of 2')]
    return _pdf([p1, p2])


PIES = ('7-26-213', 'P', 'TCS food; hot and cold holding',
        ['Cream pies in the reach-in cooler were held at', '50 degrees. Discarded.'])
TOWELS = ('7-26-430', 'PF', 'Hand drying provisions', ['No paper towels at the dish area hand sink.'])
BOXES = ('7-26-189', 'Core', 'Food storage', ['Boxes of food stored on the walk-in floor.'], 'R')


class BooneReportTests(unittest.TestCase):
    def test_report_and_record(self):
        rep = P._bne_report(report([PIES, TOWELS], page2=[BOXES]))
        self.assertEqual(rep['name'], 'Fable Grill')
        self.assertEqual(rep['day'], '2026-11-19')
        self.assertEqual(rep['permit'], 'BCH-F-2026-0001')
        self.assertEqual(rep['purpose'], 'Routine Inspection')
        self.assertEqual(rep['counts'], (1, 1, 1))
        self.assertEqual([(f['section'], f['tier'], f['repeat']) for f in rep['findings']],
                         [('213', 'P', False), ('430', 'PF', False), ('189', 'Core', True)])
        self.assertEqual(rep['findings'][0]['words'],
                         'Cream pies in the reach-in cooler were held at 50 degrees. Discarded.')
        rec, why, _ = P._bne_record(5001, '2026-11-19', rep)
        self.assertEqual(why, '')
        self.assertEqual(rec['risk_score'], 92)
        self.assertEqual((rec['priority_violations'], rec['priority_foundation_violations'],
                          rec['core_violations']), (1, 1, 1))
        self.assertEqual((rec['address'], rec['city'], rec['zip'], rec['state']),
                         ('100 Oak Street', 'Zionsville', '46077', 'IN'))
        self.assertEqual(rec['source_id'], 'bne_5001')
        self.assertEqual(rec['metro'], 'Indianapolis')
        lines = [v[2] for v in rec['violations']]
        self.assertEqual(lines[0], 'TCS food; hot and cold holding: Cream pies in the reach-in cooler were held '
                                   'at 50 degrees. Discarded.')
        self.assertTrue(lines[2].endswith('Repeat violation.'))
        shipped = json.dumps(rec)
        for never in ('Placeholder', 'robin@example.com', 'Elm Road', '-CP'):
            self.assertNotIn(never, shipped)
        self.assertIn('Keep logs current.', shipped)

    def test_clean_report_and_follow_up(self):
        rep = P._bne_report(report(comments=('No violations at the time of inspection. -CP',)))
        rec, why, _ = P._bne_record(5002, '2026-11-19', rep)
        self.assertEqual((rec['risk_score'], rec['violations']), (100, []))
        rep = P._bne_report(report([TOWELS], purpose='Violation Follow-up'))
        rec, why, _ = P._bne_record(5003, '2026-11-19', rep)
        self.assertEqual((rec['inspection_type'], rec['risk_score']), ('Follow-up', 98))

    def test_ship_nothing_and_unread(self):
        rep = P._bne_report(report([TOWELS], purpose='Complaint'))
        self.assertEqual(P._bne_record(5004, '2026-11-19', rep)[:2], (None, 'a complaint visit'))
        rep = P._bne_report(report(address='5 Pine Road Kentwood MI 49512'))
        self.assertEqual(P._bne_record(5005, '2026-11-19', rep)[:2], (None, 'an address outside Indiana'))
        rep = P._bne_report(report([('7-24-213', 'C', 'Hot holding', ['Soup at 120 degrees.'])],
                                   summary=(0, 0, 0)))
        self.assertEqual(P._bne_record(5006, '2026-11-19', rep)[:2], (None, 'a report on the older 7-24 rule'))
        rep = P._bne_report(report([TOWELS], summary=(0, 0, 3)))
        with self.assertRaises(P._BneUnread):
            P._bne_record(5007, '2026-11-19', rep)
        with self.assertRaises(P._BneUnread):
            P._bne_record(5008, '2026-11-20', P._bne_report(report()))

    def test_address(self):
        self.assertEqual(P._bne_address('6240 Whitestown Parkway Whitestown IN 46075'),
                         ('6240 Whitestown Parkway', 'Whitestown', 'IN', '46075'))
        self.assertEqual(P._bne_address('1600 N LEBANON ST Lebanon IN 46052'),
                         ('1600 N LEBANON ST', 'Lebanon', 'IN', '46052'))
        self.assertEqual(P._bne_address('1 Main Street IN 46077'), ('1 Main Street', 'Zionsville', 'IN', '46077'))


def search_page(names, nonce='abc123def0'):
    opts = ''.join(f"<option value='{n}' >{n}</option>" for n in ['Please select an establishment...'] + names)
    return (f"<script>window.inspectionApiData = {{ ajaxUrl: '{P.BNE_AJAX}', nonce: '{nonce}' }};</script>"
            f"<select name='input_3' id='input_10_3' class='large gfield_select'>{opts}</select>")


class BooneFetchTests(unittest.TestCase):
    def test_page(self):
        nonce, names = P._bne_page(search_page(['Fable Grill', "Moe&#039;s Diner"]))
        self.assertEqual((nonce, names), ('abc123def0', ['Fable Grill', "Moe's Diner"]))

    def test_fetch(self):
        pdfs = {'5001': report([PIES, TOWELS], page2=[BOXES]),
                '5002': report(permit='BCH-T-2026-0002', name='Fable Stand')}
        lists = {'Fable Grill': [
            {'inspectionID': 5001, 'inspectionDate': '2026-11-19T00:00:00', 'permitNumber': 'BCH-F-2026-0001',
             'ownerName': 'Robin Placeholder', 'inspectorName': 'Casey Placeholder'},
            {'inspectionID': 4001, 'inspectionDate': '2025-02-01T00:00:00', 'permitNumber': 'BCH-F-2025-0001'},
            {'inspectionID': 5009, 'inspectionDate': '2027-01-09T00:00:00', 'permitNumber': 'BCH-F-2026-0001'}],
            'Fable Stand': [{'inspectionID': 5002, 'inspectionDate': '2026-11-20T00:00:00',
                             'permitNumber': 'BCH-T-2026-0002'}]}
        asked = []

        def request(session, method, url, data=None):
            if method == 'GET':
                return search_page(['Fable Grill', 'Fable Stand', 'Empty Name'])
            self.assertEqual(data['_ajax_nonce'], 'abc123def0')
            if data['action'] == 'get_inspections':
                return json.dumps({'success': True, 'data': {'inspections': lists.get(data['establishment'], [])}})
            asked.append(data['inspectionID'])
            return json.dumps({'success': True, 'data': {
                'pdf_data': base64.b64encode(pdfs[data['inspectionID']]).decode(), 'filename': 'x.pdf'}})
        with mock.patch.object(P, '_bne_request', side_effect=request), \
                mock.patch.object(P, 'BNE_MIN_NAMES', 1), \
                mock.patch.object(P, '_backfill_until', return_value=''):
            recs = P.fetch_boone_in(since_date='2026-11-01')
        self.assertEqual([r['source_id'] for r in recs], ['bne_5001'])
        self.assertEqual(asked, ['5001'])          # no temporary stand, no visit dated next year


if __name__ == '__main__':
    unittest.main()
