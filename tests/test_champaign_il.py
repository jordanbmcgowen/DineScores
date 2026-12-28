"""Champaign-Urbana Public Health District: report rows into records (rows
in the shape the PDF reader gives, made-up places and people)."""
import unittest
from unittest import mock

import dinescores_pipeline as P

PAGE1 = [
    [(756.2, 174.7, True, 'Food Establishment Inspection Report '), (756.2, 516.5, False, 'Page 1 of 3')],
    [(737.1, 16.0, True, 'Local Health Department and Address'), (735.0, 291.2, True, 'No. of P/Pf Violations'),
     (735.0, 448.8, False, '2'), (737.1, 482.7, True, 'Date'), (737.1, 550.8, False, '11/30/2026')],
    [(694.4, 16.0, True, 'Establishment'), (694.1, 73.6, False, 'Example Taqueria'),
     (693.8, 291.2, True, 'Person In Charge'), (693.8, 356.4, False, 'Pat Example, CFPM')],
    [(674.3, 483.7, True, 'Inspection Result')],
    [(668.8, 17.0, True, 'Address'), (668.5, 74.6, False, '510 N Example AVE'), (668.5, 161.1, False, ', '),
     (668.5, 165.4, False, 'URBANA, IL 61802')],
    [(663.6, 483.7, False, 'Yellow')],
    [(649.5, 17.0, True, 'Inspection Type'), (649.5, 292.2, True, 'License/Permit #'), (649.5, 483.7, True, 'Risk Category')],
    [(638.8, 17.0, False, 'Routine Inspection'), (638.8, 292.2, False, '2800'), (638.8, 483.7, False, 'Category 1')],
]

PAGE2 = [
    [(756.2, 174.7, True, 'Food Establishment Inspection Report '), (756.2, 516.5, False, 'Page 2 of 3')],
    [(500.0, 204.0, True, 'OBSERVATIONS AND CORRECTIVE ACTIONS')],
    [(490.0, 26.0, True, 'Item'), (490.0, 535.0, True, 'Correction ')],
    [(480.0, 65.0, True, 'P'), (480.0, 84.0, True, 'Pf'), (480.0, 106.0, True, 'C'), (480.0, 126.0, True, 'R')],
    [(460.0, 141.2, True, 'Code:'), (460.0, 167.3, False, '3-501.18 (A)'), (460.0, 217.0, False, ' - '),
     (460.0, 225.0, False, 'Date Marking: Disposition: (A) A FOOD shall be discarded if it exceeds the time.')],
    [(448.0, 141.2, True, 'Violation Observed:'), (448.0, 226.0, False, 'A tub of birria was dated 11/22 (R2).')],
    [(440.0, 31.0, False, '23'), (440.0, 65.0, True, 'X'), (440.0, 126.0, False, 'X'), (440.0, 533.0, False, '12/14/2026')],
    [(432.0, 141.2, False, 'COS: The birria was discarded.')],
    [(424.0, 141.2, False, '(R2): This is the third consecutive routine inspection in which this violation has been '),],
    [(416.0, 141.2, False, 'documented. *See the Inspection Comments at the end of the report.')],
    [(408.0, 141.2, False, 'VCF: Please submit corrections by 12/14/26.')],
    [(390.0, 141.2, True, 'Code:'), (390.0, 167.3, False, '5-205.11 (A)'), (390.0, 217.0, False, ' - '),
     (390.0, 225.0, False, 'HANDWASHING SINK Accessible (A) A HANDWASHING SINK shall be maintained.')],
    [(378.0, 141.2, True, 'Violation Observed:'), (378.0, 226.0, False, 'The hand sink was blocked by a cart.')],
    [(370.0, 31.0, False, '10'), (370.0, 85.0, True, 'X'), (370.0, 549.0, False, 'COS')],
    [(340.0, 141.2, True, 'Code:'), (340.0, 167.3, False, '6-501.11'), (340.0, 203.0, False, ' - '),
     (340.0, 211.0, False, 'PHYSICAL FACILITIES: In Poor Repair - PHYSICAL FACILITIES shall be maintained.')],
    [(328.0, 106.0, True, 'X'), (328.0, 141.2, True, 'Violation Observed:'), (328.0, 226.0, False, 'The coved base was loose.')],
    [(316.0, 31.0, False, '55'), (316.0, 141.2, True, 'Code:'), (316.0, 167.3, False, '6-501.12 (A)'),
     (316.0, 217.0, False, ' - '), (316.0, 225.0, False, 'PHYSICAL FACILITIES Cleaned (A) shall be cleaned.'),
     (316.0, 550.0, False, 'NRI')],
    [(304.0, 106.0, True, 'X'), (304.0, 141.2, True, 'Violation Observed:'), (304.0, 226.0, False, 'The floor edges were soiled.')],
    [(280.0, 287.0, True, 'NOTES')],
    [(270.0, 17.0, False, 'Clipped note text that is not used')],
    [(250.0, 17.0, True, 'Person in Charge (Signature)  '), (250.0, 125.0, False, 'Pat Example, CFPM')],
    [(240.0, 17.0, True, 'Inspector (Signature)'), (240.0, 125.0, False, 'Sam Inspector')],
]


class ChampaignTest(unittest.TestCase):

    def test_header(self):
        h = P._cuphd_header(PAGE1)
        self.assertEqual((h['name'], h['street'], h['city'], h['state'], h['zip']),
                         ('Example Taqueria', '510 N Example AVE', 'URBANA', 'IL', '61802'))
        self.assertEqual((h['date'], h['placard'], h['npf'], h['itype']),
                         ('2026-11-30', 'Yellow', '2', 'Routine Inspection'))
        self.assertNotIn('Pat Example', repr(h))         # the person in charge is never read

    def test_blocks_items_and_marks(self):
        blocks, notes = P._cuphd_blocks([PAGE1, PAGE2])
        self.assertEqual([b['item'] for b in blocks], [23, 10, 55, 55])
        self.assertEqual([sorted(b['marks']) for b in blocks],
                         [['priority', 'repeat'], ['priority_foundation'], ['core'], ['core']])
        self.assertEqual(blocks[0]['section'], '3-501.18 (A)')
        self.assertNotIn('Sam Inspector', repr(notes))

    def test_lines(self):
        blocks, _ = P._cuphd_blocks([PAGE1, PAGE2])
        _, tier, text = P._cuphd_line(blocks[0])
        self.assertEqual(tier, 'priority')
        self.assertEqual(text, 'A tub of birria was dated 11/22. Corrected on site: The birria was discarded. '
                               'Repeat violation.')
        _, tier, text = P._cuphd_line(blocks[1])
        self.assertEqual((tier, text), ('priority_foundation', 'The hand sink was blocked by a cart.'))

    def test_record_scores_items_once_and_caps_yellow(self):
        head = P._cuphd_header(PAGE1)
        blocks, _ = P._cuphd_blocks([PAGE1, PAGE2])
        lines = [(b['item'], P._cuphd_line(b)) for b in blocks]
        notes = ['The facility was clean overall.\n',
                 'Please contact someone@example.org EXT. 1234 with any questions or concerns.']
        rec = P._cuphd_record({'InspectionNumber': 'RO-1-2026'}, head, lines, notes, 'https://example.org/r')
        # 23 P (5) + 10 Pf (2) + 55 C once (1) = 92, capped by the Yellow placard
        self.assertEqual(rec['risk_score'], 79)
        self.assertEqual(rec['results'], 'Yellow placard')
        self.assertEqual(rec['source_id'], 'cuphd_RO-1-2026')
        self.assertEqual(rec['city'], 'Urbana')
        notes = [v[2] for v in rec['violations'] if v[0] == P.NOTE_CATEGORY]
        self.assertEqual(notes, ['The facility was clean overall.'])

    def test_routine_only(self):
        self.assertEqual(P.CUPHD_SHIP_TYPES, frozenset({'Routine Inspection'}))


class _Answer:
    def __init__(self, status, headers=None, text=''):
        self.status_code, self.headers, self.text = status, headers or {}, text


class BrowserCheckTest(unittest.TestCase):
    """A portal that asks its visitors for a browser check is closed: the
    reader makes the page's own first call and stops when it is refused."""

    def gate(self, answer):
        with mock.patch.object(P.requests, 'get', return_value=answer) as get:
            closed = P._tyler_gate_closed(P.CUPHD_BASE)
        sent = get.call_args
        self.assertTrue(sent.args[0].endswith('/api/tenants/gettenantslist'))
        # sent as the page sends it: no tenant is named yet
        self.assertFalse({'tenantId', 'tenantName', 'Tyler-TenantUrl'} & set(sent.kwargs['headers']))
        return closed

    def test_check_header_closes_it(self):
        self.assertTrue(self.gate(_Answer(403, {P.TYLER_GATE_HEADER: 'true'}, '{"errorCode":"challenge-required"}')))

    def test_check_code_alone_closes_it(self):
        self.assertTrue(self.gate(_Answer(403, {}, '{"errorCode":"challenge-required"}')))

    def test_an_open_portal_reads(self):
        self.assertFalse(self.gate(_Answer(200, {}, '{"Result":[{"TenantID":1}]}')))
        self.assertFalse(self.gate(_Answer(500, {}, 'Server Error')))

    def test_a_call_that_cannot_be_made_is_not_a_check(self):
        with mock.patch.object(P.requests, 'get', side_effect=P.requests.ConnectionError('down')):
            self.assertFalse(P._tyler_gate_closed(P.CUPHD_BASE))

    def test_fetch_stops_before_any_list_call(self):
        P._GROUP_STATUS.pop(P.CUPHD_GROUP, None)
        with mock.patch.object(P, '_tyler_gate_closed', return_value=True), \
                mock.patch.object(P, '_cuphd_day') as day, \
                mock.patch.object(P, '_hold_window_start') as hold:
            self.assertEqual(P.fetch_champaign_il(since_date='2026-12-01', until_date='2026-12-03'), [])
        day.assert_not_called()
        hold.assert_called_once()
        status, detail = P._GROUP_STATUS.pop(P.CUPHD_GROUP)
        self.assertEqual(status, 'blocked')
        self.assertIn('browser check', detail)


if __name__ == '__main__':
    unittest.main()
