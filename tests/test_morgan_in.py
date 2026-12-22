"""Tests for the Morgan County (IN) Health Department's Inspect2Go portal.
No network and no saved file: the establishment list and visit lists are
written here as the portal answers them, and each report is a small PDF
laid out the way the vendor draws Indiana's 410 IAC 7-26 form (the header,
the risk factor grid as coloured boxes, the good retail X marks, then the
observations and the final comment), with made-up places. The real reports
name the permit holder, the person in charge and the inspector: the
fixtures carry made-up values there only to prove they never ship."""
import os
import sys
import unittest
from unittest import mock

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, ROOT)
import dinescores_pipeline as dp  # noqa: E402
import jev_reader  # noqa: E402

PEOPLE = ('Robin Placeholder', 'Casey Examplename', '555-0100')
COLOURS = {'IN': '0 0.5 0', 'OUT': '1 0 0', 'N/A': '0.5 0.5 0.5', 'N/O': '0 0 1'}


def _esc(text):
    return text.replace('\\', '\\\\').replace('(', '\\(').replace(')', '\\)').encode('cp1252')


def _pdf(pages, boxes=()):
    """pages: [[(x, y, text)]]; boxes: [(status, x, y)] filled on page 1."""
    objs = [(1, b'<< /Type /Catalog /Pages 2 0 R >>'),
            (2, b'<< /Type /Pages /Kids [%s] /Count %d >>'
                % (b' '.join(b'%d 0 R' % (10 + 2 * i) for i in range(len(pages))), len(pages))),
            (5, b'<< /Type /Font /Subtype /Type1 /BaseFont /Helvetica /Encoding /WinAnsiEncoding >>')]
    for i, rows in enumerate(pages):
        content = b''
        if i == 0:
            for status, x, y in boxes:
                content += b'q %s rg %.2f %.2f 8 8 re f Q\n' % (COLOURS[status].encode(), x, 760 - y - 4)
        for x, y, text in rows:
            content += b'BT\n/F1 8 Tf\n1 0 0 1 %.2f %.2f Tm\n(%s) Tj\nET\n' % (x, 760 - y, _esc(text))
        objs.append((10 + 2 * i, b'<< /Type /Page /Parent 2 0 R /MediaBox [0 0 1000 792] /Contents %d 0 R '
                                 b'/Resources << /Font << /F1 5 0 R >> >> >>' % (11 + 2 * i)))
        objs.append((11 + 2 * i, b'<< /Length %d >>\nstream\n%s\nendstream' % (len(content), content)))
    out = b'%PDF-1.7\n'
    for num, obj in objs:
        out += b'%d 0 obj\n%s\nendobj\n' % (num, obj)
    return out + b'trailer\n<< /Root 1 0 R >>\n%%EOF\n'


def _report(day='07/14/2026', purpose='Routine', grid=None, xs=(), obs=(), comments=()):
    """grid: {item: status} for items 1-29; obs: [(item, words)]."""
    grid = grid if grid is not None else {i: 'IN' for i in range(1, 30)}
    p0 = [(10, 10, 'RETAIL FOOD ESTABLISHMENT INSPECTION REPORT'),
          (781, 30, f'Date:{day}'),
          (10, 50, 'Establishment: Example Diner'),
          (297, 50, 'Address: 100 Main St, Martinsville / IN'),
          (774, 50, f'Telephone: {PEOPLE[2]}'),
          (10, 70, 'License/Permit#: 27-999'),
          (200, 70, f'Permit Holder: {PEOPLE[0]}  Purpose of Inspection: {purpose}'),
          (679, 70, 'Est.Type: Retail')]
    boxes = []
    for n, item in enumerate(range(1, 30)):
        y = 120 + 14 * n
        p0.append((20, y, f'{item} IN OUT NA NO'))
        if item in grid:
            boxes.append((grid[item], 100, y))
    for k, item in enumerate(sorted(xs)):
        p0.append((11, 560 + 12 * k, f'{item}\u2718'))
    p1 = [(10, 10, f'Person In Charge {PEOPLE[1]}'), (10, 22, f'Inspector {PEOPLE[0]}'),
          (10, 40, 'OBSERVATIONS AND CORRECTIVE ACTIONS'), (10, 52, 'Item'), (10, 60, 'Number')]
    y = 80
    for item, words in obs:
        p1.append((40, y, str(item)))
        p1.append((89, y, words))
        p1.append((875, y, '08/01/2026'))
        y += 14
    if comments:
        p1.append((435.5, y + 10, 'Final Comment'))
        for k, c in enumerate(comments):
            p1.append((35, y + 24 + 12 * k, c))
    return _pdf([p0, p1], boxes)


EST = {'id': 7, 'name': 'Example Diner', 'street': '100 Main St', 'town': 'Martinsville', 'zip': '46151'}


def _record(pdf, purpose='Routine', day='2026-07-14'):
    rep = dp._mgn_report(pdf)
    return dp._mgn_record(EST, {'id': 501, 'day': day, 'purpose': purpose}, rep, 'https://example.test/r')


class ReportTests(unittest.TestCase):
    def test_grid_boxes_read_by_colour(self):
        pdf = _report(grid={1: 'IN', 2: 'OUT', 3: 'N/A', 4: 'N/O', 15: 'OUT'})
        rep = dp._mgn_report(pdf)
        self.assertEqual(rep['day'], '2026-07-14')
        self.assertEqual(rep['purpose'], 'Routine')
        self.assertEqual({k: rep['status'][k] for k in (1, 2, 3, 4, 15)},
                         {1: 'IN', 2: 'OUT', 3: 'N/A', 4: 'N/O', 15: 'OUT'})

    def test_routine_scored_on_out_items_and_written_up_good_practices(self):
        grid = {i: 'IN' for i in range(1, 30)}
        grid[15] = 'OUT'
        pdf = _report(grid=grid, obs=[(15, 'Raw chicken stored over lettuce in the cooler.'),
                                                 (45, 'Cups stored on the floor.')])
        rec, why, _ = _record(pdf)
        self.assertEqual(why, '')
        self.assertEqual((rec['priority_violations'], rec['core_violations']), (1, 1))
        self.assertEqual(rec['risk_score'], 94)
        texts = [v[2] for v in rec['violations']]
        self.assertIn('15: Raw chicken stored over lettuce in the cooler.', texts)

    def test_words_under_an_item_left_in_are_notes_and_item_2_never_ships(self):
        pdf = _report(obs=[(2, f'{PEOPLE[1]} holds the certificate, expires 2028.'),
                           (5, 'Provided a copy of the vomit cleanup procedures.')])
        rec, _why, _ = _record(pdf)
        self.assertEqual(rec['risk_score'], 100)
        blob = repr(rec)
        self.assertNotIn('certificate', blob)
        self.assertTrue(any(v[0] == dp.NOTE_CATEGORY for v in rec['violations']))

    def test_out_item_with_no_words_ships_its_title(self):
        grid = {i: 'IN' for i in range(1, 30)}
        grid[5] = 'OUT'
        rec, _why, _ = _record(_report(grid=grid))
        self.assertEqual(rec['priority_foundation_violations'], 1)
        self.assertTrue(rec['violations'][0][2].startswith('5: Procedures for responding'))

    def test_people_never_ship(self):
        grid = {i: 'IN' for i in range(1, 30)}
        grid[10] = 'OUT'
        pdf = _report(grid=grid, obs=[(10, 'No soap at the hand sink.')], comments=['Discussed date marking.'])
        rec, _why, _ = _record(pdf)
        blob = repr(rec)
        for person in PEOPLE:
            self.assertNotIn(person, blob)

    def test_no_violation_comment_is_not_a_note(self):
        rec, _why, _ = _record(_report(comments=['No violations noted at time of inspection.']))
        self.assertEqual((rec['risk_score'], rec['violations']), (100, []))

    def test_followup_with_nothing_open_is_a_corrected_followup(self):
        rec, why, _ = _record(_report(purpose='Follow Up Activity'), purpose='Follow Up Activity')
        self.assertEqual(rec['followup_status'], 'violations_corrected')
        grid = {i: 'IN' for i in range(1, 30)}
        grid[21] = 'OUT'
        rec, why, _ = _record(_report(purpose='Follow Up Activity', grid=grid, obs=[(21, 'Soup at 120 F.')]),
                              purpose='Follow Up Activity')
        self.assertIsNone(rec)

    def test_other_purposes_ship_nothing(self):
        for purpose, why in (('Pre-Operational', 'a pre-operational visit'), ('Complaint', 'a complaint visit')):
            rec, got, _ = _record(_report(purpose=purpose), purpose=purpose)
            self.assertIsNone(rec)
            self.assertEqual(got, why)

    def test_report_of_another_day_does_not_read(self):
        with self.assertRaises(dp._MgnUnread):
            _record(_report(day='07/15/2026'))

    def test_closure_caps_at_65(self):
        rec, _why, _ = _record(_report(comments=['The facility is closed until hot water is restored.']))
        self.assertLessEqual(rec['risk_score'], dp.VERDICT_FAIL_RISK_CAP)
        self.assertEqual(rec['results'], 'Closed')


class ListingTests(unittest.TestCase):
    def test_labels(self):
        self.assertEqual(dp._mgn_listing('Example Diner_100 Main St,  Martinsville, IN, 46151'),
                         ('Example Diner', '100 Main St', 'Martinsville', '46151'))
        self.assertEqual(dp._mgn_listing('Fuel, Inc., dba Shop_5 Ste. A, Rd, Mooresivlle, IN, 46158')[2],
                         'Mooresville')
        self.assertIsNone(dp._mgn_listing('Cookie Place_, , , '))

    def test_names(self):
        self.assertEqual(dp._mgn_name('Subway # 6721 DBA SUBIN 48 LLC'), 'Subway # 6721')
        self.assertEqual(dp._mgn_name('Example Foods LLC dba Taco Example (WM)'), 'Taco Example')
        self.assertEqual(dp._mgn_name('Burger Place (Example Food Services, Inc.)'), 'Burger Place')
        self.assertNotEqual(dp._mgn_name_out('Martinsville City Pool'), '')
        self.assertNotEqual(dp._mgn_name_out('Example Eagles Lodge'), '')
        self.assertEqual(dp._mgn_name_out("Church's Chicken"), '')
        self.assertEqual(dp._mgn_kind('Bell Intermediate Academy'), 'school')

    def test_source_is_scored_from_tiers(self):
        self.assertIn(dp.MGN_SOURCE, jev_reader.SOURCE_TIER_SCORE_SOURCES)
        self.assertIn(dp.MGN_SOURCE, jev_reader.SOURCE_TIER_SOURCES)


class FetchTests(unittest.TestCase):
    def _get(self, routine_pdf):
        def get(url, kind='json', data=None):
            if url == dp.MGN_LIST_URL:
                rows = [{'label': f'Example Diner_100 Main St,  Martinsville, IN, 46151', 'val': '7'},
                        {'label': 'City Pool_1 Park Rd, Martinsville, IN, 46151', 'val': '8'}]
                rows += [{'label': f'Place {n}_{n} Elm St, Mooresville, IN, 46158', 'val': str(100 + n)}
                         for n in range(dp.MGN_MIN_LISTED)]
                return {'data': rows}
            if '/GetAll/7' in url:
                return {'data': [{'id': 501, 'inspectionDate': '07/14/2026 10:30', 'purpose': 'Routine'},
                                 {'id': 502, 'inspectionDate': '07/20/2026 09:00', 'purpose': 'Complaint'}]}
            if '/GetAll/' in url:
                return {'data': []}
            if url.endswith('id=501'):
                return routine_pdf
            raise AssertionError(url)
        return get

    def test_end_to_end(self):
        grid = {i: 'IN' for i in range(1, 30)}
        grid[16] = 'OUT'
        pdf = _report(grid=grid, obs=[(16, 'Sanitizer at 0 ppm in the three-bay sink.')])
        with mock.patch.object(dp, '_mgn_get', side_effect=self._get(pdf)), \
                mock.patch.object(dp, 'MGN_DELAY', 0), mock.patch.object(dp, '_past_deadline', return_value=False):
            out = dp.fetch_morgan_in(since_date='2026-07-01')
        self.assertEqual(len(out), 1)
        rec = out[0]
        self.assertEqual((rec['name'], rec['city'], rec['zip'], rec['risk_score']),
                         ('Example Diner', 'Martinsville', '46151', 95))
        self.assertEqual(rec['source_id'], 'mgn_501')

    def test_refused_list_reports_blocked(self):
        with mock.patch.object(dp, '_mgn_get', side_effect=dp._MgnBlocked('HTTP 403')), \
                mock.patch.object(dp, '_hold_window_start') as hold, \
                mock.patch.object(dp, '_set_group_status') as status:
            self.assertEqual(dp.fetch_morgan_in(since_date='2026-07-01'), [])
        hold.assert_called_once()
        self.assertEqual(status.call_args[0][1], 'blocked')


if __name__ == '__main__':
    unittest.main()
