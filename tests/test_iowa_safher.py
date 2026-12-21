"""Tests for Iowa's SAFHER portal (safher-portal.dial.iowa.gov, an Appian
portal). No network and no saved file: the portal's answers are written
here in the shape its JSON takes, and each report is a small PDF laid out
the way the department's are (the header, the 2017 FDA form's grid, the
observation table whose cells are centred on their item number, the
published comments and the signature page), with made-up places and made-up
people. The reports name the owner, the person in charge and the inspector
and print a telephone; the fixtures carry made-up values in those places
only to prove they never ship."""
import json
import os
import sys
import unittest

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, ROOT)
import dinescores_pipeline as dp  # noqa: E402
from tests.test_iowa import _pdf  # noqa: E402

PEOPLE = ('Zebulon Quarrington', 'Ottoline Fakenamely', 'Placeholder Holder Co', '(515) 555-0100')


def report(entries=(), out=None, title='Retail Food Report', reason='Routine', day='11/18/2026',
           program='12345 - Food Service Establishment License', comments=('Routine inspection completed.',),
           none_noted=False):
    """entries: [(item, code, [word lines], repeat, due)]; the grid marks out
    `out` (default: the cited items)."""
    out = {e[0] for e in entries} if out is None else set(out)
    p0 = [(264, 708, title),
          (65, 693, 'Facility: '), (99, 693, 'FABLE DINER'), (227, 693, ' Facility ID: '), (276, 693, '4242'),
          (351, 693, 'Program: '), (391, 693, program),
          (65, 682, 'Owner: '), (96, 682, PEOPLE[2]),
          (65, 672, 'Street: '), (93, 672, '100 OAK ST'), (351, 672, 'Insp. ID: '), (388, 672, '77777'),
          (65, 662, 'City/State: '), (108, 662, 'FABLETON, Iowa'), (351, 662, 'Insp. Start Date: '),
          (418, 662, f'{day} 9:00 AM CST'),
          (65, 651, 'Zip: '), (84, 651, '50000'), (106, 651, ' County: '), (142, 651, 'Fable'),
          (351, 651, 'Insp. End Date: '), (414, 651, f'{day} 10:00 AM CST'),
          (65, 641, 'Phone: '), (94, 641, PEOPLE[3]), (351, 641, 'Insp. Reason: '), (406, 641, reason),
          (212, 597, 'FOODBORNE ILLNESS RISK FACTORS')]
    for n, item in enumerate(range(1, 57)):
        col, k = (0, n) if item <= 28 else (1, n - 28)
        y = 560 - 9 * k
        mark = 'OUT *' if item in out else 'IN'
        p0 += [(80, y, str(item)), (104, y, f'Item {item}'), (281, y, mark)] if col == 0 else \
              [(321, y, str(item)), (347, y, f'Item {item}'), (520, y, mark)]
    p1 = [(194, 403, 'OBSERVATIONS AND CORRECTIVE ACTIONS'),
          (73, 387, 'Item'), (106, 387, 'Requirement'), (462, 387, 'Repeat'), (502, 387, 'Correct-By'),
          (284, 382, 'Comment'), (66, 377, 'Number'), (117, 377, 'Code'), (458, 377, 'Violation'), (514, 377, 'Date')]
    y = 360
    if none_noted:
        p1.append((65, y, 'No findings noted for this visit'))
        y -= 20
    for item, code, words, repeat, due in entries:
        # the item row sits in the middle of its cell's lines
        top = y + 4.45 * (len(words) - 1)
        for i, w in enumerate(words):
            p1.append((155, top - 8.9 * i, w))
        p1 += [(78, y, str(item)), (104, y, code), (469, y, repeat), (500, y, due)]
        y -= 8.9 * len(words) / 2 + 22
    p1.append((245, y, 'PUBLISHED COMMENTS'))
    for c in comments:
        y -= 12
        p1.append((65, y, c))
    p1 += [(261, y - 30, 'SIGNATURE PAGE'), (112, y - 45, 'Name'), (236, y - 45, 'Title'),
           (102, y - 60, PEOPLE[0]), (230, y - 60, 'Inspector'), (102, y - 75, PEOPLE[1]), (227, y - 75, 'Person In Charge')]
    return _pdf([p0, p1])


ROW = {'name': 'FABLE DINER', 'address': '100 OAK ST, FABLETON, Fable County, IA 50000'}


def record(pdf, day='2026-11-18'):
    return dp._sfh_record(ROW, day, dp._sfh_report(pdf), dp.SFH_SEARCH_PAGE)


class ReportTests(unittest.TestCase):
    def test_routine_report_is_scored_on_its_sections(self):
        pdf = report(entries=[(22, '3-501.16', ['Observation: Sliced ham held at 47 F', 'in the prep cooler.'], 'No', 'COS'),
                              (10, '6-301.11', ['Observation: No soap at the hand sink.'], 'Yes', '11/28/2026'),
                              (47, '4-602.13', ['Observation: Fryer cabinets sticky', 'with old grease and', 'crumbs.'], 'No', '-')])
        rec, why, _d = record(pdf)
        self.assertEqual(why, '')
        self.assertEqual((rec['priority_violations'], rec['priority_foundation_violations'], rec['core_violations']),
                         (1, 1, 1))
        self.assertEqual(rec['risk_score'], 92)
        texts = [v[2] for v in rec['violations']]
        self.assertEqual(texts[0], '22: Sliced ham held at 47 F in the prep cooler. Corrected on site.')
        self.assertTrue(texts[1].endswith('Repeat violation.'))
        self.assertIn('crumbs', texts[2])
        self.assertEqual((rec['name'], rec['address'], rec['city'], rec['state'], rec['zip']),
                         ('Fable Diner', '100 Oak St', 'Fableton', 'IA', '50000'))
        self.assertEqual(rec['source_id'], 'sfh_77777_20261118')
        self.assertEqual(rec['source'], dp.IA_SOURCE)

    def test_people_and_the_telephone_never_ship(self):
        pdf = report(entries=[(47, '4-602.13', ['Observation: Discussed cleaning with Ottoline.',
                                                'Shelves dusty.'], 'No', '-')],
                     comments=('Spoke with Ottoline Fakenamely about cooling.', 'Walk-in cooler at 38 F.'))
        rec, _w, dropped = record(pdf)
        blob = json.dumps(rec)
        for p in PEOPLE + ('Ottoline', 'Zebulon', '555-0100'):
            self.assertNotIn(p, blob)
        self.assertGreaterEqual(dropped, 2)

    def test_clean_report_ships_at_100(self):
        rec, why, _d = record(report(none_noted=True, comments=('No comments exist for this report',)))
        self.assertEqual(why, '')
        self.assertEqual(rec['risk_score'], 100)
        self.assertEqual(rec['violations'], [])

    def test_an_item_marked_out_with_no_observation_ships_its_title(self):
        rec, _w, _d = record(report(out=(38,), none_noted=True))
        self.assertEqual(rec['violations'][0][2], '38: Insects, rodents, and animals not present')

    def test_other_reports_ship_nothing(self):
        self.assertIsNone(record(report(title='Mobile Food Report'))[0])
        self.assertIsNone(record(report(reason='Follow Up'))[0])
        self.assertIsNone(record(report(program='1 - Retail Food Establishment License'))[0])

    def test_a_report_of_another_day_is_unread(self):
        with self.assertRaises(dp._SfhUnread):
            record(report(), day='2026-11-19')

    def test_school_program_is_tagged(self):
        rec, _w, _d = record(report(program='9 - Food Service License - (K-12 School)'))
        self.assertEqual(rec['facility_kind'], 'school')


class PortalTests(unittest.TestCase):
    def test_completed_date_is_midnight_utc(self):
        self.assertEqual(dp._sfh_utc_day('5/21/2026 7:00 PM CDT'), '2026-05-22')
        self.assertEqual(dp._sfh_utc_day('12/1/2026 6:00 PM CST'), '2026-12-02')

    def test_rows_centre_on_their_item(self):
        lines = [(700.7, {'item': '', 'code': '', 'words': 'Observation: first'}),
                 (682.9, {'item': '', 'code': '3-501.16', 'words': '- one'}),
                 (678.4, {'item': '22', 'code': '', 'words': ''}),
                 (674.0, {'item': '', 'code': '', 'words': '- two'}),
                 (656.1, {'item': '', 'code': '', 'words': '- three'}),
                 (642.5, {'item': '47', 'code': '4-602.13', 'words': 'Observation: dusty'})]
        rows = dp._sfh_rows(lines)
        self.assertEqual([k for k, _p in rows], ['row', 'row'])
        self.assertEqual(len(rows[0][1]), 5)

    def test_visits_read_types_days_and_reports(self):
        def col(label, data):
            return {'#t': 'GridFieldColumn', 'label': label, 'data': data}
        rep_cell = {'value': {'values': [{'link': {'#t': 'DocumentDownloadLink', '_documentDownloadLink': 'abc'}}]}}
        none_cell = {'value': {'values': [{'link': {'#t': 'string', '#v': ''}, 'text': [{'#v': '-'}]}]}}
        ans = {'ui': [col('Inspection Type', [{'#v': 'Retail Food'}, {'#v': 'Retail Food'}]),
                      col('Primary Reason', [{'#v': 'Routine'}, {'#v': 'Follow Up'}]),
                      col('Completed Date', [{'#v': '11/17/2026 6:00 PM CST'}, {'#v': '3/1/2025 6:00 PM CST'}]),
                      col('Inspection Report', [rep_cell, none_cell])]}
        self.assertEqual(dp._sfh_visits(ans), [('2026-11-18', 'Retail Food', 'Routine', 'abc'),
                                               ('2025-03-02', 'Retail Food', 'Follow Up', '')])

    def test_headers_name_the_site_and_the_client(self):
        h = dp._sfh_headers(dp.SFH_FEATURES)
        self.assertEqual(h['User-Agent'], 'DineScores/1.0 (+https://dinescores.com)')
        self.assertEqual(h['X-Client-Mode'], 'PORTALS')
        self.assertEqual(int(h['X-Appian-Features-Extended'], 16), dp.SFH_FEATURES)


if __name__ == '__main__':
    unittest.main()
