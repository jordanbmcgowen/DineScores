"""Baltimore City MD: the Health Department's Jadian portal, one PDF report
per inspection. Fixtures captured 2026-12-06; reports.json holds the
positioned text runs of four reports (names of people removed). The portal's
list and report calls moved to a JSON API about 2026-12-16 (made-up rows
here); the report PDFs did not change."""
import json
import os
import sys
import unittest
from unittest import mock

sys.path.insert(0, os.path.join(os.path.dirname(__file__), '..'))

import dinescores_pipeline as dp  # noqa: E402
import jev_reader  # noqa: E402

FIX = os.path.join(os.path.dirname(__file__), 'fixtures', 'baltimore')


def _fix(name):
    with open(os.path.join(FIX, name), encoding='utf-8') as f:
        return f.read()


def _pages(key):
    return [[tuple(r) for r in page] for page in json.loads(_fix('reports.json'))[key]]


FAC = {'name': '7-ELEVEN', 'address': '55 MARKET PL', 'code': 'CONVENIENCE STORE - CHAIN', 'zip': '21202'}


class BaltimoreReportTest(unittest.TestCase):

    def test_closure_report(self):
        rep = dp._bal_report_pages(_pages('closure'))
        self.assertEqual(rep['date'], '2026-12-03')
        self.assertEqual(rep['purposes'], {'Comprehensive'})
        self.assertEqual(len(rep['critical']), 11)
        self.assertEqual([i for i, s in rep['critical'].items() if s == 'OUT'], ['2'])
        self.assertEqual(rep['grp'], {'22', '23', '25', '30', '31'})
        self.assertEqual((rep['zip'], rep['street']), ('21202', '55 MARKET PL'))
        rec, why = dp._bal_build(FAC, '2026-12-03', rep)
        self.assertIsNone(why)
        # 100 - 5 (item 2) - 5 core items = 90, capped by the closure order
        self.assertEqual(rec['risk_score'], 65)
        self.assertEqual((rec['priority_violations'], rec['core_violations']), (1, 5))
        self.assertIn('Closed', rec['results'])
        texts = [v[2] for v in rec['violations']]
        # the regulation's sentence never ships; the department's wording and
        # the inspector's words do, and the recorded droppings read as an F
        self.assertFalse(any('person-in-charge shall' in t for t in texts))
        self.assertFalse(any('[10.15.03' in t for t in texts))
        self.assertTrue(any(t.startswith('Evidence of rodent infestation RODENT DROPPINGS') for t in texts))
        self.assertTrue(any(dp.has_active_pest_or_sewage(t) for t in texts))
        self.assertEqual((rec['city'], rec['state'], rec['metro']), ('Baltimore', 'MD', 'Baltimore'))

    def test_monitoring_report(self):
        rep = dp._bal_report_pages(_pages('monitoring'))
        self.assertEqual(rep['purposes'], {'Monitoring'})
        rec, why = dp._bal_build({'name': '& PIZZA', 'address': '1201 S CHARLES ST', 'zip': '21230'},
                                 '2026-05-08', rep)
        # 6a cold holding OUT (corrected on site, still cited), items 13, 19, 25, 30
        self.assertEqual(rec['risk_score'], 100 - 5 - 4)
        self.assertEqual(rec['violations'][0][1], 'priority')
        self.assertFalse(any(dp.has_active_pest_or_sewage(v[2]) for v in rec['violations']))

    def test_not_shipped(self):
        rep = dp._bal_report_pages(_pages('followup'))
        rec, why = dp._bal_build(FAC, rep['date'], rep)
        self.assertIsNone(rec)
        self.assertFalse(why.startswith('unread'))
        rep = dp._bal_report_pages(_pages('opening'))
        rec, why = dp._bal_build(FAC, rep['date'], rep)
        self.assertIsNone(rec)
        self.assertIn('opening', why)
        # a report with no purpose ticked ships when its grid reads
        rep = dp._bal_report_pages(_pages('closure'))
        rep['purposes'] = set()
        rec, why = dp._bal_build(FAC, '2026-12-03', rep)
        self.assertIsNotNone(rec, why)
        self.assertEqual(rec['risk_score'], dp._bal_build(FAC, '2026-12-03', dp._bal_report_pages(_pages('closure')))[0]['risk_score'])
        # a report of another day is unread
        rep = dp._bal_report_pages(_pages('closure'))
        self.assertTrue(dp._bal_build(FAC, '2026-12-02', rep)[1].startswith('unread'))
        # a grid whose critical items cannot be read is unread, never clean
        broken = [[r for r in page if r[2].strip() not in ('IN', 'OUT', 'N/A', 'N/O')] for page in _pages('closure')]
        rep = dp._bal_report_pages(broken)
        self.assertTrue(dp._bal_build(FAC, '2026-12-03', rep)[1].startswith('unread'))

    def test_line(self):
        self.assertEqual(
            dp._bal_line('22', 'The person-in-charge shall ensure that effective control measures are used to '
                               'eliminate rodents, flies, roaches, and other vermin from the building '
                               '[10.15.03.20E(1)]. Evidence of rodent infestation OBSERVED DROPPINGS. '
                               'Corrected On Site: []'),
            'Evidence of rodent infestation OBSERVED DROPPINGS')
        self.assertEqual(dp._bal_line('22', 'The person-in-charge shall keep out vermin [10.15.03.20E(1)].'),
                         'Insects, rodents, and animals not present')
        self.assertEqual(dp._bal_line('14', 'Rule [10.15.03.06B]. Label is missing[select1, 2, 3] X'),
                         'Label is missing X')


def _v2(key):
    return [[tuple(r) for r in page] for page in json.loads(_fix('reports_v2.json'))[key]]


class BaltimoreNewReportTest(unittest.TestCase):
    """Reports filed since about 2026-11-25: the new portal's PDFs (text
    placed by nested 'cm' operators); runs saved with names removed."""

    def test_monitoring(self):
        rep = dp._bal_report_v2(_v2('v2_monitoring'))
        self.assertEqual(rep['date'], '2026-12-02')
        self.assertEqual(rep['purposes'], {'Monitoring'})
        self.assertEqual(rep['street'], '5002 YORK RD')
        self.assertEqual(rep['zip'], '21212')
        self.assertEqual(len(rep['critical']), 11)
        self.assertEqual(rep['critical']['6a'], 'IN')
        self.assertEqual(rep['grp'], {'19', '25', '29', '30', '31'})
        self.assertEqual([i for i, _ in rep['obs']], ['19', '25', '29', '30', '30', '31'])
        rec, why = dp._bal_build(FAC, '2026-12-02', rep, url='https://example.org/r.pdf')
        self.assertIsNone(why)
        self.assertEqual(rec['risk_score'], 95)
        self.assertEqual(rec['source_url'], 'https://example.org/r.pdf')
        self.assertIn('OBSERVED NO HAND SOAP AT HAND SINK IN CUSTOMER RESTROOM', rec['violations'][0][2])
        self.assertNotIn('person-in-charge shall', rec['violations'][0][2])

    def test_complaint_not_shipped(self):
        rep = dp._bal_report_v2(_v2('v2_complaint'))
        self.assertEqual((rep['date'], rep['purposes']), ('2026-12-03', {'Complaint'}))
        self.assertEqual(dp._bal_build(FAC, '2026-12-03', rep)[1], 'not a comprehensive or monitoring visit')

    def test_plan_review_is_not_an_inspection(self):
        rep = dp._bal_report_v2(_v2('v2_plan_review'))
        self.assertTrue(rep['plan_review'])
        self.assertEqual(dp._bal_build(FAC, '2026-12-14', rep), (None, 'a plan review visit, not an inspection'))

    def test_blank_form_is_not_an_inspection(self):
        # a form filed with no date, no purpose and no item marked
        rep = dp._bal_report_v2(_v2('v2_blank'))
        self.assertTrue(rep['blank'])
        self.assertEqual(dp._bal_build(FAC, '2026-12-17', rep),
                         (None, 'a form with nothing filled in, not an inspection'))

    def test_unreadable(self):
        self.assertIsNone(dp._bal_report_v2([]))
        self.assertIsNone(dp._bal_report_v2([[(10.0, -700.0, 'Something else')]]))


class BaltimorePortalTest(unittest.TestCase):
    """The public portal's JSON API (moved there about 2026-12-16)."""

    ROW = {'ItemId': 'c0240f0b-9732-4fac-9a3a-7d42c83bc89e', 'FacilityName': 'CHINA  WOK',
           'AddressText': '2010 MARYLAND AVE ', 'BusinessType': 'Carryout', 'ZipCode': '21218-2228',
           'City': 'BALTIMORE', 'CityCouncilDistrict': '12', 'LastInspectionDate': '2026-11-05T17:52:29',
           'ReportCount': 39}

    def test_row(self):
        self.assertEqual(dp._bal_row(self.ROW), {
            'id': 'c0240f0b-9732-4fac-9a3a-7d42c83bc89e', 'name': 'CHINA WOK', 'address': '2010 MARYLAND AVE',
            'code': 'CARRYOUT', 'zip': '21218', 'district': '12', 'last': '2026-11-05', 'reports': 39})
        self.assertIsNone(dp._bal_row({'ItemId': 'x', 'FacilityName': ' '}))

    def test_reports(self):
        answer = [{'auditId': 'a1', 'reportName': 'Routine Inspection Report', 'inspectionDate': '11/05/2026',
                   'hasFile': True},
                  {'auditId': 'a2', 'reportName': 'Routine Inspection Report', 'inspectionDate': '10/08/2026',
                   'hasFile': False},
                  {'auditId': 'a3', 'inspectionDate': 'soon', 'hasFile': True}]
        with mock.patch.object(dp, '_bal_api', return_value=answer) as api:
            self.assertEqual(dp._bal_reports(None, {'id': 'f 1'}), [('2026-11-05', 'a1')])
        self.assertEqual(api.call_args.args[1], 'facilities/f%201/reports')
        with mock.patch.object(dp, '_bal_api', return_value=None):
            self.assertIsNone(dp._bal_reports(None, {'id': 'f1'}))
        self.assertEqual(dp._bal_report_url('a1'),
                         'https://baltimoreportal.jadian.com/api/public-portal/reports/a1/download')

    def _list(self, counts, total=None, min_facilities=1):
        """_bal_list over pages of rows whose report counts are `counts`."""
        pages = [counts[k:k + 2] for k in range(0, len(counts), 2)]
        asked = []

        def api(session, path, body=None, **kw):
            asked.append(body['page'])
            rows = pages[body['page'] - 1] if body['page'] <= len(pages) else []
            return {'rows': [dict(self.ROW, ItemId=f"id{body['page']}-{n}", ReportCount=c)
                             for n, c in enumerate(rows)],
                    'totalCount': total if total is not None else len(counts), 'page': body['page']}
        with mock.patch.object(dp, '_bal_api', side_effect=api), \
                mock.patch.object(dp, 'BAL_PAGE_SIZE', 2), \
                mock.patch.object(dp, 'BAL_MIN_FACILITIES', min_facilities), \
                mock.patch.object(dp.time, 'sleep'):
            return dp._bal_list(), asked

    def test_list_stops_at_the_first_page_with_no_reports(self):
        facilities, asked = self._list([9, 5, 3, 1, 0, 0, 0, 0], total=8)
        self.assertEqual(asked, [1, 2, 3])
        self.assertEqual(len(facilities), 4)

    def test_list_reads_every_page_when_the_order_breaks(self):
        facilities, asked = self._list([9, 5, 6, 0, 0, 0, 3, 0], total=8)
        self.assertEqual(asked, [1, 2, 3, 4])
        self.assertEqual(len(facilities), 4)

    def test_list_raises(self):
        with mock.patch.object(dp, '_bal_api', return_value=None), mock.patch.object(dp.time, 'sleep'):
            with self.assertRaises(RuntimeError):
                dp._bal_list()
        with self.assertRaises(RuntimeError):
            self._list([3, 1, 0, 0], min_facilities=10)

    def test_scope(self):
        fac = {'name': 'NORTHWOOD ELEMENTARY #242', 'address': '5201 LOCH RAVEN BLVD', 'code': 'SCHOOL - PUBLIC',
               'zip': '21239'}
        self.assertTrue(dp._bal_ships(fac))
        self.assertEqual(dp._bal_kind(fac), 'school')
        self.assertFalse(dp._bal_ships(dict(fac, zip='20001')))
        self.assertEqual(dp._bal_kind(dict(fac, code='EATING TOGETHER', name='HARBOR APARTMENTS')), 'senior')
        self.assertTrue(dp._bal_ships(dict(fac, code='CAFETERIA', name='THE FRIENDS SCHOOL OF BALTIMORE')))
        self.assertFalse(dp._bal_ships(dict(fac, code='CAFETERIA', name='ARAMARK - VOA CHESAPEAKE')))
        self.assertFalse(dp._bal_ships(dict(fac, code='SOUP KITCHEN', name='HELPING UP MISSION')))
        self.assertFalse(dp._bal_ships(dict(fac, code='SUPPER PROGRAM', name='ABC CHILD DEVELOPMENT CENTER')))
        self.assertTrue(dp._bal_ships(dict(fac, code='RESTAURANT', name='& PIZZA')))
        self.assertEqual(dp._bal_kind(dict(fac, code='RESTAURANT', name='& PIZZA')), '')

    def test_fetch(self):
        facilities = {
            'f1': dict(FAC, id='f1', last='2026-12-03', reports=3),
            'f2': {'id': 'f2', 'name': '& PIZZA', 'address': '1201 S CHARLES ST', 'code': 'RESTAURANT',
                   'zip': '21230', 'last': '2026-11-25', 'reports': 1},
            'f3': {'id': 'f3', 'name': 'A1 FOOD DUDE [M-0111]', 'address': '816 STILES ST', 'code': 'MV - FT',
                   'zip': '21202', 'last': '2026-12-01', 'reports': 4},
            'f4': {'id': 'f4', 'name': 'OLD CAFE', 'address': '1 MAIN ST', 'code': 'RESTAURANT', 'zip': '21201',
                   'last': '2025-03-01', 'reports': 9},
        }
        reports = {'f1': [('2026-12-03', 'closure'), ('2026-11-20', 'followup'), ('2025-01-01', 'old')],
                   'f2': [('2026-11-25', 'monitoring')]}
        pages = {'closure': _pages('closure'), 'followup': _pages('followup'), 'monitoring': _pages('monitoring')}
        opened = []

        def read_reports(s, fac):
            opened.append(fac['id'])
            return reports[fac['id']]
        # the monitoring fixture is dated 2026-05-08: listed as 2026-11-25 it is unread and held
        with mock.patch.object(dp, '_bal_list', return_value=facilities), \
                mock.patch.object(dp, '_bal_reports', side_effect=read_reports), \
                mock.patch.object(dp, '_bal_pdf', side_effect=lambda s, audit: audit), \
                mock.patch.object(dp, '_bal_pdf_pages', side_effect=lambda key: pages[key]), \
                mock.patch.object(dp, 'BAL_DELAY', 0), \
                mock.patch.object(dp, 'datetime', wraps=dp.datetime) as dt, \
                mock.patch.dict(dp._FRESHNESS_HOLDS, clear=True):
            dt.now.return_value = dp.datetime(2026, 12, 6)
            out = dp.fetch_baltimore(since_date='2026-11-15')
            held = str(dp._FRESHNESS_HOLDS.get(dp.BAL_SOURCE))
        self.assertEqual(sorted(opened), ['f1', 'f2'])           # f3 not shipped, f4 not in the window
        self.assertEqual([(r['name'], r['inspection_date'], r['risk_score']) for r in out],
                         [('7-Eleven', '2026-12-03', 65)])
        self.assertTrue(out[0]['source_url'].endswith('/reports/closure/download'))
        self.assertIn('2026-11-25', held)

    def test_fetch_holds_an_unread_report_list(self):
        facilities = {'f2': {'id': 'f2', 'name': '& PIZZA', 'address': '1201 S CHARLES ST', 'code': 'RESTAURANT',
                             'zip': '21230', 'last': '2026-12-01', 'reports': 1}}
        with mock.patch.object(dp, '_bal_list', return_value=facilities), \
                mock.patch.object(dp, '_bal_reports', return_value=None), \
                mock.patch.object(dp, '_hold_window_start') as hold:
            out = dp.fetch_baltimore(since_date='2026-11-15')
        self.assertEqual(out, [])
        self.assertEqual(hold.call_args.kwargs['key'], '& PIZZA|1201 S CHARLES ST')

    def test_registered(self):
        self.assertIn(dp.BAL_SOURCE, jev_reader.SOURCE_TIER_SCORE_SOURCES)
        self.assertIn(dp.BAL_SOURCE, jev_reader.SOURCE_TIER_SOURCES)
        self.assertIn('RESTAURANT', dp.BAL_SHIP_CODES)
        self.assertNotIn('MV - FT', dp.BAL_SHIP_CODES)
        with open(os.path.join(os.path.dirname(__file__), '..', '.github', 'workflows',
                               'refresh-data.yml')) as f:
            text = f.read()
        self.assertIn('baltimore', [w.strip('"') for w in text.split()])


if __name__ == '__main__':
    unittest.main()
