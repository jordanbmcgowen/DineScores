"""Erie County PA: the county's thirty-day table into records (made-up places)."""
import unittest
from datetime import datetime, timedelta
from unittest import mock

import dinescores_pipeline as P

DAY = (datetime.now() - timedelta(days=6)).strftime('%Y-%m-%d')


def row(name='EXAMPLE DINER', address='12 W 4TH ST, ERIE CITY, PA 16501', total='3', risk='1', status='OUT',
        purpose='Regular', day=None):
    return {'date_of_inspection': (day or DAY) + 'T00:00:00', 'establishment_name': name, 'full_address': address,
            'total_number_of_violations': total, 'number_of_risk_factor_violations': risk,
            'overall_compliance_status': status, 'purpose_of_inspection': purpose}


class EriePaPlaceTest(unittest.TestCase):
    def test_town_is_the_postal_town(self):
        place, _ = P._erpa_place('EXAMPLE DINER', '2501 W 12TH ST, MILLCREEK TWP, PA 16505')
        self.assertEqual((place['name'], place['address'], place['city'], place['zip']),
                         ('Example Diner', '2501 W 12th St', 'Erie', '16505'))
        self.assertEqual(P._erpa_place('Example Cafe', '9 Main St, North East Boro, PA 16428')[0]['city'], 'North East')
        self.assertEqual(P._erpa_place('Example Cafe', '9 Main St, Amity Twp, PA 16438')[0]['city'], 'Union City')
        # a ZIP the table does not know: the municipality without its kind
        self.assertEqual(P._erpa_place('Example Cafe', '9 Main St, Venango Twp, PA 16440')[0]['city'], 'Venango')

    def test_names(self):
        self.assertEqual(P._erpa_place('PAT EXAMPLE HOLDINGS LLC DBA EXAMPLE PIZZA', '5 Oak St, Corry City, PA 16407')[0]['name'],
                         'Example Pizza')
        self.assertEqual(P._erpa_place('Example Tavern, Inc.', '5 Oak St, Corry City, PA 16407')[0]['name'], 'Example Tavern')
        self.assertEqual(P._erpa_place('EXAMPLE ELEMENTARY SCHOOL', '5 Oak St, Corry City, PA 16407')[0]['kind'], 'school')
        self.assertEqual(P._erpa_place('Example Cafe', 'Corry City, PA 16407'), (None, 'no name or address'))
        self.assertEqual(P._erpa_place('Example Cafe', 'Fairgrounds, Wattsburg Boro, PA 16442'), (None, 'no street number'))
        self.assertIsNone(P._erpa_place('DOLLAR GENERAL #1234', '5 Oak St, Corry City, PA 16407')[0])


class EriePaRecordTest(unittest.TestCase):
    def test_regular_visits_are_graded_on_the_two_counts(self):
        rec, why = P._erpa_record(row())
        self.assertEqual(why, '')
        # 100 - 5 for the risk factor violation - 1 for each of the other two; OUT caps nothing
        self.assertEqual((rec['risk_score'], rec['priority_violations'], rec['core_violations'], rec['total_violations']),
                         (93, 1, 2, 3))
        self.assertEqual(rec['results'], 'Out of compliance: 3 violations, 1 risk factor')
        self.assertEqual((rec['original_score'], rec['violations'], rec['inspection_date']), (None, [], DAY))
        self.assertEqual(rec['source_url'], P.ERPA_PAGE)
        clean, _ = P._erpa_record(row(total='', risk='', status='IN'))
        self.assertEqual((clean['risk_score'], clean['results']), (100, 'In compliance'))
        one, _ = P._erpa_record(row(total='1', risk='0', status='IN'))
        self.assertEqual((one['risk_score'], one['results']), (99, 'In compliance: 1 violation'))
        # a risk factor count above the total is still counted
        self.assertEqual(P._erpa_record(row(total='1', risk='2'))[0]['risk_score'], 90)

    def test_followups_openings_and_complaints(self):
        rec, _ = P._erpa_record(row(total='0', risk='0', status='IN', purpose='Follow-Up'))
        self.assertEqual((rec['followup_status'], rec['risk_score'], rec['violations']), ('violations_corrected', None, []))
        self.assertEqual(P._erpa_record(row(purpose='Follow-Up')), (None, 'not graded (Follow-Up)'))
        self.assertEqual(P._erpa_record(row(total='', risk='', status='IN', purpose='Opening')), (None, 'not graded (Opening)'))
        self.assertEqual(P._erpa_record(row(purpose='General Complaint'))[1], 'not graded (General Complaint)')

    def test_unread_rows(self):
        self.assertEqual(P._erpa_record(row(status='PENDING'))[1], 'unread: a status or count the reader does not know')
        self.assertEqual(P._erpa_record(row(total='many'))[1], 'unread: a status or count the reader does not know')
        self.assertEqual(P._erpa_record(row(total='', risk='', status='OUT'))[1], 'unread: out of compliance with no count')
        self.assertEqual(P._erpa_record(dict(row(), date_of_inspection=''))[1], 'unread: no date')

    def test_the_id_is_stable_and_tells_visits_apart(self):
        a, b = P._erpa_record(row())[0], P._erpa_record(row())[0]
        self.assertEqual(a['source_id'], b['source_id'])
        self.assertNotEqual(a['source_id'], P._erpa_record(row(total='0', risk='0', status='IN', purpose='Follow-Up'))[0]['source_id'])
        self.assertTrue(a['source_id'].startswith('erpa_'))


class Answer:
    def __init__(self, data, status=200):
        self.data, self.status_code = data, status

    def json(self):
        return self.data


class FakeApi:
    """The report's API: saved views, a configuration, the table and its count."""

    def __init__(self, rows, stated=None, columns=P.ERPA_COLUMNS, status=200):
        self.rows, self.stated, self.columns, self.status = rows, stated, columns, status
        self.headers, self.posts = {}, []

    def get(self, url, timeout=None):
        if self.status != 200:
            return Answer({}, self.status)
        if url.endswith('/savedViews'):
            return Answer([{'title': 'All time', 'reportConfiguration': 'old', 'isDeleted': False},
                           {'title': 'Inspections: Last 30 Days', 'reportConfiguration': 'cfg1'}])
        self.asked = url
        return Answer({'detailTableQuery': {'filters': []}})

    def post(self, url, json=None, timeout=None):
        self.posts.append((url, dict(json['detailTableQuery'])))
        if 'detailTableCount' in url:
            return Answer({'state': 'finished', 'jobResult': {'data': [[len(self.rows) if self.stated is None else self.stated]]}})
        offset = json['detailTableQuery']['paginationOffset']
        page = self.rows[offset:offset + P.ERPA_PAGE_SIZE]
        return Answer({'state': 'finished', 'jobResult': {'metadata': {'columns': [{'name': c} for c in self.columns]},
                                                           'data': [[r.get(c) for c in self.columns] for r in page]}})


class EriePaTableTest(unittest.TestCase):
    def read(self, api):
        with mock.patch.object(P.requests, 'Session', return_value=api), mock.patch.object(P.time, 'sleep'):
            return P._erpa_rows()

    def test_reads_every_page_of_the_thirty_day_view(self):
        rows = [row(name=f'EXAMPLE DINER {i}') for i in range(5)]
        with mock.patch.object(P, 'ERPA_PAGE_SIZE', 2):
            api = FakeApi(rows)
            got = self.read(api)
        self.assertEqual([r['establishment_name'] for r in got], [r['establishment_name'] for r in rows])
        self.assertTrue(api.asked.endswith('reportConfigurations/cfg1'))
        self.assertEqual([q['paginationOffset'] for u, q in api.posts if 'detailTableCount' not in u], [0, 2, 4])

    def test_a_short_read_or_a_lost_column_raises(self):
        with self.assertRaisesRegex(RuntimeError, '3 rows read of the 9 the table counts'):
            self.read(FakeApi([row()] * 3, stated=9))
        with self.assertRaisesRegex(RuntimeError, 'lost a column'):
            self.read(FakeApi([row()], columns=P.ERPA_COLUMNS[:-1]))
        with self.assertRaises(P._ErpaBlocked):
            self.read(FakeApi([row()], status=403))


class EriePaFetchTest(unittest.TestCase):
    def fetch(self, rows, **kw):
        with mock.patch.object(P, '_erpa_rows', return_value=rows), mock.patch.object(P, 'ERPA_MIN_ROWS', 1), \
                mock.patch.object(P, '_note_source_lag'), mock.patch.object(P, '_set_group_status') as status:
            return P.fetch_erie_pa(**kw), status

    def test_ships_the_window_once_each(self):
        old = (datetime.now() - timedelta(days=90)).strftime('%Y-%m-%d')
        rows = [row(), row(total='5', risk='2'), row(name='EXAMPLE TAVERN', total='', risk='', status='IN'),
                row(name='EXAMPLE CAFE', purpose='Opening'), row(name='OLD EXAMPLE GRILL', day=old),
                row(name='EXAMPLE BISTRO', total='0', risk='0', status='IN', purpose='Follow-Up')]
        recs, _status = self.fetch(rows)
        got = {r['name']: r for r in recs}
        self.assertEqual(sorted(got), ['Example Bistro', 'Example Diner', 'Example Tavern'])
        self.assertEqual(got['Example Diner']['risk_score'], 87)        # one visit listed twice: the worse row
        self.assertEqual(got['Example Bistro']['followup_status'], 'violations_corrected')
        self.assertEqual({r['source'] for r in recs}, {P.ERPA_SOURCE})

    def test_a_refused_table_is_blocked_and_a_changed_one_raises(self):
        with mock.patch.object(P, '_erpa_rows', side_effect=P._ErpaBlocked('HTTP 403')), \
                mock.patch.object(P, '_set_group_status') as status:
            self.assertEqual(P.fetch_erie_pa(), [])
        self.assertEqual(status.call_args[0][1], 'blocked')
        with self.assertRaisesRegex(RuntimeError, 'the table has 2 rows'):
            with mock.patch.object(P, '_erpa_rows', return_value=[row()] * 2):
                P.fetch_erie_pa()
        with self.assertRaisesRegex(RuntimeError, 'rows unread; the table changed'):
            self.fetch([row(status='?')] * 3 + [row()])

    def test_it_runs_on_sunday_and_the_reader_never_moves_its_tiers(self):
        import os
        import re
        import jev_reader as jr
        path = os.path.join(os.path.dirname(__file__), '..', '.github', 'workflows', 'refresh-data.yml')
        with open(path, encoding='utf-8') as fh:
            sunday = re.search(r'SUNDAY="([^"]+)"', fh.read()).group(1).split()
        self.assertIn('eriepa', sunday)
        self.assertEqual(jr.tier_policy(P.ERPA_SOURCE), 'fixed')
        self.assertEqual(jr.score_policy(P.ERPA_SOURCE, None), 'source_tiers')

    def test_the_followup_links_the_county_page(self):
        self.assertIn(P.ERPA_PAGE, P.FOLLOWUP_DATASET_URLS)
        rec, _ = P._erpa_record(row(total='0', risk='0', status='IN', purpose='Follow-Up'))
        self.assertIsNotNone(P._d1_followup_row('rid', rec))


if __name__ == '__main__':
    unittest.main()
