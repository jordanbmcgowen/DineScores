"""Tests for the Riverside County, CA fetcher (the county's public 60-day
downgrade and closure lists, a Power BI report). No network: requests.get
answers a modelsAndExploration reduced to the two tables' queries and
requests.post a querydata answer built from made-up rows, one per case:
a plain B and C, a downgrade the county also closed that day (with and
without a reopening date), closures with no inspection that day, closures
over a permit, building work and no reason, a reason the fetcher does not
know, re-inspections that earned an A or did not, a point sent as text and
a point outside the county. Every name is made up."""
import json
import logging
import os
import sys
import unittest
from datetime import datetime, timedelta, timezone
from unittest import mock

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
import dinescores_pipeline as dp  # noqa: E402

TODAY = datetime.now()


def ms(days_ago):
    """Power BI's date cell for the day `days_ago` days back (midnight UTC)."""
    d = TODAY - timedelta(days=days_ago)
    return int(datetime(d.year, d.month, d.day, tzinfo=timezone.utc).timestamp() * 1000)


def day(days_ago):
    return (TODAY - timedelta(days=days_ago)).strftime('%Y-%m-%d')


# city, name, Address, Zip, lat, lng, inspectionDate, score, grade, FollowUpDate, FollowUpScore, FollowUpGrade
DOWN = [
    ['Zzyzx', 'Quibblex Diner', '100 Plughia Ave Ste 4', '92501', 33.95, -117.39, ms(20), 84, 'B', ms(13), 97, 'A'],
    ['Zzyzx', 'Zorvana Grill', '200 Plughia Ave', '92501', 33.96, '-117.40123456789', ms(18), 74, 'C', None, None, None],
    ['Zzyzx', 'Qwertov Sushi', '300 Plughia Ave', 92501, 33.97, -117.41, ms(16), 69, 'C', ms(9), 82, 'B'],
    # closed the same day for roaches; the county entered the day it reopened
    ['Hartwell', 'Placeholder Tacos', '1 Wilma St', '92880', 33.90, -117.56, ms(30), 86, 'B', ms(27), 98, 'A'],
    # closed the same day for no water; no reopening date, but the re-inspection earned an A
    ['Hartwell', 'Placeholder Pollo', '2 Wilma St', '92880', 33.91, -117.57, ms(25), 74, 'C', ms(17), 97, 'A'],
    # closed the same day; nothing since
    ['Hartwell', 'Placeholder Donut', '3 Wilma St', '92880', 33.92, -117.58, ms(4), 83, 'B', None, None, None],
    # a closure over a permit the same day: the downgrade ships as a downgrade
    ['Hartwell', 'Placeholder Deli', '4 Wilma St', '92880', 33.93, -117.59, ms(12), 88, 'B', None, None, None],
    # a re-inspection the same day, and a point far outside the county
    ['Hartwell', 'Placeholder Wok', '5 Wilma St', '92880', 40.7, -74.0, ms(10), 81, 'B', ms(10), 81, 'B'],
    ['HARTWELL', 'Placeholder Cafe /', ' 6  Wilma St ', '92880-1234', 33.94, -117.60, ms(8), 80, 'B', None, None, None],
    ['Hartwell', 'Placeholder Bistro', '7 Wilma St', '92880', 33.94, -117.61, ms(7), 85, 'B', None, None, None],
    ['Hartwell', 'Placeholder Bakery', '8 Wilma St', '92880', 33.94, -117.62, ms(6), 87, 'B', None, None, None],
]
# city, name, Address, Zip, lat, lng, Reason, Closure Date, Reopened Date
CLOSED = [
    ['Hartwell', 'Placeholder Tacos', '1 Wilma St', '92880', 33.90, -117.56, 'Cockroach Infestation', ms(30), ms(27)],
    ['Hartwell', 'Placeholder Pollo', '2 Wilma St', '92880', 33.91, -117.57, 'No Water Supply', ms(25), None],
    ['Hartwell', 'Placeholder Donut', '3 Wilma St', '92880', 33.92, -117.58, 'Cockroach Infestation', ms(4), None],
    ['Hartwell', 'Placeholder Deli', '4 Wilma St', '92880', 33.93, -117.59, 'Operating without a Valid Health Permit',
     ms(12), None],
    # no inspection on the downgrade list that day
    ['Zzyzx', 'Plughia Pizza', '400 Plughia Ave', '92501', 33.98, -117.42,
     'Rodent Infestation,Insufficient Hot Water', ms(15), ms(9)],
    ['Zzyzx', 'Plughia Boba', '500 Plughia Ave', '92501', 33.98, -117.43, 'Sewage Overflow', ms(3), None],
    ['Zzyzx', 'Plughia Remodel', '600 Plughia Ave', '92501', 33.98, -117.44, 'Unapproved Construction / Remodeling',
     ms(14), None],
    ['Zzyzx', 'Plughia Blank', '700 Plughia Ave', '92501', 33.98, -117.45, '', ms(11), ms(10)],
    ['Zzyzx', 'Plughia Other', '800 Plughia Ave', '92501', 33.98, -117.46, 'Other', ms(11), None],
]
LINK = 'https://weblink.rivcoeh.org/LFAPI/OpenDoc/'


def dsr(rows):
    """A querydata answer holding `rows` (no repeats, nulls by bit mask)."""
    dm = []
    for i, r in enumerate(rows):
        item = {'C': [v for v in r if v is not None]}
        nulls = sum(1 << j for j, v in enumerate(r) if v is None)
        if nulls:
            item['Ø'] = nulls
        if i == 0:
            item['S'] = [{'N': f'G{j}', 'T': 1} for j in range(len(r))]
        dm.append(item)
    return {'results': [{'result': {'data': {'dsr': {'DS': [{'PH': [{'DM0': dm}], 'IC': True}]}}}}]}


def exploration(filters=None, tables=('DownGradeList', 'ClosureList')):
    def table(entity, alias, columns, visual, flt='[]'):
        select = [{'Column': {'Expression': {'SourceRef': {'Source': alias}}, 'Property': c}, 'Name': f'{entity}.{c}'}
                  for c in columns if c not in ('lat', 'lng')]
        cfg = {'name': visual, 'singleVisual': {'visualType': 'tableEx', 'prototypeQuery': {
            'Version': 2, 'From': [{'Name': alias, 'Entity': entity, 'Type': 0}], 'Select': select}}}
        return {'config': json.dumps(cfg), 'filters': flt}
    hide = json.dumps([{'filter': {'Version': 2, 'From': [{'Name': 'q', 'Entity': 'DownGradeList', 'Type': 0}],
                                   'Where': [{'Condition': {'Not': {'Expression': {'Comparison': {
                                       'ComparisonKind': 0,
                                       'Left': {'Column': {'Expression': {'SourceRef': {'Source': 'q'}},
                                                           'Property': 'name'}},
                                       'Right': {'Literal': {'Value': "'Hidden Place'"}}}}}}}]},
                        'type': 'Advanced'}])
    visuals = []
    if 'DownGradeList' in tables:
        visuals.append(table(*dp.RVC_DOWNGRADES[:1], 'q', dp.RVC_DOWNGRADES[1], 'v-down',
                             hide if filters is None else filters))
    if 'ClosureList' in tables:
        visuals.append(table(*dp.RVC_CLOSURES[:1], 'c', dp.RVC_CLOSURES[1], 'v-closed'))
    visuals.append({'config': json.dumps({'name': 'v-map', 'singleVisual': {'visualType': 'map'}}), 'filters': '[]'})
    return {'models': [{'id': 7, 'dbName': 'dataset-1'}],
            'exploration': {'report': {'objectId': 'report-1'}, 'sections': [{'visualContainers': visuals}]}}


class _Resp:
    def __init__(self, payload, status=200):
        self._payload = payload
        self.status_code = status

    def json(self):
        return self._payload


def run_fetch(down=None, closed=None, expl=None, links=True, limit=None, since=None, incomplete=False):
    down = DOWN if down is None else down
    closed = CLOSED if closed is None else closed
    calls = []

    def fake_get(url, headers=None, timeout=None, **kw):
        calls.append(('GET', url, None, headers))
        return _Resp(exploration() if expl is None else expl)

    def fake_post(url, data=None, headers=None, timeout=None, **kw):
        body = json.loads(data)
        calls.append(('POST', url, body, headers))
        query = body['queries'][0]['Query']['Commands'][0]['SemanticQueryDataShapeCommand']['Query']
        rows = down if query['From'][0]['Entity'] == 'DownGradeList' else closed
        if len(query['From']) > 1:                                  # the list with its report links
            if not links:
                return _Resp({}, 500)
            rows = [r + [f'{LINK}{9000 + i}'] for i, r in enumerate(rows)] + [[None] * len(rows[0]) + [LINK]]
        answer = dsr(rows)
        if incomplete:
            answer['results'][0]['result']['data']['dsr']['DS'][0]['IC'] = False
        return _Resp(answer)

    with mock.patch.object(dp.requests, 'get', side_effect=fake_get), \
            mock.patch.object(dp.requests, 'post', side_effect=fake_post), \
            mock.patch.object(dp.time, 'sleep'), \
            mock.patch.object(dp, 'RVC_MIN_DOWNGRADES', 3), mock.patch.object(dp, 'RVC_MIN_CLOSURES', 2):
        return dp.fetch_riverside(since_date=since, limit=limit), calls


class RiversideBase(unittest.TestCase):
    def setUp(self):
        self._saved = (dict(dp._GROUP_NOTES), dict(dp._GROUP_STATUS), dp._FETCH_DEADLINE, dp.log.level)
        dp._GROUP_NOTES.clear()
        dp._GROUP_STATUS.clear()
        dp._FETCH_DEADLINE = None
        dp.log.setLevel(logging.CRITICAL)

    def tearDown(self):
        notes, status, deadline, level = self._saved
        dp._GROUP_NOTES.clear()
        dp._GROUP_NOTES.update(notes)
        dp._GROUP_STATUS.clear()
        dp._GROUP_STATUS.update(status)
        dp._FETCH_DEADLINE = deadline
        dp.log.setLevel(level)

    def by_name(self, records=None):
        out = {}
        for r in (records if records is not None else run_fetch()[0]):
            out.setdefault(r['name'], []).append(r)
        return out


class RecordsTest(RiversideBase):
    def test_a_downgrade_ships_on_the_county_score(self):
        rec, follow = self.by_name()['Quibblex Diner']
        self.assertEqual((rec['inspection_date'], rec['original_score'], rec['risk_score']), (day(20), 84, 84))
        self.assertEqual((rec['results'], rec['inspection_type'], rec['violations']), ('Grade B', 'Routine', []))
        self.assertEqual((rec['address'], rec['city'], rec['state'], rec['zip']),
                         ('100 Plughia Ave Ste 4', 'Zzyzx', 'CA', '92501'))
        self.assertEqual((rec['latitude'], rec['longitude']), (33.95, -117.39))
        self.assertEqual(rec['source'], dp.RVC_SOURCE)
        self.assertEqual(rec['source_url'], f'{LINK}9000')
        self.assertRegex(rec['source_id'], r'^rvc_[0-9a-f]{14}$')
        # the re-inspection that earned an A: an ungraded follow-up, never a new grade
        self.assertEqual((follow['inspection_date'], follow['followup_status'], follow['risk_score']),
                         (day(13), 'violations_corrected', None))
        self.assertEqual(follow['source_id'], rec['source_id'] + '_f')
        self.assertEqual(follow['source_url'], dp.RVC_REPORT_URL)

    def test_a_c_and_a_score_under_70_ship_as_scored(self):
        names = self.by_name()
        self.assertEqual([(r['risk_score'], r['results']) for r in names['Zorvana Grill']], [(74, 'Grade C')])
        # its re-inspection earned a B: nothing ships for it
        self.assertEqual([(r['risk_score'], r['results']) for r in names['Qwertov Sushi']], [(69, 'Grade C')])

    def test_a_point_sent_as_text_reads_and_one_outside_the_county_does_not(self):
        names = self.by_name()
        self.assertEqual(names['Zorvana Grill'][0]['longitude'], -117.401235)
        self.assertEqual((names['Placeholder Wok'][0]['latitude'], names['Placeholder Wok'][0]['longitude']),
                         (None, None))
        # a re-inspection on the inspection's own day is not a follow-up
        self.assertEqual(len(names['Placeholder Wok']), 1)

    def test_names_towns_and_zips_are_tidied(self):
        rec = self.by_name()['Placeholder Cafe'][0]
        self.assertEqual((rec['address'], rec['city'], rec['zip']), ('6 Wilma St', 'Hartwell', '92880'))

    def test_a_closure_the_day_of_an_inspection_is_an_f_with_its_reason(self):
        rec, reopened = self.by_name()['Placeholder Tacos']
        self.assertEqual((rec['original_score'], rec['risk_score'], rec['results']), (86, 65, 'Closed'))
        self.assertEqual([v[2] for v in rec['violations']], ['Closed by Riverside County: Cockroach Infestation.'])
        self.assertEqual((rec['violations'][0][1], rec['priority_violations'], rec['total_violations']),
                         ('priority', 1, 1))
        # the day the county says it reopened, not the re-inspection's
        self.assertEqual((reopened['inspection_date'], reopened['followup_status'], reopened['results']),
                         (day(27), dp.REOPENING_STATUS, dp.REOPENING_RESULT))
        self.assertEqual(reopened['source_id'], rec['source_id'] + '_r')
        self.assertEqual(len(self.by_name()['Placeholder Tacos']), 2)

    def test_a_blank_reopening_date_takes_the_re_inspection_that_earned_an_a(self):
        rec, reopened = self.by_name()['Placeholder Pollo']
        self.assertEqual((rec['risk_score'], rec['results']), (65, 'Closed'))
        self.assertEqual([v[2] for v in rec['violations']], ['Closed by Riverside County: No Water Supply.'])
        self.assertEqual((reopened['inspection_date'], reopened['followup_status']), (day(17), dp.REOPENING_STATUS))

    def test_a_place_still_closed_has_no_reopening(self):
        recs = self.by_name()['Placeholder Donut']
        self.assertEqual([(r['risk_score'], r['results']) for r in recs], [(65, 'Closed')])

    def test_a_closure_with_no_inspection_that_day_ships_alone(self):
        rec, reopened = self.by_name()['Plughia Pizza']
        self.assertEqual((rec['inspection_date'], rec['original_score'], rec['risk_score']), (day(15), None, 65))
        self.assertEqual((rec['results'], rec['inspection_type']), ('Closed', 'Closure'))
        self.assertEqual([v[2] for v in rec['violations']],
                         ['Closed by Riverside County: Rodent Infestation.',
                          'Closed by Riverside County: Insufficient Hot Water.'])
        self.assertEqual((reopened['inspection_date'], reopened['followup_status']), (day(9), dp.REOPENING_STATUS))
        self.assertEqual([r['results'] for r in self.by_name()['Plughia Boba']], ['Closed'])

    def test_a_closure_over_a_permit_building_work_or_nothing_ships_nothing(self):
        names = self.by_name()
        for name in ('Plughia Remodel', 'Plughia Blank', 'Plughia Other'):
            self.assertNotIn(name, names)
        # and the inspection of that day stays a plain downgrade
        self.assertEqual([(r['risk_score'], r['results']) for r in names['Placeholder Deli']], [(88, 'Grade B')])
        self.assertNotIn(dp.RVC_GROUP, dp._GROUP_STATUS)

    def test_a_reason_the_fetcher_does_not_know_ships_nothing_and_turns_the_group_red(self):
        closed = CLOSED + [['Zzyzx', 'Plughia Odd', '900 Plughia Ave', '92501', 33.98, -117.47, 'Quarantine Order',
                            ms(5), None]]
        records, _ = run_fetch(closed=closed)
        self.assertNotIn('Plughia Odd', self.by_name(records))
        status, detail = dp._GROUP_STATUS[dp.RVC_GROUP]
        self.assertEqual(status, 'error')
        self.assertIn("'quarantine order': 1", detail)

    def test_counts_order_and_ids(self):
        records, _ = run_fetch()
        graded = [r for r in records if r['risk_score'] is not None]
        self.assertEqual(len(graded), 13)                    # 11 downgrades (3 of them closed) and 2 closures alone
        self.assertEqual(sum(1 for r in records if r.get('followup_status') == dp.REOPENING_STATUS), 3)
        self.assertEqual(sum(1 for r in records if r.get('followup_status') == 'violations_corrected'), 1)
        self.assertEqual(len({r['source_id'] for r in records}), len(records))
        self.assertEqual([r['inspection_date'] for r in records], sorted(r['inspection_date'] for r in records))
        self.assertTrue(all(r['metro'] == '' and r['state'] == 'CA' for r in records))

    def test_a_kitchen_ships_tagged(self):
        down = DOWN + [['Zzyzx', 'Plughia Elementary School', '10 Plughia Ave', '92501', 33.9, -117.4, ms(5), 85, 'B',
                        None, None, None]]
        rec = self.by_name(run_fetch(down=down)[0])['Plughia Elementary School'][0]
        self.assertEqual(rec['facility_kind'], 'school')


class ReadingTest(RiversideBase):
    def test_the_county_filter_goes_with_the_query_as_the_dinescores_reader(self):
        _, calls = run_fetch()
        get = calls[0]
        self.assertEqual(get[1], f'{dp.RVC_API}/{dp.RVC_RESOURCE_KEY}/modelsAndExploration?preferReadOnlySession=true')
        self.assertEqual(get[3]['X-PowerBI-ResourceKey'], dp.RVC_RESOURCE_KEY)
        self.assertEqual(get[3]['User-Agent'], 'DineScores/1.0 (+https://dinescores.com)')
        posts = [c[2] for c in calls if c[0] == 'POST']
        self.assertEqual(len(posts), 4)                      # each list, then each list with its links
        for body in posts:
            q = body['queries'][0]
            query = q['Query']['Commands'][0]['SemanticQueryDataShapeCommand']['Query']
            self.assertEqual((body['modelId'], q['ApplicationContext']['DatasetId']), (7, 'dataset-1'))
            entity = query['From'][0]['Entity']
            if entity == 'DownGradeList':
                self.assertEqual(q['ApplicationContext']['Sources'], [{'ReportId': 'report-1', 'VisualId': 'v-down'}])
                where = json.dumps(query['Where'])
                self.assertIn("'Hidden Place'", where)
                self.assertIn('{"Source": "p"}', where)
                self.assertNotIn('{"Source": "q"}', where)
                self.assertEqual([s['Column']['Property'] for s in query['Select'][:12]], list(dp.RVC_DOWNGRADES[1]))
            else:
                self.assertNotIn('Where', query)
                self.assertEqual([s['Column']['Property'] for s in query['Select'][:9]], list(dp.RVC_CLOSURES[1]))

    def test_a_filter_the_fetcher_cannot_send_raises(self):
        two = json.dumps([{'filter': {'From': [{'Name': 'q', 'Entity': 'DownGradeList'},
                                               {'Name': 'x', 'Entity': 'Elsewhere'}],
                                      'Where': [{'Condition': {}}]}}])
        with self.assertRaisesRegex(RuntimeError, 'cannot send'):
            run_fetch(expl=exploration(filters=two))
        with self.assertRaisesRegex(RuntimeError, 'filters do not read'):
            run_fetch(expl=exploration(filters='{not json'))

    def test_without_the_links_every_record_ships_under_the_same_id(self):
        with_links, _ = run_fetch()
        without, _ = run_fetch(links=False)
        self.assertEqual([r['source_id'] for r in without], [r['source_id'] for r in with_links])
        self.assertEqual({r['source_url'] for r in without}, {dp.RVC_REPORT_URL})
        self.assertTrue(any(r['source_url'].startswith(LINK) for r in with_links))

    def test_a_link_of_another_shape_is_not_shipped(self):
        self.assertFalse(dp.RVC_LINK_RE.match(LINK))
        self.assertFalse(dp.RVC_LINK_RE.match('javascript:alert(1)'))
        self.assertTrue(dp.RVC_LINK_RE.match(f'{LINK}445608'))

    def test_a_short_or_cut_list_raises(self):
        with self.assertRaisesRegex(RuntimeError, 'not shipping'):
            run_fetch(down=DOWN[:2])
        with self.assertRaisesRegex(RuntimeError, 'not shipping'):
            run_fetch(closed=CLOSED[:1])
        with self.assertRaisesRegex(RuntimeError, 'does not read'):
            run_fetch(incomplete=True)

    def test_a_report_without_a_table_raises(self):
        with self.assertRaisesRegex(RuntimeError, 'the report changed'):
            run_fetch(expl=exploration(tables=('DownGradeList',)))
        with self.assertRaisesRegex(RuntimeError, 'no model or report id'):
            run_fetch(expl={'models': [], 'exploration': {}})

    def test_every_row_ships_whatever_the_window_and_limit_keeps_the_newest(self):
        everything, _ = run_fetch()
        recent, _ = run_fetch(since=day(2))
        self.assertEqual(len(recent), len(everything))
        newest, _ = run_fetch(limit=3)
        self.assertEqual([r['source_id'] for r in newest], [r['source_id'] for r in everything[-3:]])

    def test_reasons(self):
        self.assertEqual(dp._rvc_reasons('Rodent Infestation,Insufficient Hot Water'),
                         (['Rodent Infestation', 'Insufficient Hot Water'], []))
        self.assertEqual(dp._rvc_reasons('Operating without a Valid Health Permit'), ([], []))
        self.assertEqual(dp._rvc_reasons('Permit Downgrade to Pre-Packaged Foods Only'), ([], []))
        self.assertEqual(dp._rvc_reasons('Plumbing in Disrepair, Other'), (['Plumbing in Disrepair'], []))
        self.assertEqual(dp._rvc_reasons(None), ([], []))
        self.assertEqual(dp._rvc_reasons('Quarantine Order'), ([], ['Quarantine Order']))


class WiringTest(unittest.TestCase):
    def test_dispatch_schedule_and_notes(self):
        root = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
        with open(os.path.join(root, 'dinescores_pipeline.py')) as fh:
            src = fh.read()
        self.assertIn("(('riverside', 'riversidecounty', 'riversideca'), RVC_GROUP, fetch_riverside)", src)
        with open(os.path.join(root, '.github', 'workflows', 'refresh-data.yml')) as fh:
            wf = fh.read()
        # On the Sunday and Thursday lists since the owner's answer of
        # 2026-12-29 ("Add them, labeled"): the county's lists hold 60 days,
        # and twice a week keeps a closure and its reopening current.
        self.assertRegex(wf, r'SUNDAY="[^"\n]*\briverside\b')
        self.assertRegex(wf, r'THURSDAY="[^"\n]*\briverside\b')
        self.assertNotRegex(wf, r'MIDWEEK="[^"\n]*\briverside\b')
        with open(os.path.join(root, 'src', 'sourceNotes.js')) as fh:
            self.assertIn(f"'{dp.RVC_SOURCE}'", fh.read())
        with open(os.path.join(root, 'src', 'detailsRequest.js')) as fh:
            self.assertIn(f"'{dp.RVC_SOURCE}'", fh.read())
        # a follow-up is stored and shown only under a page both lists name
        self.assertIn(dp.RVC_REPORT_URL, dp.FOLLOWUP_DATASET_URLS)
        for path in (('functions', '_lib', 'followups.js'), ('src', 'officialLink.js')):
            with open(os.path.join(root, *path)) as fh:
                self.assertIn(f"'{dp.RVC_REPORT_URL}'", fh.read(), path)

    def test_a_follow_up_is_stored_and_a_graded_visit_is_not_one(self):
        records, _ = run_fetch()
        events = [r for r in records if r.get('followup_status')]
        self.assertTrue(events)
        for r in events:
            self.assertIsNotNone(dp._d1_followup_row('abc', r), r['results'])
        self.assertIsNone(dp._d1_followup_row('abc', next(r for r in records if not r.get('followup_status'))))


if __name__ == '__main__':
    unittest.main()
