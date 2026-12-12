"""Tests for the Seguin, TX fetcher (the city's ArcGIS inspection layer,
each row dated by its inspection's EnerGov record). No network:
requests.get is mocked with 22 layer rows picked verbatim from the capture
of 2026-12-11 (tests/fixtures/seguin/layer.json) and the EnerGov answers
for them, cut to the six fields the fetcher reads (records.json: the live
answers also name the inspector and their phone, which are never kept).
The rows: one barbecue place under three spellings and three licences, a
sushi bar filed under its owning company, a coffee shop with the company
in DBA, a person's name in DBA, 'X DBA Y' company names, a Re-Inspection
Required visit, an unscored row, a visit whose schedule year was mistyped
(layer 2025-10-24, done 2026-04-28), late-evening visits, a school, a care
home and the shops, hotel, vending canteen and jail kitchen left out."""
import copy
import json
import logging
import os
import sys
import unittest
from datetime import datetime, timedelta
from unittest import mock

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
import dinescores_pipeline as dp  # noqa: E402

FIXTURES = os.path.join(os.path.dirname(os.path.abspath(__file__)), 'fixtures', 'seguin')


def _load(name):
    with open(os.path.join(FIXTURES, name)) as fh:
        return json.load(fh)


class _Resp:
    def __init__(self, payload, status=200):
        self._payload = payload
        self.status_code = status
        self.headers = {'content-type': 'application/json'}
        self.text = json.dumps(payload)

    def json(self):
        return self._payload

    def raise_for_status(self):
        if self.status_code >= 400:
            raise dp.requests.HTTPError(f'HTTP {self.status_code}')


def _guid(row):
    return dp.SGN_GUID_RE.search(row['attributes']['Link']).group(1).lower()


def run_fetch(since=None, limit=None, layer=None, records=None, status=None, count=None):
    layer = layer if layer is not None else _load('layer.json')
    records = records if records is not None else _load('records.json')
    calls = []

    def fake_get(url, params=None, headers=None, timeout=None, **kw):
        params = dict(params or {})
        calls.append({'url': url, 'params': params, 'headers': headers})
        if url.startswith(dp.SGN_RECORD_API):
            guid = url[len(dp.SGN_RECORD_API):]
            if status:
                return _Resp({}, status)
            return _Resp(records[guid]) if guid in records else _Resp({}, 404)
        if params.get('returnCountOnly'):
            return _Resp({'count': len(layer['features']) if count is None else count})
        if int(params.get('resultOffset', 0)):
            return _Resp({'features': []})
        return _Resp(layer)

    with mock.patch.object(dp.requests, 'get', side_effect=fake_get), mock.patch.object(dp.time, 'sleep'):
        out = dp.fetch_seguin(since_date=since, limit=limit)
    return out, calls


def _by_name(records):
    out = {}
    for r in records:
        out.setdefault(r['name'], []).append(r)
    return out


def _add_row(layer, records, base_number, number, guid, **changes):
    """A copy of one fixture row (and its EnerGov answer) under a new
    inspection number, with layer attributes or record fields changed."""
    base = next(f for f in layer['features'] if f['attributes']['InspectionNumber'] == base_number)
    row = copy.deepcopy(base)
    row['attributes']['OBJECTID'] = max(f['attributes']['OBJECTID'] for f in layer['features']) + 1
    row['attributes']['InspectionNumber'] = number
    row['attributes']['Link'] = dp.SGN_PAGE_URL + guid
    rec = copy.deepcopy(records[_guid(base)])
    rec['Result']['InspectionNumber'] = number
    for k, v in changes.items():
        if k in row['attributes']:
            row['attributes'][k] = v
        else:
            rec['Result'][k] = v
    layer['features'].append(row)
    records[guid] = rec


class SeguinBase(unittest.TestCase):
    def setUp(self):
        self._saved = (dict(dp._GROUP_NOTES), dict(dp._GROUP_STATUS), dp._FETCH_DEADLINE, dp.log.level)
        dp._GROUP_NOTES.clear()
        dp._GROUP_STATUS.clear()
        dp._FETCH_DEADLINE = None
        dp.log.setLevel(logging.CRITICAL)

    def tearDown(self):
        dp._GROUP_NOTES.clear(); dp._GROUP_NOTES.update(self._saved[0])
        dp._GROUP_STATUS.clear(); dp._GROUP_STATUS.update(self._saved[1])
        dp._FETCH_DEADLINE = self._saved[2]
        dp.log.setLevel(self._saved[3])


class TestSeguinHelpers(unittest.TestCase):
    def test_central_date_follows_daylight_saving(self):
        f = dp._us_central_date
        self.assertEqual(f('2026-01-15T05:30:00Z'), '2026-01-14')    # 23:30 CST
        self.assertEqual(f('2026-01-15T06:30:00Z'), '2026-01-15')
        self.assertEqual(f('2026-07-01T04:30:00Z'), '2026-06-30')    # 23:30 CDT
        self.assertEqual(f('2026-07-01T05:30:00Z'), '2026-07-01')
        self.assertEqual(f('2026-03-08T05:30:00Z'), '2026-03-07')    # before the spring change
        self.assertEqual(f('2026-03-09T04:30:00Z'), '2026-03-08')    # after it
        self.assertEqual(f('2026-11-01T05:30:00Z'), '2026-11-01')    # 00:30 CDT
        self.assertEqual(f('2026-11-02T05:30:00Z'), '2026-11-01')    # 23:30 CST
        self.assertEqual(f('2026-12-03T22:39:38.123Z'), '2026-12-03')
        self.assertEqual(f(1796337578000), '2026-12-03')               # epoch ms
        self.assertEqual(f(1796421420000), '2026-12-04')               # 22:57 CST
        for bad in (None, '', '2026-12-03', 'not a date', '2026-13-40T00:00:00Z'):
            self.assertIsNone(f(bad))

    def test_names(self):
        n = dp._sgn_name
        self.assertEqual(n('ASIAN TASTE LLC', 'EBI EBI SUSHI'), 'Ebi Ebi Sushi')
        self.assertEqual(n('7 BREW COFFEE', 'TEXAS COFFEE PARTNERS'), '7 Brew Coffee')
        # A person's name in DBA is never the name shipped.
        self.assertEqual(n('MARIE’S COUNTRY COOKING', 'EFFIE CRUTCHER'), 'Marie’s Country Cooking')
        self.assertEqual(n("JENSEN RESTAURANTS, LLC DBA KIRBY'S KORNER", "KIRBY'S KORNER"), "Kirby's Korner")
        self.assertEqual(n('CST STATIONS TEXAS LLC DBA CIRCLE K #2741094', ''), 'Circle K #2741094')
        self.assertEqual(n('COMPASS GROUP USA INC', 'DBA CANTEEN @ TYSON'), 'Canteen @ Tyson')
        self.assertEqual(n('SEGUIN NURSING OPERATIONS, LLC', ''), 'Seguin Nursing Operations')
        self.assertEqual(n('CACTUS BLOOM COCINA LLC', ''), 'Cactus Bloom Cocina')
        self.assertEqual(n('', 'SU CASA CAFE'), 'Su Casa Cafe')

    def test_main_address(self):
        m = dp._sgn_main_address
        self.assertEqual(m('1200 STATE HWY 46  SEGUINTX 78155'), ('Seguin', '78155'))
        self.assertEqual(m('550 STATE HWY 123 BYPASS  SEGUINTX '), ('Seguin', ''))
        self.assertEqual(m('123 MAIN  NEW BRAUNFELSTX 78130-1234'), ('New Braunfels', '78130'))
        self.assertEqual(m('P.O. Box 311254  NEW BRAUNFELSTX 78131'), ('', ''))
        self.assertEqual(m(''), ('', ''))
        self.assertEqual(m(None), ('', ''))

    def test_same_place(self):
        s = dp._sgn_same_place
        self.assertTrue(s("Johnny's Bar B Que", 'Johnnys BBQ'))
        self.assertTrue(s('Little Caesars', 'Little Ceasars'))
        self.assertTrue(s("Amy's & Cathy's Takeout", "Amy's And Cathy's Takeout"))
        self.assertTrue(s('Claudia’s Kitchen', "Claudia's Kitchen"))
        self.assertFalse(s('Sweet Treats', 'Court St Cafe'))
        self.assertFalse(s('El Pollo Rico', 'El Cazador 2'))
        self.assertFalse(s('Burger Barn', 'Burger King'))


class TestSeguinRecords(SeguinBase):
    def test_full_read(self):
        records, calls = run_fetch()
        names = _by_name(records)
        self.assertEqual(len(records), 16)
        self.assertEqual(calls[0]['params'].get('returnCountOnly'), 'true')
        self.assertIn("InspectionDate >= DATE '2022-01-01'", calls[0]['params']['where'])
        self.assertEqual(set(names), {
            'Circle K #2741094', 'Johnnys Bar-B-Que', 'Marie’s Country Cooking', 'Burger King #28727',
            'Koennecke Elementary', 'Su Casa Cafe', 'Ebi Ebi Sushi', "Kirby's Korner", '7 Brew Coffee',
            'Seguin Assisted Living', 'Cactus Bloom Cocina', 'Aumont Saloon'})
        self.assertEqual(records, sorted(records, key=lambda r: (r['inspection_date'], r['source_id'])))
        record_calls = [c for c in calls if c['url'].startswith(dp.SGN_RECORD_API)]
        self.assertEqual(len(record_calls), 21)                   # every scored row, none for the 0
        self.assertEqual(record_calls[0]['headers']['tenantId'], '1')

    def test_record_shape(self):
        r = _by_name(run_fetch()[0])['Aumont Saloon'][0]
        self.assertEqual(r['inspection_date'], '2026-12-03')
        self.assertEqual((r['original_score'], r['risk_score']), (93, 93))
        self.assertEqual((r['address'], r['city'], r['state'], r['zip']),
                         ('301 N Austin St', 'Seguin', 'TX', '78155'))
        self.assertAlmostEqual(r['latitude'], 29.5706, places=3)
        self.assertAlmostEqual(r['longitude'], -97.9644, places=3)
        self.assertEqual(r['source_id'], 'sgn_6MInsp-181865-2026')
        self.assertEqual(r['source'], 'City of Seguin Environmental Health')
        self.assertEqual(r['results'], 'Score 93 (Passed)')
        self.assertEqual(r['inspection_type'], '6-month inspection')
        self.assertEqual(r['violations'], [])
        self.assertEqual(r['total_violations'], 0)
        self.assertTrue(r['source_url'].startswith(dp.SGN_PAGE_URL))
        self.assertEqual(r['metro'], '')
        self.assertNotIn('facility_kind', r)

    def test_dates_come_from_the_visit_not_the_schedule(self):
        names = _by_name(run_fetch()[0])
        su_casa = names['Su Casa Cafe'][0]                 # scheduled 2025-10-24 (year typed wrong)
        self.assertEqual(su_casa['inspection_date'], '2026-04-28')
        cactus = names['Cactus Bloom Cocina'][0]           # scheduled 2026-11-26
        self.assertEqual(cactus['inspection_date'], '2026-12-01')

    def test_reinspection_required_is_carried_not_capped(self):
        johnny = {r['source_id']: r for r in _by_name(run_fetch()[0])['Johnnys Bar-B-Que']}
        r = johnny['sgn_6MInsp-089975-2023']
        self.assertEqual(r['results'], 'Score 93 (Re-inspection required)')
        self.assertEqual(r['risk_score'], 93)

    def test_one_place_under_three_spellings_and_three_licences(self):
        records = run_fetch()[0]
        johnny = [r for r in records if r['address'] == '6036 Stockdale Hwy']
        self.assertEqual(len(johnny), 4)
        self.assertEqual({r['name'] for r in johnny}, {'Johnnys Bar-B-Que'})    # the newest row's
        ids = {dp.make_restaurant_id(r['name'], r['address'], r['city']) for r in johnny}
        self.assertEqual(len(ids), 1)
        sushi = _by_name(records)['Ebi Ebi Sushi']
        self.assertEqual(len(sushi), 2)

    def test_kinds(self):
        names = _by_name(run_fetch()[0])
        self.assertEqual(dp.record_facility_kind(names['Koennecke Elementary'][0]), 'school')
        self.assertEqual(dp.record_facility_kind(names['Seguin Assisted Living'][0]), 'care')
        self.assertEqual(dp.record_facility_kind(names['Su Casa Cafe'][0]), '')

    def test_scope_by_name(self):
        names = _by_name(run_fetch()[0])
        for left_out in ('Smokers Asylum', 'Dollar Tree #01170', 'Canteen At Caterpillar', 'Hampton Inn',
                         'Inreach - Guadalupe County Sheriff Office', 'Johnny Pickles Distillery'):
            self.assertNotIn(left_out, names)
        for name in ('River Monster Baseball', 'Seguin Volleyball Association', 'The Home Depot',
                     'La Quinta Inn & Suites', 'Gnc'):
            self.assertTrue(dp.SGN_EXCLUDED_NAME_RE.search(name), name)
        for name in ('Seguin Wave Pool', 'Johnnys Bar-B-Que', "Smac'N Noodles", 'Seguin Coffee Company',
                     'Baseball Bar & Grill'):
            self.assertFalse(dp.SGN_EXCLUDED_NAME_RE.search(name), name)

    def test_company_name_alone_gives_way_to_a_trade_name(self):
        layer, records = _load('layer.json'), _load('records.json')
        _add_row(layer, records, '6MInsp-179154-2026', 'HInsp-999001-2026',
                 '11111111-2222-3333-4444-555555555555', DBA='', ActualDate='2026-12-05T16:00:00Z')
        sushi = _by_name(run_fetch(layer=layer, records=records)[0])
        self.assertEqual(len(sushi['Ebi Ebi Sushi']), 3)
        self.assertNotIn('Asian Taste', sushi)

    def test_po_box_is_not_an_address(self):
        layer, records = _load('layer.json'), _load('records.json')
        _add_row(layer, records, '6MInsp-181865-2026', 'HInsp-999002-2024',
                 '11111111-2222-3333-4444-555555555556', Address='P.O. Box 311254',
                 ActualDate='2024-05-17T15:00:00Z', MainAddress='P.O. Box 311254  NEW BRAUNFELSTX 78131')
        saloon = _by_name(run_fetch(layer=layer, records=records)[0])['Aumont Saloon']
        self.assertEqual(len(saloon), 2)
        self.assertEqual({(r['address'], r['city'], r['zip']) for r in saloon},
                         {('301 N Austin St', 'Seguin', '78155')})

    def test_po_box_under_another_licence_joins_the_same_name(self):
        layer, records = _load('layer.json'), _load('records.json')
        _add_row(layer, records, '6MInsp-181865-2026', 'HInsp-999003-2024',
                 '11111111-2222-3333-4444-555555555557', Address='PO BOX 9', LinkNumber='FE999999-01-2024',
                 ActualDate='2024-05-17T15:00:00Z', MainAddress='PO BOX 9  NEW BRAUNFELSTX 78131')
        saloon = _by_name(run_fetch(layer=layer, records=records)[0])['Aumont Saloon']
        self.assertEqual(len(saloon), 2)
        self.assertEqual({(r['address'], r['city']) for r in saloon}, {('301 N Austin St', 'Seguin')})

    def test_po_box_with_no_street_row_ships_nothing(self):
        layer, records = _load('layer.json'), _load('records.json')
        _add_row(layer, records, '6MInsp-181865-2026', 'HInsp-999003-2024',
                 '11111111-2222-3333-4444-555555555557', Address='PO BOX 9', LinkNumber='FE999999-01-2024',
                 DBA='THE OTHER SALOON', ActualDate='2024-05-17T15:00:00Z',
                 MainAddress='PO BOX 9  SEGUINTX 78155')
        names = _by_name(run_fetch(layer=layer, records=records)[0])
        self.assertEqual(len(names['Aumont Saloon']), 1)
        self.assertNotIn('The Other Saloon', names)

    def test_no_actual_date_yet_is_skipped(self):
        layer, records = _load('layer.json'), _load('records.json')
        for v in records.values():
            if v['Result']['InspectionNumber'] == 'HInsp-176750-2026':
                v['Result']['ActualDate'] = None
        names = _by_name(run_fetch(layer=layer, records=records)[0])
        self.assertNotIn('7 Brew Coffee', names)
        self.assertNotIn(dp.SGN_GROUP, dp._GROUP_STATUS)


class TestSeguinWindow(SeguinBase):
    def test_weekly_window_never_starts_later_than_the_reread_margin(self):
        _, calls = run_fetch(since=datetime.now().strftime('%Y-%m-%d'))
        floor = (datetime.now() - timedelta(days=dp.SGN_REREAD_DAYS)).strftime('%Y-%m-%d')
        self.assertIn(f"DATE '{floor}'", calls[0]['params']['where'])
        _, calls = run_fetch(since='2024-01-01')
        self.assertIn("DATE '2024-01-01'", calls[0]['params']['where'])

    def test_test_mode_reads_a_short_window_and_keeps_the_newest(self):
        records, calls = run_fetch(limit=3)
        start = (datetime.now() - timedelta(days=dp.SGN_TEST_WINDOW_DAYS)).strftime('%Y-%m-%d')
        self.assertIn(f"DATE '{start}'", calls[0]['params']['where'])
        self.assertLessEqual(len(records), 3)
        self.assertEqual(len([c for c in calls if c['url'].startswith(dp.SGN_RECORD_API)]), 3)


class TestSeguinFailClosed(SeguinBase):
    def test_short_layer_read_raises(self):
        with self.assertRaises(RuntimeError):
            run_fetch(count=50)

    def test_missing_field_raises(self):
        layer = _load('layer.json')
        del layer['features'][0]['attributes']['InspectionScore']
        with self.assertRaises(RuntimeError):
            run_fetch(layer=layer)

    def test_mostly_unscored_raises(self):
        layer = _load('layer.json')
        for f in layer['features'][:15]:
            f['attributes']['InspectionScore'] = 0
        with self.assertRaises(RuntimeError):
            run_fetch(layer=layer)

    def test_a_record_of_another_inspection_is_unread(self):
        layer, records = _load('layer.json'), _load('records.json')
        for v in records.values():
            if v['Result']['InspectionNumber'] == 'HInsp-176750-2026':
                v['Result']['InspectionNumber'] = 'HInsp-000000-2026'
        names = _by_name(run_fetch(layer=layer, records=records)[0])
        self.assertNotIn('7 Brew Coffee', names)
        self.assertEqual(dp._GROUP_STATUS[dp.SGN_GROUP][0], 'error')

    def test_most_records_unreadable_raises(self):
        with self.assertRaises(RuntimeError):
            run_fetch(records={})

    def test_blocked_records_report_blocked(self):
        layer, records = _load('layer.json'), _load('records.json')
        _add_row(layer, records, '6MInsp-181865-2026', 'HInsp-999004-2026',
                 '11111111-2222-3333-4444-555555555558')
        del records['11111111-2222-3333-4444-555555555558']

        def fake_record(guid):
            if guid == '11111111-2222-3333-4444-555555555558':
                return None, 'HTTP 403 (blocked)'
            return records[guid]['Result'], ''
        with mock.patch.object(dp, '_sgn_record', side_effect=fake_record):
            records_out, _ = run_fetch(layer=layer, records=records)
        self.assertEqual(len(records_out), 16)
        self.assertEqual(dp._GROUP_STATUS[dp.SGN_GROUP][0], 'blocked')

    def test_deadline_skips(self):
        dp._FETCH_DEADLINE = 0
        records, calls = run_fetch()
        self.assertEqual(records, [])
        self.assertEqual(calls, [])
        self.assertEqual(dp._GROUP_STATUS[dp.SGN_GROUP][0], 'skipped')


if __name__ == '__main__':
    unittest.main()
