"""Tests for the Rockwall, TX fetcher (the city's inspection map layer: one
row per active food permit with two letter-grade slots a year). No network:
requests.get is mocked with 34 rows picked verbatim from the whole-layer
capture of 2026-12-12 (tests/fixtures/rockwall/layer.json; the live layer
held 200) and the city's web map item reduced to its operational layers
(webmap.json). The rows cover both D grades, the permit listed three times
(5013 Coffee), the travel centre's '(TA)' names, legal suffixes, a food
trailer, a vending canteen, two permits of one drive-in at one address and
names with stray spaces in brackets."""
import json
import logging
import os
import sys
import unittest
from datetime import datetime, timedelta
from unittest import mock

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
import dinescores_pipeline as dp  # noqa: E402

FIXTURES = os.path.join(os.path.dirname(os.path.abspath(__file__)), 'fixtures', 'rockwall')


def _load(name):
    with open(os.path.join(FIXTURES, name)) as fh:
        return json.load(fh)


class _Resp:
    def __init__(self, payload, status=200):
        self._payload = payload
        self.status_code = status
        self.headers = {'content-type': 'application/json'}
        self.text = json.dumps(payload)
        self.content = self.text.encode()

    def json(self):
        return self._payload

    def raise_for_status(self):
        if self.status_code >= 400:
            raise dp.requests.HTTPError(f'HTTP {self.status_code}')


def run_fetch(since=None, limit=None, layer=None, webmap=None, count=None, min_rows=10):
    layer = layer if layer is not None else _load('layer.json')
    webmap = webmap if webmap is not None else _load('webmap.json')
    calls = []

    def fake_get(url, params=None, headers=None, timeout=None, **kw):
        params = dict(params or {})
        calls.append({'url': url, 'params': params})
        if '/sharing/rest/content/items/' in url:
            if isinstance(webmap, Exception):
                raise webmap
            return _Resp(webmap)
        if params.get('returnCountOnly'):
            return _Resp({'count': len(layer['features']) if count is None else count})
        if int(params.get('resultOffset', 0)):
            return _Resp({'features': []})
        return _Resp(layer)

    with mock.patch.object(dp.requests, 'get', side_effect=fake_get), \
            mock.patch.object(dp.time, 'sleep'), mock.patch.object(dp, 'RKW_MIN_ROWS', min_rows):
        records = dp.fetch_rockwall(since_date=since, limit=limit)
    return records, calls


def _by_name(records):
    out = {}
    for r in records:
        out.setdefault(r['name'], []).append(r)
    return out


class RockwallBase(unittest.TestCase):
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


class FetchTest(RockwallBase):
    @classmethod
    def setUpClass(cls):
        level = dp.log.level
        dp.log.setLevel(logging.CRITICAL)
        try:
            cls.records, cls.calls = run_fetch()
        finally:
            dp.log.setLevel(level)
        cls.by_name = _by_name(cls.records)

    def test_every_slot_ships_once(self):
        self.assertEqual(len(self.records), 274)
        letters = {}
        for r in self.records:
            letters[r['results']] = letters.get(r['results'], 0) + 1
        self.assertEqual(letters, {'Grade A': 150, 'Grade B': 98, 'Grade C': 24, 'Grade D': 2})
        self.assertEqual(len({r['source_id'] for r in self.records}), len(self.records))

    def test_letter_is_the_middle_of_its_band(self):
        for r in self.records:
            letter = r['results'][-1]
            self.assertEqual(r['risk_score'], dp.RKW_LETTER_SCORE[letter])
            self.assertIsNone(r['original_score'])
        self.assertEqual(dp.RKW_LETTER_SCORE, {'A': 95, 'B': 85, 'C': 75, 'D': 65})

    def test_a_d_grade_ships_below_seventy(self):
        edo = self.by_name['Edo Japan - Sushi Bar, Kitchen, Hibachi']
        latest = edo[-1]
        self.assertEqual(latest['inspection_date'], '2025-08-07')
        self.assertEqual(latest['results'], 'Grade D')
        self.assertEqual(latest['risk_score'], 65)
        tio = {r['inspection_date']: r['results'] for r in self.by_name['La Cocina Del Tio Mon']}
        self.assertEqual(tio['2024-04-22'], 'Grade D')

    def test_record_shape(self):
        taco = self.by_name['Taco Casa']
        self.assertEqual([r['inspection_date'] for r in taco][:2], ['2020-09-11', '2021-03-22'])
        r = taco[-1]
        self.assertEqual(r['inspection_date'], '2026-09-28')
        self.assertEqual((r['address'], r['city'], r['state'], r['zip'], r['metro']),
                         ('2008 S Goliad St', 'Rockwall', 'TX', '', 'DFW'))
        self.assertEqual(r['inspection_type'], 'Routine')
        self.assertEqual(r['source'], 'City of Rockwall Health Services')
        self.assertEqual(r['source_id'], 'rkw_FSI-00564_20260928')
        self.assertEqual(r['violations'], [])
        self.assertAlmostEqual(r['latitude'], 32.9107, places=3)
        self.assertAlmostEqual(r['longitude'], -96.4516, places=3)

    def test_official_record_is_the_report_pdf(self):
        r = self.by_name['Taco Casa'][-1]
        self.assertEqual(r['source_url'], 'https://www.rockwall.com/pz/GIS/RestaurantInspections/'
                                          '1242586_Routine%20Food%20Service%20Inspection_Taco%20Casa.pdf')
        for rec in self.records:
            self.assertTrue(rec['source_url'].startswith('https://www.rockwall.com/pz/GIS/'), rec['source_url'])
            self.assertNotIn(' ', rec['source_url'])
            self.assertNotIn('#', rec['source_url'])

    def test_no_report_is_downloaded(self):
        self.assertFalse([c for c in self.calls if 'rockwall.com/pz/' in c['url']])
        self.assertEqual(sum(1 for c in self.calls if '/sharing/rest/' in c['url']), 1)

    def test_duplicate_rows_ship_once(self):
        coffee = self.by_name['5013 Coffee']
        self.assertEqual(len(coffee), 1)
        self.assertEqual(coffee[0]['inspection_date'], '2024-12-20')

    def test_names(self):
        names = set(self.by_name)
        for expected in ('Burger King (TA)', 'Pizza Hut (TA)', 'To Go Items (TA)', 'Cotton Patch Cafe',
                         'Culpepper Restaurant', 'Cec Entertainment', 'Deviled Egg Co.',
                         'Sonic Drive-In (Horizon)', 'Sonic #6072 (Hwy 276)',
                         'Starbucks Coffee #68623 (S.Goliad)', "McDonald's", 'Cinemark 14 Rockwall',
                         'Wells Cattle Co. Restaurant & Market'):
            self.assertIn(expected, names)

    def test_trailers_and_canteens_stay_out(self):
        names = ' '.join(self.by_name).lower()
        self.assertNotIn('trailer', names)
        self.assertNotIn('canteen', names)

    def test_two_permits_at_one_address_are_one_place(self):
        sonic = self.by_name['Sonic Drive In']
        self.assertEqual({r['address'] for r in sonic}, {'1001 S Goliad St'})
        self.assertEqual({r['source_id'].split('_')[1] for r in sonic}, {'FSI-00599', 'FSI-00192'})
        ids = {dp.make_restaurant_id(r['name'], r['address'], r['city']) for r in sonic}
        self.assertEqual(len(ids), 1)

    def test_layer_named_by_the_web_map(self):
        self.assertTrue(any(c['url'].startswith(dp.RKW_LAYER) and c['url'].endswith('/query')
                            for c in self.calls))


class WindowTest(RockwallBase):
    def test_weekly_window_rereads_sixty_days(self):
        since = (datetime.now() - timedelta(days=3)).strftime('%Y-%m-%d')
        records, _ = run_fetch(since=since)
        floor = (datetime.now() - timedelta(days=dp.RKW_REREAD_DAYS + 1)).strftime('%Y-%m-%d')
        self.assertTrue(all(r['inspection_date'] >= floor for r in records))

    def test_history_window(self):
        records, _ = run_fetch(since='2026-07-01')
        self.assertTrue(records)
        self.assertTrue(all(r['inspection_date'] >= '2026-07-01' for r in records))
        self.assertEqual(len(records), sum(1 for r in run_fetch()[0] if r['inspection_date'] >= '2026-07-01'))

    def test_limit_keeps_the_newest(self):
        records, _ = run_fetch(since='2020-01-01', limit=5)
        self.assertEqual(len(records), 5)
        self.assertEqual(records[-1]['inspection_date'], '2026-10-16')

    def test_unreadable_web_map_falls_back_to_the_known_layer(self):
        records, calls = run_fetch(webmap=dp.requests.ConnectionError('down'))
        self.assertEqual(len(records), 274)
        self.assertTrue(any(c['url'] == dp.RKW_LAYER + '/query' for c in calls))

    def test_web_map_naming_another_layer_is_followed(self):
        other = 'https://gis.example.org/arcgis/rest/services/FoodInspections/FeatureServer/0'
        webmap = {'operationalLayers': [{'title': 'Rockwall Restaurants', 'url': other}]}
        _, calls = run_fetch(webmap=webmap)
        self.assertTrue(any(c['url'] == other + '/query' for c in calls))


class FailureTest(RockwallBase):
    def test_partial_layer_raises(self):
        with self.assertRaisesRegex(RuntimeError, 'partial layer'):
            run_fetch(count=500)

    def test_small_layer_raises(self):
        with self.assertRaisesRegex(RuntimeError, 'under'):
            run_fetch(min_rows=100)

    def test_unknown_letter_raises(self):
        layer = _load('layer.json')
        layer['features'][0]['attributes']['Inspection1_2026'] = 'F — 2026-02-02'
        with self.assertRaisesRegex(RuntimeError, "letter 'F'"):
            run_fetch(layer=layer)

    def test_unreadable_slots_raise_past_the_limit(self):
        layer = _load('layer.json')
        for f in layer['features'][:dp.RKW_UNREAD_MAX + 1]:
            f['attributes']['Inspection1_2026'] = 'A on 2/2/2026'
        with self.assertRaisesRegex(RuntimeError, 'do not read'):
            run_fetch(layer=layer)

    def test_a_few_unreadable_slots_are_skipped(self):
        layer = _load('layer.json')
        layer['features'][2]['attributes']['Inspection1_2026'] = 'A on 4/27/2026'
        records, _ = run_fetch(layer=layer)
        self.assertEqual(len(records), 273)

    def test_missing_fields_raise(self):
        layer = _load('layer.json')
        del layer['features'][0]['attributes']['RestaurantName']
        with self.assertRaisesRegex(RuntimeError, 'layer changed'):
            run_fetch(layer=layer)

    def test_future_date_is_not_shipped(self):
        layer = _load('layer.json')
        layer['features'][2]['attributes']['Inspection1_2040'] = 'A — 2040-01-01'
        records, _ = run_fetch(layer=layer)
        self.assertEqual(len(records), 274)


class WiringTest(unittest.TestCase):
    def test_dispatch_and_schedule(self):
        src = open(os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))),
                                'dinescores_pipeline.py')).read()
        self.assertIn("(('rockwall',), RKW_GROUP, fetch_rockwall)", src)
        wf = open(os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))),
                               '.github', 'workflows', 'refresh-data.yml')).read()
        self.assertRegex(wf, r'SUNDAY=.*\brockwall\b')


if __name__ == '__main__':
    unittest.main()
