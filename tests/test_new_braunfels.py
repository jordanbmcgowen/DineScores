"""Tests for the New Braunfels, TX fetcher (the city's restaurant map
layer, one row per permit with its latest inspection). No network:
requests.get is mocked with 39 rows picked verbatim from the whole-layer
capture of 2026-12-11 (tests/fixtures/new_braunfels/layer.json): a permit
not inspected yet, a dated row with no score, the score typo (6), an exact
duplicate row, two rows of one bar permit on one day, a Compliance visit,
a row with no purpose, a school, non-profit permits with and without a
kind, a district's athletics stand and a concession stand, the groceries
that sell packaged food only, a water park's warehouse, a meat counter, a
LOCATION ending in a ZIP and one with a suite before it."""
import json
import logging
import os
import sys
import unittest
from datetime import datetime, timedelta
from unittest import mock

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
import dinescores_pipeline as dp  # noqa: E402

FIXTURE = os.path.join(os.path.dirname(os.path.abspath(__file__)), 'fixtures', 'new_braunfels', 'layer.json')


def _layer():
    with open(FIXTURE) as fh:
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


def run_fetch(since=None, limit=None, layer=None, count=None, min_rows=10):
    layer = layer if layer is not None else _layer()
    calls = []

    def fake_get(url, params=None, headers=None, timeout=None, **kw):
        params = dict(params or {})
        calls.append({'url': url, 'params': params})
        if params.get('returnCountOnly'):
            return _Resp({'count': len(layer['features']) if count is None else count})
        if int(params.get('resultOffset', 0)):
            return _Resp({'features': []})
        return _Resp(layer)

    with mock.patch.object(dp.requests, 'get', side_effect=fake_get), \
            mock.patch.object(dp.time, 'sleep'), mock.patch.object(dp, 'NB_MIN_ROWS', min_rows):
        records = dp.fetch_new_braunfels(since_date=since, limit=limit)
    return records, calls


def _by_name(records):
    out = {}
    for r in records:
        out.setdefault(r['name'], []).append(r)
    return out


class NewBraunfelsBase(unittest.TestCase):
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


class TestNewBraunfelsRecords(NewBraunfelsBase):
    def test_full_read_ships_the_scored_food_rows(self):
        records, calls = run_fetch()
        names = _by_name(records)
        self.assertEqual(len(records), 22)
        self.assertEqual(calls[0]['params'].get('returnCountOnly'), 'true')
        self.assertEqual(calls[1]['params']['outSR'], '4326')
        for name in ('Wingstop 576', 'Mala Chili', 'Naegelins Bakery', 'HEB 074 Meat', 'HEB 074',
                     'NBISD Carl Schurz Elementary', 'New Braunfels Christian Academy Elementary Campus',
                     'Comal County Senior Citizens Foundation', 'Oak Tree Assisted Living'):
            self.assertIn(name, names)
        self.assertEqual(records, sorted(records, key=lambda r: (r['inspection_date'], r['risk_score'],
                                                                 r['source_id'])))

    def test_record_shape(self):
        r = _by_name(run_fetch()[0])['Wingstop 576'][0]
        self.assertEqual(r['inspection_date'], '2026-10-29')
        self.assertEqual((r['original_score'], r['risk_score']), (92, 92))
        self.assertEqual(r['address'], '606 S WALNUT AVE suite 130')
        self.assertEqual((r['city'], r['state'], r['zip']), ('New Braunfels', 'TX', ''))
        self.assertAlmostEqual(r['latitude'], 29.6888, places=3)
        self.assertAlmostEqual(r['longitude'], -98.1277, places=3)
        self.assertEqual(r['source_id'], 'nbf_RES2020-0006_20261029')
        self.assertEqual(r['source'], 'City of New Braunfels Health & Food Safety')
        self.assertEqual(r['results'], 'Score 92 (Passed)')
        self.assertEqual(r['inspection_type'], 'Routine')
        self.assertEqual(r['violations'], [])
        self.assertIn("CASE_NUMBER%3D%27RES2020-0006%27", r['source_url'])
        self.assertEqual(r['metro'], '')
        self.assertNotIn('facility_kind', r)

    def test_location_zip_and_suite(self):
        names = _by_name(run_fetch()[0])
        bill = names['Bill Miller Bar B Q 78'][0]
        self.assertEqual((bill['address'], bill['zip']), ('3209 IH 35 S', '78132'))
        torchys = names['Torchys Tacos'][0]
        self.assertEqual((torchys['address'], torchys['zip']), ('229 FM 306, Ste 101', '78130'))

    def test_unscored_untimed_and_typo_rows_skipped(self):
        names = _by_name(run_fetch()[0])
        self.assertNotIn('Stelzenhaus', names)                       # no date, no score
        self.assertNotIn('7 ELEVEN CONVENIENCE STORE 40565A', names)
        self.assertNotIn('7 Eleven Convenience Store 40565A', names)
        self.assertNotIn('Guadalajara Meat Market Deli', names)      # score 6
        self.assertEqual(len(names['Torchys Tacos']), 1)             # its dated unscored row skipped

    def test_exact_duplicate_ships_once(self):
        self.assertEqual(len(_by_name(run_fetch()[0])['Pit Stop Food Mart 8']), 1)

    def test_two_rows_of_one_case_and_day_ship_worst_first(self):
        palapas = [r for r in run_fetch()[0] if r['source_id'].startswith('nbf_TAV2020-0597_20250123')]
        by_id = {r['source_id']: r['risk_score'] for r in palapas}
        self.assertEqual(by_id, {'nbf_TAV2020-0597_20250123': 93, 'nbf_TAV2020-0597_20250123_2': 100})

    def test_purposes(self):
        names = _by_name(run_fetch()[0])
        self.assertEqual(names['NB Longhorn Cafe'][0]['inspection_type'], 'Compliance (follow-up)')
        types = {r['risk_score']: r['inspection_type'] for r in names['Longhorn Steakhouse 5384']}
        self.assertEqual(types, {100: '', 97: 'Routine'})

    def test_kinds(self):
        names = _by_name(run_fetch()[0])
        self.assertEqual(names['NBISD Carl Schurz Elementary'][0]['facility_kind'], 'school')
        academy = names['New Braunfels Christian Academy Elementary Campus'][0]
        self.assertEqual(academy['facility_kind'], 'school')
        self.assertEqual(names['Comal County Senior Citizens Foundation'][0]['facility_kind'], 'senior')
        self.assertEqual(dp.record_facility_kind(names['Oak Tree Assisted Living'][0]), 'care')

    def test_scope_exclusions(self):
        names = _by_name(run_fetch()[0])
        for name in ('Tree of Life Church', 'Comal County Sheriffs Posse',       # non-profit, no kind
                     'NBISD Athletics Baseball', 'NB Christian Academy Sports Field Concession Stand',
                     'Dollar General 9904', 'CVS Pharmacy 7207', 'Specs Liqour 111',
                     'Avenue C Market at Comal County Jail', "Farmer's Fridge TaskUS",
                     'Canteen @ Continental', 'InReach – CGT', 'Schlitterbahn Warehouse'):
            self.assertNotIn(name, names, name)

    def test_window_floor_and_test_mode(self):
        recent = (datetime.now() - timedelta(days=dp.NB_REREAD_DAYS)).strftime('%Y-%m-%d')
        records, _ = run_fetch(since='2099-01-01')
        self.assertTrue(records)
        self.assertTrue(all(r['inspection_date'] >= recent for r in records))
        old, _ = run_fetch(since='2025-01-01')
        self.assertTrue(all(r['inspection_date'] >= '2025-01-01' for r in old))
        self.assertIn('Tejas Bar', _by_name(old))
        self.assertEqual(len([r for r in old if r['name'] == 'Tejas Bar']), 1)   # 2024-01-12 is before
        few, _ = run_fetch(limit=2)
        self.assertLessEqual(len(few), 2)


class TestNewBraunfelsFailClosed(NewBraunfelsBase):
    def test_short_read_raises(self):
        with self.assertRaises(RuntimeError):
            run_fetch(count=100)

    def test_small_layer_raises(self):
        with self.assertRaises(RuntimeError):
            run_fetch(min_rows=500)

    def test_missing_field_raises(self):
        layer = _layer()
        del layer['features'][0]['attributes']['Inspection_Score']
        with self.assertRaises(RuntimeError):
            run_fetch(layer=layer)

    def test_mostly_unscored_raises(self):
        layer = _layer()
        for f in layer['features']:
            f['attributes']['Inspection_Score'] = None
        with self.assertRaises(RuntimeError):
            run_fetch(layer=layer)

    def test_new_type_ships_nothing(self):
        layer = _layer()
        for f in layer['features']:
            if f['attributes']['BUS_NAME'] == 'Wingstop 576':
                f['attributes']['FoodEstType'] = 'Mobile Unit'
        self.assertNotIn('Wingstop 576', _by_name(run_fetch(layer=layer)[0]))

    def test_deadline_skips(self):
        dp._FETCH_DEADLINE = 1.0
        records, calls = run_fetch()
        self.assertEqual(records, [])
        self.assertEqual(calls, [])
        self.assertEqual(dp._GROUP_STATUS[dp.NB_GROUP][0], 'skipped')


if __name__ == '__main__':
    unittest.main()
