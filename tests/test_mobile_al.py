"""Tests for the Mobile County, AL fetcher (the Health Department's score
map layer: one row per permit, up to four 'M/D/YYYY: Score NN' cells). No
network: requests.get is mocked with 55 rows picked verbatim from the
whole-layer capture of 2026-12-12 (tests/fixtures/mobile_al/layer.json):
permits re-typed under another spelling or store number at one address, a
warehouse club's three counters, grocers' deli and bakery permits, a hotel's
restaurant and a hotel's own kitchen, the stadium's stands, a hospital and a
child care kitchen, a veterans' post, a lodge, a camp, a liquor store, a
school's culinary classroom, rows the geocoder did not match (one with the
county's ZIP, two without), a row holding two scores of one day, a row whose
only score is 0, permits last inspected years ago and names typed
'<name>, The'."""
import copy
import json
import logging
import os
import sys
import time
import unittest
from unittest import mock

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
import dinescores_pipeline as dp  # noqa: E402

FIXTURE = os.path.join(os.path.dirname(os.path.abspath(__file__)), 'fixtures', 'mobile_al', 'layer.json')


def _layer():
    with open(FIXTURE, encoding='utf-8') as fh:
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


def run_fetch(since='2025-01-01', limit=None, until=None, layer=None, count=None, min_rows=10, **patches):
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
            mock.patch.object(dp.time, 'sleep'), mock.patch.object(dp, 'MOB_MIN_ROWS', min_rows):
        for name, value in patches.items():
            setattr(dp, name, value)
        records = dp.fetch_mobile_al(since_date=since, limit=limit, until_date=until)
    return records, calls


def _by_name(records):
    out = {}
    for r in records:
        out.setdefault(r['name'], []).append(r)
    return out


class MobileBase(unittest.TestCase):
    def setUp(self):
        self._saved = (dict(dp._GROUP_NOTES), dict(dp._GROUP_STATUS), dp._FETCH_DEADLINE, dp.log.level,
                       dp.MOB_UNREAD_MAX)
        dp._GROUP_NOTES.clear()
        dp._GROUP_STATUS.clear()
        dp._FETCH_DEADLINE = None
        dp.log.setLevel(logging.CRITICAL)

    def tearDown(self):
        dp._GROUP_NOTES.clear(); dp._GROUP_NOTES.update(self._saved[0])
        dp._GROUP_STATUS.clear(); dp._GROUP_STATUS.update(self._saved[1])
        dp._FETCH_DEADLINE = self._saved[2]
        dp.log.setLevel(self._saved[3])
        dp.MOB_UNREAD_MAX = self._saved[4]


class TestMobileRecords(MobileBase):
    def test_full_read_ships_every_visit_since_2025(self):
        records, calls = run_fetch()
        self.assertEqual(len(records), 41)
        self.assertEqual(len({(r['name'], r['address'], r['city']) for r in records}), 27)
        self.assertEqual(calls[0]['params'].get('returnCountOnly'), 'true')
        self.assertEqual(calls[1]['params']['outSR'], '4326')
        self.assertEqual(calls[1]['params']['orderByFields'], 'ObjectID')
        self.assertIn('Inspections_Geocoded/FeatureServer/0/query', calls[1]['url'])
        self.assertEqual(records, sorted(records, key=lambda r: (
            r['inspection_date'], r['risk_score'], r['name'], r['inspection_type'])))
        self.assertTrue(all(r['inspection_date'] >= '2025-01-01' for r in records))

    def test_record_shape(self):
        r = run_fetch()[0][-1]
        self.assertEqual(r['name'], 'Extramile')
        self.assertEqual(r['inspection_date'], '2026-11-25')
        self.assertEqual((r['original_score'], r['risk_score']), (96, 96))
        self.assertEqual(r['address'], '8362 I-10 Service Road')
        self.assertEqual((r['city'], r['state'], r['zip']), ('Irvington', 'AL', '36544'))
        self.assertAlmostEqual(r['latitude'], 30.5412, places=3)
        self.assertAlmostEqual(r['longitude'], -88.2435, places=3)
        self.assertEqual(r['source'], 'Mobile County Health Department')
        self.assertEqual(r['results'], 'Score 96')
        self.assertEqual(r['inspection_type'], 'Inspection')
        self.assertEqual(r['violations'], [])
        self.assertEqual((r['priority_violations'], r['priority_foundation_violations'],
                          r['core_violations'], r['total_violations']), (0, 0, 0, 0))
        self.assertEqual(r['metro'], '')
        self.assertNotIn('facility_kind', r)
        rid = dp.make_restaurant_id('Extramile', '8362 I-10 Service Road', 'Irvington')
        self.assertEqual(r['source_id'], f'mob_{rid}_20261125')
        self.assertTrue(r['source_url'].startswith(dp.MOB_LAYER + '/query?where='))
        self.assertIn('USER_EstablishmentName+%3D+%27Extramile%27', r['source_url'])
        self.assertIn('USER_EstablishmentStreetAddress+%3D+%278362+I-10+Service+Road%27', r['source_url'])
        self.assertTrue(r['source_url'].endswith('f=html'))

    def test_old_permits_and_the_zero_score_row_do_not_ship(self):
        names = _by_name(run_fetch()[0])
        for gone in ('Ancient Mariner, The', 'The Ancient Mariner', 'ARAMARK - Regions Bank',
                     'Bacon & Butter Café'):
            self.assertNotIn(gone, names)
        logans = names["Logan's Roadhouse #405"]
        self.assertEqual([(r['inspection_date'], r['risk_score']) for r in logans],
                         [('2025-05-06', 86), ('2025-11-25', 90)])      # its 2019 cell is before the floor

    def test_low_scores_ship_as_published(self):
        names = _by_name(run_fetch()[0])
        self.assertEqual(names['A1-Stop'][0]['risk_score'], 79)
        self.assertEqual(sorted(r['risk_score'] for r in names["Checker's #6296"]), [65, 93])

    def test_article_moves_to_the_front(self):
        names = _by_name(run_fetch()[0])
        self.assertIn('The Barn', names)
        self.assertEqual(names['The Barn'][0]['address'], '5751 1/2 Highway 45')
        self.assertIn("USER_EstablishmentName+%3D+%27Barn+The%27", names['The Barn'][0]['source_url'])
        self.assertEqual(dp._mob_name('Ancient Mariner, The'), ('The Ancient Mariner', ''))
        self.assertEqual(dp._mob_name('The Learning Tree'), ('The Learning Tree', ''))

    def test_two_scores_of_one_day_keep_the_lowest(self):
        monroes = _by_name(run_fetch()[0])["Monroe's"]
        self.assertEqual([(r['inspection_date'], r['risk_score']) for r in monroes], [('2026-10-27', 95)])


class TestMobileFolds(MobileBase):
    def test_respelled_permits_at_one_address_are_one_place(self):
        names = _by_name(run_fetch()[0])
        self.assertNotIn('Checkers #6296', names)
        self.assertEqual(len({r['source_id'][:-9] for r in names["Checker's #6296"]}), 1)
        # a new store number at the same address
        self.assertNotIn('Taco Bell #42818', names)
        self.assertEqual([(r['inspection_date'], r['risk_score']) for r in names['Taco Bell #23756']],
                         [('2025-06-10', 95), ('2026-09-03', 96)])
        # the row typed with the newer number links its own row of the layer
        self.assertIn('Taco+Bell+%2342818', names['Taco Bell #23756'][1]['source_url'])
        # three spellings; the 2023 one was not inspected since the floor
        self.assertEqual([(r['inspection_date'], r['risk_score']) for r in names["McDonad's #000006"]],
                         [('2025-12-11', 97), ('2026-08-28', 97)])
        self.assertNotIn("McDonald's #6", names)
        # a direction typed on one row only, a suite on one row only
        self.assertEqual(len(names['Subway #23099']), 2)
        self.assertEqual({r['address'] for r in names['Subway #23099']}, {'13280 North Wintzell Avenue'})
        self.assertEqual(len(names['Potato Head']), 2)
        self.assertNotIn('Potatoe Head', names)

    def test_a_longer_name_at_the_same_address_folds_into_the_shorter(self):
        names = _by_name(run_fetch()[0])
        self.assertEqual([(r['inspection_date'], r['risk_score']) for r in names['Chick-fil-A']],
                         [('2025-07-22', 95), ('2026-02-03', 94), ('2026-06-17', 97)])
        self.assertEqual({r['address'] for r in names['Chick-fil-A']}, {'12 North Royal Street'})
        # the same chain at two other addresses stays two other places
        self.assertEqual(sorted(r['address'] for r in names['Chick-Fil-A']),
                         ['350 Campus Drive', '4707 Airport Boulevard'])

    def test_a_counter_run_by_another_brand_stays_its_own_place(self):
        names = _by_name(run_fetch()[0])
        self.assertEqual(names['AFC Sushi @ Publix #1604'][0]['address'], '100 N Florida Street')
        self.assertEqual(names['Publix #1604'][0]['inspection_type'], 'Inspection (Deli)')
        self.assertNotEqual(names['AFC Sushi @ Publix #1604'][0]['source_id'][:-9],
                            names['Publix #1604'][0]['source_id'][:-9])

    def test_place_key_and_name_rules(self):
        key = dp._mob_place_key
        self.assertEqual(key('13280 North Wintzell Avenue'), key('13280 Wintzell Avenue'))
        self.assertEqual(key('2291 St. Stephens Road'), key('2291 Saint Stephens Road'))
        self.assertEqual(key('5392 Highway 90 West'), key('5392 US Hwy 90 W'))
        self.assertNotEqual(key('5392 Highway 90 West'), key('5392 Highway 98 West'))
        self.assertEqual(key('1450 Tingle Circle West'), key('1450 Tingle Drive West'))
        self.assertIsNone(key('Bel Air Mall'))
        same = dp._mob_same_place
        self.assertTrue(same("Checker's #6296", 'Checkers #6296'))
        self.assertTrue(same("Chili's Grill & Bar", "Chili's Grille & Bar"))
        self.assertTrue(same("Arby's", "Arby's #1865"))
        self.assertFalse(same('Publix #1604', 'AFC Sushi @ Publix #1604'))
        self.assertFalse(same('Catalina Bayou Ice Cream', 'Catalina Bayou Restaurant'))
        self.assertFalse(same('Subway', 'Sub'))


class TestMobileDepartments(MobileBase):
    def test_a_stores_counters_are_reports_of_the_store(self):
        costco = _by_name(run_fetch()[0])['Costco Wholesale #1192']
        self.assertEqual([(r['inspection_type'], r['risk_score']) for r in costco],
                         [('Inspection (Deli Dish)', 95), ('Inspection (Food Court)', 97),
                          ('Inspection (Demo Kitchen)', 98)])
        self.assertEqual({r['inspection_date'] for r in costco}, {'2026-07-31'})
        self.assertEqual(len({r['source_id'] for r in costco}), 1)          # told apart by the type
        self.assertEqual({r['address'] for r in costco}, {'1450 Tingle Circle West'})
        # D1 keys a made-up place-and-day key by its inspection type too
        rid = dp.make_restaurant_id('Costco Wholesale #1192', '1450 Tingle Circle West', 'Mobile')
        self.assertEqual(costco[0]['source_id'], f'mob_{rid}_20260731')
        identities = [dp._d1_report_identity(rid, r) for r in costco]
        self.assertEqual(len({i[0] for i in identities}), 3)
        self.assertTrue(all(i[2] for i in identities))

    def test_department_cuts(self):
        cut = dp._mob_name
        self.assertEqual(cut('Costco Wholesale (Deli Dish) #1192'), ('Costco Wholesale #1192', 'Deli Dish'))
        self.assertEqual(cut('Rouses Market #52 Deli/Bakery'), ('Rouses Market #52', 'Deli/Bakery'))
        self.assertEqual(cut('Wal-Mart #5740-Deli/Bakery'), ('Wal-Mart #5740', 'Deli/Bakery'))
        self.assertEqual(cut('Publix #1604 - Deli'), ('Publix #1604', 'Deli'))
        self.assertEqual(cut('Corner Market#6049-Deli'), ('Corner Market #6049', 'Deli'))
        self.assertEqual(cut('Battle House/ Main Kitchen'), ('Battle House', 'Main Kitchen'))
        self.assertEqual(cut('University of Mobile-Coffee Shop'), ('University of Mobile', 'Coffee Shop'))
        self.assertEqual(cut('University of Mobile -Grill'), ('University of Mobile', 'Grill'))
        # not departments: a restaurant's own words, a brand's counter, a neighbourhood
        for name in ('American Grill-Hilton Garden Inn', "Stevie's Kitchen/USS Alabama Galley",
                     'PHO-MO Asian Kitchen & Grill', 'Rock N Roll Sushi-Midtown', 'American Deli',
                     "Love's Travel Stop #846/Bojangles", 'Lighthouse Café/Catering'):
            self.assertEqual(cut(name), (name, ''))

    def test_departments_in_the_fixture(self):
        names = _by_name(run_fetch()[0])
        self.assertEqual(names['Rouses Market #52'][0]['inspection_type'], 'Inspection (Deli/Bakery)')
        self.assertEqual(names['Wal-Mart #5744'][0]['inspection_type'], 'Inspection (Deli/Bakery)')
        house = names['Battle House Trellis Room']
        self.assertEqual([(r['inspection_date'], r['inspection_type']) for r in house],
                         [('2025-08-21', 'Inspection'), ('2025-09-23', 'Inspection (Main Kitchen)')])
        campus = names['University of Mobile']
        self.assertEqual([(r['inspection_type'], r['risk_score']) for r in campus],
                         [('Inspection', 97), ('Inspection (Coffee Shop)', 98), ('Inspection (Grill)', 98),
                          ('Inspection (Deli)', 99)])
        self.assertEqual({r['city'] for r in campus}, {'Eight Mile'})
        self.assertNotIn('facility_kind', campus[0])                  # a university is not a school kitchen


class TestMobileScope(MobileBase):
    def test_kinds(self):
        names = _by_name(run_fetch()[0])
        self.assertEqual(names['Springhill Memorial Hospital'][0]['facility_kind'], 'hospital')
        self.assertEqual(names['The Learning Tree'][0]['facility_kind'], 'childcare')

    def test_left_out_by_name_or_address(self):
        names = _by_name(run_fetch()[0])
        for gone in ('Aramark Northeast Concourse A', 'DJC Concessions', 'Mobile County Aquatics Center Concession',
                     'American Legion Post #76', 'Gulf City Lodge', 'Camp Whispering Pines',
                     'Drury Plaza Hotel Mobile', "Sandie's Beer Wine & Spirits",
                     'Murphy High School Culinary Kitchen', 'Murphy High School'):
            self.assertNotIn(gone, names)
        for kept in ('Dew Drop Inn', 'American Grill-Hilton Garden Inn', "Boar Hog's Barbeque & Catering",
                     'BGH Café', 'Extramile'):
            self.assertIn(kept, names)

    def test_ships_rules(self):
        ships = dp._mob_ships
        self.assertEqual(ships('Dew Drop Inn', 'Dew Drop Inn'), (True, '', ''))
        self.assertEqual(ships('Hop Inn Food Mart', 'Hop Inn Food Mart'), (True, '', ''))
        self.assertTrue(ships("Church's Chicken #1045", "Church's Chicken #1045")[0])
        self.assertTrue(ships('Country Club of Mobile-Main Clubhouse', 'Country Club of Mobile-Main Clubhouse')[0])
        self.assertTrue(ships('Speedway #1881', 'Speedway #1881')[0])
        self.assertFalse(ships('Hampton Inn & Suites', 'Hampton Inn & Suites-Kitchen')[0])
        self.assertFalse(ships('Chris & Co Catering', 'Chris & Co Catering')[0])
        self.assertFalse(ships("Mobile Int'l Speedway-Pits", "Mobile Int'l Speedway-Pits")[0])
        self.assertFalse(ships('Stanky Field 1st Base', 'Stanky Field 1st Base')[0])
        self.assertTrue(ships("Fields' Grill", "Fields' Grill")[0])
        # every permit at the stadium's address is a game-day stand
        self.assertFalse(ships("Sonny's BBQ", "Sonny's BBQ", '500 Stadium Drive')[0])
        self.assertTrue(ships("Sonny's BBQ", "Sonny's BBQ", '5300 Stadium Boulevard')[0])
        self.assertEqual(ships('Mobile Infirmary Medical Center #10550', 'Mobile Infirmary Medical Center #10550')[2],
                         'hospital')

    def test_town_comes_from_the_zip(self):
        names = _by_name(run_fetch()[0])
        self.assertEqual((names['BGH Café'][0]['city'], names['BGH Café'][0]['zip']), ('Dauphin Island', '36528'))
        self.assertEqual(names['Rouses Market #52'][0]['city'], 'Saraland')
        self.assertEqual(names['Wal-Mart #5744'][0]['city'], 'Theodore')
        self.assertEqual(names['Subway #23099'][0]['city'], 'Bayou La Batre')
        # the row's own ZIP wins over the geocoder's (36603 typed, 36604 matched)
        self.assertEqual(names['Taco Bell #23756'][0]['zip'], '36603')

    def test_unmatched_rows(self):
        names = _by_name(run_fetch()[0])
        thai = names['Charm Thai Kitchen'][0]                         # not geocoded, ZIP typed: no pin
        self.assertEqual((thai['city'], thai['zip'], thai['latitude'], thai['longitude']),
                         ('Mobile', '36693', None, None))
        self.assertNotIn('Bayou Grille', names)                       # ZIP 36504 is not the county's
        self.assertNotIn('Wal-Mart Supercenter #5174', names)         # the chain's head office ZIP
        self.assertNotIn('Wal-Mart Supercenter Deli #5174', names)

    def test_a_pin_outside_the_county_is_dropped(self):
        layer = _layer()
        for f in layer['features']:
            if f['attributes']['USER_EstablishmentName'] == 'Extramile':
                f['geometry'] = {'x': -86.8, 'y': 33.5}
        r = _by_name(run_fetch(layer=layer)[0])['Extramile'][0]
        self.assertEqual((r['latitude'], r['longitude']), (None, None))
        self.assertEqual(r['zip'], '36544')


class TestMobileWindow(MobileBase):
    def test_since_date(self):
        records, _ = run_fetch(since='2026-09-01')
        self.assertEqual(len(records), 7)
        self.assertEqual(min(r['inspection_date'] for r in records), '2026-09-03')
        # the place keeps the id of its whole history, whatever the window
        full = {r['source_id']: r for r in run_fetch()[0]}
        for r in records:
            self.assertEqual(full[r['source_id']]['name'], r['name'])

    def test_a_recent_since_date_still_rereads(self):
        fresh = time.strftime('%Y-%m-%d')
        with mock.patch.object(dp, 'MOB_REREAD_DAYS', 36500):
            records, _ = run_fetch(since=fresh)
        self.assertEqual(len(records), 41)                            # never before MOB_HISTORY_START

    def test_until_date(self):
        records, _ = run_fetch(until='2025-12-31')
        self.assertEqual(max(r['inspection_date'] for r in records), '2025-12-11')
        self.assertEqual(len(records), 20)
        self.assertEqual(dp._GROUP_NOTES, {})

    def test_nothing_before_the_floor(self):
        records, _ = run_fetch(since='2000-01-01')
        self.assertEqual(len(records), 41)

    def test_limit_keeps_the_newest(self):
        records, _ = run_fetch(limit=5)
        self.assertEqual(len(records), 5)
        self.assertEqual(records[-1]['name'], 'Extramile')
        self.assertEqual(records[0]['inspection_date'], '2026-10-07')


class TestMobileFailsClosed(MobileBase):
    def test_short_read_raises(self):
        with self.assertRaisesRegex(RuntimeError, 'not shipping a partial layer'):
            run_fetch(count=4000)

    def test_small_layer_raises(self):
        with self.assertRaisesRegex(RuntimeError, 'only 55 rows'):
            run_fetch(min_rows=2500)

    def test_arcgis_error_raises(self):
        with self.assertRaisesRegex(RuntimeError, 'layer unreadable'):
            run_fetch(layer={'error': {'code': 400, 'message': 'Invalid query'}}, count=55)

    def test_missing_field_raises(self):
        layer = _layer()
        del layer['features'][3]['attributes']['USER_F1']
        with self.assertRaisesRegex(RuntimeError, 'the layer changed'):
            run_fetch(layer=layer)

    def test_object_ids_must_advance(self):
        layer = _layer()
        layer['features'][5]['attributes']['ObjectID'] = layer['features'][4]['attributes']['ObjectID']
        with self.assertRaisesRegex(RuntimeError, 'layer unreadable'):
            run_fetch(layer=layer)

    def test_a_few_unreadable_cells_are_skipped_and_many_raise(self):
        layer = _layer()
        victims = [f for f in layer['features'] if f['attributes']['USER_EstablishmentName'] in
                   ('Extramile', 'A1-Stop', 'Dew Drop Inn ', 'Dew Drop Inn')]
        for f in victims:
            f['attributes']['USER_F1'] = 'Closed for remodel'
        self.assertGreaterEqual(len(victims), 3)
        records, _ = run_fetch(layer=copy.deepcopy(layer))
        self.assertNotIn('Extramile', _by_name(records))
        self.assertEqual(len(records), 41 - len(victims))
        dp.MOB_UNREAD_MAX = 2
        with self.assertRaisesRegex(RuntimeError, 'do not read'):
            run_fetch(layer=layer)

    def test_deadline_skips_before_reading(self):
        dp._FETCH_DEADLINE = time.time() - 1
        records, calls = run_fetch()
        self.assertEqual(records, [])
        self.assertEqual(calls, [])
        self.assertEqual(dp._GROUP_STATUS[dp.MOB_GROUP][0], 'skipped')

    def test_cells(self):
        visits = dp._mob_visits
        row = {'USER_F1': '4/8/2026: Score 92', 'USER_F2': ' 9/30/2025 : score 90 ', 'USER_F3': None, 'USER_F4': ''}
        self.assertEqual(visits(row), ([('2026-04-08', 92), ('2025-09-30', 90)], 0, 0))
        self.assertEqual(visits({'USER_F1': '5/11/2018: Score 0', 'USER_F2': None, 'USER_F3': None,
                                 'USER_F4': None}), ([], 0, 1))
        self.assertEqual(visits({'USER_F1': '13/45/2026: Score 95', 'USER_F2': 'Score 95', 'USER_F3': None,
                                 'USER_F4': None}), ([], 1, 1))


if __name__ == '__main__':
    unittest.main()
