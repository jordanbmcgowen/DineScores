"""Storefront pins: restaurants sharing one geocoded point move to the
OpenStreetMap place bearing their name (scripts/storefront_pins.py). No network."""
import json
import os
import sys
import tempfile
import unittest

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, os.path.join(HERE, '..', 'scripts'))
sys.path.insert(0, os.path.join(HERE, '..'))

import storefront_pins as sp          # noqa: E402
import dinescores_pipeline as dp      # noqa: E402

# Preston Royal Center, Dallas: the shared point every 6025 Royal Ln suite
# geocoded to (2026-12-04) and a few of the OpenStreetMap shops around it.
STACK = (32.894964, -96.803182)
POIS = [
    {'name': 'Anchor Sushi Bar', 'lat': 32.895127, 'lng': -96.802132, 'housenumber': ''},
    {'name': 'Eatzi’s', 'lat': 32.895837, 'lng': -96.802282, 'housenumber': ''},
    {'name': "JD's Chippery", 'lat': 32.896396, 'lng': -96.803633, 'housenumber': ''},
    {'name': 'Pressed Juicery', 'lat': 32.896178, 'lng': -96.803392, 'housenumber': ''},
    {'name': "TJ's Seafood", 'lat': 32.896173, 'lng': -96.803182, 'housenumber': ''},
    {'name': 'Starbucks', 'lat': 32.896228, 'lng': -96.803545, 'housenumber': ''},
    {'name': 'Shake Shack', 'lat': 32.895226, 'lng': -96.80299, 'housenumber': ''},
    {'name': 'Sushi', 'lat': 32.8955, 'lng': -96.8031, 'housenumber': ''},
    # 2 km away: never a candidate
    {'name': 'Royal China', 'lat': 32.912, 'lng': -96.803, 'housenumber': ''},
]


def rest(i, name, address='6025 Royal Ln Ste 100'):
    return {'id': i, 'name': name, 'address': address, 'city': 'Dallas', 'state': 'TX',
            'lat': STACK[0], 'lng': STACK[1]}


class NameScore(unittest.TestCase):
    def test_same_name_once_cleaned(self):
        for a, b in [("Eatzi'S", 'Eatzi’s'), ('Mcdonalds', "McDonald's"),
                     ('Tom Thumb #3522', 'Tom Thumb'), ('JuiceLand', 'Juiceland'),
                     ('Starbucks Coffee Company', 'Starbucks Coffee')]:
            self.assertEqual(sp.name_score(a, b), 1.0, (a, b))

    def test_word_prefix_and_subset(self):
        self.assertGreaterEqual(sp.name_score('Pressed', 'Pressed Juicery'), sp.MIN_SCORE)
        self.assertGreaterEqual(sp.name_score('Neuhaus', 'Neuhaus Cafe'), sp.MIN_SCORE)
        self.assertGreaterEqual(sp.name_score("Tj'S Fresh Seafood Market & Grill", "TJ's Seafood"),
                                sp.MIN_SCORE)
        self.assertGreaterEqual(sp.name_score('Lalaland Tx 5959 Royal Lane Llc', 'La La Land'),
                                sp.MIN_SCORE)
        self.assertGreaterEqual(sp.name_score("Bobbie'S Airway Grll", "Bobbie's Airway Grill"),
                                sp.MIN_SCORE)

    def test_generic_or_different_names_never_match(self):
        for a, b in [('Sushi', 'Sushi Zushi'), ('Coffee Shop', 'Coffee Shop Bar'),
                     ('Afc Sushi', 'Anchor Sushi Bar'), ('Royal China', 'Royal Thai'),
                     ('Yummi Sushi', 'Central Market'), ('Grill', 'The Grill House'),
                     ('Taco Cabana', 'Taco Bell')]:
            self.assertLess(sp.name_score(a, b), sp.MIN_SCORE, (a, b))


class MatchStack(unittest.TestCase):
    def test_preston_royal(self):
        rs = [rest('a', 'Anchor Sushi Bar'), rest('b', "Eatzi'S"), rest('c', "Jd'S Chippery"),
              rest('d', 'Pressed'), rest('e', "Tj'S Fresh Seafood Market & Grill"),
              rest('f', 'Starbucks Coffee Company'), rest('g', 'Shake Shack'),
              rest('h', 'Royal China'), rest('i', 'Afc Sushi')]
        m = sp.match_stack(STACK, rs, POIS)
        self.assertEqual(set(m), set('abcdefg'))
        self.assertEqual(m['a'][:2], (32.895127, -96.802132))
        self.assertEqual(m['e'][2], "TJ's Seafood")

    def test_venue_shared_by_several_restaurants_moves_none(self):
        pois = POIS + [{'name': 'Bellagio', 'lat': 32.8955, 'lng': -96.8025, 'housenumber': ''}]
        m = sp.match_stack(STACK, [rest('x', 'Bellagio Service Bar 3'),
                                   rest('y', 'Bellagio Harvest Bar'), rest('g', 'Shake Shack')], pois)
        self.assertEqual(set(m), {'g'})

    def test_query_box_is_the_reach_of_the_stacks(self):
        s, w, n, e = sp.cell_bbox(sp.cell_of(*STACK), [STACK])
        self.assertLess(sp.distance_m(s, w, n, e), 2 * sp.MAX_MOVE_M * 1.5)
        self.assertTrue(s < STACK[0] < n and w < STACK[1] < e)
        self.assertIn('fast_food', sp.overpass_query((s, w, n, e)))

    def test_near_puts_close_cells_first(self):
        far = (40.0, -100.0)
        cells = {sp.cell_of(*STACK): [STACK], sp.cell_of(*far): [far]}
        todo = [sp.cell_of(*far), sp.cell_of(*STACK)]
        self.assertEqual(sp.near_first(todo, cells, '32.89,-96.80,40'), todo[::-1])
        self.assertEqual(sp.near_first(todo, cells, '0,0,1'), todo)

    def test_two_far_apart_namesakes_are_ambiguous(self):
        pois = POIS + [{'name': 'Starbucks', 'lat': 32.8935, 'lng': -96.8031, 'housenumber': ''}]
        self.assertNotIn('f', sp.match_stack(STACK, [rest('f', 'Starbucks')], pois))

    def test_house_number_settles_a_tie(self):
        pois = POIS + [{'name': 'Starbucks', 'lat': 32.8935, 'lng': -96.8031,
                        'housenumber': '10720'}]
        m = sp.match_stack(STACK, [rest('f', 'Starbucks', '10720 Preston Rd')], pois)
        self.assertEqual(m['f'][:2], (32.8935, -96.8031))


class Stacks(unittest.TestCase):
    def test_find_stacks_skips_singles_and_done(self):
        rs = [rest('a', 'A'), rest('b', 'B'),
              dict(rest('c', 'C'), lat=33.0, lng=-97.0)]
        self.assertEqual(list(sp.find_stacks(rs)), [STACK])
        self.assertEqual([r['id'] for r in sp.find_stacks(rs, done={'a'})[STACK]], ['b'])
        self.assertEqual(sp.find_stacks(rs, done={'a', 'b'}), {})

    def test_overpass_parse_keeps_way_centres_and_brands(self):
        pois = sp.parse_overpass({'elements': [
            {'type': 'way', 'center': {'lat': 1.5, 'lon': 2.5}, 'tags': {'name': 'Central Market'}},
            {'type': 'node', 'lat': 1.0, 'lon': 2.0, 'tags': {'name': 'Pressed', 'brand': 'Pressed Juicery'}},
            {'type': 'node', 'lat': 1.0, 'lon': 2.0, 'tags': {'shop': 'x'}}]})
        self.assertEqual(sorted(p['name'] for p in pois), ['Central Market', 'Pressed', 'Pressed Juicery'])


class Outputs(unittest.TestCase):
    def test_sql_is_guarded_on_the_old_point(self):
        sql = sp.seed_sql({'abc': (32.895127, -96.802132, 32.894964, -96.803182)})
        self.assertIn("WHERE id='abc' AND abs(lat - 32.8949640) < 0.000002", sql)

    def test_pins_file_round_trip_and_data_js(self):
        with tempfile.TemporaryDirectory() as d:
            path = os.path.join(d, 'pins.json')
            sp.write_pins(path, {'b': (1.0, 2.0), 'a': (3.0, 4.0)})
            self.assertEqual(sp.read_pins(path), {'a': (3.0, 4.0), 'b': (1.0, 2.0)})
        content = 'x\nwindow.DATA = [{"i":"a","lt":9.0,"ln":9.0},{"i":"z","lt":1,"ln":1}];\n'
        new, moved = sp.move_data_js(content, {'a': (3.0, 4.0)})
        self.assertEqual(moved, 1)
        self.assertIn('{"i":"a","lt":3.0,"ln":4.0}', new)

    def test_pipeline_applies_pins_to_shipped_records(self):
        rid = dp.make_restaurant_id('Shake Shack', '6025 Royal Ln Ste 305', 'Dallas')
        recs = [{'name': 'Shake Shack', 'address': '6025 Royal Ln Ste 305', 'city': 'Dallas',
                 'latitude': STACK[0], 'longitude': STACK[1]},
                {'name': 'Other', 'address': '1 Main St', 'city': 'Dallas',
                 'latitude': 1.0, 'longitude': 2.0}]
        with tempfile.TemporaryDirectory() as d:
            path = os.path.join(d, 'pins.json')
            with open(path, 'w') as f:
                json.dump({rid: [32.895226, -96.80299]}, f)
            self.assertEqual(dp.apply_storefront_pins(recs, path), 1)
            self.assertEqual(dp.apply_storefront_pins(recs, os.path.join(d, 'missing.json')), 0)
        self.assertEqual((recs[0]['latitude'], recs[0]['longitude']), (32.895226, -96.80299))
        self.assertEqual(recs[1]['latitude'], 1.0)


if __name__ == '__main__':
    unittest.main()
