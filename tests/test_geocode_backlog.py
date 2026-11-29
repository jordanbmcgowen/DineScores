"""Offline tests for scripts/geocode_backlog_d1.py (no network)."""
import os
import sys
import unittest

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, os.path.join(HERE, '..', 'scripts'))
import geocode_backlog_d1 as gb   # noqa: E402


REC = {'id': 'abc', 'name': 'X', 'address': '2951 Town Center Drive', 'city': 'Hope Mills',
       'state': 'NC', 'zip': '28348'}


class NominatimTests(unittest.TestCase):
    def setUp(self):
        self._get = gb._get_json

    def tearDown(self):
        gb._get_json = self._get

    def answer(self, res):
        self.params = None

        def fake(url, params, timeout=20):
            self.params = params
            return res
        gb._get_json = fake

    def test_structured_with_zip(self):
        self.answer([{'lat': '35.0', 'lon': '-78.9', 'place_rank': 30, 'address': {'postcode': '28348'}}])
        self.assertEqual(gb.nominatim_one(REC), (35.0, -78.9))
        self.assertEqual(self.params['postalcode'], '28348')
        self.assertNotIn('city', self.params)

    def test_town_centroid_refused(self):
        self.answer([{'lat': '35.0', 'lon': '-78.9', 'place_rank': 16, 'address': {'postcode': '28348'}}])
        self.assertIsNone(gb.nominatim_one(REC))

    def test_other_zip3_refused(self):
        self.answer([{'lat': '40.8', 'lon': '-77.8', 'place_rank': 26, 'address': {'postcode': '16827'}}])
        self.assertIsNone(gb.nominatim_one(dict(REC, state='PA', zip='15601')))

    def test_photon_needs_house_number_and_zip(self):
        feat = lambda num, pc, typ='house': {'features': [{  # noqa: E731
            'geometry': {'coordinates': [-78.9, 35.0]},
            'properties': {'countrycode': 'US', 'type': typ, 'housenumber': num, 'postcode': pc}}]}
        self.answer(feat('2951', '28348'))
        self.assertEqual(gb.photon_one(REC), (35.0, -78.9))
        self.answer(feat('121', '28348'))
        self.assertIsNone(gb.photon_one(REC))
        self.answer(feat('2951', '28301'))
        self.assertIsNone(gb.photon_one(REC))
        self.answer(feat(None, '28348', 'street'))
        self.assertIsNone(gb.photon_one(REC))
        self.assertIsNone(gb.photon_one(dict(REC, address='Covered Bridge Festival')))


class OutputTests(unittest.TestCase):
    def test_guarded_update(self):
        sql = gb.update_sql({"o'k": (35.1234567, -78.9)})
        self.assertEqual(sql, "UPDATE restaurants SET lat=35.123457, lng=-78.900000 "
                              "WHERE id='o''k' AND lat IS NULL;\n")

    def test_choose_drops_far_and_out_of_state(self):
        from collections import Counter
        todo = [dict(REC, id='a'), dict(REC, id='b'), dict(REC, id='c')]
        found = {0: (35.05, -78.93, 'census'), 1: (36.5, -80.9, 'osm'), 2: (40.7, -74.0, 'osm')}
        ref = [(('Hope Mills', 'NC'), 35.0 + d, -78.9) for d in (0.0, 0.01, 0.02)]
        stats = Counter()
        pins, far = gb.choose(todo, found, ref, 40.0, stats)
        self.assertEqual(set(pins), {'a'})
        self.assertEqual(stats['left_out_far_from_town'], 1)
        self.assertEqual(stats['left_out_outside_state'], 1)


if __name__ == '__main__':
    unittest.main()
