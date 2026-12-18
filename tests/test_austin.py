"""Austin's dataset writes the state and ZIP after the town since about
December 2026; a place keeps the id it had before (fetch_austin)."""
import unittest
from unittest import mock

import dinescores_pipeline as dp


def row(address, name='Whataburger #1022', date='2026-08-19T00:00:00.000', lat='30.4193', lng='-97.8461'):
    return {'restaurant_name': name, 'address': address, 'zip_code': '78726-4007',
            'inspection_date': date, 'score': '98.000000', 'facility_id': '1',
            'inspectionid': '9', 'process_description': 'Routine Inspection', 'lat': lat, 'lng': lng}


class AustinAddressTest(unittest.TestCase):
    def test_state_and_zip_are_cut_before_the_town(self):
        cases = {
            '8300 N FM 620 Rd Austin, TX 78726-4007': ('8300 N FM 620 Rd', 'Austin'),
            '13908 W SH 71 BEE CAVE, TX 78738': ('13908 W SH 71', 'Bee Cave'),
            '11820 E US 290 Hwy WB Manor,  78653': ('11820 E US 290 Hwy WB', 'Manor'),
            '9616 N Lamar Blvd Ste 141 Austin, TX 78753-4150': ('9616 N Lamar Blvd Ste 141', 'Austin'),
            '1625 E 6th St Austin': ('1625 E 6th St', 'Austin'),
            '2538 Elmont Dr., TX 78741': ('2538 Elmont Dr.', 'Austin'),
        }
        for raw, want in cases.items():
            self.assertEqual(dp._austin_address(raw), want, raw)

    def test_a_place_keeps_the_id_it_had_before_the_format_changed(self):
        def fetch(rows):
            with mock.patch.object(dp, '_socrata_fetch_pages', return_value=rows), \
                    mock.patch.object(dp.requests, 'get', side_effect=dp.requests.RequestException('offline')):
                return dp.fetch_austin(since_date='2023-12-01')
        old = fetch([row('8300 N FM 620 Rd Austin', date='2026-02-03T00:00:00.000')])
        new = fetch([row('8300 N FM 620 Rd Austin, TX 78726-4007')])
        rid = lambda r: dp.make_restaurant_id(r['name'], r['address'], r['city'])
        self.assertEqual(rid(old[0]), rid(new[0]))
        self.assertEqual(rid(new[0]), '0003b9b10ba2ffb6', 'the id stored for this place since February')
        self.assertEqual((new[0]['city'], new[0]['zip']), ('Austin', '78726'))

    def test_the_datasets_own_point_ships_inside_the_area(self):
        self.assertEqual(dp._austin_point({'lat': '30.4193', 'lng': '-97.8461'}), (30.4193, -97.8461))
        self.assertEqual(dp._austin_point({'lat': '0', 'lng': '0'}), (None, None))
        self.assertEqual(dp._austin_point({'lat': '', 'lng': None}), (None, None))
        self.assertEqual(dp._austin_point({'lat': '40.7', 'lng': '-74.0'}), (None, None))


if __name__ == '__main__':
    unittest.main()
