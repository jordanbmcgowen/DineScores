"""Each record's `source_url` is the most specific public page its agency
serves: the report, the place's own page, or the agency's own data record
(owner, 2026-12-11: "Open the official record" opened a department's site,
not the inspection). No network.

    python3 -m unittest tests.test_official_record_urls
"""
import os
import sys
import unittest
from urllib.parse import parse_qs, urlparse
import gzip
import json
import sqlite3

sys.path.insert(0, os.path.join(os.path.dirname(__file__), '..'))
import dinescores_pipeline as dp  # noqa: E402


class HelperTests(unittest.TestCase):
    def test_soda_record_url_filters_to_one_record(self):
        url = dp.soda_record_url('https://data.cityofchicago.org/resource/4ijn-s7e5.json',
                                 inspection_id='2647870')
        self.assertEqual(url, 'https://data.cityofchicago.org/resource/4ijn-s7e5.json?inspection_id=2647870')

    def test_soda_record_url_encodes_values(self):
        url = dp.soda_record_url('https://data.delaware.gov/resource/384s-wygj.json',
                                 restname="Bernie's & Co", insp_date='2026-12-07T00:00:00.000')
        q = parse_qs(urlparse(url).query)
        self.assertEqual(q['restname'], ["Bernie's & Co"])
        self.assertEqual(q['insp_date'], ['2026-12-07T00:00:00.000'])

    def test_soda_record_url_without_every_value_is_the_resource(self):
        base = 'https://data.sf.gov/resource/tvy3-wexg.json'
        self.assertEqual(dp.soda_record_url(base, permit_number='105295', inspection_date=''), base)
        self.assertEqual(dp.soda_record_url(base, inspection_id=None), base)

    def test_arcgis_record_url(self):
        url = dp.arcgis_record_url('https://x.arcgis.com/rest/services/S/FeatureServer/0',
                                   f"HSISID={dp._sql_str('0409')}")
        p = urlparse(url)
        self.assertTrue(p.path.endswith('/FeatureServer/0/query'))
        q = parse_qs(p.query)
        self.assertEqual(q['where'], ["HSISID='0409'"])
        self.assertEqual(q['outFields'], ['*'])
        self.assertEqual(q['f'], ['html'])

    def test_sql_str_doubles_quotes(self):
        self.assertEqual(dp._sql_str("Joe's"), "'Joe''s'")


class SourceTests(unittest.TestCase):
    def test_nyc_abc_eats(self):
        self.assertEqual(dp.nyc_abc_eats_url('30075445'),
                         'https://a816-health.nyc.gov/ABCEatsRestaurants/#!/Search/30075445')
        self.assertEqual(dp.nyc_abc_eats_url(''), dp.NYC_DATA_URL)
        self.assertEqual(dp.nyc_abc_eats_url('12a'), dp.NYC_DATA_URL)

    def test_envisionconnect_detail_page(self):
        cfg = dp.EC_SITES['snohomish']
        self.assertEqual(dp.ec_detail_url(cfg, 'FA0001723', 'PR0001321'),
                         'https://snohomishonline.envisionconnect.com/#/pa1/detail/FA0001723/PR0001321')
        self.assertEqual(dp.ec_detail_url(cfg, 'FA0001723', None),
                         'https://snohomishonline.envisionconnect.com/#/pa1/search')
        self.assertEqual(dp.ec_detail_url(dp.EC_SITES['ventura'], 'FA0009489', 'PR0021399'),
                         'https://eco.vcrma.org/#/pa1/detail/FA0009489/PR0021399')

    def test_sonoma_document(self):
        url = dp.sonoma_document_url('AWd4/NFtÁ=')
        self.assertTrue(url.startswith(dp.SONOMA_API + '/Document/'))
        self.assertTrue(url.endswith('/'))
        self.assertNotIn('/NFt', url)                  # the id is one path segment
        self.assertEqual(dp.sonoma_document_url(''), dp.SONOMA_PUBLIC_PAGE)

    def test_boston_datastore_filter(self):
        url = dp.boston_record_url('18021', '2026-12-01 10:15:00')
        q = parse_qs(urlparse(url).query)
        self.assertEqual(q['resource_id'], [dp.BOSTON_RESOURCE])
        self.assertEqual(json.loads(q['filters'][0]), {'licenseno': '18021', 'resultdttm': '2026-12-01 10:15:00'})
        self.assertEqual(dp.boston_record_url('', ''), dp.BOSTON_PAGE)

    def test_detroit_inspection(self):
        q = parse_qs(urlparse(dp._detroit_record_url(75227.0)).query)
        self.assertEqual(q['where'], ['inspection_id=75227'])
        self.assertEqual(dp._detroit_record_url(None), dp.DETROIT_SOURCE_PAGE)

    def test_no_fetcher_ships_a_bare_dataset_it_can_filter(self):
        """The constants the open-data fetchers used to ship for every record
        are gone from the record dicts (they stay only as fallbacks)."""
        src = open(dp.__file__, encoding='utf-8').read()
        for old in ("'source_url': 'https://data.cityofnewyork.us/resource/43nn-pn8j.json'",
                    "'source_url': f\"https://data.cityofchicago.org/resource/4ijn-s7e5.json\"",
                    "'source_url': 'https://data.kingcounty.gov/resource/r878-4sxa.json'",
                    "'source_url': SCC_SOURCE_PAGE",
                    "'source_url': SONOMA_PUBLIC_PAGE"):
            self.assertNotIn(old, src)


class StoredRowSeedTests(unittest.TestCase):
    SEED = os.path.join(os.path.dirname(__file__), '..', 'data',
                        'd1_seed_2026-12-11_official_record_urls.sql.gz')

    def test_seed_rebuilds_nyc_and_chicago_links_under_d1_limits(self):
        """D1 refuses a LIKE pattern over 50 bytes ("pattern too complex"),
        which failed the first load of this seed; run it under that limit."""
        sql = gzip.open(self.SEED).read().decode()
        db = sqlite3.connect(':memory:')
        db.setlimit(sqlite3.SQLITE_LIMIT_LIKE_PATTERN_LENGTH, 50)
        db.executescript("""
            CREATE TABLE restaurants(id TEXT PRIMARY KEY, city, source, source_url);
            CREATE TABLE inspections(id TEXT PRIMARY KEY, restaurant_id, inspection_date, source_id, source_url);
            INSERT INTO restaurants VALUES ('7f00', 'New York', 'NYC Open Data', 'https://data.cityofnewyork.us/resource/43nn-pn8j.json');
            INSERT INTO restaurants VALUES ('a100', 'Chicago', 'Chicago Open Data', 'https://data.cityofchicago.org/resource/4ijn-s7e5.json');
            INSERT INTO inspections VALUES ('n1', '7f00', '2026-02-27', '30075445_2026-02-27', 'https://data.cityofnewyork.us/resource/43nn-pn8j.json');
            INSERT INTO inspections VALUES ('n0', '7f00', '2024-02-27', '30075000_2024-02-27', 'https://data.cityofnewyork.us/resource/43nn-pn8j.json');
            INSERT INTO inspections VALUES ('n2', '7f00', '2025-02-27', 'x_2025-02-27', 'https://data.cityofnewyork.us/resource/43nn-pn8j.json');
            INSERT INTO inspections VALUES ('c1', 'a100', '2026-07-28', '2640254', 'https://data.cityofchicago.org/resource/4ijn-s7e5.json');
        """)
        db.executescript(sql)
        db.executescript(sql)                          # a reload changes nothing
        rows = dict(db.execute('SELECT id, source_url FROM inspections'))
        self.assertEqual(rows['n1'], dp.nyc_abc_eats_url('30075445'))
        self.assertEqual(rows['n0'], dp.nyc_abc_eats_url('30075000'))
        self.assertEqual(rows['n2'], dp.NYC_DATA_URL)  # no CAMIS: left alone
        self.assertEqual(rows['c1'], 'https://data.cityofchicago.org/resource/4ijn-s7e5.json?inspection_id=2640254')
        places = dict(db.execute('SELECT id, source_url FROM restaurants'))
        self.assertEqual(places['7f00'], dp.nyc_abc_eats_url('30075445'))   # the newest visit's
        self.assertEqual(places['a100'], rows['c1'])


if __name__ == '__main__':
    unittest.main()
