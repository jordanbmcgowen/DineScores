"""South Carolina's places are filed under their towns: the ZIP table,
fetch_sc's town, and scripts/sc_town_rekey.py (the plan, the seed against a
local copy of the schema, data.js, storefront pins, city sizes). No network.
Places and permits here are made up."""
import json
import os
import sqlite3
import sys
import tempfile
import unittest
from unittest import mock

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, os.path.join(os.path.dirname(HERE), 'scripts'))
sys.path.insert(0, os.path.dirname(HERE))

import dinescores_pipeline as dp  # noqa: E402
import sc_town_rekey as rk        # noqa: E402

TOWNS = {'29201': 'Columbia', '29601': 'Greenville'}
NO_TOWN = dp.SC_NO_TOWN
GID_A = '11111111-aaaa-4bbb-8ccc-000000000001'
GID_B = '22222222-aaaa-4bbb-8ccc-000000000002'


def place(name, address, city, z, d, ws, vg='A', ic=1):
    return {'i': dp.make_restaurant_id(name, address, city), 'n': name, 'a': address, 'c': city,
            's': 'SC', 'z': z, 'd': d, 'rs': ws, 'ws': ws, 'vg': vg, 'ic': ic,
            'src': 'SC DPH Food Grades'}


def visit(rid, day, rs, kind='Routine', gid=None):
    url = dp.SC_REPORT_URL.format(gid=gid) if gid else 'https://dataviz.dph.sc.gov/foodgrades/'
    return {'id': f"{rid}_{day.replace('-', '')}", 'date': day, 'rs': rs, 'os': rs, 'type': kind, 'url': url}


class Fixture:
    """Five places under 'South Carolina' and the three town records that
    are the same place as one of them."""

    def __init__(self):
        # a plain move
        self.plain = place('Blue Plate', '1 Main St', NO_TOWN, '29201', '2026-05-01', 95)
        # stored twice, the 'South Carolina' record newer
        self.old_newer = place('Two Doors', '2 Gervais St', NO_TOWN, '29201', '2026-06-01', 90)
        self.old_newer_twin = place('Two Doors', '2 Gervais St', 'Columbia', '29201', '2025-03-01', 100)
        # stored twice, both inspected on one day (two permits): the town's record stays
        self.same_day = place('Corner Bar', '3 Main St', NO_TOWN, '29601', '2026-02-25', 96)
        self.same_day_twin = place('Corner Bar', '3 Main St', 'Greenville', '29601', '2026-02-25', 93, ic=2)
        # stored twice, the keeper an F by its text at a score of 95
        self.text_f = place('Night Owl', '4 Elm St', NO_TOWN, '29201', '2026-05-01', 95, vg='F')
        self.text_f_twin = place('Night Owl', '4 Elm St', 'Columbia', '29201', '2025-01-01', 100)
        # left alone: a ZIP the table lacks, an id that is not name+address+city
        self.no_zip = place('Far Away', '5 Oak St', NO_TOWN, '99999', '2026-05-01', 95)
        self.odd_id = dict(place('Odd One', '6 Oak St', NO_TOWN, '29201', '2026-05-01', 95),
                           i='0123456789abcdef')
        self.site = [self.plain, self.old_newer, self.same_day, self.text_f, self.no_zip, self.odd_id]
        self.town_rows = {'Columbia': [self.old_newer_twin, self.text_f_twin,
                                       place('Other Place', '9 Main St', 'Columbia', '29201', '2026-01-01', 88, 'B')],
                          'Greenville': [self.same_day_twin]}
        o, n = self.same_day['i'], self.same_day_twin['i']
        self.histories = {
            self.old_newer['i']: [visit(self.old_newer['i'], '2026-06-01', 90)],
            self.old_newer_twin['i']: [visit(self.old_newer_twin['i'], '2025-03-01', 100)],
            o: [visit(o, '2026-02-25', 96, 'Routine', GID_A)],
            n: [visit(n, '2026-02-25', 100, 'Follow Up', GID_B), visit(n, '2025-05-05', 80)],
            self.text_f['i']: [visit(self.text_f['i'], '2026-05-01', 95)],
            self.text_f_twin['i']: [visit(self.text_f_twin['i'], '2025-01-01', 100)],
        }
        self.permits = {GID_A: '23-206-00001'}

    def plan(self):
        return rk.plan(self.site, TOWNS, self.town_rows, self.histories, self.permits)

    def database(self):
        db = sqlite3.connect(':memory:')
        db.executescript(dp.D1_SCHEMA_SQL)
        db.executescript(dp.D1_FOLLOWUP_SCHEMA_SQL)
        rows = self.site + [r for rows in self.town_rows.values() for r in rows]
        for r in rows:
            db.execute('INSERT INTO restaurants (id, name, address, city, state, zip, inspection_date, '
                       'risk_score, weighted_score, vetted_grade, inspection_count, source) '
                       'VALUES (?,?,?,?,?,?,?,?,?,?,?,?)',
                       (r['i'], r['n'], r['a'], r['c'], r['s'], r['z'], r['d'], r['rs'], r['ws'],
                        r['vg'], r['ic'], r['src']))
        held = dict(self.histories)
        held[self.plain['i']] = [visit(self.plain['i'], '2026-05-01', 95)]
        held[self.no_zip['i']] = [visit(self.no_zip['i'], '2026-05-01', 95)]
        for rid, visits in held.items():
            for v in visits:
                db.execute('INSERT INTO inspections (id, restaurant_id, inspection_date, risk_score, '
                           'inspection_type, source_url) VALUES (?,?,?,?,?,?)',
                           (v['id'], rid, v['date'], v['rs'], v['type'], v['url']))
        db.commit()
        return db


def dump(db):
    return [list(db.execute(q)) for q in (
        'SELECT id, name, city, inspection_date, weighted_score, vetted_grade, inspection_count '
        'FROM restaurants ORDER BY id',
        'SELECT id, restaurant_id, inspection_date, risk_score FROM inspections ORDER BY id',
        'SELECT old_id, new_id, reason FROM restaurant_redirects ORDER BY old_id')]


class ZipTableTest(unittest.TestCase):
    def test_the_committed_table(self):
        towns = dp._sc_zip_towns()
        self.assertGreaterEqual(len(towns), dp.SC_ZIP_TOWNS_MIN)
        for z, town in towns.items():
            self.assertRegex(z, r'^29\d{3}$')
            self.assertTrue(town.strip())
            self.assertEqual(town, town.title(), z)       # spelled like every named CITY
            self.assertNotEqual(town, NO_TOWN)
        for z, town in (('29201', 'Columbia'), ('29401', 'Charleston'), ('29601', 'Greenville'),
                        ('29577', 'Myrtle Beach'), ('29464', 'Mount Pleasant')):
            self.assertEqual(towns[z], town)

    def test_the_table_credits_geonames(self):
        with open(dp.SC_ZIP_TOWNS_PATH, encoding='utf-8') as f:
            about = json.load(f)['_about']
        self.assertIn('geonames.org', about)
        self.assertIn('CC BY 4.0', about)

    def test_a_short_or_missing_table_stops_the_fetch(self):
        with tempfile.TemporaryDirectory() as tmp:
            short = os.path.join(tmp, 'short.json')
            with open(short, 'w', encoding='utf-8') as f:
                json.dump({'towns': {'29201': 'Columbia'}}, f)
            with self.assertRaises(RuntimeError):
                dp._sc_zip_towns(short)
            with self.assertRaises(OSError):
                dp._sc_zip_towns(os.path.join(tmp, 'missing.json'))

    def test_town_of_a_facility(self):
        self.assertEqual(dp._sc_town({'CITY': ' MYRTLE BEACH ', 'ZIPCODE': '29201'}, TOWNS), 'Myrtle Beach')
        self.assertEqual(dp._sc_town({'CITY': None, 'ZIPCODE': '29201'}, TOWNS), 'Columbia')
        self.assertEqual(dp._sc_town({'CITY': '  ', 'ZIPCODE': '29601-1234'}, TOWNS), 'Greenville')
        self.assertEqual(dp._sc_town({'CITY': '', 'ZIPCODE': '99999'}, TOWNS), NO_TOWN)
        self.assertEqual(dp._sc_town({'ZIPCODE': None}, TOWNS), NO_TOWN)

    def test_fetch_files_a_place_with_no_city_under_its_zips_town(self):
        fac = [{'attributes': {'PERMIT_ID': p, 'FACILITY': 'X', 'ADDRESS': '1 A ST', 'CITY': city,
                               'ZIPCODE': z}, 'geometry': {}}
               for p, city, z in (('1', 'IRMO', '29201'), ('2', None, '29201'), ('3', '', '99999'))]
        ins = [{'attributes': {'PERMIT_ID': p, 'POSTED_GRADE': 'A', 'INSP_DATE': 1724112000000,
                               'AC_CODE': 'Routine', 'AuditResultGlobalID': '{G}'}} for p in '123']
        with mock.patch.object(dp, '_arcgis_query_all', side_effect=[fac, ins]), \
                mock.patch.object(dp, '_sc_zip_towns', return_value=TOWNS):
            out = dp.fetch_sc('2024-08-01', details=False)
        self.assertEqual([r['city'] for r in out], ['Irmo', 'Columbia', NO_TOWN])

    def test_fetch_stops_without_the_table(self):
        with mock.patch.object(dp, '_arcgis_query_all', side_effect=AssertionError('fetched')), \
                mock.patch.object(dp, 'SC_ZIP_TOWNS_PATH', '/nonexistent/sc_zip_towns.json'):
            with self.assertRaises(OSError):
                dp.fetch_sc('2024-08-01', details=False)


class BuildTableTest(unittest.TestCase):
    def facilities(self, *groups):
        return [{'CITY': city, 'ZIPCODE': z} for city, z, n in groups for _ in range(n)]

    def test_spellings_of_one_town(self):
        self.assertEqual(rk.town_key('MT. PLEASANT'), rk.town_key('Mount Pleasant'))
        self.assertEqual(rk.town_key('N CHARLESTON'), rk.town_key('North Charleston'))
        self.assertEqual(rk.town_key("SULLIVAN'S ISLAND"), rk.town_key('Sullivans Island'))
        self.assertNotEqual(rk.town_key('Charleston'), rk.town_key('North Charleston'))

    def test_the_departments_town_then_geonames(self):
        fac = self.facilities(
            ('COLUMBIA', '29201', 4), (None, '29201', 9),             # agrees with GeoNames
            ('MT PLEASANT', '29464', 2), ('MOUNT PLEASANT', '29464', 3),   # one town, two spellings
            ('WEST COLUMBIA', '29033', 6), ('CAYCE', '29033', 3),     # the layer against GeoNames: 6 votes
            ('IRMO', '29212', 3), ('COLUMBIA', '29212', 1),           # 3 votes against GeoNames: not enough
            ('LEXINGTON', '29072', 2),                                # too few to name a ZIP
            ('GREER', '29650', 3), ('TAYLORS', '29650', 4),           # 4 votes against GeoNames: not enough
            ('AIKEN', '29801', 5), ('NORTH AUGUSTA', '29801', 5), ('BELVEDERE', '29801', 5))   # no half
        geo = {'29201': 'Columbia', '29464': 'Mount Pleasant', '29033': 'Cayce', '29212': 'Columbia',
               '29072': 'Lexington', '29650': 'Greer', '29801': 'Aiken', '29999': 'Smallville'}
        towns, how = rk.build_table(fac, geo)
        self.assertEqual(towns['29201'], 'Columbia')
        self.assertEqual(towns['29464'], 'Mount Pleasant')            # the commoner spelling
        self.assertEqual((towns['29033'], how['29033']), ('West Columbia', 'department'))
        self.assertEqual((towns['29212'], how['29212']), ('Columbia', 'geonames'))
        self.assertEqual((towns['29072'], how['29072']), ('Lexington', 'geonames'))
        self.assertEqual((towns['29650'], how['29650']), ('Greer', 'geonames'))
        self.assertEqual((towns['29801'], how['29801']), ('Aiken', 'geonames'))
        self.assertEqual((towns['29999'], how['29999']), ('Smallville', 'geonames'))
        self.assertEqual(sorted(towns), sorted(geo))                  # every GeoNames ZIP, no other


class PlanTest(unittest.TestCase):
    def setUp(self):
        self.fx = Fixture()
        self.moves, self.stats = self.fx.plan()
        self.by_old = {m['old']: m for m in self.moves}

    def test_what_moves_and_what_stays(self):
        fx = self.fx
        self.assertEqual(sorted(self.by_old), sorted(r['i'] for r in (
            fx.plain, fx.old_newer, fx.same_day, fx.text_f)))
        self.assertEqual(self.stats['places moved to their town'], 4)
        self.assertEqual(self.stats['no town for the ZIP (left alone)'], 1)
        self.assertEqual(self.stats['id does not reproduce (left alone)'], 1)
        m = self.by_old[fx.plain['i']]
        self.assertEqual((m['town'], m['new'], m['twin'], m['regrade']),
                         ('Columbia', dp.make_restaurant_id('Blue Plate', '1 Main St', 'Columbia'), None, None))

    def test_a_record_of_another_city_is_never_moved(self):
        row = place('Blue Plate', '1 Main St', 'Sumter', '29201', '2026-05-01', 95)
        moves, stats = rk.plan([row], TOWNS)
        self.assertEqual(moves, [])
        self.assertEqual(stats['not filed under South Carolina, SC (left alone)'], 1)

    def test_the_record_with_the_newer_inspection_stays(self):
        fx = self.fx
        m = self.by_old[fx.old_newer['i']]
        self.assertEqual((m['new'], m['keep']), (fx.old_newer_twin['i'], 'old'))
        # 90 then 100: (0.6 * 90 + 0.3 * 100) / 0.9 = 93
        self.assertEqual(m['regrade'], {'weighted_score': 93, 'vetted_grade': 'A',
                                        'inspection_date': '2026-06-01',
                                        'was_weighted_score': 90, 'was_vetted_grade': 'A'})

    def test_a_tie_keeps_the_towns_record_and_the_day_counts_at_its_worst(self):
        fx = self.fx
        m = self.by_old[fx.same_day['i']]
        self.assertEqual(m['keep'], 'new')
        # the day's worst is the routine visit's 96, then 80: (57.6 + 24) / 0.9 = 91
        self.assertEqual((m['regrade']['weighted_score'], m['regrade']['was_weighted_score']), (91, 93))

    def test_a_text_f_stays_an_f(self):
        m = self.by_old[self.fx.text_f['i']]
        self.assertEqual((m['regrade']['weighted_score'], m['regrade']['vetted_grade']), (97, 'F'))

    def test_a_days_second_report_takes_the_pipelines_own_id(self):
        fx = self.fx
        m = self.by_old[fx.same_day['i']]
        want = dp._d1_report_identity(m['new'], {
            'inspection_date': '2026-02-25', 'source_id': 'sc_23-206-00001_2026-02-25',
            'inspection_type': 'Routine'})[0]
        self.assertEqual(m['same_day'], [{'from': f"{fx.same_day['i']}_20260225", 'to': want}])
        self.assertTrue(want.startswith(f"{m['new']}_20260225_"))

    def test_a_same_day_row_with_no_report_of_its_own_is_left_out(self):
        fx = self.fx
        fx.permits = {}
        moves, stats = fx.plan()
        m = {m['old']: m for m in moves}[fx.same_day['i']]
        self.assertEqual(m['same_day'], [{'from': f"{fx.same_day['i']}_20260225", 'to': None}])
        self.assertEqual(stats['  a same-day row with no report of its own (left out)'], 1)

    def test_one_report_held_by_both_records_is_one_report(self):
        fx = self.fx
        o, n = fx.same_day['i'], fx.same_day_twin['i']
        fx.histories[o] = [visit(o, '2026-02-25', 100, 'Follow Up', GID_B)]
        moves, _ = fx.plan()
        self.assertEqual({m['old']: m for m in moves}[o]['same_day'], [])

    def test_two_records_never_land_on_one_id(self):
        a = place('Blue Plate', '1 Main St', NO_TOWN, '29201', '2026-05-01', 95)
        b = dict(a)
        moves, stats = rk.plan([a, b], TOWNS)
        self.assertEqual(len(moves), 1)
        self.assertEqual(stats['two places on one new id (left alone)'], 1)


class SeedTest(unittest.TestCase):
    def setUp(self):
        self.fx = Fixture()
        self.moves, _ = self.fx.plan()
        self.by_old = {m['old']: m for m in self.moves}
        self.db = self.fx.database()
        self.addCleanup(self.db.close)
        self.seed = rk.seed_sql(self.moves)
        self.db.executescript(self.seed)

    def one(self, sql, *args):
        return self.db.execute(sql, args).fetchone()

    def visits(self, rid):
        return list(self.db.execute('SELECT id, inspection_date, risk_score FROM inspections '
                                    'WHERE restaurant_id = ? ORDER BY id', (rid,)))

    def test_a_place_moves_with_its_inspections_and_a_redirect(self):
        fx, m = self.fx, self.by_old[self.fx.plain['i']]
        self.assertIsNone(self.one('SELECT 1 FROM restaurants WHERE id = ?', m['old']))
        self.assertEqual(self.one('SELECT name, city, state, zip, weighted_score FROM restaurants WHERE id = ?',
                                  m['new']), ('Blue Plate', 'Columbia', 'SC', '29201', 95))
        self.assertEqual(self.visits(m['new']), [(f"{m['new']}_20260501", '2026-05-01', 95)])
        self.assertEqual(self.visits(m['old']), [])
        self.assertEqual(self.one('SELECT new_id, reason FROM restaurant_redirects WHERE old_id = ?',
                                  m['old']), (m['new'], 'sc_town'))
        self.assertEqual(fx.plain['i'], m['old'])

    def test_the_newer_south_carolina_record_replaces_the_towns(self):
        m = self.by_old[self.fx.old_newer['i']]
        self.assertEqual(self.one('SELECT city, inspection_date, weighted_score, vetted_grade, '
                                  'inspection_count FROM restaurants WHERE id = ?', m['new']),
                         ('Columbia', '2026-06-01', 93, 'A', 2))
        self.assertIsNone(self.one('SELECT 1 FROM restaurants WHERE id = ?', m['old']))
        self.assertEqual([v[1] for v in self.visits(m['new'])], ['2025-03-01', '2026-06-01'])

    def test_the_towns_record_stays_and_both_reports_of_the_day_are_kept(self):
        m = self.by_old[self.fx.same_day['i']]
        self.assertEqual(self.one('SELECT city, inspection_date, weighted_score, vetted_grade, '
                                  'inspection_count FROM restaurants WHERE id = ?', m['new']),
                         ('Greenville', '2026-02-25', 91, 'A', 3))
        self.assertIsNone(self.one('SELECT 1 FROM restaurants WHERE id = ?', m['old']))
        self.assertEqual(self.visits(m['new']), [
            (f"{m['new']}_20250505", '2025-05-05', 80),
            (f"{m['new']}_20260225", '2026-02-25', 100),               # the town's own row
            (m['same_day'][0]['to'], '2026-02-25', 96)])               # the other permit's report

    def test_a_text_f_keeps_its_letter(self):
        m = self.by_old[self.fx.text_f['i']]
        self.assertEqual(self.one('SELECT weighted_score, vetted_grade FROM restaurants WHERE id = ?',
                                  m['new']), (97, 'F'))

    def test_what_the_plan_left_alone_is_untouched(self):
        fx = self.fx
        for r in (fx.no_zip, fx.odd_id):
            self.assertEqual(self.one('SELECT city FROM restaurants WHERE id = ?', r['i']), (NO_TOWN,))
        self.assertEqual(self.one('SELECT city, weighted_score FROM restaurants WHERE name = ?', 'Other Place'),
                         ('Columbia', 88))
        self.assertEqual(self.one('SELECT COUNT(*) FROM restaurants WHERE city = ?', NO_TOWN), (2,))
        self.assertEqual(self.one('SELECT COUNT(*) FROM inspections WHERE restaurant_id NOT IN '
                                  '(SELECT id FROM restaurants)'), (0,))

    def test_loading_it_twice_changes_nothing(self):
        before = dump(self.db)
        self.db.executescript(self.seed)
        self.assertEqual(dump(self.db), before)

    def test_a_row_the_refresh_rewrote_keeps_its_grade(self):
        # the regrade is guarded on what the plan read: a newer inspection stored since wins
        fx = Fixture()
        moves, _ = fx.plan()
        db = fx.database()
        self.addCleanup(db.close)
        db.execute("UPDATE restaurants SET inspection_date = '2026-12-01', weighted_score = 70, "
                   "vetted_grade = 'C' WHERE id = ?", (fx.old_newer['i'],))
        db.executescript(rk.seed_sql(moves))
        self.assertEqual(db.execute('SELECT inspection_date, weighted_score, vetted_grade FROM restaurants '
                                    'WHERE id = ?', (fx.old_newer_twin['i'],)).fetchone(),
                         ('2026-12-01', 70, 'C'))

    def test_statements_stay_inside_d1s_limit(self):
        self.assertLess(max(len(line) for line in self.seed.splitlines()), 100_000)


class FilesTest(unittest.TestCase):
    def setUp(self):
        self.fx = Fixture()
        self.moves, _ = self.fx.plan()
        self.by_old = {m['old']: m for m in self.moves}

    def data_js(self, recs):
        return '// header\nwindow.DATA = ' + json.dumps(recs, separators=(',', ':')) + ';\n'

    def read(self, content):
        return json.loads(content.split('window.DATA = ', 1)[1].rstrip().rstrip(';'))

    def test_data_js_moves_an_embedded_place(self):
        fx = self.fx
        other = {'i': 'ffffffffffffffff', 'n': 'Elsewhere', 'c': 'Dallas', 's': 'TX', 'd': '2026-01-01'}
        recs = [dict(fx.plain, h=[['2026-05-01', 95]]), other]
        out, stats = rk.patch_data_js(self.data_js(recs), self.moves)
        self.assertTrue(out.startswith('// header\nwindow.DATA = ['))
        self.assertTrue(out.endswith('];\n'))
        got = self.read(out)
        self.assertEqual((got[0]['i'], got[0]['c'], got[0]['n']),
                         (self.by_old[fx.plain['i']]['new'], 'Columbia', 'Blue Plate'))
        self.assertEqual(got[1], other)
        self.assertEqual(stats['records moved'], 1)

    def test_data_js_joins_a_place_embedded_twice(self):
        fx = self.fx
        recs = [dict(fx.same_day, h=[['2026-02-25', 96]]),
                dict(fx.same_day_twin, h=[['2026-02-25', 100], ['2025-05-05', 80]])]
        out, stats = rk.patch_data_js(self.data_js(recs), self.moves)
        got = self.read(out)
        self.assertEqual(len(got), 1)
        self.assertEqual(stats['records joined'], 1)
        rec = got[0]
        self.assertEqual((rec['i'], rec['c']), (fx.same_day_twin['i'], 'Greenville'))
        self.assertEqual(rec['h'], [['2026-02-25', 96], ['2025-05-05', 80]])   # the day at its worst
        self.assertEqual((rec['ws'], rec['vg'], rec['ic']), (91, 'A', 2))

    def test_data_js_keeps_the_newer_record_of_a_pair(self):
        fx = self.fx
        recs = [dict(fx.old_newer_twin, h=[['2025-03-01', 100]]), dict(fx.old_newer, h=[['2026-06-01', 90]])]
        got = self.read(rk.patch_data_js(self.data_js(recs), self.moves)[0])
        self.assertEqual(len(got), 1)
        self.assertEqual((got[0]['i'], got[0]['c'], got[0]['d'], got[0]['ws']),
                         (fx.old_newer_twin['i'], 'Columbia', '2026-06-01', 93))
        self.assertEqual(got[0]['h'], [['2026-06-01', 90], ['2025-03-01', 100]])

    def test_storefront_pins_follow_their_place(self):
        fx = self.fx
        old, new = fx.plain['i'], self.by_old[fx.plain['i']]['new']
        pins = {old: [34.0, -81.0], 'ffffffffffffffff': [32.8, -96.8],
                fx.old_newer['i']: [34.1, -81.1], fx.old_newer_twin['i']: [34.2, -81.2]}
        self.assertEqual(rk.patch_pins(pins, self.moves), 2)
        self.assertEqual(pins, {new: [34.0, -81.0], 'ffffffffffffffff': [32.8, -96.8],
                                fx.old_newer_twin['i']: [34.2, -81.2]})   # the town's own pin stays

    def test_city_sizes_count_the_places_in_their_towns(self):
        doc = {'total': 1000, 'sizes': {f'{NO_TOWN}|SC': 6, 'Columbia|SC': 40, 'Dallas|TX': 500}}
        counted = rk.patch_sizes(doc, self.moves, self.fx.town_rows)
        self.assertEqual(counted, 1)                                # the plain move; the pairs were counted
        self.assertEqual(doc['sizes'], {f'{NO_TOWN}|SC': 2, 'Columbia|SC': 41, 'Dallas|TX': 500})
        self.assertEqual(doc['total'], 997)                         # three pairs became three places

    def test_a_town_enters_the_sizes_at_the_indexs_line(self):
        rows = [place(f'Place {k}', f'{k} Pine St', NO_TOWN, '29601', '2026-05-01', 95) for k in range(25)]
        moves, _ = rk.plan(rows, TOWNS)
        doc = {'total': 100, 'sizes': {f'{NO_TOWN}|SC': 25}}
        rk.patch_sizes(doc, moves, {})
        self.assertEqual(doc['sizes'], {'Greenville|SC': 25})
        doc = {'total': 100, 'sizes': {f'{NO_TOWN}|SC': 30}}
        rk.patch_sizes(doc, moves[:24], {})
        self.assertEqual(doc['sizes'], {f'{NO_TOWN}|SC': 6})        # 24 places: under the index's 25


if __name__ == '__main__':
    unittest.main()
