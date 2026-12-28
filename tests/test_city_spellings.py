"""One spelling per town: scripts/city_spellings.py (the table, the seed
against a local copy of the schema, city sizes) and the pipeline's
canonical_city on output. No network. Places here are made up."""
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
import city_spellings as cs      # noqa: E402

TABLE = {'FL': {'St Petersburg': 'St. Petersburg', 'Saint Petersburg': 'St. Petersburg'},
         'NC': {'Winston Salem': 'Winston-Salem'}}


def seen(*rows):
    """{(state, city): {'n', 'pin'}} from (state, city, places[, pin]) rows."""
    return {(r[0], r[1]): {'n': r[2], 'pin': r[3] if len(r) > 3 else None} for r in rows}


def insp(name, city, state, day='2026-11-01', score=95, lat=27.77, lng=-82.64):
    return {'name': name, 'address': '1 Main St', 'city': city, 'state': state, 'zip': '33701',
            'latitude': lat, 'longitude': lng, 'inspection_date': day, 'original_score': score,
            'risk_score': score, 'priority_violations': 0, 'priority_foundation_violations': 0,
            'core_violations': 0, 'total_violations': 0, 'violations': [],
            'inspection_type': 'Routine', 'results': '', 'source': 'Test', 'source_url': '',
            'source_id': f'{name}-{day}', 'metro': ''}


def read_data_js(path):
    with open(path, encoding='utf-8') as f:
        return json.loads(f.read().split('window.DATA = ', 1)[1].rstrip(';\n'))


class TownKeyTest(unittest.TestCase):
    def test_spellings_of_one_town_share_a_key(self):
        for group in (('St. Petersburg', 'St Petersburg', 'Saint Petersburg', 'St.Petersburg',
                       'ST. PETERSBURG', 'Saint  Petersburg'),
                      ('Winston-Salem', 'Winston Salem', 'WinstonSalem'),
                      ('Mount Pleasant', 'Mt Pleasant', 'Mt. Pleasant'),
                      ('Fort Worth', 'Ft Worth', 'Ft. Worth'),
                      ('North Little Rock', 'N Little Rock', 'N. Little Rock'),
                      ('Atlantic Beach', 'Atlantic Bch'),
                      ('Dearborn Heights', 'Dearborn Hts'),
                      ("O'Fallon", 'OFallon', 'O’Fallon'),
                      ('Silver Spring', 'Silver\xa0Spring'),
                      ('Port St. Lucie', 'Port Saint Lucie', 'Port St Lucie')):
            keys = {cs.town_key(c) for c in group}
            self.assertEqual(len(keys), 1, group)

    def test_different_towns_keep_different_keys(self):
        for a, b in (('Port Allen', 'Point Allen'), ('Lake City', 'Lake'), ('North', 'N'),
                     ('West', 'W'), ('Beach Park', 'Bch Park'), ('Springs', 'Spgs'),
                     ('Lake Park', 'Lake Pk'), ('Dallas', 'Dalton'), ('Northport', 'N Port'),
                     ('St. Paul', 'St. Pauls'), ('Mount Vernon', 'Vernon')):
            self.assertNotEqual(cs.town_key(a), cs.town_key(b), (a, b))
        self.assertEqual(cs.town_key(''), '')
        self.assertEqual(cs.town_key(None), '')

    def test_tidy_takes_typing_slips_out(self):
        self.assertEqual(cs.tidy('Dewey  Beach'), 'Dewey Beach')
        self.assertEqual(cs.tidy(' Tampa, '), 'Tampa')
        self.assertEqual(cs.tidy('St.Petersburg'), 'St. Petersburg')
        self.assertEqual(cs.tidy('Silver\xa0Spring'), 'Silver Spring')
        self.assertEqual(cs.tidy('St. Cloud'), 'St. Cloud')

    def test_page_slug_is_the_sites_own(self):
        self.assertEqual(cs.page_slug('St. Petersburg'), 'st-petersburg')
        self.assertEqual(cs.page_slug('Winston-Salem'), cs.page_slug('Winston Salem'))
        self.assertEqual(cs.page_slug("O'Fallon"), 'ofallon')
        self.assertEqual(cs.page_slug('Coeur d’Alene'), 'coeur-dalene')


class BuildAliasesTest(unittest.TestCase):
    def test_the_most_common_spelling_is_shown(self):
        table, apart = cs.build_aliases(seen(('FL', 'Saint Augustine', 400), ('FL', 'St Augustine', 60),
                                             ('FL', 'St. Augustine', 90), ('GA', 'St Augustine', 3)))
        self.assertEqual(table, {'FL': {'St Augustine': 'Saint Augustine',
                                        'St. Augustine': 'Saint Augustine'}})
        self.assertEqual(apart, [])

    def test_states_are_never_folded_together(self):
        table, _ = cs.build_aliases(seen(('TX', 'Mt Pleasant', 200), ('SC', 'Mount Pleasant', 500)))
        self.assertEqual(table, {})

    def test_spellings_that_share_a_page_address_show_the_fuller_one(self):
        table, _ = cs.build_aliases(seen(('NC', 'Winston Salem', 800), ('NC', 'Winston-Salem', 90),
                                         ('MN', 'St Cloud', 300), ('MN', 'St. Cloud', 20),
                                         ('MI', 'Hanover Twp', 40), ('MI', 'Hanover Twp.', 3)))
        self.assertEqual(table['NC'], {'Winston Salem': 'Winston-Salem'})
        self.assertEqual(table['MN'], {'St Cloud': 'St. Cloud'})
        # a full stop after 'Twp' is no fuller: the common one stays
        self.assertEqual(table['MI'], {'Hanover Twp.': 'Hanover Twp'})

    def test_a_spelling_with_a_slip_is_never_shown(self):
        table, _ = cs.build_aliases(seen(('DE', 'Dewey  Beach', 30), ('DE', 'Dewey Beach', 2)))
        self.assertEqual(table, {'DE': {'Dewey  Beach': 'Dewey Beach'}})
        # every spelling has one: the town is shown without it
        table, _ = cs.build_aliases(seen(('FL', 'St.Cloud', 5), ('FL', 'St.Cloud,', 2)))
        self.assertEqual(table, {'FL': {'St.Cloud': 'St. Cloud', 'St.Cloud,': 'St. Cloud'}})

    def test_spellings_far_apart_are_left_alone(self):
        table, apart = cs.build_aliases(seen(
            ('AR', 'Dewitt', 40, (34.29, -91.34)), ('AR', 'De Witt', 6, (35.30, -91.20)),
            ('AR', 'Mt Ida', 5, (34.56, -93.63)), ('AR', 'Mount Ida', 30, (34.55, -93.64)),
            ('AR', 'Ft Smith', 9), ('AR', 'Fort Smith', 600, (35.38, -94.40))))
        # 112 km apart: two places; 1 km apart: one; no pin on one side: one
        self.assertEqual(table, {'AR': {'Ft Smith': 'Fort Smith', 'Mt Ida': 'Mount Ida'}})
        self.assertEqual([(a[0], a[1], a[2]) for a in apart], [('AR', 'De Witt', 'Dewitt')])
        self.assertGreater(apart[0][4], cs.MAX_KM)

    def test_joined_words_fold_only_where_the_pins_show_one_place(self):
        # Alabama has a Lake View (Tuscaloosa County) and a Lakeview (DeKalb
        # County): words joined or split are one town only on evidence
        table, apart = cs.build_aliases(seen(
            ('AL', 'Lake View', 20, (33.28, -87.14)), ('AL', 'Lakeview', 4),
            ('FL', 'Winter Park', 300, (28.60, -81.34)), ('FL', 'Winterpark', 3, (28.60, -81.35)),
            ('KY', 'La Grange', 60, (38.41, -85.38)), ('KY', 'Lagrange', 30, (38.56, -85.38)),
            ('NC', 'Winston-Salem', 800), ('NC', 'Winston Salem', 90), ('NC', 'Winstonsalem', 1),
            ('SC', 'Mount Pleasant', 400, (32.83, -79.83)), ('SC', 'Mt.Pleasant', 2, (33.01, -79.83)),
            ('PA', 'Mc Clure', 30, (40.71, -77.31)), ('PA', 'Mcclure', 3)))
        self.assertEqual(table, {
            'FL': {'Winterpark': 'Winter Park'},            # a kilometre apart
            'NC': {'Winston Salem': 'Winston-Salem'},       # the same words: no pins needed
            'SC': {'Mt.Pleasant': 'Mount Pleasant'},        # the same words, 20 km: inside MAX_KM
        })
        left = {(a[0], a[1]): a[4] for a in apart}
        self.assertEqual(set(left), {('AL', 'Lakeview'), ('KY', 'Lagrange'), ('NC', 'Winstonsalem'),
                                     ('PA', 'Mcclure')})
        self.assertIsNone(left[('AL', 'Lakeview')])         # no pin: cannot tell
        self.assertIsNone(left[('NC', 'Winstonsalem')])
        self.assertGreater(left[('KY', 'Lagrange')], cs.MAX_KM_JOINED)   # 17 km: two places
        self.assertLess(left[('KY', 'Lagrange')], cs.MAX_KM)
        # a fold the table already holds (made on pins, or by hand) stays
        kept, apart = cs.build_aliases(seen(('AL', 'Lake View', 20), ('AL', 'Lakeview', 4)),
                                       {'AL': {'Lakeview': 'Lake View'}})
        self.assertEqual(kept, {'AL': {'Lakeview': 'Lake View'}})
        self.assertEqual(apart, [])

    def test_same_words(self):
        for a, b in (('St. Petersburg', 'Saint Petersburg'), ('St.Petersburg', 'St Petersburg'),
                     ('Winston-Salem', 'Winston Salem'), ('N.Lauderdale', 'North Lauderdale'),
                     ('Mt.Olivet', 'Mount Olivet'), ("O'Fallon", 'OFallon'), ('McKENZIE', 'Mckenzie'),
                     ('Atlantic Bch', 'Atlantic Beach')):
            self.assertTrue(cs.same_words(a, b), (a, b))
            self.assertEqual(cs.town_key(a), cs.town_key(b), (a, b))
        for a, b in (('Lake View', 'Lakeview'), ('Winston Salem', 'Winstonsalem'), ('Mc Kenzie', 'Mckenzie'),
                     ('De Witt', 'Dewitt'), ('La Grange', 'Lagrange'), ('Stpetersburg', 'St. Petersburg')):
            self.assertFalse(cs.same_words(a, b), (a, b))
            self.assertEqual(cs.town_key(a), cs.town_key(b), (a, b))

    def test_a_town_keeps_the_name_the_table_gives_it(self):
        first, _ = cs.build_aliases(seen(('FL', 'St. Petersburg', 800), ('FL', 'St Petersburg', 150)))
        self.assertEqual(first, {'FL': {'St Petersburg': 'St. Petersburg'}})
        # later the other spelling is the common one (a refresh on old code),
        # a third turns up, and the stored rows of the shown one are few
        later = seen(('FL', 'St. Petersburg', 3), ('FL', 'St Petersburg', 900), ('FL', 'Saint Petersburg', 50))
        table, _ = cs.build_aliases(later, first)
        self.assertEqual(table, {'FL': {'Saint Petersburg': 'St. Petersburg',
                                        'St Petersburg': 'St. Petersburg'}})
        # and when the shown spelling is in no stored row at all
        table, _ = cs.build_aliases(seen(('FL', 'Saint Petersburg', 50)), first)
        self.assertEqual(table['FL']['Saint Petersburg'], 'St. Petersburg')
        # a second run adds nothing
        again, _ = cs.build_aliases(later, table)
        self.assertEqual(again, table)

    def test_a_hand_edit_is_kept(self):
        mine = {'SC': {'Mount Pleasant': 'Mt. Pleasant'}}
        table, _ = cs.build_aliases(seen(('SC', 'Mount Pleasant', 500), ('SC', 'Mt Pleasant', 20),
                                         ('SC', 'Mt. Pleasant', 1)), mine)
        self.assertEqual(table, {'SC': {'Mount Pleasant': 'Mt. Pleasant', 'Mt Pleasant': 'Mt. Pleasant'}})

    def test_no_chains_and_nothing_shown_as_itself(self):
        settled = cs._settled({'FL': {'A': 'B', 'B': 'C', 'C': 'C', 'D': 'D'}, 'GA': {'X': 'X'}})
        self.assertEqual(settled, {'FL': {'A': 'C', 'B': 'C'}})

    def test_spellings_reads_the_embedded_records_and_the_index(self):
        records = [{'c': 'St Petersburg', 's': 'FL', 'lt': 27.7, 'ln': -82.6},
                   {'c': 'St Petersburg', 's': 'FL', 'lt': 27.9, 'ln': -82.8},
                   {'c': 'St Petersburg', 's': 'FL'},
                   {'c': 'Tampa', 's': 'FLORIDA', 'lt': 27.9, 'ln': -82.4},   # not a state code
                   {'c': '', 's': 'FL'}]
        index = [{'city': 'St Petersburg', 'state': 'FL', 'restaurant_count': 147},
                 {'city': 'St. Petersburg', 'state': 'FL', 'restaurant_count': 828},
                 {'city': 'Ada', 'state': 'OK', 'restaurant_count': None}]
        got = cs.spellings(records, index)
        self.assertEqual(set(got), {('FL', 'St Petersburg'), ('FL', 'St. Petersburg')})
        self.assertEqual(got[('FL', 'St Petersburg')]['n'], 147)     # the database's count
        self.assertAlmostEqual(got[('FL', 'St Petersburg')]['pin'][0], 27.8)
        self.assertEqual(got[('FL', 'St. Petersburg')], {'n': 828, 'pin': None})


class SeedTest(unittest.TestCase):
    def database(self):
        db = sqlite3.connect(':memory:')
        self.addCleanup(db.close)
        db.executescript(dp.D1_SCHEMA_SQL)
        rows = [(f'a{k:015d}', f'Place {k}', 'St. Petersburg', 'FL', 27.77 + k / 10000) for k in range(30)]
        rows += [(f'b{k:015d}', f'Other {k}', 'St Petersburg', 'FL', 27.78 + k / 10000) for k in range(8)]
        rows += [(f'c{k:015d}', f'Third {k}', 'Saint Petersburg', 'FL', None) for k in range(2)]
        rows += [('d' * 16, 'Far Away', 'St Petersburg', 'RU', None),          # another state's
                 ('e' * 16, 'Twin City', 'Winston Salem', 'NC', 36.1)]
        for rid, name, city, state, lat in rows:
            db.execute('INSERT INTO restaurants (id, name, address, city, state, zip, lat, lng, '
                       'inspection_date, risk_score, weighted_score, vetted_grade, inspection_count, '
                       'source, updated_at) VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)',
                       (rid, name, '1 Main St', city, state, '33701', lat, -82.64 if lat else None,
                        '2026-11-01', 95, 95, 'A', 1, 'Test', '2026-11-02T00:00:00Z'))
        db.commit()
        return db

    @staticmethod
    def dump(db):
        return list(db.execute('SELECT id, name, address, city, state, lat, inspection_date, '
                               'weighted_score, vetted_grade, updated_at FROM restaurants ORDER BY id'))

    def test_the_seed_renames_the_city_and_nothing_else(self):
        db = self.database()
        before = self.dump(db)
        sql = cs.seed_sql(TABLE)
        self.assertEqual(sql.count('UPDATE restaurants SET city'), 3)
        self.assertTrue(sql.rstrip().endswith(dp.D1_CITY_INDEX_SQL.rstrip()))
        self.assertLess(max(len(line) for line in sql.split(';')), 90_000)   # D1's statement cap
        db.executescript(sql)
        after = self.dump(db)
        self.assertEqual([r[:3] + r[4:] for r in after], [r[:3] + r[4:] for r in before])
        cities = dict(db.execute('SELECT city || "|" || state, COUNT(*) FROM restaurants GROUP BY 1'))
        self.assertEqual(cities, {'St. Petersburg|FL': 40, 'St Petersburg|RU': 1, 'Winston-Salem|NC': 1})
        # the city index now holds the town once, with every pinned place
        self.assertEqual(db.execute('SELECT city, state, restaurant_count FROM city_index').fetchall(),
                         [('St. Petersburg', 'FL', 38)])
        # loading it again changes nothing
        db.executescript(sql)
        self.assertEqual(self.dump(db), after)

    def test_each_rename_reads_the_city_index_not_the_table(self):
        db = self.database()
        plan = ' '.join(str(row) for row in db.execute(
            "EXPLAIN QUERY PLAN UPDATE restaurants SET city = 'St. Petersburg' "
            "WHERE city = 'St Petersburg' AND state = 'FL'"))
        self.assertIn('idx_restaurants_city', plan)
        self.assertNotIn('SCAN restaurants', plan.replace('SCAN TABLE', 'SCAN'))

    def test_quotes_in_a_name_are_escaped(self):
        sql = cs.seed_sql({'MO': {'OFallon': "O'Fallon"}})
        self.assertIn("SET city = 'O''Fallon' WHERE city = 'OFallon' AND state = 'MO';", sql)

    def test_city_sizes_count_a_folded_spelling_under_its_town(self):
        doc = {'updated': '2026-12-12', 'total': 1000,
               'sizes': {'St. Petersburg|FL': 828, 'Tampa|FL': 900, 'St Petersburg|FL': 147,
                         'Saint Petersburg|FL': 57, 'Winston Salem|NC': 893, 'St Petersburg|RU': 4}}
        moved = cs.fold_sizes(doc, TABLE)
        self.assertEqual(moved, 147 + 57 + 893)
        self.assertEqual(doc['sizes'], {'St. Petersburg|FL': 1032, 'Tampa|FL': 900,
                                        'Winston-Salem|NC': 893, 'St Petersburg|RU': 4})
        self.assertEqual(list(doc['sizes'])[0], 'St. Petersburg|FL')    # largest first
        self.assertEqual(doc['total'], 1000)
        self.assertEqual(cs.fold_sizes(doc, TABLE), 0)                  # nothing left to move

    def test_the_commands_write_the_table_the_seed_and_the_sizes(self):
        import gzip
        records = [{'i': f'{k:016x}', 'n': f'P{k}', 'c': 'St Petersburg' if k % 4 else 'St. Petersburg',
                    's': 'FL', 'lt': 27.77, 'ln': -82.64} for k in range(12)]
        index = {'cities': [{'city': f'Town {k}', 'state': 'TX', 'restaurant_count': 30}
                            for k in range(cs.MIN_INDEX_CITIES)]
                 + [{'city': 'St. Petersburg', 'state': 'FL', 'restaurant_count': 828},
                    {'city': 'St Petersburg', 'state': 'FL', 'restaurant_count': 147}]}
        with tempfile.TemporaryDirectory() as d:
            paths = {k: os.path.join(d, k) for k in ('data.js', 'index.json', 'table.json', 'sizes.json', 'seed.gz')}
            with open(paths['data.js'], 'w') as f:
                f.write('window.DATA = ' + json.dumps(records) + ';\n')
            with open(paths['index.json'], 'w') as f:
                json.dump(index, f)
            with open(paths['sizes.json'], 'w') as f:
                json.dump({'updated': 'x', 'total': 975, 'sizes': {'St. Petersburg|FL': 828,
                                                                    'St Petersburg|FL': 147}}, f)
            with mock.patch('builtins.print'):
                cs.main(['table', '--data-js', paths['data.js'], '--index', paths['index.json'],
                         '--table', paths['table.json'], '--write'])
                cs.main(['seed', '--table', paths['table.json'], '--sizes', paths['sizes.json'],
                         '--seed', paths['seed.gz'], '--write'])
            with open(paths['table.json']) as f:
                doc = json.load(f)
            self.assertEqual(doc['aliases'], {'FL': {'St Petersburg': 'St. Petersburg'}})
            self.assertEqual(dp._city_aliases(paths['table.json']), doc['aliases'])
            with gzip.open(paths['seed.gz'], 'rt') as f:
                self.assertIn("WHERE city = 'St Petersburg' AND state = 'FL';", f.read())
            with open(paths['sizes.json']) as f:
                raw = f.read()
            self.assertTrue(raw.endswith('\n'))
            self.assertEqual(json.loads(raw)['sizes'], {'St. Petersburg|FL': 975})

    def test_a_short_index_answer_stops_the_run(self):
        with tempfile.TemporaryDirectory() as d:
            path = os.path.join(d, 'index.json')
            with open(path, 'w') as f:
                json.dump({'cities': [{'city': 'Tampa', 'state': 'FL', 'restaurant_count': 9}]}, f)
            with self.assertRaises(SystemExit):
                cs._index_rows(path)


class PipelineOutputTest(unittest.TestCase):
    """The town is renamed where a record is written; the id still hashes
    the city as the source typed it."""

    def setUp(self):
        patch = mock.patch.object(dp, '_CITY_ALIASES', TABLE)
        patch.start()
        self.addCleanup(patch.stop)

    def test_canonical_city(self):
        self.assertEqual(dp.canonical_city('St Petersburg', 'FL'), 'St. Petersburg')
        self.assertEqual(dp.canonical_city('St Petersburg', 'Florida'), 'St. Petersburg')
        self.assertEqual(dp.canonical_city('St. Petersburg', 'FL'), 'St. Petersburg')
        self.assertEqual(dp.canonical_city('St Petersburg', 'RU'), 'St Petersburg')   # another state's
        self.assertEqual(dp.canonical_city('Tampa', 'FL'), 'Tampa')
        self.assertEqual(dp.canonical_city('', 'FL'), '')
        self.assertEqual(dp.canonical_city('Tampa', None), 'Tampa')

    def test_data_js_shows_one_town_and_ids_do_not_move(self):
        recs = [insp('Blue Plate', 'St Petersburg', 'FL'), insp('Corner Cafe', 'St. Petersburg', 'FL'),
                insp('Third Place', 'Saint Petersburg', 'Florida'), insp('Twin City', 'Winston Salem', 'NC')]
        with tempfile.TemporaryDirectory() as d:
            out = os.path.join(d, 'data.js')
            dp.write_data_js(recs, out)
            data = {r['n']: r for r in read_data_js(out)}
        self.assertEqual({r['c'] for r in data.values()}, {'St. Petersburg', 'Winston-Salem'})
        for r in recs:
            self.assertEqual(data[r['name']]['i'],
                             dp.make_restaurant_id(r['name'], r['address'], r['city']), r['name'])
        self.assertEqual(recs[0]['city'], 'St Petersburg')     # the record itself is untouched

    def test_a_kept_record_is_healed_and_updated_under_its_old_id(self):
        old_id = dp.make_restaurant_id('Blue Plate', '1 Main St', 'St Petersburg')
        with tempfile.TemporaryDirectory() as d:
            out = os.path.join(d, 'data.js')
            dp.write_data_js([insp('Blue Plate', 'St Petersburg', 'FL', day='2026-10-01'),
                              insp('Kept Diner', 'Saint Petersburg', 'FL', day='2026-10-05')], out)
            # a file written before the table: the old spellings are in it
            kept = read_data_js(out)
            for r in kept:
                r['c'] = {'Blue Plate': 'St Petersburg', 'Kept Diner': 'Saint Petersburg'}[r['n']]
            with open(out, 'w') as f:
                f.write('window.DATA = ' + json.dumps(kept) + ';\n')
            dp.write_data_js([insp('Blue Plate', 'St Petersburg', 'FL', day='2026-11-20', score=82)], out,
                             merge_from=out)
            data = {r['n']: r for r in read_data_js(out)}
        self.assertEqual(len(data), 2)
        self.assertEqual(data['Blue Plate']['i'], old_id)
        self.assertEqual(data['Blue Plate']['d'], '2026-11-20')
        self.assertEqual(data['Blue Plate']['c'], 'St. Petersburg')
        self.assertEqual(data['Kept Diner']['c'], 'St. Petersburg')      # not fetched this run

    def test_one_town_is_one_bucket_for_the_embed_share(self):
        # Two spellings were two "cities", each with a floor of its own.
        old_budget, old_floor = dp.EMBED_BUDGET, dp.EMBED_CITY_FLOOR
        dp.EMBED_BUDGET, dp.EMBED_CITY_FLOOR = 0, 3
        try:
            recs = [insp(f'A{k}', 'St Petersburg', 'FL', day=f'2026-11-{k + 1:02d}') for k in range(6)]
            recs += [insp(f'B{k}', 'St. Petersburg', 'FL', day=f'2026-10-{k + 1:02d}') for k in range(6)]
            with tempfile.TemporaryDirectory() as d:
                out = os.path.join(d, 'data.js')
                dp.write_data_js(recs, out)
                data = read_data_js(out)
        finally:
            dp.EMBED_BUDGET, dp.EMBED_CITY_FLOOR = old_budget, old_floor
        self.assertEqual(len(data), 3)
        self.assertEqual({r['c'] for r in data}, {'St. Petersburg'})

    def test_d1_stores_the_shown_town_under_the_same_id(self):
        rec = insp('Blue Plate', 'St Petersburg', 'FL')
        rid = dp.make_restaurant_id('Blue Plate', '1 Main St', 'St Petersburg')
        with tempfile.TemporaryDirectory() as d:
            out = os.path.join(d, 'x.sql')
            dp.write_d1_sql([rec, insp('Twin City', 'Winston Salem', 'North Carolina')], out)
            with open(out) as f:
                sql = f.read()
        db = sqlite3.connect(':memory:')
        self.addCleanup(db.close)
        db.executescript(sql)
        self.assertEqual(db.execute('SELECT id, city, state FROM restaurants ORDER BY name').fetchall(),
                         [(rid, 'St. Petersburg', 'FL'),
                          (dp.make_restaurant_id('Twin City', '1 Main St', 'Winston Salem'),
                           'Winston-Salem', 'NC')])
        self.assertEqual(db.execute('SELECT restaurant_id FROM inspections WHERE restaurant_id = ?',
                                    (rid,)).fetchall(), [(rid,)])

    def test_a_missing_table_changes_nothing_and_stops_nothing(self):
        with tempfile.TemporaryDirectory() as d, self.assertLogs(dp.log, 'WARNING') as logs:
            self.assertEqual(dp._city_aliases(os.path.join(d, 'none.json')), {})
            bad = os.path.join(d, 'bad.json')
            with open(bad, 'w') as f:
                f.write('{not json')
            self.assertEqual(dp._city_aliases(bad), {})
        self.assertEqual(len(logs.output), 2)
        with mock.patch.object(dp, '_CITY_ALIASES', {}):
            self.assertEqual(dp.canonical_city('St Petersburg', 'FL'), 'St Petersburg')


class CommittedTableTest(unittest.TestCase):
    """data/city_aliases.json as shipped."""

    @classmethod
    def setUpClass(cls):
        with open(dp.CITY_ALIASES_PATH, encoding='utf-8') as f:
            cls.doc = json.load(f)
        cls.table = cls.doc['aliases']

    def test_shape(self):
        self.assertGreaterEqual(sum(len(m) for m in self.table.values()), 300)
        for st, m in self.table.items():
            self.assertRegex(st, r'^[A-Z]{2}$')
            self.assertIn(st, set(dp.US_STATE_CODES.values()), st)
            for city, shown in m.items():
                self.assertNotEqual(city, shown)
                self.assertNotIn(shown, m, f'{st}: {city!r} is shown as {shown!r}, itself folded')   # no chains
                if cs.HAND_FOLDS.get(st, {}).get(city) != shown:
                    self.assertEqual(cs.town_key(city), cs.town_key(shown), (st, city, shown))
                self.assertEqual(cs.tidy(shown), shown, (st, shown))
                self.assertTrue(shown.strip())

    def test_the_pipeline_reads_it(self):
        with mock.patch.object(dp, '_CITY_ALIASES', None):
            self.assertEqual(dp._city_aliases(), self.table)
            self.assertEqual(dp.canonical_city('St Petersburg', 'FL'), 'St. Petersburg')
            self.assertEqual(dp.canonical_city('Winston Salem', 'NC'), 'Winston-Salem')
            self.assertEqual(dp.canonical_city('Mt Pleasant', 'SC'), 'Mount Pleasant')
            # New York's state file shortens town names (2026-12-28)
            self.assertEqual(dp.canonical_city('Saratoga Spgs.', 'NY'), 'Saratoga Springs')
            self.assertEqual(dp.canonical_city('No. Tonawanda', 'NY'), 'North Tonawanda')
            self.assertEqual(dp.canonical_city('Ft. Edward', 'NY'), 'Fort Edward')
            self.assertEqual(dp.canonical_city('Fort Edward', 'NY'), 'Fort Edward')

    def test_building_it_again_adds_nothing(self):
        # every spelling the table knows, at one place each: nothing new folds
        known = {}
        for st, m in self.table.items():
            for city, shown in m.items():
                known[(st, city)] = {'n': 1, 'pin': None}
                known[(st, shown)] = {'n': 1, 'pin': None}
        again, apart = cs.build_aliases(known, self.table)
        self.assertEqual(again, self.table)
        self.assertEqual(apart, [])


if __name__ == '__main__':
    unittest.main()
