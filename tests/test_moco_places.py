"""Montgomery County MD: one place, one record. The fetcher's cleaning of the
town, address and name, the alias file, fetch_montgomery, and
scripts/moco_places.py (which spellings are one place, the plan, the seed
against a local copy of the schema, data.js, storefront pins, city sizes).
No network. Places and inspection numbers here are made up."""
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
import moco_places as mp          # noqa: E402

NBSP = '\xa0'


def key_of(name, address, city, z):
    return dp._moco_spelling(name, address, city, z)[1]


def variant(num, name, address, city, z, day, seen):
    """A row of the county's table: one spelling of one inspection."""
    return {'inspection_number': str(num), 'business_name': name, 'address': address, 'city': city,
            'zip': z, 'inspection_start_date': f'{day}T00:00:00.000',
            'last_seen': f'{seen}T08:00:00.000Z'}


def stored(name, address, city, z, visits, vg='A', point=(39.0, -77.1)):
    """A stored place as moco_places.stored_rows hands it over. visits:
    (inspection number, day, score[, type])."""
    rid = dp.make_restaurant_id(name, address, city)
    insp = [{'id': f"{rid}_{v[1].replace('-', '')}", 'inspection_date': v[1], 'risk_score': v[2],
             'original_score': None, 'inspection_type': v[3] if len(v) > 3 else 'Comprehensive',
             'results': 'Pass', 'violations': [], 'source_id': f'moco_{v[0]}'} for v in visits]
    newest = max(insp, key=lambda i: i['inspection_date'])
    return {'id': rid, 'name': name, 'address': address, 'city': city, 'zip': z, 'state': 'MD',
            'source': mp.SOURCE, 'inspection_date': newest['inspection_date'],
            'risk_score': newest['risk_score'],
            'weighted_score': dp._weighted_from_history(mp._hist(insp)), 'vetted_grade': vg,
            'inspection_count': len(insp), 'lat': point and point[0], 'lng': point and point[1],
            'inspections': insp}


# ── the fetcher's cleaning ───────────────────────────────────────────────────
class TownTest(unittest.TestCase):
    def test_one_town_however_it_is_typed(self):
        for typed in ('SILVER SPRING', f'Silver{NBSP}Spring', 'silver  spring', ' Silver Spring ',
                      'Silver Spring, MD', 'Silver Spring, MD 20910', 'Silver Spring.'):
            self.assertEqual(dp._moco_town(typed), 'Silver Spring', repr(typed))

    def test_abbreviations_and_typos(self):
        self.assertEqual(dp._moco_town('N. Bethesda'), 'North Bethesda')
        self.assertEqual(dp._moco_town('Mt Airy'), 'Mount Airy')
        self.assertEqual(dp._moco_town('Montg. Village'), 'Montgomery Village')
        self.assertEqual(dp._moco_town('Gaitherburg'), 'Gaithersburg')
        self.assertEqual(dp._moco_town('Rockviile'), 'Rockville')
        self.assertEqual(dp._moco_town('Tokoma Park'), 'Takoma Park')

    def test_towns_that_look_alike_stay_apart(self):
        for town in ('Beltsville', 'Beallsville', 'Poolesville', 'Colesville', 'Bethesda',
                     'North Bethesda', 'Potomac', 'North Potomac'):
            self.assertEqual(dp._moco_town(town.upper()), town)

    def test_a_cell_that_holds_no_town_takes_the_zips(self):
        for typed in ('', None, 'Not Provided', 'MD', 'Maryland', 'Be', '441 S Frederick Ave'):
            self.assertEqual(dp._moco_town(typed, '20877'), 'Gaithersburg', repr(typed))
            self.assertEqual(dp._moco_town(typed, ''), dp.MOCO_NO_TOWN, repr(typed))
            self.assertEqual(dp._moco_town(typed, '99999'), dp.MOCO_NO_TOWN, repr(typed))

    def test_a_town_the_list_does_not_know_ships_as_typed(self):
        self.assertEqual(dp._moco_town('SMALLVILLE'), 'Smallville')
        self.assertEqual(dp._moco_town('Smallville', '20850'), 'Smallville')

    def test_every_zip_town_is_a_listed_town(self):
        for z, town in dp.MOCO_ZIP_TOWNS.items():
            self.assertRegex(z, r'^20\d{3}$')
            self.assertIn(town, dp.MOCO_TOWNS)
        self.assertEqual(len(set(dp.MOCO_TOWNS)), len(dp.MOCO_TOWNS))
        for town in dp.MOCO_TOWNS:
            self.assertEqual(dp._moco_town(town), town)


class AddressAndNameTest(unittest.TestCase):
    def test_address_marks_that_vary_between_licence_records(self):
        for typed, want in (
                ('11845 Old Georgetown Rd.', '11845 Old Georgetown Rd'),
                ('2130 E. RANDOLPH RD.', '2130 E Randolph Rd'),
                ('S.Frederick Ave', 'S Frederick Ave'),
                ('949 University Blvd., E.', '949 University Blvd, E'),
                ('11161 New Hampshire Ave ,Ste 110', '11161 New Hampshire Ave, Ste 110'),
                (f'900{NBSP}Ellsworth  Dr,', '900 Ellsworth Dr'),
                ('1 4TH ST', '1 4th St'),
                ('12 Main St Ste 1.5', '12 Main St Ste 1.5'),
                ('', ''), (None, '')):
            self.assertEqual(dp._moco_address(typed), want, repr(typed))

    def test_cleaning_an_address_twice_changes_nothing(self):
        for typed in ('2130 E. RANDOLPH RD.', '949 University Blvd., E.', '1 4TH ST', '5058-B Nicholson Ln.'):
            once = dp._moco_address(typed)
            self.assertEqual(dp._moco_address(once), once)

    def test_the_trade_name_after_dba(self):
        for typed, want in (
                ('Jane Roe dba Blue Plate', 'Blue Plate'),
                ('ROE HOLDINGS LLC DBA: BLUE PLATE', 'Blue Plate'),
                ('Roe Holdings, d/b/a Blue Plate', 'Blue Plate'),
                ('Roe Holdings T/A Blue Plate', 'Blue Plate'),
                ('DBA Lounge', 'DBA Lounge'),                  # nothing before it: a name
                ('Blue Plate dba', 'Blue Plate'),              # nothing after it
                ('Tabard Inn', 'Tabard Inn')):                 # 'ta' inside a word
            self.assertEqual(dp._moco_name(typed), want, repr(typed))

    def test_capitals_apostrophes_and_spacing(self):
        for typed, want in (
                ("ROSA'S KITCHEN", "Rosa's Kitchen"),
                ("Rosa'S Kitchen", "Rosa's Kitchen"),
                ('Rosa\u2019s  Kitchen ,', "Rosa's Kitchen"),
                ('SMOKE BBQ LLC', 'Smoke BBQ LLC'),
                ('Taco Rey Ii', 'Taco Rey II'),
                ('McDonalds #123', 'McDonalds #123'),          # typed in mixed case: as typed
                ('', ''), (None, '')):
            self.assertEqual(dp._moco_name(typed), want, repr(typed))

    def test_cleaning_a_name_twice_changes_nothing(self):
        for typed in ("ROSA'S KITCHEN", 'Jane Roe dba Blue Plate', 'SMOKE BBQ LLC', 'Taco Rey Ii'):
            once = dp._moco_name(typed)
            self.assertEqual(dp._moco_name(once), once)


class SpellingTest(unittest.TestCase):
    def test_the_key_ignores_case_punctuation_and_spacing(self):
        a = key_of("PAPA LUIGI'S PIZZA", '900 Ash Dr.', 'GERMANTOWN', '20874')
        b = key_of('Papa Luigis Pizza', '900 ash dr', f'German{NBSP}town', '20874')
        self.assertEqual(a, b)
        self.assertEqual(a, 'papaluigispizza|900ashdr|z:20874')

    def test_the_key_tells_zips_names_and_addresses_apart(self):
        base = key_of('Blue Plate', '1 Main St', 'Rockville', '20850')
        self.assertNotEqual(base, key_of('Blue Plate', '1 Main St', 'Rockville', '20852'))
        self.assertNotEqual(base, key_of('Blue Plate 2', '1 Main St', 'Rockville', '20850'))
        self.assertNotEqual(base, key_of('Blue Plate', '11 Main St', 'Rockville', '20850'))

    def test_without_a_zip_the_town_stands_in(self):
        self.assertEqual(key_of('Blue Plate', '1 Main St', 'ROCKVILLE', 'Not Provided'),
                         'blueplate|1mainst|t:rockville')
        self.assertEqual(key_of('Blue Plate', '1 Main St', 'Rockville', ''),
                         key_of('Blue Plate', '1 Main St.', 'Rockville', None))

    def test_a_listed_spelling_ships_under_its_place(self):
        canon = ["Papa Luigi's Pizza", '900 Ash Dr', 'Germantown']
        aliases = {key_of('Papa Luigi Pizza #0668', '900 Ash Drive', 'Germantown', '20874'): canon}
        self.assertEqual(dp._moco_place('PAPA LUIGI PIZZA #0668', '900 Ash Drive.', 'GERMANTOWN', '20874',
                                        aliases), tuple(canon))
        # another shop of the chain is not that place
        self.assertEqual(dp._moco_place('PAPA LUIGI PIZZA #0668', '5 Oak Rd.', 'GERMANTOWN', '20874', aliases),
                         ('Papa Luigi Pizza #0668', '5 Oak Rd', 'Germantown'))


class AliasFileTest(unittest.TestCase):
    def test_the_committed_file(self):
        with open(dp.MOCO_ALIASES_PATH, encoding='utf-8') as f:
            doc = json.load(f)
        aliases = doc['aliases']
        self.assertGreaterEqual(len(aliases), dp.MOCO_ALIASES_MIN)
        self.assertEqual(doc['places'], len({tuple(v) for v in aliases.values()}))
        for key, place in aliases.items():
            self.assertRegex(key, r'^[a-z0-9]*\|[a-z0-9]*\|(?:z:\d{5}|t:[a-z0-9]*)$')
            self.assertEqual(len(place), 3, key)
            name, address, town = place
            self.assertTrue(name.strip(), key)
            self.assertNotIn(NBSP, ''.join(place), key)
            # the spelling a place ships under is one the fetcher leaves as it is
            where = key.rsplit('|', 1)[1]
            z = where[2:] if where.startswith('z:') else ''
            self.assertEqual(dp._moco_spelling(name, address, town, z)[0], tuple(place), key)

    def test_a_place_is_listed_under_its_own_spelling_too(self):
        with open(dp.MOCO_ALIASES_PATH, encoding='utf-8') as f:
            aliases = json.load(f)['aliases']
        wheres = {}
        for key, place in aliases.items():
            wheres.setdefault(tuple(place), set()).add(key.rsplit('|', 1)[1])
        for place, seen in wheres.items():
            own = {dp._moco_spelling_key(place[0], place[1], w[2:] if w.startswith('z:') else '', place[2])
                   for w in seen}
            self.assertTrue(any(aliases.get(k) == list(place) for k in own), place)

    def test_a_short_or_missing_file_stops_the_fetch(self):
        with tempfile.TemporaryDirectory() as tmp:
            short = os.path.join(tmp, 'short.json')
            with open(short, 'w', encoding='utf-8') as f:
                json.dump({'aliases': {'a|b|z:20850': ['A', 'B', 'Rockville']}}, f)
            fetched = mock.patch.object(dp, '_socrata_fetch_pages', side_effect=AssertionError('fetched'))
            with mock.patch.object(dp, '_MOCO_ALIASES', None), fetched, \
                    mock.patch.object(dp, 'MOCO_ALIASES_PATH', short):
                with self.assertRaises(RuntimeError):
                    dp._moco_aliases()
                with self.assertRaises(RuntimeError):
                    dp.fetch_montgomery('2026-11-01')
            with mock.patch.object(dp, '_MOCO_ALIASES', None), fetched, \
                    mock.patch.object(dp, 'MOCO_ALIASES_PATH', os.path.join(tmp, 'missing.json')):
                with self.assertRaises(OSError):
                    dp.fetch_montgomery('2026-11-01')

    def test_the_tool_writes_a_file_the_fetcher_reads(self):
        aliases = {f'place{n}|{n}mainst|z:20850': [f'Place {n}', f'{n} Main St', 'Rockville']
                   for n in range(dp.MOCO_ALIASES_MIN)}
        aliases['caf\u00e9|1elmst|z:20850'] = ['Caf\u00e9 "Uno"', '1 Elm St', 'Rockville']
        with tempfile.TemporaryDirectory() as tmp:
            path = os.path.join(tmp, 'aliases.json')
            mp.write_aliases(path, aliases, len(aliases))
            with open(path, encoding='utf-8') as f:
                text = f.read()
            self.assertEqual(json.loads(text)['aliases'], aliases)
            self.assertEqual(json.loads(text)['places'], len(aliases))
            self.assertEqual(text.count('\n'), len(aliases) + 7)      # a spelling a line
            with mock.patch.object(dp, '_MOCO_ALIASES', None), mock.patch.object(dp, 'MOCO_ALIASES_PATH', path):
                self.assertEqual(dp._moco_aliases(), aliases)


class FetchTest(unittest.TestCase):
    def row(self, num, name, address, city, z, day, seen, status='Pass', **out):
        rec = {'inspection_number': str(num), 'business_name': name, 'address': address, 'city': city,
               'state': 'MD', 'zip': z, 'inspection_type': 'Comprehensive',
               'inspection_start_date': f'{day}T00:00:00.000', 'status': status,
               'location': {'type': 'Point', 'coordinates': [-77.15, 39.08]},
               'last_seen': f'{seen}T08:00:00.000Z'}
        rec.update({col: 'In Compliance' for col in dp.MOCO_CATEGORIES})
        rec.update({col: 'Out of Compliance - Not in Compliance' for col in out})
        return rec

    def fetch(self, rows, aliases=None):
        with mock.patch.object(dp, '_socrata_fetch_pages', return_value=rows) as pages, \
                mock.patch.object(dp, '_moco_aliases', return_value=aliases or {}):
            out = dp.fetch_montgomery('2026-11-01')
        self.params = pages.call_args[0][1]
        return {r['source_id']: r for r in out}

    def test_a_row_ships_under_its_cleaned_spelling(self):
        out = self.fetch([self.row(9001, 'BLUE PLATE', '1 MAIN ST.', f'SILVER{NBSP}SPRING', '20910',
                                   '2026-11-20', '2026-12-12')])
        r = out['moco_9001']
        self.assertEqual((r['name'], r['address'], r['city'], r['state'], r['zip']),
                         ('Blue Plate', '1 Main St', 'Silver Spring', 'MD', '20910'))
        self.assertEqual((r['inspection_date'], r['risk_score'], r['source']),
                         ('2026-11-20', 100, 'Montgomery County Open Data'))
        self.assertEqual((r['latitude'], r['longitude']), (39.08, -77.15))
        self.assertIn('inspection_number', r['source_url'])
        self.assertIn('max(:created_at) as last_seen', self.params['$select'])
        self.assertIn("inspection_start_date >= '2026-11-01'", self.params['$where'])

    def cited(self, num, seen='2026-12-12', **values):
        """A row whose named columns hold the county's own values."""
        rec = self.row(num, 'Blue Plate', '1 Main St', 'Rockville', '20850', '2026-11-20', seen)
        rec.update(values)
        return rec

    def test_a_violation_corrected_on_site_is_cited_and_scored(self):
        out = self.fetch([self.cited(9101, cold_holding_temperature='Corrected Onsite',
                                     hot_holding_temperature='Not In Compliance',
                                     proper_hand_washing='Not Observed', cooling_time_and_temperature='Not Applicable',
                                     trans_fat_ban='')])
        r = out['moco_9101']
        self.assertEqual([v[2] for v in r['violations']],
                         ['Improper cold holding temperature. Corrected on site.',
                          'Improper hot holding temperature'])
        self.assertEqual({tuple(v[:2]) for v in r['violations']}, {('temperature_control', 'priority')})
        self.assertEqual((r['risk_score'], r['priority_violations'], r['total_violations']), (90, 2, 2))
        # the same visit with nothing fixed during it scores the same
        plain = self.fetch([self.cited(9102, cold_holding_temperature='Not In Compliance',
                                       hot_holding_temperature='Not In Compliance')])['moco_9102']
        self.assertEqual(plain['risk_score'], r['risk_score'])

    def test_the_repeat_mark_ships_as_words(self):
        out = self.fetch([self.cited(9103, cold_holding_temperature='Corrected Onsite Repeat Violation',
                                     rodents_and_insects='Not In Compliance Repeat Violation',
                                     nosmoking_sign_posted='Not In Compliance')])
        self.assertEqual([v[2] for v in out['moco_9103']['violations']],
                         ['Improper cold holding temperature. Corrected on site. Repeat violation.',
                          'No-smoking sign not posted',
                          'Evidence of rodents or insects observed. Repeat violation.'])

    def test_every_value_the_county_uses_is_read(self):
        for value, tail in (('Not In Compliance', ''), ('Not In Compliance Repeat Violation', '. Repeat violation.'),
                            ('Corrected Onsite', '. Corrected on site.'),
                            ('Corrected Onsite Repeat Violation', '. Corrected on site. Repeat violation.'),
                            ('corrected on-site', '. Corrected on site.')):
            for col, phrase in dp.MOCO_CATEGORIES.items():
                self.assertEqual(dp._moco_line(col, value), phrase + tail, (col, value))
                self.assertTrue(dp.MOCO_CITED_RE.search(value), value)
        for value in ('In Compliance', 'Not Observed', 'Not Applicable', '', None):
            self.assertFalse(dp.MOCO_CITED_RE.search(value or ''), value)
        clean = self.fetch([self.cited(9104, cold_holding_temperature='Not Observed',
                                       hot_holding_temperature='Not Applicable')])['moco_9104']
        self.assertEqual((clean['violations'], clean['risk_score']), ([], 100))

    def test_a_mark_never_moves_a_tier_or_a_score(self):
        for col, phrase in dp.MOCO_CATEGORIES.items():
            want = dp.classify_violation(phrase)[:2]
            scores = set()
            for value in ('Not In Compliance', 'Not In Compliance Repeat Violation', 'Corrected Onsite',
                          'Corrected Onsite Repeat Violation'):
                (line,) = dp._moco_violations([{col: value, 'last_seen': '2026-12-12'}])
                self.assertEqual(tuple(line[:2]), want, (col, value))
                scores.add(dp.calc_risk_score([line])[0])
            self.assertEqual(len(scores), 1, col)

    def test_the_marks_are_those_of_the_newest_snapshot_that_cites_the_category(self):
        rows = [self.cited(9105, seen='2026-11-25', cold_holding_temperature='Not In Compliance',
                           proper_hand_washing='Corrected Onsite Repeat Violation'),
                self.cited(9105, seen='2026-12-12', cold_holding_temperature='Corrected Onsite',
                           proper_hand_washing='In Compliance')]
        for order in (rows, rows[::-1]):
            self.assertEqual([v[2] for v in self.fetch(order)['moco_9105']['violations']],
                             ['Improper cold holding temperature. Corrected on site.',
                              # cited in an older snapshot only: still cited, with that snapshot's marks
                              'Improper hand washing. Corrected on site. Repeat violation.'])

    def test_the_pest_line_is_a_cited_item_however_it_is_marked(self):
        import jev_reader as jr
        for value in ('Not In Compliance', 'Not In Compliance Repeat Violation', 'Corrected Onsite',
                      'Corrected Onsite Repeat Violation'):
            line = dp._moco_line('rodents_and_insects', value)
            self.assertEqual(jr.cited_pest_item(line), 'pests_unspecified', line)
        # the other fifteen lines are not pest items
        for col in dp.MOCO_CATEGORIES:
            if col != 'rodents_and_insects':
                self.assertIsNone(jr.cited_pest_item(dp._moco_line(col, 'Corrected Onsite Repeat Violation')), col)

    def test_the_countys_newest_spelling_of_an_inspection_wins(self):
        rows = [self.row(9002, 'New Name Bistro', '5 Oak Ave', 'Rockville', '20852', '2026-11-21', '2026-12-12'),
                self.row(9002, 'Old Name Cafe', '5 Oak Ave', 'Rockville', '20852', '2026-11-21', '2026-11-25')]
        for order in (rows, rows[::-1]):
            self.assertEqual(self.fetch(order)['moco_9002']['name'], 'New Name Bistro')

    def test_a_variant_out_of_compliance_or_failed_still_counts(self):
        rows = [self.row(9003, 'Blue Plate', '1 Main St', 'Rockville', '20850', '2026-11-22', '2026-12-12'),
                self.row(9003, 'Blue Plate', '1 Main St', 'Rockville', '20850', '2026-11-22', '2026-11-23',
                         status='Fail', rodents_and_insects=1)]
        r = self.fetch(rows)['moco_9003']
        self.assertEqual(r['total_violations'], 1)
        self.assertLessEqual(r['risk_score'], 65)

    def test_a_listed_spelling_ships_under_its_place(self):
        canon = ["Papa Luigi's Pizza", '900 Ash Dr', 'Germantown']
        aliases = {key_of('Papa Luigi Pizza #0668', '900 Ash Drive', 'Germantown', '20874'): canon}
        out = self.fetch([self.row(9004, 'PAPA LUIGI PIZZA #0668', '900 ASH DRIVE', 'GERMANTOWN', '20874',
                                   '2026-11-23', '2026-12-12')], aliases)
        r = out['moco_9004']
        self.assertEqual([r['name'], r['address'], r['city']], canon)

    def test_a_zip_that_is_none_and_a_town_that_is_none(self):
        out = self.fetch([
            self.row(9005, 'Far Field Grill', '10 Barn Rd', 'Boyds', 'Not Provided', '2026-11-24', '2026-12-12'),
            self.row(9006, 'Corner Bar', '3 Pine Rd', 'Not Provided', '20832-1234', '2026-11-24', '2026-12-12'),
            self.row(9007, 'No Where Truck', '', '', '', '2026-11-24', '2026-12-12'),
            self.row(9008, '  ', '4 Oak St', 'Bethesda', '20814', '2026-11-24', '2026-12-12')])
        self.assertEqual((out['moco_9005']['zip'], out['moco_9005']['city']), ('', 'Boyds'))
        self.assertEqual((out['moco_9006']['zip'], out['moco_9006']['city']), ('20832', 'Olney'))
        self.assertEqual((out['moco_9007']['zip'], out['moco_9007']['city']), ('', dp.MOCO_NO_TOWN))
        self.assertNotIn('moco_9008', out)                              # no name, nothing to ship

    def test_two_runs_give_a_place_one_id(self):
        a = self.fetch([self.row(9009, 'BLUE PLATE', '1 Main St.', 'ROCKVILLE', '20850', '2026-11-25', '2026-12-12')])
        b = self.fetch([self.row(9010, 'Blue Plate', '1 MAIN ST', f'Rock{NBSP}ville', '20850', '2026-12-01', '2026-12-12')])
        ids = {dp.make_restaurant_id(r['name'], r['address'], r['city']) for r in (a['moco_9009'], b['moco_9010'])}
        self.assertEqual(len(ids), 1)


# ── which spellings are one place ────────────────────────────────────────────
class FoldTest(unittest.TestCase):
    SEEN = '2026-12-12'

    def fold(self, variants, rows=()):
        self.spellings, _, now, live = mp.read_spellings(variants, list(rows))
        self.folds = mp.fold(self.spellings, now, live)
        return self.folds

    def live(self, *places):
        """A live inspection for each (name, address, town, zip)."""
        return [variant(100 + n, *p, '2026-11-01', self.SEEN) for n, p in enumerate(places)]

    def one(self, a, b):
        return self.folds.find(key_of(*a)) == self.folds.find(key_of(*b))

    def test_parts_of_a_name(self):
        self.assertEqual(mp.name_parts("Papa Luigi's Pizza, LLC"), ('papaluigispizza', frozenset()))
        self.assertEqual(mp.name_parts('PAPA LUIGIS PIZZA #0668'), ('papaluigispizza', frozenset({'668'})))
        self.assertEqual(mp.name_parts('The Caf\u00e9 & Grill II'), ('cafegrill', frozenset({'ii'})))
        self.assertEqual(mp.name_parts('Taco Rey #3')[1], frozenset({'3'}))

    def test_parts_of_an_address(self):
        self.assertEqual(mp.address_parts('12 Elm St Ste 100', 'Rockville'), ('12', 'elm', frozenset({'100'})))
        self.assertEqual(mp.address_parts('12 Elm Street, Rockville, MD 20850', 'Rockville'),
                         ('12', 'elm', frozenset()))
        self.assertEqual(mp.address_parts('949 University Blvd, E', 'Silver Spring'),
                         ('949', 'university', frozenset({'e'})))
        self.assertEqual(mp.address_parts('949 E University Blvd', 'Silver Spring'),
                         ('949', 'university', frozenset({'e'})))
        self.assertIsNone(mp.address_parts('Elm St', 'Rockville'))
        self.assertIsNone(mp.address_parts('', 'Rockville'))

    def test_a_suite_and_no_suite_are_one_place(self):
        a, b = ('Maple Diner', '12 Elm St Ste 100', 'Rockville', '20850'), ('MAPLE DINER LLC', '12 Elm Street', 'Rockville', '20850')
        self.fold(self.live(a, b))
        self.assertTrue(self.one(a, b))
        self.assertIn('same name and street address', {why for _, _, why in self.folds.why})

    def test_two_suites_are_two_places(self):
        a, b = ('Maple Diner', '12 Elm St Ste 100', 'Rockville', '20850'), ('Maple Diner', '12 Elm St Ste 2200', 'Rockville', '20850')
        self.fold(self.live(a, b))
        self.assertFalse(self.one(a, b))

    def test_spellings_that_contradict_each_other_join_only_where_equal(self):
        bare = ('Maple Diner', '12 Elm St', 'Rockville', '20850')
        s100, s2200 = bare[:1] + ('12 Elm St Ste 100',) + bare[2:], bare[:1] + ('12 Elm St Ste 2200',) + bare[2:]
        again = ('Maple Diner Inc', '12 Elm Street, Suite 100', 'Rockville', '20850')
        self.fold(self.live(bare, s100, s2200, again))
        self.assertFalse(self.one(bare, s100))                # which suite is the bare one? not known
        self.assertFalse(self.one(s100, s2200))
        self.assertTrue(self.one(s100, again))

    def test_a_unit_number_in_a_name_is_another_place(self):
        at = ('1 Depot Rd', 'Gaithersburg', '20877')
        three, eight, bare, two = (('Taco Rey #3',) + at, ('Taco Rey #8',) + at, ('Taco Rey',) + at,
                                   ('Taco Rey II',) + at)
        self.fold(self.live(three, eight))
        self.assertFalse(self.one(three, eight))
        self.fold(self.live(three, bare))
        self.assertFalse(self.one(three, bare))
        self.fold(self.live(two, bare))
        self.assertFalse(self.one(two, bare))

    def test_a_store_number_is_not_a_unit(self):
        a, b = ('Pizza Stop #21094', '6 Mill Rd', 'Olney', '20832'), ('Pizza Stop', '6 Mill Rd', 'Olney', '20832')
        self.fold(self.live(a, b))
        self.assertTrue(self.one(a, b))

    def test_another_zip_house_number_or_name_is_another_place(self):
        base = ('Maple Diner', '12 Elm St', 'Rockville', '20850')
        for other in (('Maple Diner', '12 Elm St', 'Rockville', '20852'),
                      ('Maple Diner', '14 Elm St', 'Rockville', '20850'),
                      ('Maple Diner', '12 Oak St', 'Rockville', '20850'),
                      ('Maple Dinette', '12 Elm St', 'Rockville', '20850')):
            self.fold(self.live(base, other))
            self.assertFalse(self.one(base, other), other)

    def test_a_rename_at_one_street_address(self):
        old, new = ('Old Name Cafe', '5 Oak Ave', 'Rockville', '20852'), ('New Name Bistro', '5 Oak Ave.', 'Rockville', '20852')
        self.fold([variant(200, *old, '2026-03-01', '2026-06-01'),
                   variant(200, *new, '2026-03-01', self.SEEN),
                   variant(201, *new, '2026-11-01', self.SEEN)])
        self.assertTrue(self.one(old, new))
        self.assertIn('renamed at the same street address', {why for _, _, why in self.folds.why})

    def test_two_names_still_in_use_at_one_address_are_two_places(self):
        a, b = ('Old Name Cafe', '5 Oak Ave', 'Rockville', '20852'), ('New Name Bistro', '5 Oak Ave', 'Rockville', '20852')
        self.fold(self.live(a, b))
        self.assertFalse(self.one(a, b))

    def test_a_spelling_whose_inspections_went_two_ways_is_left_alone(self):
        old = ('Old Name Cafe', '5 Oak Ave', 'Rockville', '20852')
        one, two = ('New Name Bistro', '5 Oak Ave', 'Rockville', '20852'), ('Other Grill', '5 Oak Ave', 'Rockville', '20852')
        self.fold([variant(200, *old, '2026-03-01', '2026-06-01'), variant(200, *one, '2026-03-01', self.SEEN),
                   variant(202, *old, '2026-04-01', '2026-06-01'), variant(202, *two, '2026-04-01', self.SEEN)])
        self.assertFalse(self.one(old, one))
        self.assertFalse(self.one(old, two))

    def test_an_address_corrected(self):
        old, new = ('Sunny Grill', '100 First St', 'Gaithersburg', '20877'), ('Sunny Grill LLC', '200 Second Ave', 'Gaithersburg', '20877')
        self.fold([variant(300, *old, '2026-03-01', '2026-06-01'), variant(300, *new, '2026-03-01', self.SEEN)])
        self.assertTrue(self.one(old, new))
        self.assertIn('address corrected', {why for _, _, why in self.folds.why})

    def test_an_address_corrected_never_crosses_a_zip_or_a_unit_number(self):
        old = ('Sunny Grill', '100 First St', 'Gaithersburg', '20877')
        for new in (('Sunny Grill', '200 Second Ave', 'Rockville', '20850'),
                    ('Sunny Grill #2', '200 Second Ave', 'Gaithersburg', '20877')):
            self.fold([variant(300, *old, '2026-03-01', '2026-06-01'), variant(300, *new, '2026-03-01', self.SEEN)])
            self.assertFalse(self.one(old, new), new)

    def test_a_stored_spelling_the_table_no_longer_holds_follows_its_inspection(self):
        # D1 holds the place under a name the county has since replaced everywhere.
        gone = stored('Old Name Cafe', '5 Oak Ave', 'Rockville', '20852', [(200, '2026-03-01', 100)])
        new = ('New Name Bistro', '5 Oak Ave', 'Rockville', '20852')
        self.fold([variant(200, *new, '2026-03-01', self.SEEN)], [gone])
        self.assertTrue(self.one(('Old Name Cafe', '5 Oak Ave', 'Rockville', '20852'), new))

    def test_the_table_lists_places_with_two_ids_under_the_newest_spelling(self):
        old, new = ('Maple Diner', '12 Elm St Ste 100', 'Rockville', '20850'), ('Maple Diner LLC', '12 Elm St', 'Rockville', '20850')
        alone = ('Quiet Cafe', '8 Fir Ct', 'Potomac', '20854')
        variants = [variant(400, *old, '2025-03-01', self.SEEN), variant(401, *new, '2026-11-01', self.SEEN),
                    variant(402, *alone, '2026-11-01', self.SEEN)]
        self.fold(variants)
        places = mp.places_of(self.spellings, self.folds)
        self.assertEqual([canon for canon, _ in places], [('Maple Diner LLC', '12 Elm St', 'Rockville')])
        table = mp.alias_table(places)
        self.assertEqual(table, {key_of(*old): ['Maple Diner LLC', '12 Elm St', 'Rockville'],
                                 key_of(*new): ['Maple Diner LLC', '12 Elm St', 'Rockville']})
        # built again, a place keeps the spelling it already ships under
        keep = {k: ['Maple Diner', '12 Elm St Ste 100', 'Rockville'] for k in table}
        again = mp.places_of(self.spellings, self.folds, keep)
        self.assertEqual([canon for canon, _ in again], [('Maple Diner', '12 Elm St Ste 100', 'Rockville')])

    def test_one_key_typed_two_ways_is_listed_too(self):
        a, b = ("Papa Luigi's Pizza", '900 Ash Dr', 'Germantown', '20874'), ('Papa Luigis Pizza', '900 Ash Dr.', 'Germantown', '20874')
        self.assertEqual(key_of(*a), key_of(*b))
        self.fold([variant(500, *a, '2026-11-01', self.SEEN), variant(501, *a, '2026-10-01', self.SEEN),
                   variant(502, *b, '2026-09-01', self.SEEN)])
        places = mp.places_of(self.spellings, self.folds)
        self.assertEqual([canon for canon, _ in places], [("Papa Luigi's Pizza", '900 Ash Dr', 'Germantown')])

    def test_a_blank_town_in_d1_is_read_as_the_zips_town(self):
        self.assertEqual(mp._typed_town(dp.MOCO_NO_TOWN), '')
        self.assertEqual(mp._typed_town('Olney'), 'Olney')
        row = stored('Far Field Grill', '10 Barn Rd', dp.MOCO_NO_TOWN, '20841', [(600, '2026-03-01', 100)])
        self.fold([], [row])
        self.assertIn(key_of('Far Field Grill', '10 Barn Rd', 'Boyds', '20841'), self.spellings)


# ── the plan, the seed and the id-keyed files ────────────────────────────────
CANON = ("Papa Luigi's Pizza", '900 Ash Dr', 'Germantown')


class Fixture:
    def __init__(self):
        # a plain re-key: the address loses its full stop
        self.plain = stored('Blue Plate', '1 Main St.', 'Rockville', '20850', [(101, '2026-05-01', 95)])
        # written another way under the same id (ids ignore case)
        self.renamed = stored("Rosa'S Kitchen", '7 Birch Ln', 'Olney', '20832', [(102, '2026-04-01', 100)])
        # stored twice, the row that is not at the new id newer
        self.twin_at_new = stored('Two Doors', '2 Elm Ave', 'Silver Spring', '20910', [(201, '2025-03-01', 100)])
        self.twin_newer = stored('Two Doors', '2 Elm Ave.', f'Silver{NBSP}Spring', '20910', [(202, '2026-06-01', 90)])
        # one inspection stored under both spellings
        self.dupe_at_new = stored('Night Owl', '4 Oak St', 'Bethesda', '20814', [(500, '2026-05-01', 95)])
        self.dupe_other = stored('Night Owl', '4 Oak St.', 'Bethesda', '20814',
                                 [(500, '2026-05-01', 95), (400, '2025-01-01', 100)])
        # two reports of one day, one under each spelling
        self.day_at_new = stored('Corner Bar', '3 Pine Rd', 'Olney', '20832', [(600, '2026-02-25', 100)])
        self.day_other = stored('Corner Bar', '3 Pine Rd.', 'Olney', '20832',
                                [(601, '2026-02-25', 96, 'Monitoring'), (590, '2025-05-05', 80)])
        # two names the alias file says are one place; neither is how it ships.
        # The newer row has no point and no ZIP.
        self.alias_new = stored('Papa Luigi Pizza #0668', '900 Ash Dr', 'Germantown', '',
                                [(700, '2026-03-03', 100)], point=None)
        self.alias_old = stored('Papa Luigis Pizza', '900 Ash Drive', 'Germantown', '20874',
                                [(690, '2025-03-03', 65)], vg='F', point=(39.17, -77.26))
        # no town typed: the old fetcher filed it under 'Montgomery County'
        self.no_town = stored('Far Field Grill', '10 Barn Rd', dp.MOCO_NO_TOWN, '20841', [(900, '2026-01-05', 100)])
        # nothing to do
        self.same = stored('Quiet Cafe', '8 Fir Ct', 'Potomac', '20854', [(800, '2026-01-01', 100)])
        self.rows = [self.plain, self.renamed, self.twin_at_new, self.twin_newer, self.dupe_at_new,
                     self.dupe_other, self.day_at_new, self.day_other, self.alias_new, self.alias_old,
                     self.no_town, self.same]
        self.aliases = {
            key_of('Papa Luigi Pizza #0668', '900 Ash Dr', 'Germantown', ''): list(CANON),
            key_of('Papa Luigis Pizza', '900 Ash Drive', 'Germantown', '20874'): list(CANON),
            key_of(*CANON, '20874'): list(CANON),
        }
        self.new = {
            'plain': dp.make_restaurant_id('Blue Plate', '1 Main St', 'Rockville'),
            'twin': self.twin_at_new['id'], 'dupe': self.dupe_at_new['id'], 'day': self.day_at_new['id'],
            'alias': dp.make_restaurant_id(*CANON),
            'no_town': dp.make_restaurant_id('Far Field Grill', '10 Barn Rd', 'Boyds'),
        }

    def plan(self):
        return mp.plan(self.rows, self.aliases)

    def database(self):
        db = sqlite3.connect(':memory:')
        db.executescript(dp.D1_SCHEMA_SQL)
        db.executescript(dp.D1_FOLLOWUP_SCHEMA_SQL)
        other = dict(stored('Blue Plate', '1 Main St', 'Rockville', '20850', [(1, '2026-05-01', 77)], vg='C'),
                     id='feedfacefeedface', source='Somewhere Else')
        other['inspections'][0].update(id='feedfacefeedface_20260501', source_id='else_1')
        for r in self.rows + [other]:
            db.execute('INSERT INTO restaurants (id, name, address, city, state, zip, lat, lng, '
                       'inspection_date, risk_score, weighted_score, vetted_grade, inspection_count, source) '
                       'VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?)',
                       (r['id'], r['name'], r['address'], r['city'], 'MD', r['zip'], r['lat'], r['lng'],
                        r['inspection_date'], r['risk_score'], r['weighted_score'], r['vetted_grade'],
                        r['inspection_count'], r['source']))
            for i in r['inspections']:
                db.execute('INSERT INTO inspections (id, restaurant_id, inspection_date, risk_score, '
                           'inspection_type, results, source_id) VALUES (?,?,?,?,?,?,?)',
                           (i['id'], r['id'], i['inspection_date'], i['risk_score'], i['inspection_type'],
                            i['results'], i['source_id']))
        db.commit()
        return db


def dump(db, redirects=True):
    """[places, inspections, redirects]; the seed itself makes the redirects table."""
    queries = [
        'SELECT id, name, address, city, zip, lat, lng, inspection_date, weighted_score, vetted_grade, '
        'inspection_count, source FROM restaurants ORDER BY id',
        'SELECT id, restaurant_id, inspection_date, risk_score, source_id FROM inspections ORDER BY id',
        'SELECT old_id, new_id, reason FROM restaurant_redirects ORDER BY old_id']
    return [list(db.execute(q)) for q in queries[:3 if redirects else 2]]


class PlanTest(unittest.TestCase):
    def setUp(self):
        self.fx = Fixture()
        self.moves, self.renames, self.stats = self.fx.plan()
        self.by_new = {m['new']: m for m in self.moves}

    def test_what_moves_what_is_rewritten_and_what_stays(self):
        fx = self.fx
        self.assertEqual(sorted(self.by_new), sorted(fx.new.values()))
        self.assertEqual(self.renames, [(fx.renamed['id'], ("Rosa's Kitchen", '7 Birch Ln', 'Olney'))])
        self.assertEqual(self.stats['unchanged'], 1)
        self.assertEqual(self.stats['written another way, same id'], 1)
        self.assertEqual(self.stats['places filed under a new id'], 4)     # plain, twin, alias, no town
        self.assertEqual(self.stats['stored rows joined into another'], 4)
        self.assertEqual(self.stats['places stored more than once'], 4)

    def test_a_plain_move(self):
        fx, m = self.fx, self.by_new[self.fx.new['plain']]
        self.assertEqual((m['place'], m['keeper'], m['at_new'], m['members'], m['regrade'], m['point'], m['zip']),
                         (('Blue Plate', '1 Main St', 'Rockville'), fx.plain['id'], None, [fx.plain['id']],
                          None, None, ''))
        self.assertEqual(m['movers'], [{'old': fx.plain['id'], 'same_day': [], 'duplicates': 0}])

    def test_a_blank_town_moves_to_the_zips_town(self):
        m = self.by_new[self.fx.new['no_town']]
        self.assertEqual(m['place'], ('Far Field Grill', '10 Barn Rd', 'Boyds'))

    def test_the_row_with_the_newer_inspection_stays(self):
        fx, m = self.fx, self.by_new[self.fx.new['twin']]
        self.assertEqual((m['keeper'], m['at_new']), (fx.twin_newer['id'], fx.twin_at_new['id']))
        self.assertEqual([mv['old'] for mv in m['movers']], [fx.twin_newer['id']])
        # 90 then 100: (0.6 * 90 + 0.3 * 100) / 0.9 = 93
        self.assertEqual(m['regrade'], {'weighted_score': 93, 'vetted_grade': 'A', 'inspection_date': '2026-06-01',
                                        'was_weighted_score': 90, 'was_vetted_grade': 'A'})

    def test_one_inspection_under_both_spellings_is_one_inspection(self):
        fx, m = self.fx, self.by_new[self.fx.new['dupe']]
        self.assertEqual((m['keeper'], m['at_new']), (fx.dupe_at_new['id'],) * 2)   # a tie: the row at the id
        self.assertEqual(m['movers'], [{'old': fx.dupe_other['id'], 'same_day': [], 'duplicates': 1}])
        self.assertEqual(self.stats['same inspection stored under two spellings'], 1)
        # 95 then 100: (57 + 30) / 0.9 = 97
        self.assertEqual((m['regrade']['weighted_score'], m['regrade']['was_weighted_score']), (97, 95))

    def test_a_days_second_report_takes_the_pipelines_own_id(self):
        fx, m = self.fx, self.by_new[self.fx.new['day']]
        want = dp._d1_report_identity(m['new'], {
            'inspection_date': '2026-02-25', 'source_id': 'moco_601', 'inspection_type': 'Monitoring'})[0]
        self.assertTrue(want.startswith(f"{m['new']}_20260225_"))
        self.assertEqual(m['movers'], [{'old': fx.day_other['id'], 'duplicates': 0, 'same_day': [
            {'from': f"{fx.day_other['id']}_20260225", 'to': want}]}])
        self.assertEqual(self.stats['second report of a day keeps a row of its own'], 1)
        # the day counts once, at its worst: 96 then 80, (57.6 + 24) / 0.9 = 91
        self.assertEqual((m['regrade']['weighted_score'], m['regrade']['was_weighted_score']), (91, 100))

    def test_the_alias_file_joins_two_names_under_a_third_spelling(self):
        fx, m = self.fx, self.by_new[self.fx.new['alias']]
        self.assertEqual((m['place'], m['keeper'], m['at_new']), (CANON, fx.alias_new['id'], None))
        self.assertEqual([mv['old'] for mv in m['movers']], [fx.alias_new['id'], fx.alias_old['id']])
        self.assertEqual((m['point'], m['zip']), ((39.17, -77.26), '20874'))
        # 100 then 65: (60 + 19.5) / 0.9 = 88, an A that becomes a B
        self.assertEqual((m['regrade']['weighted_score'], m['regrade']['vetted_grade']), (88, 'B'))
        self.assertEqual(self.stats['  letter A -> B'], 1)

    def test_a_letter_worse_than_its_score_stays(self):
        fx = self.fx
        fx.alias_new['vetted_grade'] = 'F'                     # a text F at a score of 100
        moves, _, _ = fx.plan()
        m = {m['new']: m for m in moves}[fx.new['alias']]
        self.assertEqual((m['regrade']['weighted_score'], m['regrade']['vetted_grade']), (88, 'F'))

    def test_a_score_the_blend_does_not_explain_is_left_alone(self):
        fx = self.fx
        fx.twin_newer['weighted_score'] = 79                   # capped by something the export does not show
        moves, _, _ = fx.plan()
        self.assertIsNone({m['new']: m for m in moves}[fx.new['twin']]['regrade'])

    def test_a_second_pass_finds_nothing_to_do(self):
        fx = self.fx
        db = fx.database()
        self.addCleanup(db.close)
        db.executescript(mp.seed_sql(self.moves, self.renames))
        rows = []
        for rid, name, address, city, z, lat, lng, day, ws, vg, n, source in dump(db)[0]:
            if source != mp.SOURCE:
                continue
            insp = [{'id': i, 'inspection_date': d, 'risk_score': s, 'source_id': src, 'inspection_type': ''}
                    for i, d, s, src in db.execute('SELECT id, inspection_date, risk_score, source_id '
                                                   'FROM inspections WHERE restaurant_id = ?', (rid,))]
            rows.append({'id': rid, 'name': name, 'address': address, 'city': city, 'zip': z, 'lat': lat,
                         'lng': lng, 'inspection_date': day, 'weighted_score': ws, 'vetted_grade': vg,
                         'risk_score': None, 'inspections': insp})
        moves, renames, stats = mp.plan(rows, fx.aliases)
        self.assertEqual((moves, renames), ([], []))
        self.assertEqual(stats['unchanged'], len(rows))


class SeedTest(unittest.TestCase):
    def setUp(self):
        self.fx = Fixture()
        self.moves, self.renames, _ = self.fx.plan()
        self.db = self.fx.database()
        self.addCleanup(self.db.close)
        self.before = dump(self.db, redirects=False)
        self.seed = mp.seed_sql(self.moves, self.renames)
        self.db.executescript(self.seed)

    def one(self, sql, *args):
        return self.db.execute(sql, args).fetchone()

    def place(self, rid):
        return self.one('SELECT name, address, city, inspection_date, weighted_score, vetted_grade, '
                        'inspection_count FROM restaurants WHERE id = ?', rid)

    def visits(self, rid):
        return list(self.db.execute('SELECT id, inspection_date, risk_score, source_id FROM inspections '
                                    'WHERE restaurant_id = ? ORDER BY inspection_date, id', (rid,)))

    def redirect(self, old):
        return self.one('SELECT new_id, reason FROM restaurant_redirects WHERE old_id = ?', old)

    def test_a_place_moves_with_its_inspections_and_a_redirect(self):
        fx, new = self.fx, self.fx.new['plain']
        self.assertIsNone(self.place(fx.plain['id']))
        self.assertEqual(self.place(new), ('Blue Plate', '1 Main St', 'Rockville', '2026-05-01', 95, 'A', 1))
        self.assertEqual(self.visits(new), [(f'{new}_20260501', '2026-05-01', 95, 'moco_101')])
        self.assertEqual(self.visits(fx.plain['id']), [])
        self.assertEqual(self.redirect(fx.plain['id']), (new, 'moco_place'))

    def test_a_place_written_another_way_keeps_its_id(self):
        fx = self.fx
        self.assertEqual(self.place(fx.renamed['id'])[:3], ("Rosa's Kitchen", '7 Birch Ln', 'Olney'))
        self.assertIsNone(self.redirect(fx.renamed['id']))

    def test_the_newer_row_replaces_the_one_at_the_id(self):
        fx, new = self.fx, self.fx.new['twin']
        self.assertEqual(self.place(new), ('Two Doors', '2 Elm Ave', 'Silver Spring', '2026-06-01', 93, 'A', 2))
        self.assertIsNone(self.place(fx.twin_newer['id']))
        self.assertEqual([v[1:] for v in self.visits(new)], [('2025-03-01', 100, 'moco_201'),
                                                             ('2026-06-01', 90, 'moco_202')])
        self.assertEqual(self.redirect(fx.twin_newer['id']), (new, 'moco_place'))

    def test_an_inspection_stored_twice_is_kept_once(self):
        fx, new = self.fx, self.fx.new['dupe']
        self.assertEqual(self.place(new), ('Night Owl', '4 Oak St', 'Bethesda', '2026-05-01', 97, 'A', 2))
        self.assertEqual(self.visits(new), [(f'{new}_20250101', '2025-01-01', 100, 'moco_400'),
                                            (f'{new}_20260501', '2026-05-01', 95, 'moco_500')])
        self.assertIsNone(self.place(fx.dupe_other['id']))
        self.assertEqual(self.visits(fx.dupe_other['id']), [])

    def test_both_reports_of_a_day_are_kept(self):
        fx, new = self.fx, self.fx.new['day']
        to = {m['new']: m for m in self.moves}[new]['movers'][0]['same_day'][0]['to']
        self.assertEqual(self.place(new), ('Corner Bar', '3 Pine Rd', 'Olney', '2026-02-25', 91, 'A', 3))
        self.assertEqual(self.visits(new), [(f'{new}_20250505', '2025-05-05', 80, 'moco_590'),
                                            (f'{new}_20260225', '2026-02-25', 100, 'moco_600'),
                                            (to, '2026-02-25', 96, 'moco_601')])

    def test_two_rows_join_under_a_spelling_neither_had(self):
        fx, new = self.fx, self.fx.new['alias']
        self.assertEqual(self.place(new), CANON + ('2026-03-03', 88, 'B', 2))
        self.assertEqual(self.one('SELECT zip, lat, lng FROM restaurants WHERE id = ?', new),
                         ('20874', 39.17, -77.26))
        self.assertEqual([v[3] for v in self.visits(new)], ['moco_690', 'moco_700'])
        for old in (fx.alias_new['id'], fx.alias_old['id']):
            self.assertIsNone(self.place(old))
            self.assertEqual(self.redirect(old), (new, 'moco_place'))

    def test_a_blank_town_is_filed_under_the_zips(self):
        fx, new = self.fx, self.fx.new['no_town']
        self.assertEqual(self.place(new)[:3], ('Far Field Grill', '10 Barn Rd', 'Boyds'))
        self.assertEqual(self.one('SELECT COUNT(*) FROM restaurants WHERE city = ?', dp.MOCO_NO_TOWN), (0,))

    def test_what_the_plan_left_alone_is_untouched(self):
        fx = self.fx
        self.assertEqual(self.place(fx.same['id']),
                         ('Quiet Cafe', '8 Fir Ct', 'Potomac', '2026-01-01', 100, 'A', 1))
        # another source's place with the very spelling a Montgomery row moves to
        self.assertEqual(self.one('SELECT name, address, city, weighted_score, vetted_grade, source '
                                  'FROM restaurants WHERE id = ?', 'feedfacefeedface'),
                         ('Blue Plate', '1 Main St', 'Rockville', 77, 'C', 'Somewhere Else'))
        self.assertEqual(self.visits('feedfacefeedface'), [('feedfacefeedface_20260501', '2026-05-01', 77, 'else_1')])

    def test_nothing_is_lost_or_left_hanging(self):
        places, visits, redirects = dump(self.db)
        ids = {p[0] for p in places}
        self.assertEqual(len(places), len(self.before[0]) - 4)
        self.assertEqual({v[4] for v in visits}, {v[4] for v in self.before[1]})       # every inspection number
        self.assertEqual(len(visits), len(self.before[1]) - 1)                         # the one stored twice
        self.assertEqual(len({v[4] for v in visits}), len(visits))
        for vid, rid, *_ in visits:
            self.assertIn(rid, ids)
            self.assertTrue(vid.startswith(rid + '_'), vid)
        gone = {p[0] for p in self.before[0]} - ids
        self.assertEqual(gone, {old for old, _, _ in redirects})
        for old, new, _ in redirects:
            self.assertIn(new, ids)
        for rid, name, address, city, *rest in places:
            if rest[-1] == mp.SOURCE:
                self.assertEqual(dp.make_restaurant_id(name, address, city), rid, name)
                self.assertEqual(rest[-2], sum(1 for v in visits if v[1] == rid), name)

    def test_loading_it_twice_changes_nothing(self):
        once = dump(self.db)
        self.db.executescript(self.seed)
        self.assertEqual(dump(self.db), once)

    def test_a_row_the_weekly_refresh_rewrote_is_not_regraded(self):
        fx = self.fx
        db = fx.database()
        self.addCleanup(db.close)
        db.execute('UPDATE restaurants SET weighted_score = 70, vetted_grade = ? WHERE id = ?',
                   ('C', fx.day_at_new['id']))
        db.executescript(self.seed)
        self.assertEqual(db.execute('SELECT weighted_score, vetted_grade, inspection_count FROM restaurants '
                                    'WHERE id = ?', (fx.new['day'],)).fetchone(), (70, 'C', 3))

    def test_a_place_that_already_moved_is_left_alone(self):
        # The refresh filed the place under its new id before the seed loaded.
        fx = self.fx
        db = fx.database()
        self.addCleanup(db.close)
        new = fx.new['plain']
        db.execute('INSERT INTO restaurants (id, name, address, city, state, inspection_date, risk_score, '
                   'weighted_score, vetted_grade, inspection_count, source) VALUES (?,?,?,?,?,?,?,?,?,?,?)',
                   (new, 'Blue Plate', '1 Main St', 'Rockville', 'MD', '2026-12-01', 88, 91, 'A', 2, mp.SOURCE))
        db.execute('INSERT INTO inspections (id, restaurant_id, inspection_date, risk_score, source_id) '
                   'VALUES (?,?,?,?,?)', (f'{new}_20261201', new, '2026-12-01', 88, 'moco_999'))
        db.execute('INSERT INTO inspections (id, restaurant_id, inspection_date, risk_score, source_id) '
                   'VALUES (?,?,?,?,?)', (f'{new}_20260501', new, '2026-05-01', 95, 'moco_101'))
        db.executescript(self.seed)
        self.assertEqual(db.execute('SELECT inspection_date, weighted_score FROM restaurants WHERE id = ?',
                                    (new,)).fetchone(), ('2026-12-01', 91))
        self.assertIsNone(db.execute('SELECT 1 FROM restaurants WHERE id = ?', (fx.plain['id'],)).fetchone())
        self.assertEqual([r[0] for r in db.execute('SELECT source_id FROM inspections WHERE restaurant_id = ? '
                                                   'ORDER BY inspection_date', (new,))], ['moco_101', 'moco_999'])
        self.assertEqual(db.execute('SELECT COUNT(*) FROM inspections WHERE restaurant_id = ?',
                                    (fx.plain['id'],)).fetchone(), (0,))
        self.assertEqual(db.execute('SELECT new_id FROM restaurant_redirects WHERE old_id = ?',
                                    (fx.plain['id'],)).fetchone(), (new,))


class FilesTest(unittest.TestCase):
    def setUp(self):
        self.fx = Fixture()
        self.moves, self.renames, _ = self.fx.plan()

    def rec(self, r, **more):
        out = {'i': r['id'], 'n': r['name'], 'a': r['address'], 'c': r['city'], 's': 'MD', 'z': r['zip'],
               'lt': r['lat'], 'ln': r['lng'], 'd': r['inspection_date'], 'rs': r['risk_score'],
               'ws': r['weighted_score'], 'vg': r['vetted_grade'], 'ic': r['inspection_count'],
               'h': mp._hist(r['inspections'])}
        out.update(more)
        return out

    def patched(self, recs):
        content = '// generated\nwindow.DATA = ' + json.dumps(recs, separators=(',', ':')) + ';\n'
        out, stats = mp.patch_data_js(content, self.moves, self.renames)
        self.assertTrue(out.startswith('// generated\nwindow.DATA = ['))
        self.assertTrue(out.endswith('];\n'))
        return json.loads(out.split('window.DATA = ', 1)[1].rstrip().rstrip(';')), stats

    def test_data_js_takes_the_same_move(self):
        fx = self.fx
        other = {'i': 'feedfacefeedface', 'n': 'Blue Plate', 'a': '1 Main St.', 'c': 'Austin', 's': 'TX',
                 'd': '2026-05-01', 'ws': 77, 'vg': 'C'}
        recs, stats = self.patched([self.rec(fx.plain), self.rec(fx.renamed), self.rec(fx.twin_at_new),
                                    self.rec(fx.twin_newer), self.rec(fx.same), other,
                                    self.rec(fx.alias_old), self.rec(fx.alias_new)])
        by_id = {r['i']: r for r in recs}
        self.assertEqual(len(recs), 6)
        self.assertEqual(dict(stats), {'records moved': 3, 'records joined': 2, 'records written another way': 1})
        plain = by_id[fx.new['plain']]
        self.assertEqual((plain['n'], plain['a'], plain['c'], plain['ws']), ('Blue Plate', '1 Main St', 'Rockville', 95))
        self.assertEqual(by_id[fx.renamed['id']]['n'], "Rosa's Kitchen")
        twin = by_id[fx.new['twin']]
        self.assertEqual((twin['c'], twin['d'], twin['ws'], twin['vg'], twin['ic']),
                         ('Silver Spring', '2026-06-01', 93, 'A', 2))
        self.assertEqual(twin['h'], [['2026-06-01', 90], ['2025-03-01', 100]])
        alias = by_id[fx.new['alias']]
        self.assertEqual((alias['n'], alias['a'], alias['c']), CANON)
        self.assertEqual((alias['d'], alias['ws'], alias['vg'], alias['lt'], alias['ln']),
                         ('2026-03-03', 88, 'B', 39.17, -77.26))
        self.assertEqual(by_id[fx.same['id']], self.rec(fx.same))
        self.assertEqual(by_id['feedfacefeedface'], other)
        for old in (fx.plain, fx.twin_newer, fx.alias_old, fx.alias_new):
            self.assertNotIn(old['id'], by_id)

    def test_a_record_the_refresh_rewrote_keeps_its_grade(self):
        fx = self.fx
        recs, _ = self.patched([self.rec(fx.twin_newer, ws=79, vg='C'), self.rec(fx.twin_at_new)])
        self.assertEqual((recs[0]['i'], recs[0]['ws'], recs[0]['vg']), (fx.new['twin'], 79, 'C'))

    def test_a_place_embedded_once_shows_the_history_its_score_was_blended_from(self):
        fx = self.fx
        recs, stats = self.patched([self.rec(fx.twin_newer)])       # its other row is not embedded
        self.assertEqual(stats['records given their joined history'], 1)
        twin = recs[0]
        self.assertEqual((twin['i'], twin['ws'], twin['vg'], twin['ic']), (fx.new['twin'], 93, 'A', 2))
        self.assertEqual(twin['h'], [['2026-06-01', 90], ['2025-03-01', 100]])

    def test_a_record_out_of_step_with_the_database_keeps_its_history(self):
        fx = self.fx
        newer = self.rec(fx.twin_newer, d='2026-07-04', h=[['2026-07-04', 80], ['2026-06-01', 90]], ic=2)
        recs, stats = self.patched([newer])
        self.assertNotIn('records given their joined history', stats)
        self.assertEqual((recs[0]['h'], recs[0]['ic']), ([['2026-07-04', 80], ['2026-06-01', 90]], 2))

    def test_the_joined_history_is_cut_like_any_embedded_history(self):
        fx = self.fx
        days = [[f'2026-0{m}-01', 90 + m] for m in range(9, 0, -1)]
        move = dict(next(m for m in self.moves if m['new'] == fx.new['twin']), history=days)
        content = 'window.DATA = ' + json.dumps([self.rec(fx.twin_newer, d='2026-09-01')]) + ';\n'
        out, _ = mp.patch_data_js(content, [move], [])
        rec = json.loads(out.split('window.DATA = ', 1)[1].rstrip().rstrip(';'))[0]
        self.assertEqual(rec['h'], days[:dp.MAX_HISTORY])
        self.assertEqual(rec['ic'], 9)

    def test_patching_twice_changes_nothing(self):
        fx = self.fx
        recs, _ = self.patched([self.rec(fx.plain), self.rec(fx.twin_at_new), self.rec(fx.twin_newer)])
        again, stats = self.patched(recs)
        self.assertEqual(again, recs)
        self.assertEqual(stats['records moved'] + stats['records joined'], 0)

    def test_a_storefront_pin_follows_its_place(self):
        fx = self.fx
        pins = {fx.plain['id']: {'lat': 39.1, 'lng': -77.2}, fx.twin_newer['id']: {'lat': 39.0, 'lng': -77.0},
                fx.same['id']: {'lat': 39.3, 'lng': -77.3}, fx.alias_old['id']: {'lat': 1, 'lng': 2},
                fx.alias_new['id']: {'lat': 3, 'lng': 4}}
        self.assertEqual(mp.patch_pins(pins, self.moves), 4)
        self.assertEqual(pins, {fx.new['plain']: {'lat': 39.1, 'lng': -77.2},
                                fx.new['twin']: {'lat': 39.0, 'lng': -77.0},
                                fx.same['id']: {'lat': 39.3, 'lng': -77.3},
                                fx.new['alias']: {'lat': 3, 'lng': 4}})      # the keeper's, read first

    def test_city_sizes_move_with_the_places(self):
        fx = self.fx
        doc = {'total': 1000, 'sizes': {'Silver Spring|MD': 673, f'Silver{NBSP}Spring|MD': 1, 'Olney|MD': 117,
                                        'Bethesda|MD': 513, 'Germantown|MD': 299, 'Rockville|MD': 1001,
                                        'Montgomery County|MD': 40, 'Rockville|VA': 5}}
        changed = mp.patch_sizes(doc, fx.rows, self.moves, self.renames)
        self.assertEqual(doc['sizes'], {'Silver Spring|MD': 673, 'Olney|MD': 116, 'Bethesda|MD': 512,
                                        'Germantown|MD': 298, 'Rockville|MD': 1001,
                                        'Montgomery County|MD': 39, 'Rockville|VA': 5})   # Boyds: under 25, not listed
        self.assertEqual(doc['total'], 996)
        self.assertEqual(changed, 6)


class ReadTest(unittest.TestCase):
    def test_a_place_the_site_does_not_show_as_stored_is_left_alone(self):
        fx = Fixture()
        export = [dict(r) for r in (fx.plain, fx.same, fx.renamed)]
        site = {fx.plain['id']: {'i': fx.plain['id'], 'n': 'Blue Plate', 'a': '1 Main St.', 'c': 'Rockville',
                                 'z': '20850', 'lt': 39.0, 'ln': -77.1},
                fx.same['id']: {'i': fx.same['id'], 'n': 'Quiet Cafe', 'a': '9 Fir Ct', 'c': 'Potomac'}}
        rows, skipped = mp.stored_rows(export, site)
        self.assertEqual([r['id'] for r in rows], [fx.plain['id']])
        self.assertEqual((rows[0]['address'], rows[0]['zip'], rows[0]['lat']), ('1 Main St.', '20850', 39.0))
        self.assertEqual(dict(skipped), {'id does not reproduce': 1, 'not on the site': 1})



class InspectionTypeTest(unittest.TestCase):
    def test_the_files_escaped_dash_reads_as_a_dash(self):
        def fix(t):
            return dp.MOCO_ESCAPE_RE.sub(lambda m: chr(int(m.group(1), 16)), t)
        self.assertEqual(fix('Change of Ownership u2013 Environmental'), 'Change of Ownership \u2013 Environmental')
        self.assertEqual(fix('Reinspection u2013 Billable'), 'Reinspection \u2013 Billable')
        self.assertEqual(fix('Routine Inspection'), 'Routine Inspection')
        self.assertEqual(fix('Item u2013b'), 'Item u2013b')        # only a whole token


if __name__ == '__main__':
    unittest.main()
