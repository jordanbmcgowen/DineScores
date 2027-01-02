"""scripts/duplicate_places.py: which stored records are one place, and when an
older record can be called an earlier one (no network, made-up places except
the Dallas example the rule was asked for)."""
import gzip
import json
import os
import sys
import tempfile
import unittest
from unittest import mock

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, os.path.join(ROOT, 'scripts'))
import duplicate_places as du  # noqa: E402

TODAY = '2026-12-24'
_n = 0


def rec(name, address, days, zip='75230', city='Dallas', state='TX', source='Dallas Health Dept', grade='A', score=95):
    global _n
    _n += 1
    return {'id': f'{_n:016x}', 'name': name, 'address': address, 'zip': zip, 'city': city, 'state': state,
            'source': source, 'days': sorted(days, reverse=True), 'vetted_grade': grade, 'weighted_score': score}


def rel(a, b):
    return du.name_relation(du.name_parts(a), du.name_parts(b))


class Names(unittest.TestCase):
    def test_the_same_letters_and_digits_are_one_name(self):
        for a, b in (("Mcdonald'S", 'McDonalds'), ('Sonic Drive-In #4398', 'Sonic Drive In #4398'),
                     ('Wings & More Place', 'Wings And More Place'), ('Handi  Stop #103', 'Handi Stop #103'),
                     ('La Picara', 'La Picara LLC'), ('Wing Stop', 'Wingstop'), ('Brenda\u2019s Caf\u00e9', "Brenda's Cafe")):
            self.assertEqual(rel(a, b), 'respelled', (a, b))

    def test_close_names_are_only_renamed(self):
        for a, b in (('I Luv Pho Noodle Soup & Grill', 'I Luv Pho'), ('Roman Cuciza', 'Roman Cucina'),
                     ('I Love Pho Noodle Soup Grill', 'I Luv Pho Noodle Soup & Grill'),
                     ('Wingstop', 'Wingstop #969')):
            self.assertEqual(rel(a, b), 'renamed', (a, b))

    def test_a_part_of_a_place_or_another_unit_is_never_the_place(self):
        for a, b in (('Legacy Embers', 'Legacy Embers Bar'), ('Urban Grind', 'Urban Grind Mobile'),
                     ('Platia Food Truck', 'Platia Food Truck 2'), ('Monarch Vip Bar', 'Monarch Pool Bar'),
                     ("Tacos El Rey #3", 'Tacos El Rey #8'), ('Great Hearts Lower', 'Great Hearts Upper'),
                     ('Blue Bamboo', 'Mimbo')):
            self.assertIsNone(rel(a, b), (a, b))


class Addresses(unittest.TestCase):
    def test_one_address_typed_many_ways(self):
        base = du.address_parts('8870 W Atlantic Ave Ste D4')
        for a in ('8870  W  Atlantic Avenue, Unit D4', '8870 West Atlantic Ave D4', '8870 W. Atlantic Ave. # D4'):
            self.assertEqual(du.address_parts(a), base, a)
        self.assertEqual(du.address_parts('633   Folsom St'), du.address_parts('633 Folsom Street'))
        self.assertEqual(du.address_parts('8755 N 56 St'), du.address_parts('8755 N 56Th St'))

    def test_another_suite_street_type_or_direction_is_another_address(self):
        a = du.address_parts('100 Main St Ste 1')
        for b in ('100 Main St Ste 2', '100 Main Ave Ste 1', '100 N Main St Ste 1', '102 Main St Ste 1'):
            self.assertNotEqual(du.address_parts(b), a, b)
        self.assertIsNone(du.address_parts('Mobile Unit'))


    def test_two_unit_numbers_are_not_run_together(self):
        self.assertNotEqual(du.address_parts('10 Oak St Bldg 2 Ste 5'), du.address_parts('10 Oak St Ste 25'))
        self.assertEqual(du.address_parts('10 Oak St Ste D 4'), du.address_parts('10 Oak St Ste D4'))


class Garbled(unittest.TestCase):
    def test_utf8_read_as_latin1_is_the_same_name(self):
        for bad, good in (('Bento Caf\xe3\x89', 'Bento Caf\xe9'), ('JET\xe2\x80\x99S PIZZA', "Jet's Pizza"),
                          ('3Natives A\xe3\x87Ai & Juicery', '3Natives A\xe7ai & Juicery'),
                          ('Grandpa\xbfS Tacos', "Grandpa's Tacos")):
            self.assertEqual(rel(bad, good), 'respelled', bad)
        self.assertEqual(du.ungarble('S\xe3o Paulo Grill'), 'S\xe3o Paulo Grill', 'a real tilde stays')


class Groups(unittest.TestCase):
    def test_a_bare_street_never_joins_two_street_types(self):
        rows = [rec('Subway', a, ['2026-01-01']) for a in ('100 Main St', '100 Main', '100 Main Ave')]
        same = [p for p in du.pairs(rows) if p[0] == 'respelled']
        self.assertEqual(len(same), 2)
        self.assertEqual(du.groups(same), [])
        self.assertEqual(len(du.groups([p for p in du.pairs(rows[:2])])), 1)


class Pairs(unittest.TestCase):
    def test_forest_lane(self):
        first = rec('I Love Pho Noodle Soup Grill', '7927 Forest Ln Ste B', ['2025-01-22'], grade='F', score=60)
        second = rec('I Luv Pho Noodle Soup & Grill', '7927 Forest Ln Ste B',
                     ['2025-09-19', '2026-03-25', '2026-09-29'], zip='75230-2459', grade='F', score=73)
        third = rec('I Luv Pho', '7927 Forest Ln Ste B', ['2026-12-04'], grade='F', score=84)
        other = rec('Nail Salon Cafe', '7927 Forest Ln Ste B', ['2024-01-01'])
        out, same, near, done = du.summarize([third, other, first, second], TODAY)
        self.assertEqual(same, [])
        self.assertEqual({(a['name'], b['name']) for _, a, b in near},
                         {(first['name'], second['name']), (second['name'], third['name'])})
        self.assertEqual([(a['name']) for _, a, b in done], [first['name']],
                         'the second was inspected in September: too soon to call it an earlier one')

    def test_different_businesses_at_one_address_are_left_alone(self):
        rows = [rec('Blue Bamboo', '7777 Forest Ln', ['2025-10-02']), rec('Mimbo', '7777 Forest Ln', ['2026-10-28'])]
        self.assertEqual(list(du.pairs(rows)), [])

    def test_a_shared_inspection_day_means_two_permits_unless_the_name_is_the_same(self):
        a = rec('Hillside Cafe', '21  St Thomas More Rd', ['2026-03-06', '2025-01-01'])
        b = rec('Hillside Cafe', '21   St Thomas More Rd', ['2026-03-06'])
        c = rec('Hillside Cafe Grille', '21 St Thomas More Rd', ['2026-03-06'])
        self.assertEqual([p[0] for p in du.pairs([a, b])], ['respelled'])
        self.assertEqual([p[0] for p in du.pairs([b, c])], ['side by side'])

    def test_never_across_departments_towns_or_street_types(self):
        a = rec('Subway', '100 Main St', ['2025-01-01'])
        for b in (rec('Subway', '100 Main St', ['2026-01-01'], source='Plano Health Dept'),
                  rec('Subway', '100 Main St', ['2026-01-01'], zip='75001'),
                  rec('Subway', '100 Main Ave', ['2026-01-01'])):
            self.assertEqual(list(du.pairs([a, b])), [])
        self.assertEqual(len(list(du.pairs([a, rec('Subway', '100 Main', ['2026-01-01'])]))), 1,
                         'a street type left off does not contradict')


class Feeds(unittest.TestCase):
    """A department that moved to another feed (Austin's open dataset to its
    portal, 2026-12-24): the pairs are the ones found on 2026-12-27."""
    OLD, NEW = 'Austin Open Data', 'Austin-Travis County Health Dept'

    def pair(self, a, b, a_days, b_days, a_source=OLD, b_source=NEW, address='6005 Dove Hill Dr'):
        return [p[0] for p in du.pairs([rec(a, address, a_days, zip='78744', city='Austin', source=a_source),
                                        rec(b, address, b_days, zip='78744', city='Austin', source=b_source)])]

    def test_a_visit_read_from_both_feeds_is_one_place(self):
        self.assertEqual(self.pair('Pleasant Hill Elementary School', 'Pleasant Hill Elementary',
                                   ['2026-11-20', '2025-04-02'], ['2026-11-20']), ['refiled'])
        self.assertEqual(self.pair('QuickTrip #4162', 'QuikTrip #4162', ['2026-10-01'], ['2026-10-01']), ['refiled'])
        self.assertEqual(self.pair('Tian Tian Golden Palace Seafood and Dim Sum', 'Tian Tian Golden Palace Seafood & Dim Sum',
                                   ['2025-01-01'], ['2026-06-01']), ['respelled'], 'one spelling: no shared day needed')

    def test_within_one_feed_a_shared_day_is_still_two_permits(self):
        self.assertEqual(self.pair('Pleasant Hill Elementary School', 'Pleasant Hill Elementary',
                                   ['2026-11-20'], ['2026-11-20'], b_source=self.OLD), ['side by side'])
        self.assertEqual(self.pair('Pleasant Hill Elementary School', 'Pleasant Hill Elementary',
                                   ['2026-11-20'], ['2026-11-20'], a_source=self.NEW), ['side by side'])

    def test_without_a_shared_day_a_close_name_is_only_renamed(self):
        self.assertEqual(self.pair('Pleasant Hill Elementary School', 'Pleasant Hill Elementary',
                                   ['2024-11-20'], ['2026-11-20']), ['renamed'])

    def test_only_a_feed_and_its_own_successor(self):
        self.assertEqual(self.pair('Pleasant Hill Elementary School', 'Pleasant Hill Elementary',
                                   ['2026-11-20'], ['2026-11-20'], b_source='Sacramento County Health Dept'), [])
        self.assertEqual(self.pair('Pleasant Hill Elementary School', 'Pleasant Hill Elementary',
                                   ['2026-11-20'], ['2026-11-20'], a_source='Sacramento County Open Data',
                                   b_source='Sacramento County Health Dept'), ['refiled'])
        self.assertEqual(self.pair('Legacy Embers', 'Legacy Embers Bar', ['2026-11-20'], ['2026-11-20']), [],
                         'a part of a place is still never the place')

    def test_the_report_counts_them(self):
        rows = [rec('Hill Elementary School', '8601 Tallwood Dr', ['2026-11-19'], zip='78759', city='Austin',
                    source=self.OLD),
                rec('Hill Elementary', '8601 Tallwood Dr', ['2026-11-19'], zip='78759', city='Austin', source=self.NEW)]
        out, merged, near, _ = du.summarize(rows, TODAY)
        self.assertEqual(out['refiled'], {'pairs': 1, 'by_source': [(self.OLD, 1)]})
        self.assertEqual([p[0] for p in merged], ['refiled'])


class Finished(unittest.TestCase):
    def test_eighteen_quiet_months_after_the_newer_record_began(self):
        self.assertTrue(du.finished(['2025-01-22'], ['2025-09-19'], TODAY))
        self.assertFalse(du.finished(['2026-09-29'], ['2026-12-04'], TODAY))
        self.assertFalse(du.finished(['2025-10-01'], ['2026-03-01', '2026-09-01'], TODAY), 'fourteen months')
        self.assertFalse(du.finished(['2024-01-22', '2025-05-01'], ['2025-03-19', '2026-03-25'], TODAY), 'overlap')
        self.assertFalse(du.finished([], ['2026-03-25'], TODAY))

    def test_the_backtest_counts_older_records_seen_again(self):
        gone = ('renamed', rec('A', '1 A St', ['2024-01-01']), rec('B', '1 A St', ['2024-06-01']))
        back = ('renamed', rec('A', '1 A St', ['2024-01-01', '2025-09-01']), rec('B', '1 A St', ['2024-06-01']))
        beside = ('side by side', rec('A', '1 A St', ['2024-01-01', '2025-10-01']),
                  rec('B', '1 A St', ['2024-06-01', '2025-10-01']))
        early = ('renamed', rec('A', '1 A St', ['2024-01-01', '2024-07-01']), rec('B', '1 A St', ['2024-06-01']))
        recent = ('renamed', rec('A', '1 A St', ['2025-01-01']), rec('B', '1 A St', ['2025-08-01']))
        got = du.backtest([gone, back, beside, early, recent], TODAY)
        self.assertEqual((got['called'], got['seen_again']), (3, 2))


class Report(unittest.TestCase):
    def test_the_tool_only_writes_its_report(self):
        rows = [rec('Folsom Cafe', '633 Folsom St', ['2025-01-15']), rec('Folsom Cafe', '633   Folsom St', ['2026-05-29'])]
        with tempfile.TemporaryDirectory() as tmp:
            src, out = os.path.join(tmp, 'e.jsonl.gz'), os.path.join(tmp, 'p.csv')
            with gzip.open(src, 'wt') as f:
                f.write(json.dumps({'exported_at': 'x', 'places': True}) + '\n')
                f.writelines(json.dumps(r) + '\n' for r in rows)
            with mock.patch('builtins.print'):
                du.main(['--export', src, '--today', TODAY, '--csv', out])
            with open(out) as f:
                lines = f.read().splitlines()
        self.assertEqual(len(lines), 2)
        self.assertTrue(lines[1].startswith('respelled,'))


if __name__ == '__main__':
    unittest.main()


class MissingDirection(unittest.TestCase):
    """A department that types the direction one visit and leaves it out the
    next stored one place twice (El Rinconsito, Flandreau SD)."""

    def rec(self, i, address, day):
        return {'id': i, 'name': 'Sample Taqueria', 'address': address, 'city': 'Sampletown', 'state': 'SD',
                'zip': '57000', 'source': 'South Dakota Department of Health', 'days': [day]}

    def test_a_missing_direction_pairs(self):
        found = list(du.pairs([self.rec('a', '200 2Nd Ave', '2026-05-12'),
                               self.rec('b', '200 E 2Nd Ave', '2026-12-10')]))
        self.assertEqual([(rel, a['id'], b['id']) for rel, a, b in found], [('respelled', 'a', 'b')])

    def test_two_directions_never_pair(self):
        self.assertEqual(list(du.pairs([self.rec('a', '200 W 2Nd Ave', '2026-05-12'),
                                        self.rec('b', '200 E 2Nd Ave', '2026-12-10')])), [])

    def test_no_direction_between_east_and_west_joins_nothing(self):
        rows = [self.rec('a', '200 2Nd Ave', '2026-05-12'), self.rec('b', '200 E 2Nd Ave', '2026-12-10'),
                self.rec('c', '200 W 2Nd Ave', '2026-11-01')]
        self.assertEqual(du.groups(list(du.pairs(rows))), [])
