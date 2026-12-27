"""One restaurant, one record: scripts/merge_places.py against a local copy of
the schema, the alias file make_restaurant_id reads, and data.js. No network;
the places are made up except the kinds of respelling, which are real."""
import gzip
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
import merge_places as mp         # noqa: E402

NOW = '2026-12-25T06:00:00+00:00'


def setUpModule():
    """The fixtures are made-up visits at real kinds of respelling, and since
    the first live merge (2026-12-26) data/place_aliases.json holds one of
    them ("5322   Geary Blvd"): make_restaurant_id then gave both spellings
    one id and the first test failed on main. These tests read no real alias;
    a test that needs one patches its own in."""
    global _NO_ALIASES
    _NO_ALIASES = mock.patch.object(dp, '_PLACE_ALIASES', {})
    _NO_ALIASES.start()


def tearDownModule():
    _NO_ALIASES.stop()

CITY, STATE, ZIP = 'San Francisco', 'CA', '94107'
PEST = json.dumps([['pest_control', 'priority', 'Live cockroaches observed under the cook line.']])
FLOOR = json.dumps([['facilities', 'core', 'Floor tiles broken by the dish machine.']])


def visit(rid, day, score, source_id=None, type='Routine', lines='[]', results='Pass', day_only=False, **kw):
    x = {'inspection_date': day, 'risk_score': score, 'original_score': score, 'inspection_type': type,
         'results': results, 'violations': lines, 'source_id': source_id or f'sf_{rid[:4]}_{day}_n',
         'source_url': 'https://example.gov/r'}
    x['id'] = dp.make_inspection_id(rid, day) if day_only else dp._d1_report_identity(rid, x)[0]
    return dict(x, restaurant_id=rid, **kw)


class Book:
    """A small database of stored places."""

    def __init__(self):
        self.recs = {}

    def add(self, name, address, visits, grade='A', score=None, source='DataSF', lat=37.7, zip=ZIP, kind=None,
            city=CITY, followups=()):
        rid = dp.make_restaurant_id(name, address, city)
        insp = [visit(rid, *v[:2], **(v[2] if len(v) > 2 else {})) for v in visits]
        newest = max(insp, key=lambda i: (i['inspection_date'], -i['risk_score']))
        self.recs[rid] = {
            'row': {'id': rid, 'name': name, 'address': address, 'city': city, 'state': STATE, 'zip': zip, 'lat': lat,
                    'lng': lat and -122.4, 'metro': '', 'inspection_date': newest['inspection_date'],
                    'original_score': newest['original_score'], 'risk_score': newest['risk_score'],
                    'weighted_score': newest['risk_score'] if score is None else score, 'vetted_grade': grade,
                    'infractions': '[]', 'summaries': '[]', 'inspection_count': len(insp), 'source': source,
                    'source_url': 'https://example.gov/r', 'updated_at': '2026-12-20T00:00:00+00:00', 'kind': kind},
            'inspections': insp,
            'followups': [{'id': dp._d1_followup_row(rid, f).split("'")[1], 'restaurant_id': rid,
                           'inspection_date': f['inspection_date'], 'status': f['followup_status'],
                           'source_url': f['source_url']} for f in followups]}
        return rid

    def places(self):
        return [dict(r['row'], days=sorted({x['inspection_date'] for x in r['inspections']}, reverse=True))
                for r in self.recs.values()]

    def plan(self, aliases=None):
        return mp.build_plan(self.places(), self.recs, aliases or {}, NOW)

    def db(self):
        db = mp.local_copy(self.recs)
        db.executescript(mp.FOLLOWS_SCHEMA_SQL)
        return db


def statements(plan):
    return mp.merge_sql(plan['groups'], plan['caps'], NOW) + mp.names_sql(plan['names']) + mp.links_sql(plan['links'], NOW)


def run(db, plan):
    for s in statements(plan):
        db.executescript(s)


def row(db, rid):
    r = db.execute('SELECT * FROM restaurants WHERE id = ?', (rid,)).fetchone()
    return dict(r) if r else None


def visits(db, rid):
    return [(r['inspection_date'], r['risk_score']) for r in db.execute(
        'SELECT * FROM inspections WHERE restaurant_id = ? ORDER BY inspection_date DESC, risk_score', (rid,))]


class Merge(unittest.TestCase):
    def setUp(self):
        self.b = Book()

    def test_a_respelled_address_becomes_one_record_with_every_visit(self):
        old = self.b.add('Hong Kong Lounge', '5322 Geary Blvd', [('2025-02-11', 60), ('2025-06-05', 90)], 'B', 81)
        new = self.b.add('Hong Kong Lounge', '5322   Geary Blvd', [('2026-11-12', 96)], 'A', lat=None)
        alone = self.b.add('Other Place', '5322 Geary Blvd', [('2026-01-01', 88)], 'B')
        plan = self.b.plan()
        self.assertEqual([(g['keep'], g['old']) for g in plan['groups']], [(new, [old])])
        changes, problems = mp.rehearse(plan['groups'], self.b.recs, statements(plan)[:-1])
        self.assertEqual(problems, [])
        db = self.b.db()
        run(db, plan)
        self.assertIsNone(row(db, old))
        self.assertEqual(visits(db, new), [('2026-11-12', 96), ('2025-06-05', 90), ('2025-02-11', 60)])
        k = row(db, new)
        ws, vg, _ = dp.history_grade([['2026-11-12', 96], ['2025-06-05', 90], ['2025-02-11', 60]])
        self.assertEqual((k['weighted_score'], k['vetted_grade'], k['inspection_count']), (91, vg, 3))
        self.assertLessEqual(abs(ws - 91), 1)
        self.assertEqual((k['lat'], k['lng']), (37.7, -122.4), 'the pin it lacked')
        self.assertEqual(db.execute('SELECT new_id FROM restaurant_redirects WHERE old_id = ?', (old,)).fetchone()[0], new)
        self.assertEqual(row(db, alone)['weighted_score'], 88, 'another business at the address is not touched')

    def test_a_report_stored_under_both_spellings_is_kept_once(self):
        a = self.b.add('Chairman Sun', '47-30 Vernon Blvd',
                       [('2024-05-23', 90, {'source_id': '501_2024-05-23'}), ('2026-11-16', 80, {'source_id': '501_2026-11-16'})],
                       'B', source='NYC Open Data')
        b = self.b.add('Chairman Sun', '47-30 Vernon Boulevard',
                       [('2026-11-16', 80, {'source_id': '501_2026-11-16', 'day_only': True})], 'B', source='NYC Open Data')
        plan = self.b.plan()
        self.assertEqual(plan['dropped'], 1)
        db = self.b.db()
        run(db, plan)
        keep = plan['groups'][0]['keep']
        self.assertIn(keep, (a, b))
        self.assertEqual(visits(db, keep), [('2026-11-16', 80), ('2024-05-23', 90)])

    def test_a_report_read_twice_is_kept_as_it_was_read_last(self):
        old = self.b.add('Twice Read', '1201 W Main St', [('2026-04-23', 86, {'source_id': 'h1', 'lines': FLOOR})])
        new = self.b.add('Twice  Read', '1201 W Main St', [('2026-04-23', 91, {'source_id': 'h1'}), ('2026-09-01', 97)])
        for later, score, n in ((old, 86, 1), (new, 91, 0)):
            for rid in (old, new):
                self.b.recs[rid]['row']['updated_at'] = '2026-12-25T01:00:00+00:00' if rid == later else '2026-07-08T00:00:00+00:00'
            plan = self.b.plan()
            self.assertEqual((plan['groups'][0]['keep'], plan['dropped']), (new, 1))
            changes, problems = mp.rehearse(plan['groups'], self.b.recs, statements(plan)[:-2])
            self.assertEqual((problems, changes[0]['note']), ([], ''))
            db = self.b.db()
            run(db, plan)
            self.assertEqual(visits(db, new), [('2026-09-01', 97), ('2026-04-23', score)])
            kept = db.execute("SELECT violations FROM inspections WHERE source_id = 'h1'").fetchone()[0]
            self.assertEqual(len(json.loads(kept)), n)
            db.executescript(''.join(mp.undo_sql(plan, self.b.recs, NOW)))
            ids = lambda d: [tuple(r) for r in d.execute('SELECT id, restaurant_id, risk_score FROM inspections ORDER BY 1')]   # noqa: E731
            self.assertEqual(ids(db), ids(self.b.db()))

    def test_the_place_shows_the_reading_that_was_kept(self):
        low = self.b.add('Two Readings', '7 W Main St', [('2026-04-23', 71, {'source_id': 'h1', 'lines': FLOOR})], 'C')
        high = self.b.add('Two  Readings', '7 W Main St', [('2026-04-23', 86, {'source_id': 'h1'})], 'B')
        for later, score in ((low, 71), (high, 86)):
            for rid in (low, high):
                self.b.recs[rid]['row']['updated_at'] = '2026-12-25T01:00:00+00:00' if rid == later else '2026-07-08T00:00:00+00:00'
            plan = self.b.plan()
            changes, problems = mp.rehearse(plan['groups'], self.b.recs, statements(plan)[:-2])
            self.assertEqual((problems, changes[0]['note'], changes[0]['now'][1]), ([], '', score))
            db = self.b.db()
            run(db, plan)
            keep = plan['groups'][0]['keep']
            self.assertEqual((visits(db, keep), row(db, keep)['risk_score']), ([('2026-04-23', score)], score))

    def test_two_different_reports_of_one_day_both_stay_and_the_worse_one_shows(self):
        a = self.b.add('Handi Stop #103', '1201 W Main St', [('2026-04-23', 67, {'source_id': 'h1', 'day_only': True})], 'F')
        b = self.b.add('Handi  Stop #103', '1201 W Main St', [('2026-04-23', 100, {'source_id': 'h2', 'day_only': True})], 'A')
        plan = self.b.plan()
        db = self.b.db()
        run(db, plan)
        keep = plan['groups'][0]['keep']
        self.assertEqual({a, b}, {keep, *plan['groups'][0]['old']})
        self.assertEqual(visits(db, keep), [('2026-04-23', 67), ('2026-04-23', 100)])
        self.assertEqual((row(db, keep)['risk_score'], row(db, keep)['vetted_grade']), (67, 'F'))
        self.assertEqual(len({r[0] for r in db.execute('SELECT id FROM inspections')}), 2)

    def test_a_pest_f_stays_and_a_score_f_is_worked_out_again(self):
        pest_old = self.b.add('Roach Cafe', '1 Oak St', [('2025-01-01', 98), ('2025-06-01', 98)])
        pest = self.b.add('Roach Cafe', '1 Oak Street', [('2026-11-01', 92, {'lines': PEST})], 'F')
        low_old = self.b.add('Low Cafe', '2 Oak St', [('2025-01-01', 98), ('2025-06-01', 98)])
        low = self.b.add('Low Cafe', '2 Oak Street', [('2026-06-01', 40, {'lines': FLOOR}), ('2026-11-01', 75, {'lines': FLOOR})], 'F', 65)
        plan = self.b.plan()
        self.assertEqual(plan['caps'], {pest: 'F'})
        db = self.b.db()
        run(db, plan)
        self.assertEqual(row(db, pest)['vetted_grade'], 'F')
        self.assertEqual((row(db, low)['vetted_grade'], row(db, low)['weighted_score']), ('F', 67),
                         '75, 40 and 98 blend to 67: still an F, on the score')
        self.assertIsNone(row(db, pest_old))
        self.assertIsNone(row(db, low_old))

    def test_a_visit_filed_after_the_export_moves_too(self):
        old = self.b.add('Late Diner', '9 Elm St', [('2025-01-01', 90)])
        new = self.b.add('Late  Diner', '9 Elm St', [('2026-01-01', 95)])
        plan = self.b.plan()
        db = self.b.db()
        late = visit(old, '2026-12-24', 72, lines=FLOOR)
        db.execute(f"INSERT INTO inspections ({','.join(late)}) VALUES ({','.join('?' * len(late))})", list(late.values()))
        db.execute("UPDATE restaurants SET inspection_date = '2026-12-24', risk_score = 72, weighted_score = 79, "
                   "vetted_grade = 'C', updated_at = '2026-12-25T05:59:00+00:00' WHERE id = ?", (old,))
        run(db, plan)
        self.assertEqual(visits(db, new), [('2026-12-24', 72), ('2026-01-01', 95), ('2025-01-01', 90)])
        k = row(db, new)
        self.assertEqual((k['inspection_date'], k['risk_score'], k['weighted_score'], k['vetted_grade']),
                         ('2026-12-24', 72, 81, 'B'))

    def test_follow_ups_low_visits_and_alerts_move_with_the_place(self):
        page = sorted(dp.FOLLOWUP_DATASET_URLS)[0]
        old = self.b.add('Alert Cafe', '3 Pine St', [('2026-11-20', 60, {'lines': FLOOR})], 'F', followups=[
            {'source_url': page, 'inspection_date': '2026-11-25', 'followup_status': 'violations_corrected'}])
        new = self.b.add('Alert Cafe', '3 Pine Street', [('2026-12-10', 98)])
        db = self.b.db()
        db.executemany('INSERT INTO alert_follows (id, address_id, restaurant_id, status, created_at) VALUES (?,?,?,?,?)',
                       [('f1', 'one', old, 'active', NOW), ('f2', 'two', old, 'active', NOW), ('f3', 'two', new, 'active', NOW)])
        low = db.execute('SELECT id FROM inspections WHERE restaurant_id = ?', (old,)).fetchone()[0]
        db.execute('INSERT INTO recent_lows (inspection_id, restaurant_id, city, state, inspection_date, added_at) '
                   'VALUES (?,?,?,?,?,?)', (low, old, CITY, STATE, '2026-11-20', '2026-11-21T00:00:00+00:00'))
        plan = self.b.plan()
        for _ in range(2):
            run(db, plan)
            self.assertEqual(sorted(tuple(r) for r in db.execute('SELECT address_id, restaurant_id FROM alert_follows')),
                             [('one', new), ('two', new)], 'one follow each')
            self.assertEqual([tuple(r) for r in db.execute('SELECT id, restaurant_id FROM inspection_followups')],
                             [(dp._d1_followup_row(new, {'source_url': page, 'inspection_date': '2026-11-25',
                                                         'followup_status': 'violations_corrected'}).split("'")[1], new)])
        lows = [tuple(r) for r in db.execute('SELECT inspection_id, restaurant_id, added_at FROM recent_lows')]
        self.assertTrue(all(r[1] == new for r in lows))
        self.assertTrue(all(r[0].startswith(new) and r[2].startswith('2026-11-21') for r in lows), 'not new this week again')

    def test_the_file_can_be_applied_twice_and_every_statement_fits(self):
        for n in range(30):
            self.b.add(f'Cafe Number {chr(97 + n % 26)}{n}x', f'{n + 1} Bay St', [('2025-01-01', 90), ('2025-05-05', 85)])
            self.b.add(f'Cafe Number {chr(97 + n % 26)}{n}x', f'{n + 1}  Bay Street', [('2026-05-05', 95)])
        plan = self.b.plan()
        self.assertEqual(len(plan['groups']), 30)
        mp.check_sizes(statements(plan))
        changes, problems = mp.rehearse(plan['groups'], self.b.recs, statements(plan)[:-2])
        self.assertEqual((len(changes), problems), (30, []))
        with self.assertRaises(SystemExit):
            mp.check_sizes(['x' * 100_001])

    def test_the_rehearsal_notices_a_lost_visit(self):
        self.b.add('Loss Cafe', '4 Pine St', [('2025-01-01', 90)])
        self.b.add('Loss Cafe', '4 Pine Street', [('2026-01-01', 90)])
        plan = self.b.plan()
        bad = statements(plan) + ["DELETE FROM inspections WHERE inspection_date = '2025-01-01';"]
        self.assertTrue(any('should leave' in p for p in mp.rehearse(plan['groups'], self.b.recs, bad)[1]))

    def test_undo_puts_every_record_back(self):
        old = self.b.add('Undo Cafe', '5 Pine St', [('2025-01-01', 72, {'day_only': True}), ('2025-06-01', 80, {'source_id': 's'})], 'C', 77)
        new = self.b.add('Undo Cafe', '5 Pine Street', [('2025-06-01', 80, {'source_id': 's'}), ('2026-06-01', 95)])
        plan = self.b.plan()
        before, db = self.b.db(), self.b.db()
        run(db, plan)
        self.assertIsNone(row(db, old))
        db.executescript(''.join(mp.undo_sql(plan, self.b.recs, NOW)))
        for rid in (old, new):
            want, got = row(before, rid), row(db, rid)
            self.assertEqual({k: got[k] for k in ('name', 'address', 'inspection_date', 'risk_score', 'inspection_count')},
                             {k: want[k] for k in ('name', 'address', 'inspection_date', 'risk_score', 'inspection_count')})
        ids = lambda d: [tuple(r) for r in d.execute('SELECT id, restaurant_id FROM inspections ORDER BY 1')]   # noqa: E731
        self.assertEqual(ids(db), ids(before))
        self.assertEqual(db.execute('SELECT COUNT(*) FROM restaurant_redirects').fetchone()[0], 0)


class Links(unittest.TestCase):
    def test_a_changed_name_is_linked_and_never_merged(self):
        b = Book()
        first = b.add('I Love Pho Noodle Soup Grill', '7927 Forest Ln Ste B', [('2025-01-22', 60)], 'F')
        second = b.add('I Luv Pho Noodle Soup & Grill', '7927 Forest Ln Ste B', [('2025-09-19', 70)], 'F')
        again = b.add('I Luv Pho Noodle Soup and Grill', '7927 Forest Ln, Ste B', [('2026-09-29', 74)], 'F')
        third = b.add('I Luv Pho', '7927 Forest Ln Ste B', [('2026-12-04', 84)], 'F')
        plan = b.plan()
        self.assertEqual([(g['keep'], g['old']) for g in plan['groups']], [(again, [second])])
        self.assertEqual({(a, c): (x, y) for a, c, x, y in plan['links']},
                         {(first, again): ('2025-01-22', '2025-09-19'), (again, third): ('2025-09-19', '2026-12-04')},
                         'the joined record is linked under the id that was kept, from its first visit on')
        db = b.db()
        db.executescript(mp.LINKS_SCHEMA_SQL)
        db.execute("INSERT INTO place_links VALUES ('gone','away','2020-01-01','2021-01-01','2026-12-01')")
        for _ in range(2):
            run(db, plan)
            self.assertEqual(db.execute('SELECT COUNT(*) FROM place_links').fetchone()[0], 4, 'both ways, old rows gone')
        self.assertIsNotNone(row(db, first))


class Aliases(unittest.TestCase):
    def test_the_kept_id_stays_the_same_run_after_run(self):
        self.assertEqual(mp.next_aliases({}, [('k', ['a'])]), {'a': 'k'})
        self.assertEqual(mp.next_aliases({'a': 'k'}, [('m', ['k'])]), {'a': 'm', 'k': 'm'}, 'no two hops')
        self.assertEqual(mp.next_aliases({'k': 'x'}, [('k', ['b'])]), {'b': 'k'}, 'a kept id is never folded')
        b = Book()
        kept = b.add('Same Cafe', '1 Fir St', [('2025-01-01', 90)])
        newer = b.add('Same Cafe', '1 Fir Street', [('2026-12-01', 95)])
        back = b.add('Same Cafe', '1  Fir St', [('2026-12-10', 97)])
        plan = b.plan({back: kept})
        self.assertEqual(plan['groups'][0]['keep'], kept, 'the record an earlier merge kept, though it is the oldest')
        db = b.db()
        run(db, plan)
        self.assertEqual(row(db, kept)['inspection_date'], '2026-12-10')
        self.assertEqual(visits(db, kept)[0], ('2026-12-10', 97))
        self.assertIsNone(row(db, newer))

    def test_the_next_visit_under_either_spelling_reaches_the_kept_record(self):
        b = Book()
        old = b.add('Next Cafe', '1 Ash St', [('2025-01-01', 90)])
        new = b.add('Next Cafe', '1   Ash St', [('2026-01-01', 95)])
        plan = b.plan()
        db = b.db()
        run(db, plan)
        insp = {'name': 'Next Cafe', 'address': '1 Ash St', 'city': CITY, 'state': STATE, 'zip': ZIP,
                'inspection_date': '2026-12-20', 'risk_score': 88, 'original_score': 88, 'violations': [],
                'inspection_type': 'Routine', 'results': 'Pass', 'source': 'DataSF', 'source_id': 'x9',
                'source_url': 'https://example.gov/x9'}
        with mock.patch.object(dp, '_PLACE_ALIASES', {old: new}), tempfile.TemporaryDirectory() as tmp:
            self.assertEqual(dp.make_restaurant_id('Next Cafe', '1 Ash St', CITY), new)
            out = os.path.join(tmp, 'x.sql')
            dp.write_d1_sql([insp], out, include_schema=False)
            with open(out) as f:
                db.executescript(f.read())
        self.assertEqual(db.execute('SELECT COUNT(*) FROM restaurants').fetchone()[0], 1)
        self.assertEqual([v[0] for v in visits(db, new)], ['2026-12-20', '2026-01-01', '2025-01-01'])

    def test_a_reread_visit_updates_the_one_that_moved(self):
        b = Book()
        old = b.add('Reread Cafe', '2 Ash St', [('2025-01-01', 90, {'source_id': 'r1'})])
        new = b.add('Reread Cafe', '2   Ash St', [('2026-01-01', 95, {'source_id': 'r2'})])
        db = b.db()
        run(db, b.plan())
        self.assertEqual(db.execute("SELECT id FROM inspections WHERE source_id = 'r1'").fetchone()[0],
                         dp._d1_report_identity(new, {'inspection_date': '2025-01-01', 'source_id': 'r1',
                                                      'inspection_type': 'Routine'})[0])
        self.assertNotEqual(old, new)

    def test_garbled_names_are_put_right_and_keep_their_record(self):
        b = Book()
        rid = b.add('Bento Caf\xe3\x89', '7 Ash St', [('2026-08-11', 94)], source='Florida DBPR')
        names, right = mp.garbled(b.places())
        self.assertEqual(names, [(rid, 'Bento Caf\xe3\x89', 'Bento Caf\xe9')])
        self.assertEqual(right, {dp.make_restaurant_id('Bento Caf\xe9', '7 Ash St', CITY): rid})
        db = b.db()
        run(db, b.plan())
        self.assertEqual(row(db, rid)['name'], 'Bento Caf\xe9')
        self.assertEqual(mp.shown_name("Mcdonald'S"), "Mcdonald'S")


class DataJs(unittest.TestCase):
    def rec(self, i, d, score, h=None, **kw):
        return dict({'i': i, 'n': 'Cafe', 'a': '1 A St', 'c': CITY, 's': STATE, 'd': d, 'rs': score, 'ws': score,
                     'vg': dp.calculate_vetted_grade(score), 'h': h or [[d, score]], 'ic': len(h or [1]), 'lt': 1.0, 'ln': 2.0}, **kw)

    def test_embedded_copies_are_joined(self):
        recs = [self.rec('old', '2025-01-01', 70, k='school'), self.rec('x', '2026-01-01', 90),
                self.rec('new', '2026-05-05', 100, [['2026-05-05', 100], ['2025-01-01', 72]], lt=None, ln=None)]
        out, n = dp.fold_aliased_records(recs, {'old': 'new'})
        self.assertEqual((n, len(out)), (1, 2))
        k = next(r for r in out if r['i'] == 'new')
        self.assertEqual((k['d'], k['h'], k['ic'], k['lt'], k['k']),
                         ('2026-05-05', [['2026-05-05', 100], ['2025-01-01', 70]], 2, 1.0, 'school'))
        self.assertEqual(k['ws'], dp.history_grade(k['h'])[0])
        alone, n = dp.fold_aliased_records([self.rec('old', '2025-01-01', 70)], {'old': 'new'})
        self.assertEqual((alone[0]['i'], n), ('new', 1))
        same, n = dp.fold_aliased_records(recs, {'nobody': 'new'})
        self.assertIs(same, recs)

    def test_an_embedded_place_shows_what_the_database_now_holds(self):
        b = Book()
        old = b.add('Embed Cafe', '1 Yew St', [('2025-01-01', 72), ('2025-06-01', 80)], 'C', 78)
        new = b.add('Embed Cafe', '1 Yew Street', [('2026-01-01', 95)])
        plan = b.plan()
        changes, _ = mp.rehearse(plan['groups'], b.recs, statements(plan)[:-2])
        embed = {c['keep']: c['embed'] for c in changes}
        stale = self.rec(old, '2025-06-01', 80, vs=[], url='u', src='DataSF', ro='2025-06-02', m='SF')
        bare = self.rec(new, '2026-01-01', 95)
        for recs in ([stale], [bare], [stale, bare], [bare, stale]):
            out, n = mp.patch_embedded([dict(r) for r in recs] + [self.rec('x', '2026-01-01', 90)], {old: new}, embed)
            self.assertEqual((len(out), n), (2, 1), recs)
            k = out[0]
            self.assertEqual((k['i'], k['d'], k['vg'], k['ws'], k['ic'], k['a']), (new, '2026-01-01', 'B', 88, 3, '1 Yew Street'))
            self.assertEqual(k['h'], [['2026-01-01', 95], ['2025-06-01', 80], ['2025-01-01', 72]])
            self.assertLessEqual(abs(dp.history_grade(k['h'])[0] - k['ws']), 1)
            self.assertNotIn('ro', k)
            self.assertEqual('vs' in k, 'vs' in recs[0], 'the detail budget is not grown')
        later = self.rec(new, '2026-12-24', 60)
        out, _ = mp.patch_embedded([later], {old: new}, embed)
        self.assertEqual(out[0]['d'], '2026-12-24', 'a visit read since the plan stays')

    def test_the_files_command_and_its_limit(self):
        b = Book()
        old = b.add('File Cafe', '1 Yew St', [('2025-01-01', 90)])
        new = b.add('File Cafe', '1 Yew Street', [('2026-01-01', 95)])
        with tempfile.TemporaryDirectory() as tmp:
            p = lambda n: os.path.join(tmp, n)      # noqa: E731
            for name, rows in (('places.gz', [{'places': True}] + b.places()), ('before.gz', b.recs.values())):
                with gzip.open(p(name), 'wt') as f:
                    f.writelines(json.dumps(r) + '\n' for r in rows)
            common = ['--aliases', p('aliases.json')]
            more = Book()
            more.recs = dict(b.recs)
            more.add('File Cafe', '1  Yew Str', [('2024-06-01', 95)])
            for name, rows in (('three.gz', more.places()), ('three_before.gz', more.recs.values())):
                with gzip.open(p(name), 'wt') as f:
                    f.writelines(json.dumps(r) + '\n' for r in rows)
            with mock.patch('builtins.print'):
                args = ['plan', '--places', p('places.gz'), '--before', p('before.gz'), '--out-dir', p('out'),
                        '--jev-cache', p('none')] + common
                mp.main(args)
                with open(p('pins.json'), 'w') as f:
                    f.write(json.dumps({old: [1.5, 2.5]}))
                with open(p('data.js'), 'w') as f:
                    f.write('/* x */\nwindow.DATA = ' + json.dumps([self.rec(old, '2025-01-01', 90)]) + ';\n')
                mp.main(['files', '--plan', p('out/plan.json'), '--pins', p('pins.json'), '--data-js', p('data.js')] + common)
                self.assertEqual(mp.load_aliases(p('aliases.json')), {old: new})
                with open(p('pins.json')) as f:
                    self.assertEqual(json.load(f), {new: [1.5, 2.5]})
                self.assertEqual([r['i'] for r in dp._load_existing_data_js(p('data.js'))], [new])
                mp.main(['undo', '--before', p('before.gz'), '--plan', p('out/plan.json'), '--out', p('undo.sql')] + common)
                self.assertEqual(mp.load_aliases(p('aliases.json')), {})
                with self.assertRaises(SystemExit) as e, mock.patch.object(mp, 'rehearse', return_value=([], ['lost'])):
                    mp.main(args)
                self.assertIn('rehearsal failed', str(e.exception))
                mp.main(args + ['--max-merges', '1'])
                with self.assertRaises(SystemExit) as e:
                    mp.main(args + ['--max-merges', '1', '--places', p('three.gz'), '--before', p('three_before.gz')])
                self.assertIn('over the limit', str(e.exception))
            with open(p('out/merge.sql')) as f:
                db = b.db()
                db.executescript(f.read())
            self.assertIsNone(row(db, old))


class AcrossFeeds(unittest.TestCase):
    """Austin moved from the city's open dataset to the health department's
    portal (2026-12-24); a place the two spell differently had a record of
    each (231 on 2026-12-27). Made-up visits at the kinds of pair found."""
    OLD, NEW = 'Austin Open Data', 'Austin-Travis County Health Dept'

    def setUp(self):
        self.b = Book()
        hold = mock.patch.object(mp, 'FOLD_REFILED', True)
        hold.start()
        self.addCleanup(hold.stop)

    def test_refiled_pairs_wait_for_the_switch_and_respellings_do_not(self):
        old, new = self.twins([('2026-11-20', 95)], [('2026-11-20', 95)])
        same_old = self.b.add("Jeni's Splendid Ice Creams", '4616 Triangle Ave Ste 200',
                              [('2025-12-23', 95, {'source_id': 'atx_11002_2025-12-23'})], source=self.OLD)
        same_new = self.b.add('Jenis Splendid Ice Creams', '4616 Triangle Ave Ste 200',
                              [('2025-12-23', 97, {'source_id': '7A1C-2025-12-23'})], source=self.NEW)
        with mock.patch.object(mp, 'FOLD_REFILED', False):
            plan = self.b.plan()
            self.assertEqual(mp.find_merges(self.b.places(), {}), [(same_new, [same_old])])
        self.assertEqual([(g['keep'], g['old']) for g in plan['groups']], [(same_new, [same_old])],
                         'the respelling folds, Pleasant Hill waits')
        self.assertIn((new, [old]), [(g['keep'], g['old']) for g in self.b.plan()['groups']])

    def twins(self, old_visits, new_visits, old_grade='A', new_grade='F', new_lines=PEST, **kw):
        old = self.b.add('Pleasant Hill Elementary School', '6405 S 1st St',
                         [(d, sc, {'source_id': f'atx_2800387_{d}', 'type': 'Routine Inspection'}) for d, sc in old_visits],
                         old_grade, source=self.OLD, **kw)
        new = self.b.add('Pleasant Hill Elementary', '6405 S 1st St',
                         [(d, sc, {'source_id': f'35E6-{d}', 'type': '2017 FDA Food Inspection', 'lines': new_lines})
                          for d, sc in new_visits], new_grade, source=self.NEW)
        return old, new

    def test_one_visit_read_from_both_feeds_folds_into_the_portal_record(self):
        old, new = self.twins([('2026-11-20', 95), ('2025-04-02', 97)], [('2026-11-20', 95), ('2026-06-01', 96)])
        plan = self.b.plan()
        g, = plan['groups']
        self.assertEqual((g['keep'], g['old'], g['superseded']), (new, [old], 1))
        self.assertEqual(plan['feeds'], {'folded': 1, 'superseded': 1})
        self.assertEqual(plan['caps'], {new: 'F'}, 'the live cockroaches in the portal report')
        changes, problems = mp.rehearse(plan['groups'], self.b.recs, statements(plan)[:-2])
        self.assertEqual(problems, [])
        db = self.b.db()
        run(db, plan)
        self.assertIsNone(row(db, old))
        self.assertEqual(visits(db, new), [('2026-11-20', 95), ('2026-06-01', 96), ('2025-04-02', 97)],
                         "the dataset's copy of Nov 20 goes, its older visit stays")
        self.assertEqual(db.execute("SELECT COUNT(*) FROM inspections WHERE source_id LIKE 'atx_%' "
                                    "AND inspection_date = '2026-11-20'").fetchone()[0], 0)
        k = row(db, new)
        self.assertEqual((k['source'], k['name'], k['vetted_grade'], k['inspection_count']),
                         (self.NEW, 'Pleasant Hill Elementary', 'F', 3))
        self.assertEqual(db.execute('SELECT new_id FROM restaurant_redirects WHERE old_id = ?', (old,)).fetchone()[0], new)

    def test_the_portal_record_is_kept_and_shown_even_when_the_dataset_row_looks_newer(self):
        new = self.b.add('Pleasant Hill Elementary', '6405 S 1st St',
                         [('2026-11-20', 95, {'source_id': '35E6', 'lines': FLOOR})], source=self.NEW)
        old = self.b.add('Pleasant Hill Elementary School', '6405 S 1st St',   # a dataset row that would sort first
                         [('2026-11-20', 95, {'source_id': 'atx_2800387_2026-11-20', 'risk_score': 90})],
                         source=self.OLD)
        plan = self.b.plan()
        self.assertEqual((plan['groups'][0]['keep'], plan['groups'][0]['stale']), (new, [(old, '2026-11-20', 90, new)]))
        db = self.b.db()
        run(db, plan)
        self.assertEqual((row(db, new)['source'], visits(db, new)), (self.NEW, [('2026-11-20', 95)]))

    def test_a_day_in_common_with_another_score_is_not_one_visit(self):
        old, new = self.twins([('2026-11-20', 88)], [('2026-11-20', 95)])
        plan = self.b.plan()
        self.assertEqual(plan['groups'], [])
        self.assertEqual(mp.find_merges(self.b.places(), {}), [(new, [old])], 'read before it is checked')

    def test_sacramento_made_its_scores_up_so_a_day_is_enough(self):
        old = self.b.add('Jersey Mikes', '1500 K St', [('2026-03-02', 100, {'source_id': 'sac_PR0012_2026-03-02'}),
                                                         ('2025-09-09', 100, {'source_id': 'sac_PR0012_2025-09-09'})],
                         source='Sacramento County Open Data')
        new = self.b.add('Jersey Mikes Subs', '1500 K St', [('2026-03-02', 91, {'source_id': 'DA11-2026-03-02',
                                                                                'lines': FLOOR})],
                         source='Sacramento County Health Dept')
        plan = self.b.plan()
        self.assertEqual([(g['keep'], g['old'], g['superseded']) for g in plan['groups']], [(new, [old], 1)])
        db = self.b.db()
        run(db, plan)
        self.assertEqual(visits(db, new), [('2026-03-02', 91), ('2025-09-09', 100)])

    def test_the_old_feed_rows_a_portal_record_still_holds_replace_nothing(self):
        """Sacramento, 2026-12-27: the portal wrote into the layer record it
        found, so the kept record still holds the layer's rows of days not
        read again. Two permits of one hotel, inspected the same day, are both
        kept; only the portal's report replaces the layer's copy."""
        old = self.b.add("Lion'S Gate Hotel", '3410 Westover St',
                         [('2025-12-19', 100, {'source_id': 'sac_FA0053755_2025-12-19'}),
                          ('2026-08-24', 100, {'source_id': 'sac_FA0053755_2026-08-24'})], source='Sacramento County Open Data')
        new = self.b.add('Lions Gate Hotel', '3410 Westover St',
                         [('2025-12-19', 100, {'source_id': 'sac_FA0015119_2025-12-19'}),
                          ('2026-08-24', 88, {'source_id': '8044B4F0', 'lines': FLOOR})], source='Sacramento County Health Dept')
        plan = self.b.plan()
        g, = plan['groups']
        self.assertEqual((g['keep'], g['old'], g['superseded']), (new, [old], 1), 'one spelling: folded as before')
        db = self.b.db()
        run(db, plan)
        self.assertEqual(visits(db, new), [('2026-08-24', 88), ('2025-12-19', 100), ('2025-12-19', 100)])

    def test_two_facilities_of_the_old_feed_are_two_permits(self):
        """A high school and its student store: two layer facilities,
        inspected on the same days."""
        old = self.b.add('Franklin High School-Student Store', '6400 Whitelock Pkwy',
                         [('2024-12-16', 100, {'source_id': 'sac_FA0031847_2024-12-16'}),
                          ('2025-11-12', 100, {'source_id': 'sac_FA0031847_2025-11-12'})], source='Sacramento County Open Data')
        new = self.b.add('Franklin High School', '6400 Whitelock Pkwy',
                         [('2024-12-16', 100, {'source_id': 'sac_FA0016574_2024-12-16'}),
                          ('2025-11-12', 100, {'source_id': '3F5D0411'})], source='Sacramento County Health Dept')
        self.assertEqual(mp.find_merges(self.b.places(), {}), [(new, [old])], 'a candidate by its days')
        self.assertEqual(self.b.plan()['groups'], [])

    def test_a_letter_that_moves_with_the_merge_e_mails_no_one(self):
        old, new = self.twins([('2026-11-20', 95), ('2025-04-02', 97)], [('2026-11-20', 95)], old_grade='A',
                              new_grade='B', new_lines=FLOOR)
        self.b.recs[new]['row']['weighted_score'] = 85
        for rid, grade in ((old, 'A'), (new, 'B')):
            self.b.recs[rid]['follows'] = [{'status': 'active', 'last_grade': grade}]
        db = self.b.db()
        db.executemany('INSERT INTO alert_follows (id, address_id, restaurant_id, status, created_at, last_grade) '
                       'VALUES (?,?,?,?,?,?)', [('f1', 'one', old, 'active', NOW, 'A'),
                                                ('f2', 'two', new, 'active', NOW, 'B'),
                                                ('f3', 'three', new, 'active', NOW, 'C')])
        plan = self.b.plan()
        for _ in range(2):
            run(db, plan)
            grade = row(db, new)['vetted_grade']
            self.assertEqual(grade, 'A', '95 then 97: the joined history')
            self.assertEqual(sorted(tuple(r) for r in db.execute('SELECT id, restaurant_id, last_grade FROM alert_follows')),
                             [('f1', new, 'A'), ('f2', new, 'A'), ('f3', new, 'C')],
                             'told no one of the merge; a change waiting to be sent still is')
            self.assertEqual(db.execute('SELECT COUNT(*) FROM merge_quiet_follows').fetchone()[0], 0)
        changes, _ = mp.rehearse(plan['groups'], self.b.recs, statements(plan)[:-2])
        self.assertEqual(mp.follow_counts(plan['groups'], self.b.recs, changes), {'follows': 2, 'quieted': 1})


if __name__ == '__main__':
    unittest.main()
