"""Output rules for data.js and D1: the public wording of two summary phrases,
same-day history and daily grading, and a kept record's F.
No network."""
import gzip
import json
import os
import sqlite3
import sys
import tempfile
import unittest

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
import dinescores_pipeline as dp  # noqa: E402
import jev_reader as jr           # noqa: E402


ROACH = ('24. No rodents, insects, birds, or animals (MIN): Observed a dead American Cockroach at the '
         'sticky trap below the cooler. Eliminate the activity of cockroaches from the food facility.')
DEBRIS = '45. Floors, walls and ceilings: built, maintained, and clean (OUT): Observed debris at the floor.'
# a named-vermin finding the regex misses (no evidence word, no droppings) and Jev reads as an F
DROPPINGS = 'No rodents, insects, birds, or animals: Mouse nesting material and gnawed food packaging in dry storage.'
FLIES = ('No rodents, insects, birds, or animals: 1. Observed Vermin: Documented in the following areas: '
         '- Flies on produce - Flies throughout facility.')


def inspection(text, rs, source_id, date='2026-10-07', lat=33.81, lng=-117.92, name='Disneyland'):
    return {'name': name, 'address': '1313 S Harbor Blvd', 'city': 'Anaheim', 'state': 'CA',
            'zip': '92802', 'latitude': lat, 'longitude': lng, 'metro': 'Orange County',
            'inspection_date': date, 'risk_score': rs, 'original_score': None,
            'source': 'Orange County Health Care Agency', 'source_id': source_id,
            'source_url': f'https://example.test/{source_id}', 'inspection_type': 'Routine',
            'results': 'Pass', 'violations': [['general_cleanliness', 'core', text]],
            'total_violations': 1, 'priority_violations': 0}


def read_js(path):
    with open(path) as f:
        return json.loads(f.read().split('window.DATA = ', 1)[1].rstrip(';\n'))


class SummaryWordingTests(unittest.TestCase):

    def test_two_phrases_have_new_public_wording(self):
        texts = [s['text'] for s in dp.summarize_violations(
            'Observed a live roach under the sink|||Rodent droppings found in dry storage')]
        self.assertIn('Roaches found', texts)
        self.assertIn('Rodents or droppings found', texts)
        self.assertNotIn('Live roaches found', texts)
        # Jev still picks from the unchanged phrase list (cached answers stay valid);
        # only what the site shows changes.
        self.assertIn('Live roaches found', jr.SUMMARY_PHRASES)
        j = {jr.normalize_text(ROACH): {
            'category': {'choice': 'pest_control', 'confidence': 1.0},
            'hazard': {'choice': 'vermin_observed', 'confidence': 1.0},
            'summary': {'choice': 'Live roaches found', 'confidence': 1.0}}}
        self.assertEqual(jr.summarize_violations([ROACH], j)[0]['text'], 'Roaches found')
        self.assertEqual(dp.display_summary_text('Roaches found'), 'Roaches found')   # idempotent

    def test_records_kept_from_earlier_runs_are_renamed_in_data_js(self):
        d = tempfile.mkdtemp()
        old = [{'n': 'Old Diner', 'a': '1 Main St', 'c': 'Austin', 'd': '2026-10-01', 'rs': 92,
                'h': [['2026-10-01', 92]], 'vg': 'F', 'i': 'old1', 'lt': 30.2, 'ln': -97.7,
                'vs': [{'text': 'Live roaches found', 'verbatim': 'Dead roach in trap', 'severity': 'CRITICAL',
                        'category': 'Active Hazard'},
                       {'text': 'Rodent activity detected', 'verbatim': 'Droppings', 'severity': 'CRITICAL',
                        'category': 'Active Hazard'}]}]
        with open(f'{d}/old.js', 'w') as f:
            f.write('window.DATA = ' + json.dumps(old) + ';\n')
        dp.write_data_js([], f'{d}/new.js', merge_from=f'{d}/old.js')
        texts = [s['text'] for s in read_js(f'{d}/new.js')[0]['vs']]
        self.assertEqual(texts, ['Roaches found', 'Rodents or droppings found'])

    def test_d1_seed_renames_stored_summaries(self):
        path = os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))),
                            'data', 'd1_seed_2026-10-10_summary_display_names.sql.gz')
        db = sqlite3.connect(':memory:')
        db.execute('CREATE TABLE restaurants (id TEXT PRIMARY KEY, summaries TEXT)')
        db.executemany('INSERT INTO restaurants VALUES (?, ?)', [
            ('a', json.dumps([{'text': 'Live roaches found', 'verbatim': 'Live roaches found'}], separators=(',', ':'))),
            ('b', json.dumps([{'text': 'Rodent activity detected', 'verbatim': 'x'}])),
            ('c', None)])
        sql = gzip.open(path, 'rt').read()
        db.executescript(sql)
        db.executescript(sql)                       # idempotent
        rows = dict(db.execute('SELECT id, summaries FROM restaurants'))
        self.assertEqual(json.loads(rows['a'])[0], {'text': 'Roaches found', 'verbatim': 'Live roaches found'})
        self.assertEqual(json.loads(rows['b'])[0]['text'], 'Rodents or droppings found')
        self.assertIsNone(rows['c'])


class SameDayTests(unittest.TestCase):

    def setUp(self):
        self.clean = inspection(DEBRIS, 98, '059E8AF0')
        self.roach = inspection(ROACH, 90, 'F9464360')

    def test_data_js_shows_the_worst_inspection_of_the_day_in_any_order(self):
        d = tempfile.mkdtemp()
        for n, order in enumerate(([self.clean, self.roach], [self.roach, self.clean])):
            out = f'{d}/out{n}.js'
            dp.write_data_js([dict(i) for i in order], out)
            r = read_js(out)[0]
            self.assertEqual(r['vg'], 'C')      # a dead roach on a sticky trap: capped at C, not an F
            self.assertEqual(r['tc'], 1)
            self.assertEqual(r['url'], 'https://example.test/F9464360')
            self.assertEqual(r['h'], [['2026-10-07', 90]])
            self.assertEqual(r['ic'], 1)
            self.assertEqual(r['vs'][0]['text'], 'Roaches found')

    def test_a_later_clean_day_still_wins_over_an_older_bad_one(self):
        d = tempfile.mkdtemp()
        later = inspection(DEBRIS, 98, 'NEW', date='2026-10-09')
        dp.write_data_js([self.roach, later], f'{d}/out.js')
        r = read_js(f'{d}/out.js')[0]
        self.assertEqual(r['d'], '2026-10-09')
        self.assertEqual([h[0] for h in r['h']], ['2026-10-09', '2026-10-07'])

    def test_coordinates_come_from_a_sibling_when_the_worst_has_none(self):
        d = tempfile.mkdtemp()
        roach = inspection(ROACH, 90, 'F9464360', lat=None, lng=None)
        dp.write_data_js([self.clean, roach], f'{d}/out.js')
        r = read_js(f'{d}/out.js')[0]
        self.assertEqual((r['lt'], r['ln']), (33.81, -117.92))
        sql_path = f'{d}/out.sql'
        dp.write_d1_sql([self.clean, roach], sql_path, include_schema=False)
        self.assertIn('33.81,-117.92', open(sql_path).read())

    def test_d1_keeps_both_reports_but_grades_the_worst_in_any_order(self):
        older = inspection(DEBRIS, 70, 'OLDER', date='2026-10-06')
        for order in ([self.clean, self.roach, older], [older, self.roach, self.clean]):
            with sqlite3.connect(':memory:') as db:
                self._import_sql(db, order)
                self.assertEqual(db.execute(
                    'SELECT source_id, risk_score FROM inspections ORDER BY source_id'
                ).fetchall(), [('059E8AF0', 98), ('F9464360', 90), ('OLDER', 70)])
                self.assertEqual(db.execute(
                    'SELECT risk_score, weighted_score, vetted_grade, inspection_count FROM restaurants'
                ).fetchone(), (90, dp.compute_weighted_score([self.roach, older]), 'C', 3))

    @staticmethod
    def _import_sql(db, rows):
        with tempfile.TemporaryDirectory() as directory:
            path = os.path.join(directory, 'refresh.sql')
            dp.write_d1_sql(rows, path)
            with open(path) as f:
                db.executescript(f.read())

    def test_tennessee_followup_only_refresh_preserves_legacy_routine_and_grade(self):
        routine = dict(self.roach, name='Twisted Oaks LLC', city='Dowelltown', state='TN',
                       source_id='10648BD9-28D7-4460-8F24-0C4E40563375',
                       inspection_date='2026-10-29', original_score=86, risk_score=86)
        followup = dict(routine, source_id='fixture-followup-id', source_url='https://example.test/recheck',
                        inspection_type='Follow-Up', original_score=95, risk_score=95, violations=[])
        rid = dp.make_restaurant_id(routine['name'], routine['address'], routine['city'])
        legacy = dp.make_inspection_id(rid, routine['inspection_date'])
        with sqlite3.connect(':memory:') as db:
            self._import_sql(db, [routine])
            db.execute('UPDATE inspections SET id=?', (legacy,))
            before = db.execute('SELECT risk_score, weighted_score, vetted_grade FROM restaurants').fetchone()
            self._import_sql(db, [followup])
            self._import_sql(db, [routine, followup, followup])
            rows = db.execute('SELECT id, original_score, inspection_type, source_url FROM inspections '
                              'ORDER BY original_score').fetchall()
            self.assertEqual(len(rows), 2)
            self.assertEqual(rows[0], (legacy, 86, 'Routine', routine['source_url']))
            self.assertEqual(rows[1][1:], (95, 'Follow-Up', followup['source_url']))
            self.assertEqual(db.execute('SELECT risk_score, weighted_score, vetted_grade FROM restaurants')
                             .fetchone(), before)
            corrected = dict(followup, original_score=96, risk_score=96)
            self._import_sql(db, [corrected])
            self.assertEqual(db.execute('SELECT id, original_score FROM inspections WHERE inspection_type=?',
                                        ('Follow-Up',)).fetchall(), [(rows[1][0], 96)])

    def test_reused_facility_day_key_is_distinguished_by_type(self):
        routine = dict(self.roach, source_id='permit_20261007')
        revisit = dict(self.clean, source_id=routine['source_id'], inspection_type='Follow-Up')
        with sqlite3.connect(':memory:') as db:
            self._import_sql(db, [routine, revisit])
            self._import_sql(db, [revisit, routine])
            self.assertEqual(db.execute('SELECT inspection_type FROM inspections ORDER BY inspection_type')
                             .fetchall(), [('Follow-Up',), ('Routine',)])

    def _merge_week(self, new_rec, old_url='https://example.test/ROUTINE', old_vg='B'):
        """An earlier data.js holding a B 86 for 2026-10-07, then this run's record."""
        d = tempfile.mkdtemp()
        rid = dp.make_restaurant_id(new_rec['name'], new_rec['address'], new_rec['city'])
        old = [{'n': new_rec['name'], 'a': new_rec['address'], 'c': new_rec['city'], 's': 'CA',
                'd': '2026-10-07', 'rs': 86, 'vg': old_vg, 'h': [['2026-10-07', 86]], 'i': rid,
                'lt': 33.81, 'ln': -117.92}]
        if old_url:
            old[0]['url'] = old_url
        with open(f'{d}/old.js', 'w') as f:
            f.write('window.DATA = ' + json.dumps(old) + ';\n')
        dp.write_data_js([new_rec], f'{d}/new.js', merge_from=f'{d}/old.js')
        return read_js(f'{d}/new.js')[0]

    def test_data_js_a_later_cleaner_report_of_the_day_does_not_replace_the_worse(self):
        for old_url in ('https://example.test/ROUTINE', None):      # url dropped past the budget
            r = self._merge_week(inspection(DEBRIS, 95, 'RECHECK'), old_url=old_url)
            self.assertEqual((r['rs'], r['vg'], r['h']), (86, 'B', [['2026-10-07', 86]]))

    def test_data_js_a_later_f_report_of_the_day_replaces_a_cleaner_one(self):
        # A record built this run has no grade yet: its F is read from its lines.
        live = inspection('Observed live cockroaches in the kitchen.', 95, 'COMPLAINT')
        for old_url in ('https://example.test/ROUTINE', None):
            r = self._merge_week(dict(live), old_url=old_url)
            self.assertEqual((r['rs'], r['vg'], r['h']), (95, 'F', [['2026-10-07', 95]]))

    def test_data_js_a_re_read_of_the_same_report_still_replaces_it(self):
        fixed = inspection(DEBRIS, 95, 'ROUTINE')                  # same url as the stored record
        r = self._merge_week(fixed)
        self.assertEqual((r['rs'], r['h']), (95, [['2026-10-07', 95]]))

    def test_records_kept_from_earlier_runs_keep_their_history(self):
        # The rule needs the inspections themselves; an older record's history
        # is left as it is until the restaurant is fetched again, so its card
        # and its grade keep describing the same inspection.
        d = tempfile.mkdtemp()
        old = [{'n': 'Grocer', 'a': '2 Elm St', 'c': 'Nashville', 'd': '2026-10-07', 'rs': 95, 'vg': 'B',
                'h': [['2026-10-07', 95], ['2026-10-07', 70], ['2026-08-01', 95]], 'i': 'g1', 'lt': 36.1, 'ln': -86.8}]
        with open(f'{d}/old.js', 'w') as f:
            f.write('window.DATA = ' + json.dumps(old) + ';\n')
        dp.write_data_js([], f'{d}/new.js', merge_from=f'{d}/old.js')
        r = read_js(f'{d}/new.js')[0]
        self.assertEqual(r['h'], old[0]['h'])
        self.assertEqual(r['vg'], 'B')                    # today's weighting, unchanged


class KeptRecordGradeTests(unittest.TestCase):

    def two_weeks(self, text, forces_f):
        d = tempfile.mkdtemp()
        rec = inspection(text, 95, 'X', name='Test Kitchen')
        rec['_jev'] = {'forces_f': forces_f, 'chips': None, 'summaries': None}
        dp.write_data_js([rec], f'{d}/week1.js')
        dp.write_data_js([], f'{d}/week2.js', merge_from=f'{d}/week1.js')
        return read_js(f'{d}/week1.js')[0]['vg'], read_js(f'{d}/week2.js')[0]['vg']

    def test_a_jev_f_survives_the_next_weekly_rebuild(self):
        self.assertFalse(dp.has_active_pest_or_sewage(DROPPINGS))        # the regex misses it
        self.assertEqual(self.two_weeks(DROPPINGS, True), ('F', 'F'))

    def test_a_regex_f_jev_removed_does_not_come_back(self):
        self.assertTrue(dp.has_active_pest_or_sewage(FLIES))             # the regex fires on it
        self.assertEqual(self.two_weeks(FLIES, False), ('A', 'A'))

    def test_score_rules_still_reapply_to_kept_records(self):
        d = tempfile.mkdtemp()
        old = [{'n': 'Low Score', 'a': '3 Oak St', 'c': 'Austin', 'd': '2026-10-01', 'rs': 65, 'vg': 'C',
                'h': [['2026-10-01', 65]], 'i': 'l1', 'lt': 30.2, 'ln': -97.7}]
        with open(f'{d}/old.js', 'w') as f:
            f.write('window.DATA = ' + json.dumps(old) + ';\n')
        dp.write_data_js([], f'{d}/new.js', merge_from=f'{d}/old.js')
        self.assertEqual(read_js(f'{d}/new.js')[0]['vg'], 'F')


if __name__ == '__main__':
    unittest.main()


class ArlingtonKeyTests(unittest.TestCase):
    """Arlington's layer renumbers its OBJECTIDs on every reload: a visit is
    keyed by place and day, and the stored rows were re-keyed to match."""

    SEED = os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))),
                        'data', 'd1_seed_2026-12-08_arlington_source_ids.sql.gz')

    def row(self, oid, score=80):
        return {'OBJECTID': oid, 'FacilityName': 'TAQUERIA ACAPULQUITO BAR & GRILL',
                'PropertyAddress': '505 E ABRAM ST  SUITE B', 'InspectionScore': str(score)}

    def record(self, attrs, date='2026-06-23'):
        name = attrs['FacilityName'].strip()
        return {'name': name.title(), 'address': attrs['PropertyAddress'].strip().title(),
                'city': 'Arlington', 'state': 'TX', 'zip': '', 'latitude': 32.73, 'longitude': -97.1,
                'inspection_date': date, 'original_score': int(attrs['InspectionScore']),
                'risk_score': int(attrs['InspectionScore']), 'violations': [],
                'inspection_type': 'Food Establishment Inspection', 'results': 'Pass with Followup',
                'source': 'Arlington Open Data', 'source_url': dp.ARLINGTON_SOURCE_URL,
                'source_id': dp._arlington_visit_key(name, attrs, date), 'metro': 'DFW'}

    def test_the_key_survives_a_reload(self):
        a, b = self.record(self.row(1296)), self.record(self.row(4410))
        self.assertEqual(a['source_id'], b['source_id'])
        rid = dp.make_restaurant_id(a['name'], a['address'], a['city'])
        self.assertEqual(a['source_id'], f'arlington_{rid}_20260623')

    def test_stored_rows_are_re_keyed_and_the_next_run_updates_them(self):
        rec = self.record(self.row(1296))
        rid = dp.make_restaurant_id(rec['name'], rec['address'], rec['city'])
        legacy = dp.make_inspection_id(rid, rec['inspection_date'])
        with sqlite3.connect(':memory:') as db, tempfile.TemporaryDirectory() as d:
            path = os.path.join(d, 'run.sql')
            dp.write_d1_sql([dict(rec, source_id='arlington_1296')], path)   # what the old code stored
            db.executescript(open(path).read())
            db.execute('UPDATE inspections SET id = ?', (legacy,))
            seed = gzip.open(self.SEED, 'rt').read()
            db.executescript(seed)
            db.executescript(seed)                                            # idempotent
            self.assertEqual(db.execute('SELECT source_id FROM inspections').fetchall(),
                             [(rec['source_id'],)])
            for oid in (4410, 977):                                           # two later reloads
                dp.write_d1_sql([self.record(self.row(oid))], path)
                db.executescript(open(path).read())
            self.assertEqual(db.execute('SELECT id FROM inspections').fetchall(), [(legacy,)])
            self.assertEqual(db.execute('SELECT inspection_count FROM restaurants').fetchone(), (1,))


class ArlingtonPermitKeyTests(unittest.TestCase):
    """A place's permits inspected on one day (a kitchen and a bar) keep one
    report each; the shared row the old key stored goes once they are written."""

    row = ArlingtonKeyTests.row
    record = ArlingtonKeyTests.record

    def test_each_permit_keeps_its_report(self):
        kitchen = dict(self.record(self.row(1, 83), date='2026-11-11'), permit_type='Full Service Restaurant')
        bar = dict(self.record(self.row(2, 91), date='2026-11-11'), permit_type='Bar / Lounge')
        old_key = kitchen['source_id']
        with sqlite3.connect(':memory:') as db, tempfile.TemporaryDirectory() as d:
            path = os.path.join(d, 'run.sql')
            dp.write_d1_sql([dict(kitchen)], path)                           # what the old code kept
            db.executescript(open(path).read())
            self.assertEqual(dp._arlington_permit_keys([kitchen, bar]), 2)
            self.assertTrue(all(r['source_id'].startswith('arlp_') and r['source_id'].endswith('_20261111')
                                for r in (kitchen, bar)))
            for _ in range(2):                                               # a second run changes nothing
                dp.write_d1_sql([dict(kitchen), dict(bar)], path)
                db.executescript(open(path).read())
            rows = db.execute('SELECT source_id, risk_score FROM inspections ORDER BY risk_score').fetchall()
            self.assertEqual([s for _, s in rows], [83, 91])
            self.assertNotIn(old_key, [k for k, _ in rows])
            # the day's grade is still the lower report
            self.assertEqual(db.execute('SELECT risk_score FROM restaurants').fetchone(), (83,))

    def test_one_report_a_day_keeps_its_key(self):
        rec = dict(self.record(self.row(1)), permit_type='Fast Food')
        key = rec['source_id']
        self.assertEqual(dp._arlington_permit_keys([rec]), 0)
        self.assertEqual(rec['source_id'], key)
        self.assertNotIn('supersedes_source_id', rec)
