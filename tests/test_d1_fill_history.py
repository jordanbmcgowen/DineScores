"""scripts/d1_fill_history.py: embedded records get the earlier visits D1
holds and they lack, then data.js re-grades them (2026-12-14)."""
import gzip
import json
import os
import shutil
import sys
import tempfile
import unittest

import dinescores_pipeline as dp

sys.path.insert(0, os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))), 'scripts'))
import d1_fill_history as fh  # noqa: E402


def insp(day, score, **extra):
    rec = {'name': 'Grill', 'address': '1 Main St', 'city': 'Orange', 'state': 'TX',
           'zip': '77630', 'latitude': 30.09, 'longitude': -93.76,
           'inspection_date': day, 'original_score': score, 'risk_score': score,
           'violations': [], 'source': 'Orange County TX', 'source_url': '', 'metro': ''}
    rec.update(extra)
    return rec


RID = dp.make_restaurant_id('Grill', '1 Main St', 'Orange')


class EntriesTests(unittest.TestCase):
    def test_one_entry_a_day_at_its_lowest_newest_first(self):
        visits = [['2026-11-10', 95, 'Routine'], ['2026-11-10', 82, 'Follow-up'],
                  ['2026-11-16', 70, 'Reopening'], ['2026-06-01', None, 'Complaint'],
                  ['2026-06-01', 90, 'Routine'], [None, 80, 'Routine']]
        self.assertEqual(fh.entries_of(visits),
                         [('2026-11-16', True, 70), ('2026-11-10', False, 82), ('2026-06-01', False, 90)])

    def test_a_reopening_follows_the_visit_of_its_day(self):
        self.assertEqual(fh.entries_of([['2026-11-10', 61, 'Routine'], ['2026-11-10', 70, 'Reopening']]),
                         [('2026-11-10', True, 70), ('2026-11-10', False, 61)])


class FillRecordTests(unittest.TestCase):
    def test_adds_the_days_of_the_blend_it_lacks(self):
        rec = {'i': RID, 'd': '2026-11-10', 'rs': 95, 'h': [['2026-11-10', 95]]}
        n = fh.fill_record(rec, [('2026-11-10', False, 93), ('2026-06-01', False, 60),
                                 ('2026-01-05', False, 72), ('2025-08-01', False, 100)])
        self.assertEqual(n, 2)
        # its own day keeps its own score; only the newest three days are asked for
        self.assertEqual(rec['h'], [['2026-11-10', 95], ['2026-06-01', 60], ['2026-01-05', 72]])

    def test_never_a_day_after_its_latest_visit(self):
        rec = {'i': RID, 'd': '2026-06-01', 'rs': 90, 'h': [['2026-06-01', 90]]}
        fh.fill_record(rec, [('2026-11-10', False, 50), ('2026-06-01', False, 90), ('2026-01-05', False, 80)])
        self.assertEqual(rec['h'], [['2026-06-01', 90], ['2026-01-05', 80]])

    def test_nothing_to_add_leaves_the_record_alone(self):
        rec = {'i': RID, 'd': '2026-11-10', 'rs': 95, 'h': [['2026-11-10', 95], ['2026-06-01', 60]]}
        self.assertEqual(fh.fill_record(rec, [('2026-11-10', False, 95), ('2026-06-01', False, 60)]), 0)
        self.assertEqual(rec['h'], [['2026-11-10', 95], ['2026-06-01', 60]])
        rec = {'i': RID, 'd': '2026-11-10', 'rs': 95}
        self.assertEqual(fh.fill_record(rec, []), 0)
        self.assertNotIn('h', rec)

    def test_a_reopening_comes_back_flagged_and_history_is_capped(self):
        h = [['2026-11-20', 90], ['2026-09-01', 91], ['2026-08-01', 92], ['2026-07-01', 93],
             ['2026-06-01', 94], ['2026-05-01', 95]]
        rec = {'i': RID, 'd': '2026-11-20', 'rs': 90, 'h': [list(e) for e in h]}
        fh.fill_record(rec, [('2026-11-20', False, 90), ('2026-11-16', True, 70), ('2026-11-10', False, 61)])
        self.assertEqual(rec['h'][:3], [['2026-11-20', 90], ['2026-11-16', 70, 'r'], ['2026-11-10', 61]])
        self.assertEqual(len(rec['h']), dp.MAX_HISTORY)

    def test_needs_history(self):
        self.assertTrue(fh.needs_history({'d': '2026-11-10', 'rs': 90}))
        self.assertTrue(fh.needs_history({'h': [['2026-11-10', 90], ['2026-06-01', 80]]}))
        self.assertFalse(fh.needs_history({'h': [['2026-11-10', 90], ['2026-06-01', 80], ['2026-01-01', 70]]}))


class D1Tests(unittest.TestCase):
    def test_asks_ninety_ids_a_query_and_stops_at_the_deadline(self):
        calls = []

        def query(sql, params):
            calls.append(params)
            self.assertIn('restaurant_id IN (', sql)
            self.assertEqual(sql.count('?'), len(params))
            return [{'restaurant_id': params[0], 'inspection_date': '2026-06-01', 'risk_score': 80,
                     'inspection_type': 'Routine'}]
        ids = {f'{n:016x}' for n in range(200)}
        got = fh.entries_from_d1(ids, query=query)
        self.assertEqual([len(p) for p in calls], [90, 90, 20])
        self.assertEqual(len(got), 200)
        self.assertEqual(got[sorted(ids)[0]], [('2026-06-01', False, 80)])
        self.assertEqual(got[sorted(ids)[1]], [])
        calls.clear()
        self.assertEqual(fh.entries_from_d1(ids, deadline=1, query=query), {})
        self.assertEqual(calls, [])


class MainTests(unittest.TestCase):
    def setUp(self):
        self.dir = tempfile.mkdtemp()
        self.addCleanup(shutil.rmtree, self.dir, True)
        self.data_js = os.path.join(self.dir, 'data.js')
        # the run read only its newest visit: an 85, a B on its own
        dp.write_data_js([insp('2026-11-10', 85)], self.data_js)

    def text(self):
        with open(self.data_js, encoding='utf-8') as f:
            return f.read()

    def read(self, path=None):
        recs = dp._load_existing_data_js(path or self.data_js)
        self.assertEqual(len(recs), 1)
        return recs[0]

    def write_export(self, visits):
        path = os.path.join(self.dir, 'export.jsonl.gz')
        with gzip.open(path, 'wt') as f:
            f.write(json.dumps({'exported_at': '2026-12-14T08:38:02Z', 'grades': True}) + '\n')
            f.write(json.dumps({'id': RID, 'visits': visits}) + '\n')
        return path

    def test_export_fill_regrades_with_the_earlier_visits(self):
        self.assertEqual((self.read()['ws'], self.read()['vg']), (85, 'B'))
        export = self.write_export([['2026-11-10', 85, 'Routine'], ['2026-06-01', 100, 'Routine'],
                                    ['2026-01-05', 100, 'Routine']])
        fill = os.path.join(self.dir, 'fill.json.gz')
        self.assertEqual(fh.main(['--data-js', self.data_js, '--export', export, '--save-fill', fill]), 0)
        rec = self.read()
        self.assertEqual(rec['h'], [['2026-11-10', 85], ['2026-06-01', 100], ['2026-01-05', 100]])
        self.assertEqual((rec['ws'], rec['vg']), (91, 'A'))
        with gzip.open(fill, 'rt') as f:
            self.assertEqual(json.load(f)[RID][1], ['2026-06-01', False, 100])

    def test_saved_fill_applies_with_nothing_asked(self):
        fill = os.path.join(self.dir, 'fill.json.gz')
        with gzip.open(fill, 'wt') as f:
            json.dump({RID: [['2026-11-10', False, 85], ['2026-06-01', False, 40]]}, f)
        out = os.path.join(self.dir, 'out.js')
        self.assertEqual(fh.main(['--data-js', self.data_js, '--fill', fill, '--out', out]), 0)
        rec = self.read(out)
        self.assertEqual((rec['ws'], rec['vg']), (70, 'C'))
        self.assertEqual(self.read()['vg'], 'B')           # --out leaves the input alone

    def test_live_mode_asks_only_the_runs_short_records(self):
        records = os.path.join(self.dir, 'records.json.gz')
        dp.write_records_json([insp('2026-11-10', 85)], records)
        self.assertEqual(fh.run_ids(records), {RID})

    def test_fails_open(self):
        before = self.text()
        missing = os.path.join(self.dir, 'missing.json.gz')
        self.assertEqual(fh.main(['--data-js', self.data_js, '--fill', missing]), 0)
        self.assertEqual(self.text(), before)
        with self.assertRaises(OSError):
            fh.main(['--data-js', self.data_js, '--fill', missing, '--strict'])
        # no Cloudflare credentials: a warning, data.js as it was
        env = {k: os.environ.pop(k) for k in ('CLOUDFLARE_API_TOKEN', 'CLOUDFLARE_ACCOUNT_ID') if k in os.environ}
        self.addCleanup(os.environ.update, env)
        self.assertEqual(fh.main(['--data-js', self.data_js]), 0)
        self.assertEqual(self.text(), before)


if __name__ == '__main__':
    unittest.main()
