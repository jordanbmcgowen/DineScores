"""scripts/unscored_null_cleanup.py: unscored portal visits and Fort Worth's
child care sanitation and lodging forms leave the stored history (no network)."""
import json
import os
import sys
import unittest

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, os.path.dirname(HERE))
sys.path.insert(0, os.path.join(os.path.dirname(HERE), 'scripts'))

import dinescores_pipeline as dp  # noqa: E402
import unscored_null_cleanup as uc  # noqa: E402

FW = 'Fort Worth Health Dept'
PLANO = 'Plano Health Dept'
NOT_SCORED = f"{dp.MHD_METRO_JURISDICTIONS['ccbh']['display_name']} Health Dept"   # 'none' scale


def insp(iid, date, rs, os_, itype, lines=()):
    return {'id': iid, 'inspection_date': date, 'risk_score': rs, 'original_score': os_,
            'inspection_type': itype, 'results': '', 'violations': json.dumps([list(v) for v in lines]),
            'source_id': iid}


def row(rid, source, inspections, ws, vg, name=None):
    newest = max(inspections, key=lambda i: i['inspection_date'])
    return {'id': rid, 'name': name or rid, 'city': 'Plano', 'state': 'TX', 'metro': 'DFW', 'source': source,
            'inspection_date': newest['inspection_date'], 'original_score': newest['original_score'],
            'risk_score': newest['risk_score'], 'weighted_score': ws, 'vetted_grade': vg, 'infractions': None,
            'summaries': None, 'inspection_count': len(inspections), 'updated_at': '2026-12-01T00:00:00+00:00',
            'inspections': inspections}


LINE = ('food_temp', 'priority', '22: Observed cut tomatoes holding at 50F in the prep cooler.')


def rows():
    return [
        # A motel: every stored inspection is the lodging form.
        row('motel', FW, [insp('m1', '2026-11-04', 97, None, 'Hotels/Motels (Limited Service)',
                               [('general', 'core', '2: Unsanitary bed linens observed in room 12.')]),
                          insp('m2', '2025-11-01', 70, None, 'Hotels/Motels (Limited Service)')], 87, 'B'),
        # A day care: its facility form goes, its kitchen form stays and the row is rebuilt.
        row('daycare', FW, [insp('d1', '2026-11-10', 63, None, 'Child Care Facility',
                                 [('general', 'core', '3: Floors are not free of cracks.')] * 3),
                            insp('d2', '2026-04-20', 97, 3, 'Child Care Kitchen'),
                            insp('d3', '2025-10-07', 92, 8, 'Child Care Kitchen')], 72, 'C'),
        # Plano: two placeholders (never-read unscored visits) dragged a clean place to a C.
        row('cafe', PLANO, [insp('c1', '2026-06-04', 70, None, 'Retail Food Establishment 2025'),
                            insp('c2', '2026-03-25', 96, 96, 'Retail Food Establishment 2025'),
                            insp('c3', '2025-12-04', 70, None, 'Retail Food Establishment (OLD)')], 79, 'C'),
        # Plano: an unscored visit with a cited line was graded from it and stays; a counted
        # reopening ('Reopening', no score, no line) stays too.
        row('grill', PLANO, [insp('g1', '2026-09-01', 95, None, 'Retail Food Establishment 2025', [LINE]),
                             insp('g2_reopen', '2026-08-01', 70, None, 'Reopening'),
                             insp('g3', '2026-07-25', 55, 55, 'Retail Food Establishment 2025')], 81, 'C'),
        # Plano: nothing but an unscored visit with nothing listed (a made-up 100).
        row('ghost', PLANO, [insp('x1', '2026-10-01', 100, None, 'Retail Food Establishment 2025')], 100, 'A'),
        # An event booth: the event-vendor cleanup's, not this one's.
        row('booth', PLANO, [insp('b1', '2026-05-01', 70, None, 'Retail Food Establishment 2025')], 70, 'C',
            name='Kona Ice (Temp)'),
        # A tenant whose form publishes no score: an empty visit there is a clean one.
        row('cle', NOT_SCORED, [insp('o1', '2026-10-01', 100, None, 'Standard')], 100, 'A'),
    ]


class PlanTests(unittest.TestCase):
    def setUp(self):
        self.p = uc.plan(rows())
        self.mixed = {m['row']['id']: m for m in self.p['mixed']}

    def test_scored_sources_are_the_trusted_scales(self):
        self.assertIn(PLANO, uc.SOURCES)
        self.assertIn(FW, uc.SOURCES)
        self.assertNotIn(NOT_SCORED, uc.SOURCES)

    def test_what_is_deleted(self):
        self.assertEqual(sorted(i['row']['id'] for i in self.p['delete']), ['ghost', 'motel'])

    def test_what_stays_untouched(self):
        touched = {i['row']['id'] for i in self.p['delete'] + self.p['mixed']}
        self.assertNotIn('booth', touched)
        self.assertNotIn('cle', touched)
        self.assertEqual(self.p['stats']['event-vendor places left to their own cleanup'], 1)

    def test_the_day_care_keeps_its_kitchen(self):
        m = self.mixed['daycare']
        self.assertEqual([i['id'] for i in m['remove']], ['d1'])
        self.assertEqual((m['rebuild']['inspection_date'], m['rebuild']['risk_score']), ('2026-04-20', 97))

    def test_placeholders_go_and_the_row_is_rebuilt(self):
        m = self.mixed['cafe']
        self.assertEqual(sorted(i['id'] for i in m['remove']), ['c1', 'c3'])
        self.assertEqual((m['rebuild']['inspection_date'], m['rebuild']['vetted_grade']), ('2026-03-25', 'A'))

    def test_graded_unscored_visits_and_reopenings_stay(self):
        self.assertNotIn('grill', self.mixed)


class SeedTests(unittest.TestCase):
    def setUp(self):
        self.rows = rows()
        self.p = uc.plan(self.rows)
        self.statements = uc.seed_statements(self.p, '2026-12-25T09:00:00+00:00')

    def _db(self, tmp):
        return uc.build_sqlite(self.rows, os.path.join(tmp, 'x.sqlite'))

    def test_the_seed_on_a_copy(self):
        import tempfile
        with tempfile.TemporaryDirectory() as tmp:
            db = self._db(tmp)
            db.execute("INSERT INTO recent_lows VALUES ('d1', 'daycare', 'Fort Worth', 'TX', '2026-11-10', 'x')")
            for s in self.statements:
                db.execute(s)
            rest = {r[0]: r[1:] for r in db.execute(
                'SELECT id, inspection_date, risk_score, weighted_score, vetted_grade, inspection_count '
                'FROM restaurants')}
            self.assertNotIn('motel', rest)
            self.assertNotIn('ghost', rest)
            self.assertEqual(rest['cafe'][:2], ('2026-03-25', 96))
            self.assertEqual(rest['cafe'][3], 'A')
            self.assertEqual(rest['cafe'][4], 1)
            self.assertEqual(rest['daycare'][0], '2026-04-20')
            self.assertEqual(rest['daycare'][3], 'A')
            self.assertEqual(rest['booth'][3], 'C', 'left to the event-vendor cleanup')
            self.assertEqual(rest['cle'][3], 'A')
            left = {r[0] for r in db.execute('SELECT id FROM inspections')}
            for gone in ('m1', 'm2', 'd1', 'c1', 'c3', 'x1'):
                self.assertNotIn(gone, left)
            for kept in ('d2', 'd3', 'c2', 'g1', 'g2_reopen', 'g3', 'b1', 'o1'):
                self.assertIn(kept, left)
            self.assertEqual(list(db.execute('SELECT COUNT(*) FROM recent_lows')), [(0,)])
            changes = db.total_changes
            for s in self.statements:
                db.execute(s)
            self.assertEqual(db.total_changes - changes, 0, 'a second load changes nothing')

    def test_a_place_with_a_new_visit_is_not_deleted(self):
        import tempfile
        with tempfile.TemporaryDirectory() as tmp:
            db = self._db(tmp)
            db.execute("INSERT INTO inspections VALUES ('x2', 'ghost', '2026-12-20', 91, 91, "
                       "'Retail Food Establishment 2025', '', '[]', 'x2', NULL)")
            for s in self.statements:
                db.execute(s)
            self.assertEqual(list(db.execute("SELECT COUNT(*) FROM restaurants WHERE id = 'ghost'")), [(1,)])
            self.assertEqual({r[0] for r in db.execute("SELECT id FROM inspections WHERE restaurant_id = 'ghost'")},
                             {'x1', 'x2'})

    def test_statements_fit_d1(self):
        for s in self.statements:
            self.assertLess(len(s.encode('utf-8')), 100_000)


class DataJsTests(unittest.TestCase):
    def test_records(self):
        p = uc.plan(rows())
        recs = [{'i': 'motel', 'n': 'Motel', 'h': [['2026-11-04', 97]]},
                {'i': 'cafe', 'n': 'Cafe', 'd': '2026-06-04', 'rs': 70,
                 'h': [['2026-06-04', 70], ['2026-03-25', 96], ['2025-12-04', 70]], 'ic': 3},
                {'i': 'other', 'n': 'Other', 'h': [['2026-01-01', 90]]}]
        out, stats = uc.clean_data_js(recs, p)
        by_id = {r['i']: r for r in out}
        self.assertNotIn('motel', by_id)
        self.assertEqual(by_id['cafe']['h'], [['2026-03-25', 96]])
        self.assertEqual((by_id['cafe']['d'], by_id['cafe']['rs'], by_id['cafe']['ic']), ('2026-03-25', 96, 1))
        self.assertEqual(by_id['other']['h'], [['2026-01-01', 90]])
        self.assertEqual(stats['records removed'], 1)


if __name__ == '__main__':
    unittest.main()
