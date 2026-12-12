"""Midland TX: the Health Department's Inspect2Go public portal, a list of
every retail food record, each record's visits and one report PDF per visit
(Brazos's Texas 47-item form on page 1, the inspector's words by item number
on page 2, comments on page 3). Report fixtures
(tests/fixtures/midland/report_<id>.json.gz) are the PDF reader's rows of
real reports captured 2026-12-12 (_oc_pdf_text_rows, keep_spaces=True), with
every person's name, e-mail address and phone number on them replaced by
X's glyph for glyph (owner, person in charge, inspector)."""
import gzip
import json
import os
import re
import sys
import unittest
from unittest import mock

sys.path.insert(0, os.path.join(os.path.dirname(__file__), '..'))

import dinescores_pipeline as dp  # noqa: E402
import jev_reader  # noqa: E402

ROOT = os.path.join(os.path.dirname(__file__), '..')
FIX = os.path.join(os.path.dirname(__file__), 'fixtures', 'midland')


def _pages(rid):
    with gzip.open(os.path.join(FIX, f'report_{rid}.json.gz'), 'rt', encoding='utf-8') as f:
        return json.load(f)


EST = {
    2006: {'id': 119, 'facilityname': 'EL BANQUETE RESTAURANT', 'address': '1802, RANKIN, HWY',
           'city': 'MIDLAND', 'zip': '79701', 'code': 'RF', 'encryptedId': 'r119'},
    517: {'id': 385, 'facilityname': 'LA FLORIDA MEXICAN RESTAURANT #2', 'address': '210, W, LONGVIEW, AVE, STE J2',
          'city': 'MIDLAND', 'zip': '79701', 'code': 'RF', 'encryptedId': 'r385'},
    1733: {'id': 632, 'facilityname': 'KENT KWIK #316', 'address': '4400, W, ILLINOIS, AVE',
           'city': 'MIDLAND ', 'zip': '79703', 'code': 'RF', 'encryptedId': 'r632'},
    1747: {'id': 764, 'facilityname': 'KENT KWIK #319', 'address': '3300, N, MIDLAND, DR',
           'city': 'MIDLAND', 'zip': '79707-1234', 'code': 'RF', 'encryptedId': 'r764'},
}
VISIT = {2006: ('2026-09-30', 73), 517: ('2026-07-14', 91), 1733: ('2026-08-18', 100), 1747: ('2026-08-19', 98)}


def _insp(rid, day=None, score=None):
    d, s = VISIT[rid]
    return {'id': rid, 'inspectionDate': (day or d) + 'T00:00:00', 'purposeId': 3, 'purpose': 'Routine',
            'score': s if score is None else score, 'encryptedId': f'i{rid}', 'recordEncryptedId': EST[rid]['encryptedId']}


def _record(rid, **kw):
    return dp._mdl_record(EST[rid], _insp(rid, **kw), _pages(rid), 'https://example.test/r')


class ReportTest(unittest.TestCase):

    def test_cited_items_carry_the_inspectors_words(self):
        rec, why = _record(2006)
        self.assertEqual(why, '')
        self.assertEqual((rec['name'], rec['address'], rec['city'], rec['state'], rec['zip']),
                         ('El Banquete Restaurant', '1802 Rankin Hwy', 'Midland', 'TX', '79701'))
        self.assertEqual((rec['risk_score'], rec['original_score'], rec['source'], rec['source_id']),
                         (73, 73, dp.MDL_SOURCE, 'midland_2006'))
        lines = [(v[1], v[2]) for v in rec['violations']]
        self.assertEqual(lines[0], ('priority', '7: Ice scoop on top of ice maker'))
        self.assertIn(('priority_foundation', '29: Need thermometers in all refrigerators and freezers'), lines)
        self.assertIn(('core', '39: Bowl in flour'), lines)
        # item 47 is marked IN: the words under it are the inspector's note
        self.assertEqual(lines[-1], ('note', '47: I will be back two weeks to see that all violations are corrected'))
        self.assertEqual((rec['priority_violations'], rec['priority_foundation_violations'],
                          rec['core_violations'], rec['total_violations']), (6, 3, 3, 12))
        self.assertEqual(dp.calculate_vetted_grade(rec['risk_score'], dp.build_violation_text(rec['violations'])), 'C')

    def test_corrected_on_site_and_words_under_an_item_not_cited(self):
        rec, why = _record(517)
        lines = [(v[1], v[2]) for v in rec['violations']]
        self.assertEqual(lines, [
            ('priority', '2: Proper cold holding temperature'),          # cited with no words: the title
            ('priority_foundation', '28: Food items inside the insignia freezer were not dated and labeled. '
                                    'Corrected on site.'),
            ('priority_foundation', '29: No thermometer inside the insignia freezer'),   # zero-width spaces gone
            ('core', '37: Scoop inside container of sugar with the handle inside the sugar.'),
            ('core', '46: Toilet door needs self closing device'),
            ('note', '1: Sliced tomatoes inside cold hold tempting at 52'),
        ])
        self.assertEqual(rec['address'], '210 W Longview Ave Ste J2')

    def test_comments_ship_as_notes(self):
        rec, why = _record(1747)
        self.assertEqual(rec['zip'], '79707')
        self.assertEqual([(v[1], v[2]) for v in rec['violations']], [
            ('priority_foundation', '29: Thermometers inside kitchen area needs replacing and some reach in freezers '
                                    '& coolers in grocery area needs thermometer inside equipment.'),
            ('note', '10: Microwave needs cleaning.'),
            ('note', 'Sanitizer tested at 400 ppm.'),
            ('note', 'Egg surpasssed use by date on 8/15/26 & unlabeled shredded cheese.'),
            ('note', 'Please put in work order for open air reach in cooler for sandwiches, yogurt, burritos etc. '
                     'food product is temping between 43-48 degrees. Should be 40 or lower.'),
        ])

    def test_a_clean_visit(self):
        rec, why = _record(1733)
        self.assertEqual((rec['risk_score'], rec['total_violations']), (100, 0))
        self.assertEqual([v[1] for v in rec['violations']], ['note'])

    def test_nothing_after_the_signatures_is_read(self):
        # the person in charge, the inspector and the business e-mail sit
        # under each section; page 4's photo grid lists item numbers alone
        for rid in VISIT:
            rec, _why = _record(rid)
            text = ' '.join(v[2] for v in rec['violations'])
            self.assertNotIn('XXX', text)
            self.assertNotIn('Received', text)

    def test_listed_date_and_score_must_be_the_reports(self):
        rec, why = _record(517, day='2026-07-15')
        self.assertIsNone(rec)
        self.assertIn('report dated 2026-07-14', why)
        rec, why = _record(517, score=92)
        self.assertIsNone(rec)
        self.assertIn('report scores 91', why)

    def test_points_must_be_the_score(self):
        pages = _pages(517)
        rep, _why = dp._brz_report(None, pages=pages)
        rep['score'] = 93
        with mock.patch.object(dp, '_brz_report', lambda pdf, pages=None: (rep, '')):
            rec, why = dp._mdl_record(EST[517], _insp(517, score=93), pages, 'u')
        self.assertIsNone(rec)
        self.assertIn('items 9 points', why)

    def test_observations_must_close(self):
        pages = _pages(517)
        sig = next(dp._mdl_rows([r])[0][0] for r in pages[1] if dp._mdl_rows([r])[0][1].startswith('Received'))
        cut = [pages[0], [r for r in pages[1] if dp._mdl_rows([r])[0][0] > sig]]     # the report ends early
        rec, why = dp._mdl_record(EST[517], _insp(517), cut, 'u')
        self.assertEqual((rec, why), (None, 'observations section not read'))

    def test_a_row_under_no_item_number_is_unread(self):
        pages = _pages(517)
        bad = [list(pages[0]), list(pages[1])] + pages[2:]
        rows = bad[1]
        i = next(i for i, r in enumerate(rows) if dp._mdl_rows([r])[0][2] == '1')
        rows[i] = [[g[0], g[1], g[2], 'Z' if g[1] < dp.MDL_WORDS_X and g[3].strip() else g[3]] for g in rows[i]]
        rec, why = dp._mdl_record(EST[517], _insp(517), bad, 'u')
        self.assertIsNone(rec)
        self.assertIn('not read', why)

    def test_not_a_pdf(self):
        self.assertEqual(dp._mdl_record(EST[517], _insp(517), [], 'u'), (None, 'not a PDF'))

    def test_clean_takes_out_contacts_and_names(self):
        self.assertEqual(dp._mdl_clean('Send certificate to someone@example.com or call (432) 555-0100.'),
                         'Send certificate to or call .')


class ShipsTest(unittest.TestCase):

    def ships(self, name, city='MIDLAND'):
        return dp._mdl_ships({'facilityname': name, 'city': city})

    def test_restaurants_ship(self):
        for name in ('EL BANQUETE RESTAURANT', 'KENT KWIK #316', 'Carver Cultural Center School',
                     'Southeast Senior Center', 'Costco Wholesale #1756/Deli'):
            self.assertTrue(self.ships(name), name)

    def test_left_out(self):
        for name in ('Grace Presbyterian Church', 'BNB Liquor', 'Dollar General Store #20906',
                     "Viri's Cakes and Catering", 'The Salvation Army', 'Holiday Inn Express - Breakfast',
                     'Advance Auto Parts #1234'):
            self.assertFalse(self.ships(name), name)

    def test_only_midland(self):
        self.assertFalse(self.ships('QUICK TRACK', city='ODESSA'))
        self.assertTrue(self.ships('QUICK TRACK', city=' Midland '))

    def test_counter_shares_the_store(self):
        self.assertEqual(dp._mdl_name({'facilityname': 'COSTCO WHOLESALE #1756/DELI'}), 'Costco Wholesale #1756')


class FetchTest(unittest.TestCase):

    def setUp(self):
        self.calls = []
        self.records = [dict(EST[rid]) for rid in (2006, 517, 1747)] + [
            {'id': 50, 'facilityname': 'GRACE PRESBYTERIAN CHURCH', 'address': '2801, N, GARFIELD, ST',
             'city': 'MIDLAND', 'zip': '79705', 'code': 'RF', 'encryptedId': 'r50'},
            {'id': 9, 'facilityname': 'QUICK TRACK', 'address': '1, MAIN, ST', 'city': 'ODESSA',
             'zip': '79761', 'code': 'RF', 'encryptedId': 'r9'},
        ]
        self.visits = {
            'r119': [_insp(2006), {'id': 3001, 'inspectionDate': '2026-10-14T00:00:00', 'purposeId': 1,
                                   'purpose': 'Compliance', 'score': 96, 'encryptedId': 'i3001'}],
            'r385': [_insp(517), dict(_insp(517), id=40, inspectionDate='2025-03-01T00:00:00', encryptedId='i40')],
            'r764': [_insp(1747)],
        }
        self.reports = {'i2006': 2006, 'i517': 517}      # i1747 does not download

    def tearDown(self):
        dp._GROUP_STATUS.pop(dp.MDL_GROUP, None)
        dp._GROUP_NOTES.pop(dp.MDL_GROUP, None)
        dp._FRESHNESS_HOLDS.pop(dp.MDL_SOURCE, None)

    def _call(self, session, path, pdf=False, params=None, tries=3):
        self.calls.append(path)
        if path == '/GetAllPublicFacilities':
            self.assertEqual(params['ApplicationType'], 'RF')
            return {'data': self.records}
        m = re.search(r'GetAllPublicInspections\?id=(\w+)', path)
        if m:
            return {'data': self.visits.get(m.group(1), [])}
        m = re.search(r'GetInspectionPdf\?id=(\w+)&iId=(\w+)', path)
        rid = self.reports.get(m.group(2))
        return f'PDF{rid}'.encode() if rid else None

    def _fetch(self, since):
        def rows(pdf, keep_spaces=False):
            self.assertTrue(keep_spaces)
            return _pages(int(pdf[3:]))
        with mock.patch.object(dp, '_mdl_call', self._call), \
                mock.patch.object(dp, '_oc_pdf_text_rows', rows), \
                mock.patch.object(dp, 'MDL_MIN_RECORDS', 1), \
                mock.patch.object(dp, 'MDL_REREAD_DAYS', 0), \
                mock.patch.object(dp, '_past_deadline', lambda: False), \
                mock.patch.dict(os.environ, {'BACKFILL_UNTIL_DATE': ''}):
            return dp.fetch_midland(since_date=since)

    def test_reads_routine_visits_in_the_window(self):
        recs = self._fetch('2026-01-01')
        self.assertEqual(sorted((r['name'], r['inspection_date']) for r in recs), [
            ('El Banquete Restaurant', '2026-09-30'), ('La Florida Mexican Restaurant #2', '2026-07-14')])
        joined = ' '.join(self.calls)
        self.assertNotIn('i3001', joined)        # a compliance visit is never opened
        self.assertNotIn('i40', joined)          # before the window
        self.assertNotIn('r50', joined)          # the church and the Odessa store are left out
        self.assertNotIn('r9', joined)
        self.assertIn('GetInspectionPdf?id=r385&iId=i517', joined)
        holds = dp._FRESHNESS_HOLDS.get(dp.MDL_SOURCE, {})
        self.assertEqual([k.split('|')[1] for k in holds], ['insp:1747'])     # did not download
        self.assertNotIn(dp.MDL_GROUP, dp._GROUP_STATUS)

    def test_short_record_list_raises(self):
        with mock.patch.object(dp, '_mdl_call', lambda *a, **k: {'data': self.records}), \
                mock.patch.object(dp, '_past_deadline', lambda: False):
            with self.assertRaises(RuntimeError):
                dp.fetch_midland(since_date='2026-01-01')

    def test_unread_visit_list_holds_and_goes_red(self):
        self.visits.pop('r764')
        call = self._call

        def missing(session, path, pdf=False, params=None, tries=3):
            return None if 'r764' in path and 'Inspections' in path else call(session, path, pdf, params, tries)
        self._call = missing
        self._fetch('2026-06-01')
        self.assertEqual(dp._GROUP_STATUS[dp.MDL_GROUP][0], 'error')
        self.assertTrue(any(k.endswith('list:764') for k in dp._FRESHNESS_HOLDS[dp.MDL_SOURCE]))


class WiringTest(unittest.TestCase):

    def test_sunday_refresh_reads_it(self):
        with open(os.path.join(ROOT, '.github', 'workflows', 'refresh-data.yml')) as f:
            text = f.read()
        self.assertIn('midland', re.search(r'SUNDAY="([^"]*)"', text).group(1).split())

    def test_department_score_is_never_rescored(self):
        self.assertIn(dp.MDL_SOURCE, jev_reader.SOURCE_TIER_SOURCES)

    def test_slug(self):
        with open(os.path.join(ROOT, 'dinescores_pipeline.py')) as f:
            self.assertIn("(('midland',), MDL_GROUP, fetch_midland)", f.read())


if __name__ == '__main__':
    unittest.main()
