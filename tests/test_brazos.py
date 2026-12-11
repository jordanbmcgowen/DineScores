"""Brazos County TX (Bryan, College Station): the district's Inspect2Go
portal, a permit list, each permit's inspections and one report PDF per
inspection (page 1 of the Texas 47-item form, every glyph drawn on its
own). Fixtures (tests/fixtures/brazos) are real reports captured
2026-12-11 with their embedded fonts and images emptied and the names in
the signature block (person in charge, inspectors) blanked."""
import os
import re
import sys
import unittest
from unittest import mock

sys.path.insert(0, os.path.join(os.path.dirname(__file__), '..'))

import dinescores_pipeline as dp  # noqa: E402
import jev_reader  # noqa: E402

ROOT = os.path.join(os.path.dirname(__file__), '..')
FIX = os.path.join(os.path.dirname(__file__), 'fixtures', 'brazos')


def _pdf(name):
    with open(os.path.join(FIX, name), 'rb') as f:
        return f.read()


def _record(name, est=None, listed=None):
    rep, why = dp._brz_report(_pdf(name))
    if rep is None:
        return None, why, None
    insp = {'id': 7, 'inspectionDate': (listed or rep['date']) + 'T00:00:00'}
    rec, why = dp._brz_record(est or {'name': rep['name'], 'address': ''}, insp, rep, 'https://example.test/r')
    return rec, why, rep


class ReportTest(unittest.TestCase):

    def test_routine_report_with_corrections(self):
        rec, why, rep = _record('mamaka.pdf')
        self.assertEqual(why, '')
        self.assertEqual((rep['date'], rep['permit'], rep['purpose'], rep['score']),
                         ('2026-02-17', 'RF-001056', 'Routine', 97))
        self.assertEqual((rec['name'], rec['address'], rec['city'], rec['zip']),
                         ('Mamaka Bowls', '505 University Dr East', 'College Station', '77845'))
        self.assertEqual((rec['risk_score'], rec['original_score'], rec['state']), (97, 97, 'TX'))
        self.assertEqual([(v[1], v[2]) for v in rec['violations']], [
            ('priority_foundation', '31: Handwashing facilities adequate, accessible and supplied. '
                                    'Corrected on site.'),
            ('core', '35: Personal cleanliness; eating, drinking or tobacco use. Corrected on site.')])
        self.assertEqual(rec['source'], dp.BRZ_SOURCE)
        self.assertEqual(rec['source_id'], 'brazos_7')

    def test_every_item_carries_one_status(self):
        rep, why = dp._brz_report(_pdf('p35_2026-10-02.pdf'))
        self.assertEqual(sorted(rep['items']), list(range(1, 48)))
        out = {n for n, mk in rep['items'].items() if mk['status'] == ['out']}
        self.assertEqual(out, {37, 47})
        self.assertEqual(sum(rep['items'][n]['points'] for n in out), 100 - rep['score'])

    def test_long_name_runs_into_the_address_label(self):
        # 'ROSENTHAL MEAT SCIENCEPhysical Address: OLSEN BLVD, TX, COLLEGE'
        rec, why, rep = _record('p1_2026-11-24.pdf')
        self.assertEqual(rep['name'], 'ROSENTHAL MEAT SCIENCE TECHNOLOGY')
        self.assertEqual(rep['address'], 'OLSEN BLVD, TX, COLLEGE STATION, 77843')
        self.assertEqual((rec['address'], rec['city'], rec['zip'], rec['risk_score'], rec['violations']),
                         ('Olsen Blvd', 'College Station', '77843', 100, []))

    def test_compliance_visit_is_not_shipped(self):
        rec, why, rep = _record('dunkin_compliance.pdf')
        self.assertEqual((rec, rep['score'], why), (None, 'NS', 'purpose Compliance'))

    def test_a_grid_nobody_filled_in_is_unread(self):
        rec, why, rep = _record('p26_2026-11-13.pdf')
        self.assertTrue(rep['blank'])
        self.assertEqual((rec, why), (None, 'blank grid'))

    def test_points_must_be_the_score(self):
        rep, _why = dp._brz_report(_pdf('mamaka.pdf'))
        rep['score'] = 99
        rec, why = dp._brz_record({'name': 'X'}, {'id': 1, 'inspectionDate': rep['date']}, rep, 'u')
        self.assertIsNone(rec)
        self.assertIn('items 3 points', why)

    def test_listed_date_must_be_the_report_date(self):
        rec, why, _rep = _record('mamaka.pdf', listed='2026-02-18')
        self.assertIsNone(rec)
        self.assertIn('report dated 2026-02-17', why)

    def test_form_weights(self):
        self.assertEqual([dp._brz_weight(n) for n in (1, 20, 21, 33, 34, 47)], [3, 3, 2, 2, 1, 1])

    def test_not_a_pdf(self):
        self.assertEqual(dp._brz_report(b'<html>error</html>'), (None, 'not a PDF'))


class _Session:
    pass


class FetchTest(unittest.TestCase):

    PERMITS = [
        {'id': 1056, 'name': 'MAMAKA BOWLS', 'address': '505 UNIVERSITY DR EAST', 'encryptedId': 'e1056'},
        {'id': 37, 'name': 'REED ARENA ZONE 3', 'address': '730 OLSEN BLVD', 'encryptedId': 'e37'},
        {'id': 1, 'name': 'ROSENTHAL MEAT SCIENCE TECHNOLOGY', 'address': 'OLSEN BLVD', 'encryptedId': 'e1'},
        {'id': 26, 'name': "SBISA COPPERHEAD JACK'S", 'address': '233 HOUSTON STREET', 'encryptedId': 'e26'},
    ]
    INSPECTIONS = {
        'e1056': [{'id': 11, 'inspectionDate': '2026-02-17T00:00:00', 'purpose': 'Routine', 'encryptedId': 'i11'},
                  {'id': 12, 'inspectionDate': '2026-02-20T00:00:00', 'purpose': 'Compliance', 'encryptedId': 'i12'},
                  {'id': 13, 'inspectionDate': '2024-11-01T00:00:00', 'purpose': 'Routine', 'encryptedId': 'i13'}],
        'e1': [{'id': 21, 'inspectionDate': '2026-11-24T00:00:00', 'purpose': 'Routine', 'encryptedId': 'i21'},
               {'id': 22, 'inspectionDate': '2026-03-01T00:00:00', 'purpose': 'Routine', 'encryptedId': 'i22'}],
        'e26': [{'id': 31, 'inspectionDate': '2026-11-13T00:00:00', 'purpose': 'Routine', 'encryptedId': 'i31'}],
    }
    PDFS = {'i11': 'mamaka.pdf', 'i21': 'p1_2026-11-24.pdf', 'i31': 'p26_2026-11-13.pdf'}

    def setUp(self):
        self.calls = []

    def tearDown(self):
        dp._GROUP_STATUS.pop(dp.BRZ_GROUP, None)
        dp._GROUP_NOTES.pop(dp.BRZ_GROUP, None)
        dp._FRESHNESS_HOLDS.pop(dp.BRZ_SOURCE, None)

    def _call(self, session, method, path, data=None, pdf=False, tries=3):
        self.calls.append(path)
        if method == 'POST':
            self.assertEqual(data['estType'], 'RF')
            return {'data': self.PERMITS}
        m = re.search(r'GetAllInspections\?id=(\w+)', path)
        if m:
            return {'data': self.INSPECTIONS.get(m.group(1), [])}
        m = re.search(r'DownloadInspectionCheckListPdf\?id=(\w+)', path)
        name = self.PDFS.get(m.group(1))
        return _pdf(name) if name else None

    def _fetch(self, since):
        with mock.patch.object(dp, '_brz_call', self._call), \
                mock.patch.object(dp, 'BRZ_MIN_PERMITS', 1), \
                mock.patch.object(dp, 'BRZ_REREAD_DAYS', 0), \
                mock.patch.object(dp, '_past_deadline', lambda: False), \
                mock.patch.dict(os.environ, {'BACKFILL_UNTIL_DATE': ''}):
            return dp.fetch_brazos(since_date=since)

    def test_reads_routine_visits_in_the_window(self):
        recs = self._fetch('2026-01-01')
        self.assertEqual(sorted((r['name'], r['inspection_date']) for r in recs), [
            ('Mamaka Bowls', '2026-02-17'), ('Rosenthal Meat Science Technology', '2026-11-24')])
        asked = [c for c in self.calls if 'Download' in c]
        self.assertNotIn('i12', ' '.join(asked))       # a compliance visit is never opened
        self.assertNotIn('i13', ' '.join(asked))       # before the window
        self.assertFalse(any('e37' in c for c in self.calls))   # the arena's stand is left out
        # i22 did not download: held; the blank grid (i31) is logged, not held
        holds = dp._FRESHNESS_HOLDS.get(dp.BRZ_SOURCE, {})
        self.assertEqual([k.split('|')[1] for k in holds], ['insp:22'])
        self.assertNotIn(dp.BRZ_GROUP, dp._GROUP_STATUS)

    def test_short_permit_list_raises(self):
        with mock.patch.object(dp, '_brz_call', lambda *a, **k: {'data': self.PERMITS}), \
                mock.patch.object(dp, '_past_deadline', lambda: False):
            with self.assertRaises(RuntimeError):
                dp.fetch_brazos(since_date='2026-01-01')

    def test_unread_inspection_list_holds_and_goes_red(self):
        def call(session, method, path, data=None, pdf=False, tries=3):
            if 'GetAllInspections' in path and 'e26' in path:
                return None
            return self._call(session, method, path, data, pdf, tries)
        with mock.patch.object(dp, '_brz_call', call), \
                mock.patch.object(dp, 'BRZ_MIN_PERMITS', 1), \
                mock.patch.object(dp, 'BRZ_REREAD_DAYS', 0), \
                mock.patch.object(dp, '_past_deadline', lambda: False):
            dp.fetch_brazos(since_date='2026-06-01')
        self.assertEqual(dp._GROUP_STATUS[dp.BRZ_GROUP][0], 'error')
        self.assertTrue(any(k.endswith('list:26') for k in dp._FRESHNESS_HOLDS[dp.BRZ_SOURCE]))


class WiringTest(unittest.TestCase):

    def test_sunday_refresh_reads_it(self):
        with open(os.path.join(ROOT, '.github', 'workflows', 'refresh-data.yml')) as f:
            text = f.read()
        self.assertIn('brazos', re.search(r'SUNDAY="([^"]*)"', text).group(1).split())

    def test_district_score_is_never_rescored(self):
        self.assertIn(dp.BRZ_SOURCE, jev_reader.SOURCE_TIER_SOURCES)

    def test_slugs(self):
        with open(os.path.join(ROOT, 'dinescores_pipeline.py')) as f:
            self.assertIn("(('brazos', 'bryan', 'collegestation'), BRZ_GROUP, fetch_brazos)", f.read())


if __name__ == '__main__':
    unittest.main()
