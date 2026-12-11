"""Sugar Land TX: the city's quarterly Food Inspection Scores tables, one PDF
a quarter with a row per inspection (name, address, date, purpose, the
city's 0-100 score, the cited sections). Fixtures (tests/fixtures/sugarland)
are the city's own files captured 2026-12-11, cut to their first pages:
Jul-Sep 2026 (a text table) and Apr-Jun 2026 (a Bluebeam file whose fonts
the stdlib reader cannot map)."""
import os
import re
import sys
import unittest
from unittest import mock

sys.path.insert(0, os.path.join(os.path.dirname(__file__), '..'))

import dinescores_pipeline as dp  # noqa: E402
import jev_reader  # noqa: E402

ROOT = os.path.join(os.path.dirname(__file__), '..')
FIX = os.path.join(os.path.dirname(__file__), 'fixtures', 'sugarland')
Q3 = ('2026-07-01', '2026-09-30')


def _pdf(name):
    with open(os.path.join(FIX, name), 'rb') as f:
        return f.read()


def _records(name='scores_2026q3.pdf', quarter=Q3):
    rows, bands = dp._sl_table(_pdf(name))
    out = {}
    for row in rows:
        rec, why = dp._sl_record(row, quarter, 'https://example.test/q3')
        out[row['name']] = rec or why
    return rows, bands, out


def _row(**kw):
    row = {'name': 'TEST GRILL', 'addr': '100 MAIN ST SUGAR LAND, TX 77478',
           'date': '8/1/2026', 'purp': 'Routine', 'score': '96', 'viol': ''}
    row.update(kw)
    return row


class QuarterTest(unittest.TestCase):

    def test_link_labels(self):
        self.assertEqual(dp._sl_quarter('JUL 2026 - SEP 2026'), ('2026-07-01', '2026-09-30'))
        self.assertEqual(dp._sl_quarter('OCT 2025 &ndash; DEC 2025'), ('2025-10-01', '2025-12-31'))
        self.assertEqual(dp._sl_quarter('JAN 2025 - MAR 2025'), ('2025-01-01', '2025-03-31'))
        self.assertIsNone(dp._sl_quarter('Food Inspection Scores'))


class TableTest(unittest.TestCase):

    def test_every_row_of_the_text_table_reads(self):
        rows, bands, recs = _records()
        self.assertEqual((len(rows), bands), (27, 27))
        self.assertTrue(all(isinstance(r, dict) for r in recs.values()), recs)

    def test_a_row(self):
        rec = _records()[2]['BAR LOUIE']
        self.assertEqual((rec['name'], rec['address'], rec['city'], rec['state'], rec['zip']),
                         ('Bar Louie', '16089 City Walk', 'Sugar Land', 'TX', '77479'))
        self.assertEqual((rec['inspection_date'], rec['inspection_type']), ('2026-08-19', 'Routine'))
        # the city's score ships as it is
        self.assertEqual((rec['original_score'], rec['risk_score']), (85, 85))
        self.assertEqual(rec['total_violations'], 16)
        texts = [v[2] for v in rec['violations']]
        self.assertIn('5-205.11 (A-C) Handsinks-Accessible & Only Use', texts)
        # 6-501.111 and 6-501.112 both ship as the registered pest title, once
        self.assertEqual(texts.count(dp.UP_ITEM_TITLES[34]), 1)
        self.assertIn(dp.UP_ITEM_TITLES[34], jev_reader.CITED_PEST_ITEM_TITLES)
        self.assertFalse(dp._text_forces_f(dp.build_violation_text(rec['violations'])))
        self.assertTrue(rec['source_id'].startswith('sugarland_'))
        self.assertEqual(rec['source'], dp.SL_SOURCE)

    def test_pest_control_product_citation_is_not_a_finding_of_pests(self):
        rec = _records()[2]['BONSAI HIBACHI & SUSHI']
        texts = [v[2] for v in rec['violations']]
        self.assertIn('Food Code 7-206.13', texts)
        self.assertFalse(dp._text_forces_f(dp.build_violation_text(rec['violations'])))

    def test_a_clean_visit(self):
        rec = _records()[2]['BARTON HOUSE']
        self.assertEqual((rec['risk_score'], rec['violations']), (100, []))

    def test_scanned_or_unmapped_files_read_nothing(self):
        self.assertEqual(dp._sl_table(_pdf('scores_2026q2_bluebeam.pdf')), ([], 0))
        self.assertEqual(dp._sl_table(b'<html>not a pdf</html>'), ([], 0))


class RecordTest(unittest.TestCase):

    def rec(self, **kw):
        return dp._sl_record(_row(**kw), Q3, 'u')

    def test_purpose(self):
        self.assertTrue(self.rec(purp='Reinspection')[0])
        rec, why = self.rec(purp='Pre-Opening')
        self.assertIsNone(rec)
        self.assertTrue(why.startswith('purpose'))

    def test_unread_rows(self):
        self.assertIn('outside', self.rec(date='10/2/2026')[1])
        self.assertIn('score', self.rec(score='N/A')[1])
        self.assertIn('score', self.rec(score='105')[1])
        self.assertIn('address', self.rec(addr='100 MAIN ST')[1])

    def test_neighbouring_towns(self):
        rec, _ = self.rec(addr='4799 HWY 6 MISSOURI CITY, TX 77459')
        self.assertEqual((rec['city'], rec['zip']), ('Missouri City', '77459'))

    def test_lines(self):
        rec, _ = self.rec(viol='No Violations Observed')
        self.assertEqual(rec['violations'], [])
        rec, _ = self.rec(viol='3-501.16 (A)(2) Cold Holding; 3-501.16 (A)(2) Cold Holding; '
                               '5-402.11 Backflow Prevention, sewage; 6-501.111-Controlling Pests')
        texts = [v[2] for v in rec['violations']]
        self.assertEqual(texts, ['3-501.16 (A)(2) Cold Holding', 'Wastewater properly disposed',
                                 dp.UP_ITEM_TITLES[34]])
        self.assertEqual(rec['violations'][0][1], 'priority')
        self.assertFalse(dp._text_forces_f(dp.build_violation_text(rec['violations'])))
        # the score is the city's, whatever the lines
        self.assertEqual(rec['risk_score'], 96)

    def test_source_id_is_stable(self):
        self.assertEqual(self.rec()[0]['source_id'], self.rec()[0]['source_id'])
        self.assertNotEqual(self.rec()[0]['source_id'], self.rec(date='8/2/2026')[0]['source_id'])


class FetchTest(unittest.TestCase):

    PAGE = (
        '<a href="/DocumentCenter/View/43470/FOOD-INSPECTION-SCORES_JUL-SEP-2026" target="_blank">'
        'JUL 2026 - SEP 2026</a>'
        '<a href="/DocumentCenter/View/43311/FOOD-INSPECTION-SCORES_APR-JUN-2026" target="_blank">'
        'APR 2026 - JUN 2026</a>'
        '<a href="/DocumentCenter/View/42449/FOOD-INSPECTION-SCORES_JAN-MAR-2026" target="_blank">'
        'JAN 2026 - MAR 2026</a>')
    FILES = {'43470': 'scores_2026q3.pdf', '43311': 'scores_2026q2_bluebeam.pdf'}

    def setUp(self):
        self.asked = []

    def tearDown(self):
        dp._GROUP_STATUS.pop(dp.SL_GROUP, None)
        dp._GROUP_NOTES.pop(dp.SL_GROUP, None)
        dp._FRESHNESS_HOLDS.pop(dp.SL_SOURCE, None)

    def _get(self, session, url, binary=False):
        self.asked.append(url)
        if url == dp.SL_PAGE:
            return self.PAGE
        m = re.search(r'/View/(\d+)/', url)
        name = self.FILES.get(m.group(1))
        return _pdf(name) if name else None

    def _fetch(self, since):
        with mock.patch.object(dp, '_sl_get', self._get), \
                mock.patch.object(dp, '_past_deadline', lambda: False):
            return dp.fetch_sugar_land(since_date=since)

    def test_reads_the_quarters_in_the_window(self):
        recs = self._fetch('2026-04-01')
        self.assertEqual(len(recs), 27)
        self.assertEqual({r['city'] for r in recs}, {'Sugar Land'})
        # the Jan-Mar file ends before the window and is never asked for
        self.assertFalse(any('/42449/' in u for u in self.asked))
        # the Apr-Jun file is not a text table: a note, not a failure
        self.assertIn('2026-04 file is not a text table', dp._GROUP_NOTES[dp.SL_GROUP])
        self.assertNotIn(dp.SL_GROUP, dp._GROUP_STATUS)
        self.assertFalse(dp._FRESHNESS_HOLDS.get(dp.SL_SOURCE))

    def test_newest_quarter_is_always_read(self):
        recs = self._fetch('2026-09-15')
        self.assertTrue(recs)
        self.assertTrue(all(r['inspection_date'] >= '2026-09-15' for r in recs))
        self.assertEqual([u for u in self.asked if '/View/' in u],
                         [dp.SL_BASE + '/DocumentCenter/View/43470/FOOD-INSPECTION-SCORES_JUL-SEP-2026'])

    def test_a_file_that_does_not_download_holds(self):
        self.FILES = {'43311': 'scores_2026q2_bluebeam.pdf'}
        self._fetch('2026-04-01')
        self.assertEqual(dp._GROUP_STATUS[dp.SL_GROUP][0], 'error')
        holds = dp._FRESHNESS_HOLDS.get(dp.SL_SOURCE, {})
        self.assertEqual([k.split('|')[1] for k in holds], ['doc:43470'])

    def test_no_files_linked_raises(self):
        self.PAGE = '<p>Food Inspection Scores</p>'
        with self.assertRaises(RuntimeError):
            self._fetch('2026-04-01')


class WiringTest(unittest.TestCase):

    def test_sunday_refresh_reads_it(self):
        with open(os.path.join(ROOT, '.github', 'workflows', 'refresh-data.yml')) as f:
            text = f.read()
        self.assertIn('sugarland', re.search(r'SUNDAY="([^"]*)"', text).group(1).split())

    def test_city_score_is_never_rescored(self):
        self.assertIn(dp.SL_SOURCE, jev_reader.SOURCE_TIER_SOURCES)

    def test_slug(self):
        with open(os.path.join(ROOT, 'dinescores_pipeline.py')) as f:
            self.assertIn("(('sugarland',), SL_GROUP, fetch_sugar_land)", f.read())


if __name__ == '__main__':
    unittest.main()
