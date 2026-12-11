"""University Park TX (Dallas County's inspection reports in the town's
Laserfiche WebLink archive, one PDF per visit). Fixtures are 2026 reports
captured 2026-12-10 with their image and embedded-font streams emptied (the
text, the font maps and the layout are untouched; tests/fixtures/
university_park)."""
import os
import re
import sys
import unittest
from unittest import mock

sys.path.insert(0, os.path.join(os.path.dirname(__file__), '..'))

import dinescores_pipeline as dp  # noqa: E402
import jev_reader  # noqa: E402

ROOT = os.path.join(os.path.dirname(__file__), '..')
FIX = os.path.join(os.path.dirname(__file__), 'fixtures', 'university_park')


def _pdf(name):
    with open(os.path.join(FIX, name), 'rb') as f:
        return f.read()


def _doc(entry_id, name, created):
    return {'entryId': entry_id, 'name': name, 'type': -2, 'extension': 'pdf',
            'data': [name, 3, f'{created} 9:46:27 PM', f'{created} 9:46:27 PM']}


class UniversityParkReportTest(unittest.TestCase):

    def test_report_header_items_and_total(self):
        rep, why = dp._up_report(_pdf('report_maman.pdf'))
        self.assertEqual(why, '')
        self.assertEqual((rep['date'], rep['zip'], rep['total']), ('2026-03-25', '75225', 9))
        self.assertEqual(sorted(it['n'] for it in rep['items']), [9, 18, 27, 36])

    def test_record_scores_the_county_total_and_tiers_by_weight(self):
        rep, _ = dp._up_report(_pdf('report_maman.pdf'))
        rec = dp._up_record(rep, 331777, 'MAMAN 2026.03.25')
        self.assertEqual((rec['name'], rec['city'], rec['state'], rec['zip']),
                         ('Maman', 'University Park', 'TX', '75225'))
        self.assertEqual((rec['original_score'], rec['risk_score']), (91, 91))
        # items 9 and 18 weigh 3 (priority), 27 two, 36 one
        self.assertEqual((rec['priority_violations'], rec['priority_foundation_violations'],
                          rec['core_violations'], rec['total_violations']), (2, 1, 1, 4))
        lines = [v for v in rec['violations'] if v[0] != 'note']
        self.assertEqual([v[1] for v in lines], ['priority', 'priority', 'priority_foundation', 'core'])
        self.assertTrue(lines[0][2].startswith('9: 3-302.11(A)(1) Open food on display'))
        self.assertTrue(lines[1][2].endswith('Repeat violation.'))
        self.assertEqual((rec['source'], rec['source_id'], rec['metro']),
                         (dp.UP_SOURCE, 'universitypark_331777', 'DFW'))
        self.assertIn('DocView.aspx?id=331777', rec['source_url'])

    def test_general_comments_ship_as_notes_without_the_inspectors_email(self):
        rep, _ = dp._up_report(_pdf('report_maman.pdf'))
        rec = dp._up_record(rep, 331777)
        notes = [v for v in rec['violations'] if v[0] == 'note']
        self.assertEqual(len(notes), 1)
        self.assertIn('extended pastry display case', notes[0][2])
        self.assertNotIn('@', ' '.join(v[2] for v in rec['violations']))
        self.assertIn('[email]', notes[0][2])

    def test_items_must_reproduce_the_total(self):
        real = dp._up_page1

        def off_by_one(page):
            rep = real(page)
            rep['total'] += 1
            return rep
        with mock.patch.object(dp, '_up_page1', off_by_one):
            rep, why = dp._up_report(_pdf('report_maman.pdf'))
        self.assertIsNone(rep)
        self.assertEqual(why, 'items do not add up to the score')

    def test_a_broken_file_is_unread(self):
        self.assertEqual(dp._up_report(b'not a pdf')[1], 'not a readable PDF')

    def test_preopening_visit_ships_nothing(self):
        rep, why = dp._up_report(_pdf('report_preopening_sueno.pdf'))
        self.assertEqual(why, '')
        self.assertTrue(dp._up_preopening(rep))
        rep, _ = dp._up_report(_pdf('report_maman.pdf'))
        self.assertFalse(dp._up_preopening(rep))

    def test_pest_item_with_no_words_ships_the_registered_title(self):
        rep, _ = dp._up_report(_pdf('report_pest_title_only.pdf'))
        rec = dp._up_record(rep, 331811)
        line = next(v[2] for v in rec['violations'] if v[2].startswith('34:'))
        self.assertEqual(line, '34: No Evidence of Insect contamination, rodent/other animals')
        self.assertFalse(dp.has_active_pest_or_sewage(line))
        # Jev reads it as a cited pest item: pest chip, "Pests found", no F
        self.assertIn(jev_reader._item_key(line),
                      {jev_reader._item_key(t) for t in jev_reader.CITED_PEST_ITEM_TITLES})

    def test_recorded_roaches_are_the_inspectors_words(self):
        rep, _ = dp._up_report(_pdf('report_amore_roaches.pdf'))
        rec = dp._up_record(rep, 338192)
        line = next(v for v in rec['violations'] if v[2].startswith('34:'))
        self.assertIn('Roaches seen', line[2])
        self.assertEqual(rec['risk_score'], 90)
        self.assertTrue(any(v[0] == 'note' and 'cockroaches' in v[2] for v in rec['violations']))

    def test_school_with_nothing_cited(self):
        rep, _ = dp._up_report(_pdf('report_school_100.pdf'))
        rec = dp._up_record(rep, 331774)
        self.assertEqual((rec['name'], rec['risk_score'], rec['total_violations']),
                         ('Highland Park High School', 100, 0))
        self.assertEqual(dp.institution_kind(rec['name']), 'school')
        self.assertTrue(dp._up_ships(rec['name']))

    def test_names(self):
        self.assertEqual(dp._up_name('CVS'), 'CVS')
        self.assertEqual(dp._up_name('GOFF\'S HAMBURGERS (214) 555-1212'), "Goff's Hamburgers")
        for name in ('Phi Gamma Delta', 'Kappa Kappa Gamma', 'Football Stadium Concession',
                     'First Unitarian Church', 'Moody Coliseum Commissary'):
            self.assertFalse(dp._up_ships(name), name)
        for name in ('Church Coffee', 'Amore Restaurant', 'R.S.Hyer'):
            self.assertTrue(dp._up_ships(name), name)

    def test_document_dates(self):
        self.assertEqual(dp._up_doc_dates(_doc(1, 'MAMAN 2026.03.25', '3/30/2026')), ('2026-03-30', '2026-03-25'))
        # a typo in the name ("2006" for 2026) is not a date to window on
        self.assertEqual(dp._up_doc_dates(_doc(2, 'GOFFS HAMBURGERS 2006.01.16', '3/12/2026')), ('2026-03-12', ''))


class UniversityParkFetchTest(unittest.TestCase):

    def setUp(self):
        dp._FRESHNESS_HOLDS.pop(dp.UP_SOURCE, None)
        dp._GROUP_STATUS.pop(dp.UP_GROUP, None)

    tearDown = setUp

    def _fetch(self, docs, files, since):
        root = [{'entryId': 329513, 'name': '2026', 'type': 0}, {'entryId': 320119, 'name': '2025', 'type': 0}]
        asked = []

        def listing(_s, folder):
            return root if folder == dp.UP_ROOT_FOLDER else (docs if folder == 329513 else [])

        def download(_s, eid):
            asked.append(eid)
            return files.get(eid)
        with mock.patch.object(dp, '_up_session', lambda: None), \
                mock.patch.object(dp, '_up_listing', listing), \
                mock.patch.object(dp, '_up_download', download):
            return dp.fetch_university_park(since_date=since), asked

    def test_backfill_ships_each_restaurant_once(self):
        docs = [_doc(1, 'MAMAN 2026.03.25', '6/10/2026'), _doc(2, 'AMORE 2026.05.07', '6/10/2026'),
                _doc(3, 'AMORE 2026.05.07 (2)', '6/10/2026'), _doc(4, 'SUENO 2026.05.05', '6/10/2026'),
                _doc(5, 'HIGHLAND PARK HIGH SCHOOL 2026.03.26', '6/10/2026')]
        files = {1: _pdf('report_maman.pdf'), 2: _pdf('report_amore_roaches.pdf'),
                 3: _pdf('report_amore_roaches.pdf'), 4: _pdf('report_preopening_sueno.pdf'),
                 5: _pdf('report_school_100.pdf')}
        recs, asked = self._fetch(docs, files, '2026-01-01')
        self.assertEqual(sorted(asked), [1, 2, 3, 4, 5])
        self.assertEqual([r['name'] for r in recs], ['Maman', 'Highland Park High School', 'Amore Restaurant'])
        self.assertNotIn(dp.UP_SOURCE, dp._FRESHNESS_HOLDS)
        self.assertNotIn(dp.UP_GROUP, dp._GROUP_STATUS)

    def test_weekly_window_reads_only_new_postings(self):
        recent = (dp.datetime.now() - dp.timedelta(days=3))
        filed = f'{recent.month}/{recent.day}/{recent.year}'
        docs = [_doc(1, 'MAMAN 2026.03.25', '6/10/2026'),            # old visit, filed long ago
                _doc(2, 'AMORE 2026.05.07', filed)]                    # old visit, filed this week
        files = {1: _pdf('report_maman.pdf'), 2: _pdf('report_amore_roaches.pdf')}
        recs, asked = self._fetch(docs, files, '2026-07-15')
        self.assertEqual(asked, [2])
        self.assertEqual([r['name'] for r in recs], ['Amore Restaurant'])

    def test_unread_report_is_held(self):
        docs = [_doc(1, 'MAMAN 2026.03.25', '6/10/2026'), _doc(2, 'AMORE 2026.05.07', '6/10/2026')]
        files = {2: _pdf('report_amore_roaches.pdf')}            # 1 fails to download
        recs, _ = self._fetch(docs, files, '2026-01-01')
        self.assertEqual([r['name'] for r in recs], ['Amore Restaurant'])
        self.assertIn(dp.UP_SOURCE, dp._FRESHNESS_HOLDS)
        self.assertEqual(dp._GROUP_STATUS[dp.UP_GROUP][0], 'error')


class UniversityParkWiringTest(unittest.TestCase):

    def test_sunday_refresh_reads_it(self):
        with open(os.path.join(ROOT, '.github', 'workflows', 'refresh-data.yml')) as f:
            text = f.read()
        sunday = re.search(r'SUNDAY="([^"]*)"', text).group(1).split()
        self.assertIn('universitypark', sunday)

    def test_county_score_is_never_rescored(self):
        self.assertIn(dp.UP_SOURCE, jev_reader.SOURCE_TIER_SOURCES)


if __name__ == '__main__':
    unittest.main()
