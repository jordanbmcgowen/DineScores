"""Beaumont TX (the city's Environmental Health inspections: an ArcGIS case
layer plus one Texas-form report PDF per case). Fixtures are reports
captured 2026-12-11 with their image and embedded-font streams emptied (the
text, the font maps and the layout are untouched; tests/fixtures/beaumont)."""
import os
import re
import sys
import unittest
from datetime import datetime, timedelta, timezone
from unittest import mock

sys.path.insert(0, os.path.join(os.path.dirname(__file__), '..'))

import dinescores_pipeline as dp  # noqa: E402
import jev_reader  # noqa: E402

ROOT = os.path.join(os.path.dirname(__file__), '..')
FIX = os.path.join(os.path.dirname(__file__), 'fixtures', 'beaumont')


def _pdf(name):
    with open(os.path.join(FIX, name), 'rb') as f:
        return f.read()


def _report(name):
    rep, why = dp._bmt_report(_pdf(name))
    assert why == '', why
    return rep


def _ms(day):
    """The layer's date: the local wall time stored as if it were UTC."""
    return int(datetime.strptime(day, '%Y-%m-%d').replace(hour=10, tzinfo=timezone.utc).timestamp() * 1000)


def _attrs(rep, **kw):
    a = {'CASE_NUMBER': rep['case'], 'CASE_NAME': 'TEST PLACE - RETAIL FOOD', 'INSPECTION_RESULT': 'GRADEA',
         'LOCATION': 'TEST PLACE', 'INSPECTION_DATE': _ms(rep['date']), 'INSPECTION_SCORE': rep['score'],
         'InspectionReport': 'https://cityworks.beaumonttexas.gov/attachments/1/FoodInspectionRpt.pdf',
         'X': -94.15, 'Y': 30.08}
    a.update(kw)
    return a


def _cited(rec):
    return [v for v in rec['violations'] if v[0] != 'note']


class BeaumontReportTest(unittest.TestCase):

    def test_header_and_items(self):
        rep = _report('report_crossroads_repeat.pdf')
        self.assertEqual((rep['case'], rep['date'], rep['score'], rep['total'], rep['street'], rep['zip']),
                         ('EHI2026-13875', '2026-08-25', 93, 7, '4370 N DOWLEN RD', '77706'))
        cited = [(it['n'], it['w'], it['mark']) for it in rep['items'] if it['mark'] not in dp.BMT_NOT_CITED]
        # item 34 is marked R (a repeat): cited, 3 + 2 + 1 + 1 = 7
        self.assertEqual(cited, [(10, 3, 'OUT'), (32, 2, 'OUT'), (34, 1, 'R'), (43, 1, 'OUT')])

    def test_the_fonts_need_their_tounicode_maps(self):
        pdf = _pdf('report_crossroads_repeat.pdf')

        def text(pages):
            return ' '.join(''.join(r[3] for r in row) for page in pages for row in page)
        self.assertNotIn('Point Demerit', text(dp._oc_pdf_text_rows(pdf)))
        self.assertIn('Point Demerit', text(dp._oc_pdf_text_rows(pdf, simple_tounicode=True)))

    def test_record_ships_the_city_score_and_tiers_by_section(self):
        rep = _report('report_crossroads_repeat.pdf')
        rec = dp._bmt_record(_attrs(rep, LOCATION='CROSSROADS BOWLING CENTER'), rep, 'https://x/r.pdf')
        self.assertEqual((rec['name'], rec['address'], rec['city'], rec['state'], rec['zip']),
                         ('Crossroads Bowling Center', '4370 N Dowlen Rd', 'Beaumont', 'TX', '77706'))
        self.assertEqual((rec['original_score'], rec['risk_score'], rec['inspection_date']),
                         (93, 93, '2026-08-25'))
        self.assertEqual([v[1] for v in _cited(rec)], ['priority', 'priority_foundation', 'core', 'core'])
        self.assertEqual((rec['priority_violations'], rec['priority_foundation_violations'],
                          rec['core_violations'], rec['total_violations']), (1, 1, 2, 4))
        self.assertEqual((rec['source'], rec['source_id'], rec['metro'], rec['results']),
                         (dp.BMT_SOURCE, 'beaumont_EHI2026-13875', '', 'Grade A'))
        self.assertEqual((rec['latitude'], rec['longitude']), (30.08, -94.15))

    def test_recorded_droppings_are_the_inspectors_words(self):
        rep = _report('report_crossroads_repeat.pdf')
        rec = dp._bmt_record(_attrs(rep), rep, 'u')
        line = next(v[2] for v in _cited(rec) if v[2].startswith('34:'))
        self.assertIn('rodent droppings', line)
        self.assertIn('Repeat violation.', line)
        self.assertTrue(dp.has_active_pest_or_sewage(line))
        # the ice machine line: what was seen first, what must be done after the label
        ice = next(v[2] for v in _cited(rec) if v[2].startswith('10:'))
        self.assertIn('pink slime', ice.split('Corrective action:')[0])
        self.assertIn('must be cleaned', ice.split('Corrective action:')[1])
        notes = [v for v in rec['violations'] if v[0] == 'note']
        self.assertTrue(notes and 'walk in cooler 40' in notes[0][2].lower())

    def test_a_mark_with_no_item_counts_at_its_section(self):
        rep = _report('report_cos_no_title.pdf')
        self.assertEqual((rep['score'], rep['total']), (78, 22))
        rec = dp._bmt_record(_attrs(rep), rep, 'u')
        cited = _cited(rec)
        self.assertEqual(len(cited), 11)
        bare = cited[0]
        self.assertEqual(bare[1], 'priority')
        self.assertTrue(bare[2].startswith('I observed mayonnaise'))
        self.assertIn('Corrected during inspection.', bare[2])
        self.assertEqual(rec['risk_score'], 78)

    def test_a_managers_name_never_ships(self):
        rep = _report('report_cos_no_title.pdf')
        rec = dp._bmt_record(_attrs(rep), rep, 'u')
        line = next(v[2] for v in _cited(rec) if v[2].startswith('21:'))
        self.assertTrue(line.startswith('21: The person in charge allowed'), line)
        self.assertNotIn('Ponce', ' '.join(v[2] for v in rec['violations']))
        self.assertEqual(dp._bmt_words({'n': 21, 'obs': ['Schelita Compton is the Certified Food Manager']}), '')

    def test_dead_roaches_cap_at_c_and_a_live_one_is_an_f(self):
        rep = _report('report_market_ace_roach_carcasses.pdf')
        rec = dp._bmt_record(_attrs(rep), rep, 'u')
        line = next(v[2] for v in _cited(rec) if v[2].startswith('34:'))
        self.assertIn('roach carcasses', line)
        self.assertTrue(dp.has_active_pest_or_sewage(line))
        self.assertTrue(dp.pest_finding_is_minor(line))
        rep = _report('report_porkys.pdf')
        rec = dp._bmt_record(_attrs(rep), rep, 'u')
        line = next(v[2] for v in _cited(rec) if v[2].startswith('34:'))
        self.assertIn('roach on wall', line)
        self.assertFalse(dp.pest_finding_is_minor(line))
        self.assertEqual(rec['risk_score'], 85)

    def test_a_clean_visit_ships_no_line(self):
        rep = _report('report_clean_100.pdf')
        rec = dp._bmt_record(_attrs(rep), rep, 'u')
        self.assertEqual((rec['risk_score'], rec['total_violations'], rec['violations']), (100, 0, []))
        self.assertEqual(rec['zip'], '')

    def test_points_must_reproduce_the_score(self):
        real = dp._oc_pdf_text_rows

        def score_94(data, **kw):
            return [[[(y, x, b, 'Score: 94' if t == 'Score: 93' else t) for y, x, b, t in row]
                     for row in page] for page in real(data, **kw)]
        with mock.patch.object(dp, '_oc_pdf_text_rows', score_94):
            rep, why = dp._bmt_report(_pdf('report_crossroads_repeat.pdf'))
        self.assertIsNone(rep)
        self.assertTrue(why)
        self.assertIsNone(dp._bmt_report(b'not a pdf')[0])

    def test_line_wording(self):
        it = {'n': 36, 'w': 1, 'mark': 'OUT', 'title': 'Wiping cloths; properly used and stored',
              'obs': ['Observed wiping towels not in buckets. Towels must be stored in sanitizer. '
                      '228.113(1) Containers of chemical sanitizing solutions ... insects and rodents']}
        line = dp._bmt_line(it)
        self.assertEqual(line, '36: Observed wiping towels not in buckets. '
                               'Corrective action: Towels must be stored in sanitizer.')
        self.assertEqual(dp.finding_text(line), '36: Observed wiping towels not in buckets.')
        # no words: the title, never the pest title
        pest = {'n': 34, 'w': 1, 'mark': 'OUT', 'obs': [],
                'title': 'No Evidence of Insect contamination, rodent/other animals'}
        self.assertFalse(dp.has_active_pest_or_sewage(dp._bmt_line(pest)))
        self.assertEqual(dp._bmt_line({'n': 0, 'w': 2, 'mark': 'OUT', 'obs': [], 'title': ''}),
                         'Texas form item worth 2 points')

    def test_names_and_dates(self):
        self.assertEqual(dp._bmt_name('MCDONALDS', 'MCDONALDS #123 - RETAIL FOOD'), 'Mcdonalds')
        self.assertEqual(dp._bmt_name('HEB DELI', 'X'), 'HEB Deli')
        self.assertEqual(dp._bmt_name('', 'TACOS LA BAMBA - RETAIL FOOD'), 'Tacos La Bamba')
        self.assertEqual(dp._bmt_name("Mama's Kitchen", ''), "Mama's Kitchen")
        # 23:30 local, stored as 23:30 UTC: the same day, not the next one
        late = int(datetime(2026, 9, 3, 23, 30, tzinfo=timezone.utc).timestamp() * 1000)
        self.assertEqual(dp._bmt_date(late), '2026-09-03')
        self.assertEqual(dp._bmt_url('https://cityworks.beaumonttexas.gov\\attachments\\5\\r.pdf'),
                         'https://cityworks.beaumonttexas.gov/attachments/5/r.pdf')


class BeaumontFetchTest(unittest.TestCase):

    def setUp(self):
        dp._GROUP_STATUS.pop(dp.BMT_GROUP, None)
        dp._GROUP_NOTES.pop(dp.BMT_GROUP, None)

    tearDown = setUp

    def _cases(self):
        recent = (datetime.now() - timedelta(days=5)).strftime('%Y-%m-%d')
        reps = {name: _report(name) for name in ('report_crossroads_repeat.pdf', 'report_porkys.pdf')}
        cases = {}
        for i, (name, rep) in enumerate(reps.items()):
            a = _attrs(rep, INSPECTION_DATE=_ms(recent))
            cases[rep['case']] = {'a': a, 'links': {f'https://cw/{i}.pdf'}}
        return cases, reps, recent

    def _fetch(self, cases, files, reports, **kw):
        def download(url):
            return (files[url], '') if url in files else (None, 'HTTP 404')

        def report(pdf):
            return reports[pdf]
        with mock.patch.object(dp, '_bmt_cases', lambda: cases), \
                mock.patch.object(dp, '_bmt_download', download), \
                mock.patch.object(dp, '_bmt_report', report):
            return dp.fetch_beaumont(**kw)

    def test_window_skips_and_reads(self):
        cases, reps, recent = self._cases()
        files, reports = {}, {}
        # map each case's link to its parsed report
        for case, entry in cases.items():
            url = next(iter(entry['links']))
            rep = dict(next(r for r in reps.values() if r['case'] == case), date=recent)
            files[url] = url.encode()
            reports[url.encode()] = (rep, '')
        old = _report('report_clean_100.pdf')
        cases[old['case']] = {'a': _attrs(old), 'links': {'https://cw/old.pdf'}}       # 2024: outside
        cases['EHI2026-1'] = {'a': _attrs(old, CASE_NUMBER='EHI2026-1', INSPECTION_DATE=_ms(recent),
                                          INSPECTION_RESULT='CLOSURE'), 'links': {'https://cw/c.pdf'}}
        cases['EHI2026-2'] = {'a': _attrs(old, CASE_NUMBER='EHI2026-2', INSPECTION_DATE=_ms(recent)),
                              'links': set()}
        cases['EHI2026-3'] = {'a': _attrs(old, CASE_NUMBER='EHI2026-3', INSPECTION_DATE=_ms(recent),
                                          LOCATION='TACO TRUCK MOBILE FOOD UNIT'), 'links': {'https://cw/m.pdf'}}
        recs = self._fetch(cases, files, reports, since_date=recent)
        self.assertEqual(sorted(r['source_id'] for r in recs),
                         ['beaumont_EHI2026-13875', 'beaumont_EHI2026-14759'])
        self.assertNotIn(dp.BMT_GROUP, dp._GROUP_STATUS)

    def test_a_report_of_another_case_is_unread(self):
        cases, reps, recent = self._cases()
        files, reports = {}, {}
        wrong = _report('report_clean_100.pdf')
        for case, entry in cases.items():
            url = next(iter(entry['links']))
            files[url] = url.encode()
            reports[url.encode()] = (wrong, '')
        recs = self._fetch(cases, files, reports, since_date=recent)
        self.assertEqual(recs, [])
        # the city's mislinked report is a note, not a red run
        self.assertNotIn(dp.BMT_GROUP, dp._GROUP_STATUS)
        self.assertIn('link the report of another case', dp._GROUP_NOTES[dp.BMT_GROUP])

    def test_a_failed_download_is_an_error(self):
        cases, reps, recent = self._cases()
        files, reports = {}, {}
        for case, entry in list(cases.items())[:1]:
            url = next(iter(entry['links']))
            rep = dict(next(r for r in reps.values() if r['case'] == case), date=recent)
            files[url] = url.encode()
            reports[url.encode()] = (rep, '')
        recs = self._fetch(cases, files, reports, since_date=recent)
        self.assertEqual(len(recs), 1)
        self.assertEqual(dp._GROUP_STATUS[dp.BMT_GROUP][0], 'error')

    def test_refused_downloads_report_blocked(self):
        cases, _reps, recent = self._cases()
        with mock.patch.object(dp, '_bmt_cases', lambda: cases), \
                mock.patch.object(dp, '_bmt_download', lambda url: (None, 'HTTP 403 (blocked)')):
            recs = dp.fetch_beaumont(since_date=recent)
        self.assertEqual(recs, [])
        self.assertEqual(dp._GROUP_STATUS[dp.BMT_GROUP][0], 'blocked')


class BeaumontWiringTest(unittest.TestCase):

    def test_sunday_refresh_reads_it(self):
        with open(os.path.join(ROOT, '.github', 'workflows', 'refresh-data.yml')) as f:
            text = f.read()
        sunday = re.search(r'SUNDAY="([^"]*)"', text).group(1).split()
        self.assertIn('beaumont', sunday)

    def test_city_score_is_never_rescored(self):
        self.assertIn(dp.BMT_SOURCE, jev_reader.SOURCE_TIER_SOURCES)


if __name__ == '__main__':
    unittest.main()
