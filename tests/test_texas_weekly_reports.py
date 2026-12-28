"""Bell County and Victoria County TX: each county's weekly report, a PDF
listing every inspection of the week with its score, the inspector's
numbered notes and the cited form items with their points. Fixtures
(tests/fixtures/texas_weekly) are real reports captured 2026-12-11; the
2026 Bell report has its embedded font files emptied (text, font maps and
layout untouched)."""
import collections
import os
import re
import sys
import unittest
from unittest import mock

sys.path.insert(0, os.path.join(os.path.dirname(__file__), '..'))

import dinescores_pipeline as dp  # noqa: E402
import jev_reader  # noqa: E402

ROOT = os.path.join(os.path.dirname(__file__), '..')
FIX = os.path.join(os.path.dirname(__file__), 'fixtures', 'texas_weekly')


def _read(name, site):
    with open(os.path.join(FIX, name), 'rb') as f:
        pdf = f.read()
    skipped, unread = collections.Counter(), []
    recs, visits, period = dp._acr_records(site, pdf, 'https://example.test/r.pdf', set(), skipped, unread)
    return recs, visits, period, skipped, unread


def _by_name(recs, name):
    return next(r for r in recs if r['name'] == name)


class _Clean(unittest.TestCase):

    def tearDown(self):
        for g in (dp.BELL_GROUP, dp.VIC_GROUP):
            dp._GROUP_STATUS.pop(g, None)
            dp._GROUP_NOTES.pop(g, None)
        dp._FRESHNESS_HOLDS.pop(dp.BELL_SOURCE, None)


class BellCountyTest(_Clean):

    def test_2024_report_on_the_texas_form(self):
        recs, visits, period, skipped, unread = _read('bell_2024-07-14.pdf', dp.BELL_SITE)
        self.assertEqual(period, ('2024-07-14', '2024-07-21'))
        self.assertEqual((len(visits), len(recs), unread), (35, 31, []))
        self.assertEqual(skipped['not a scored visit'], 3)     # follow-ups print no score
        pho = _by_name(recs, 'Pho-4-U')
        self.assertEqual((pho['risk_score'], pho['original_score'], pho['zip']), (96, 96, '76548'))
        self.assertEqual(pho['city'], 'Harker Heights')
        self.assertEqual(sorted(v[1] for v in pho['violations'] if v[0] != 'note'), ['core', 'priority'])
        for r in recs:
            self.assertTrue(r['source_id'].startswith('bell_'))
            self.assertEqual(r['source'], dp.BELL_SOURCE)

    def test_2026_report_on_the_fda_form_scores_add_up(self):
        recs, visits, period, skipped, unread = _read('bell_2026-10-04.pdf', dp.BELL_SITE)
        self.assertEqual(period, ('2026-10-04', '2026-10-10'))
        self.assertEqual((len(visits), len(recs), unread), (37, 32, []))
        for r in recs:
            cited = [v for v in r['violations'] if v[0] != 'note']
            self.assertEqual(r['total_violations'], len(cited))
        casa = _by_name(recs, 'Casa Ole #4037')
        self.assertEqual(casa['risk_score'], 93)
        lines = {v[2].split(':')[0]: v for v in casa['violations'] if v[0] != 'note'}
        self.assertEqual(lines['16'][1], 'priority')            # FDA item 16: food-contact surfaces
        self.assertEqual(lines['10'][1], 'priority_foundation')
        self.assertTrue(lines['16'][2].startswith('16: Slilding drawers on ice machine'))
        # an item cited with no words ships its title
        self.assertEqual(lines['45'][2], '45: Single-use/single-service articles; properly stored, used')

    def test_earlier_visit_items_are_notes_and_today_words_go_to_the_citation(self):
        recs, *_ = _read('bell_2026-10-04.pdf', dp.BELL_SITE)
        wing = _by_name(recs, 'Wingstop #11')
        cited = [v for v in wing['violations'] if v[0] != 'note']
        notes = [v[2] for v in wing['violations'] if v[0] == 'note']
        self.assertEqual([v[2] for v in cited],
                         ['49: Clean fan guards in walk-in cooler, as well as the mold on the storage racks.'])
        self.assertEqual(len(notes), 4)
        self.assertTrue(all(n.endswith('Corrected') for n in notes))
        self.assertFalse(any(n.startswith('From previous') for n in notes))

    def test_names_lose_the_town_and_closing_notes(self):
        recs, *_ = _read('bell_2026-10-04.pdf', dp.BELL_SITE)
        names = {r['name'] for r in recs}
        self.assertIn('Starbucks #13549', names)                 # '- HH' (Harker Heights)
        self.assertIn("Sean's Pub", names)                      # "- Closed 2026"
        self.assertIn('Taco Bell #035016 - W Ss Loop', names)   # a branch name stays
        self.assertEqual(dp._acr_name('BELTON ISD WAREHOUSE 9P 4R', 'Belton'), 'Belton Isd Warehouse')
        self.assertEqual(dp._acr_name('TEXAS ROADHOUSE #213 - TEMPLE', 'Temple'), 'Texas Roadhouse #213')

    def test_scope(self):
        v = {'type': 'Permit', 'city': 'BELTON', 'street': '1 Main', 'name': 'BELTON ISD WAREHOUSE 9P 4R'}
        self.assertEqual(dp._acr_ships(dp.BELL_SITE, v), 'not a restaurant by name')
        v['name'] = 'TEXAS ROADHOUSE #213 - TEMPLE'
        self.assertEqual(dp._acr_ships(dp.BELL_SITE, v), '')
        v['name'] = 'LAKE BELTON HIGH SCHOOL 9R'
        self.assertEqual(dp._acr_ships(dp.BELL_SITE, v), '')     # schools ship, tagged
        v['type'] = 'Violations Followup'
        self.assertTrue(dp._acr_ships(dp.BELL_SITE, v).startswith('type'))
        v['type'], v['street'] = 'Permit', 'BELL COUNTY'
        self.assertEqual(dp._acr_ships(dp.BELL_SITE, v), 'mobile or event vendor')

    def test_printed_score_must_match_the_items(self):
        v = {'city': 'KILLEEN', 'name': 'X', 'street': '1 MAIN', 'zip': '76541', 'date': '2026-10-15',
             'type': 'Routine', 'score': 94, 'items': [('Non-food-contact surfaces clean', 1)],
             'paragraphs': [], 'items_marked': True, 'bad_rows': 0}
        rec, why = dp._acr_record(dp.BELL_SITE, v, 'u')
        self.assertIsNone(rec)
        self.assertIn('score 94', why)
        v['score'] = 99
        rec, why = dp._acr_record(dp.BELL_SITE, v, 'u')
        self.assertEqual((why, rec['risk_score']), ('', 99))
        # a permit visit Bell did not score: 0 and nothing cited
        v.update(score=0, items=[])
        self.assertEqual(dp._acr_record(dp.BELL_SITE, v, 'u'), (None, 'unscored'))

    def test_report_selection_by_upload_stamp(self):
        base = 'https://www.bellcountyhealth.org/Documents/Environmental Health/Retail Food/Inspection Reports/'
        page = ''.join(f'<a href="{base}week{i}.pdf?t=2026{9 + i // 30:02d}{1 + i % 30:02d}1200000">w</a>'
                       for i in range(40))
        fetched = []

        def fake_get(session, url, delay, tries=3, pdf=False):
            if not pdf:
                return page
            fetched.append(url)
            return b''

        with mock.patch.object(dp, '_acr_get', side_effect=fake_get), \
                mock.patch.object(dp, '_acr_records', return_value=([], [], ('', ''))):
            dp.fetch_bell_county(since_date='2026-10-08')
        # uploaded on or after 2026-10-01 (a week before the window)
        self.assertEqual(len(fetched), 10)
        self.assertTrue(all('%20' in u for u in fetched))

    def test_root_level_report_links(self):
        # 2026-12-15: four weeks linked at the site root, which 302s to
        # cms3.revize.com (the session follows it); the old folder still
        # holds the rest. A name linked in both places is read once, at its
        # newest upload; the sewage-program PDFs are not reports.
        base = 'https://www.bellcountyhealth.org/Documents/Environmental Health/Retail Food/Inspection Reports/'
        page = ''.join(f'<a href="{base}week{i}.pdf?t=2026{9 + i // 30:02d}{1 + i % 30:02d}1200000">w</a>'
                       for i in range(25))
        page += ('<a href="https://www.bellcountyhealth.org/Documents/Environmental Health/On Site Sewage '
                 'Facilities/BCPHD_APP_2024_FILLABLE_UPDATED.pdf">ossf</a>'
                 '<a href="https://www.bellcountyhealth.org/Documents/Environmental Health/Retail Food/'
                 'Oct 10 thru 17.pdf?t=202611161342350">old folder</a>'
                 '<a href="https://www.bellcountyhealth.org/November 1 thru 7 26.pdf?t=202612151714270">n</a>'
                 '<a href="https://www.bellcountyhealth.org/Dec 6 thru Dec 12 26.pdf?t=202612151749230">d</a>'
                 f'<a href="{base}Dec 6 thru Dec 12 26.pdf?t=202612101200000">d, older copy</a>'
                 '<a href="https://www.bellcountyhealth.org/index.php">home</a>')
        fetched = []

        def fake_get(session, url, delay, tries=3, pdf=False):
            if not pdf:
                return page
            fetched.append(url)
            return b''

        with mock.patch.object(dp, '_acr_get', side_effect=fake_get), \
                mock.patch.object(dp, '_acr_records', return_value=([], [], ('', ''))):
            dp.fetch_bell_county(since_date='2026-11-25')
        # uploaded on or after 2026-11-18; the older copy of Dec 6-12 is not read
        self.assertCountEqual(fetched, [
            'https://www.bellcountyhealth.org/November%201%20thru%207%2026.pdf',
            'https://www.bellcountyhealth.org/Dec%206%20thru%20Dec%2012%2026.pdf'])
        self.assertIsNone(dp.BELL_LINK_RE.search(
            '<a href="https://www.bellcountyhealth.org/Documents/Environmental Health/On Site Sewage '
            'Facilities/x.pdf">'))


class VictoriaCountyTest(_Clean):

    def test_weekly_report_demerits(self):
        recs, visits, period, skipped, unread = _read('victoria_2026-11-12.pdf', dp.VIC_SITE)
        self.assertEqual(period, ('2026-11-12', '2026-11-18'))
        self.assertEqual((len(visits), len(recs), unread), (19, 11, []))
        self.assertEqual(skipped['not a scored visit'], 8)       # follow-ups print 0
        cantina = _by_name(recs, 'La Cantina Tacos & Tequila')
        self.assertEqual((cantina['risk_score'], cantina['original_score']), (88, 88))
        self.assertEqual(cantina['priority_violations'], 3)
        self.assertIn('2: Table top cold hold not meeting target specs.',
                      [v[2] for v in cantina['violations']])
        heath = _by_name(recs, 'Heathenz')
        self.assertEqual(heath['violations'], [['pest_control', 'core', '34: Pest found in ladies restroom.']])
        self.assertEqual(heath['city'], 'Victoria')
        self.assertEqual(_by_name(recs, "Aro's Tacos To Go")['city'], 'Yoakum')

    def test_a_visit_that_found_nothing_has_no_note(self):
        recs, *_ = _read('victoria_2026-11-12.pdf', dp.VIC_SITE)
        self.assertEqual(_by_name(recs, 'Skateworld')['violations'], [])

    def test_report_slugs(self):
        for slug in ('November-12---November-18-PDF', 'October-22---October-28-PDF',
                     'Dec-3---Dec-9-2026-PDF', 'November-26---December-2'):
            self.assertTrue(dp.VIC_REPORT_SLUG_RE.match(slug), slug)
        for slug in ('10-30-2026-mail-and-in-person', 'MEDIA-RELEASE--10-30', 'CLERK-III'):
            self.assertFalse(dp.VIC_REPORT_SLUG_RE.match(slug), slug)

    def test_scan_finds_reports_by_id_and_remembers_where_it_stopped(self):
        docs = {2930: 'AH-COH-10-30-2026', 2934: 'October-22---October-28-PDF', 2940: 'CLERK-III',
                2945: 'October-29---November-4-PDF'}
        asked = []

        def probe(session, doc_id):
            asked.append(doc_id)
            return ('doc', docs[doc_id]) if doc_id in docs else ('missing', '')

        with open(os.path.join(FIX, 'victoria_2026-11-12.pdf'), 'rb') as f:
            pdf = f.read()
        fresh = {'sources': {}, 'groups': {}}
        with mock.patch.object(dp, '_vic_probe', side_effect=probe), \
                mock.patch.object(dp, '_acr_get', return_value=pdf) as get, \
                mock.patch.object(dp, '_FRESHNESS', fresh):
            recs = dp.fetch_victoria_county(since_date='2026-11-01')
        self.assertEqual(max(asked), 2945 + dp.VIC_FRONTIER_MISSES)
        self.assertEqual([c.args[1] for c in get.call_args_list],
                         [f'{dp.VIC_BASE}/DocumentCenter/View/2934/October-22---October-28-PDF',
                          f'{dp.VIC_BASE}/DocumentCenter/View/2945/October-29---November-4-PDF'])
        self.assertEqual(len(recs), 11)                          # the same report twice ships once
        self.assertEqual(fresh['sources'][dp.VIC_SOURCE]['doc_scan_from'], 2945 - dp.VIC_RESCAN_BACK)

    def test_history_walk_resumes_after_a_deadline(self):
        fresh = {'sources': {dp.VIC_SOURCE: {'doc_scan_from': 3000}}, 'groups': {}}
        clock = iter([False] * 40 + [True] * 1000)
        with mock.patch.object(dp, '_vic_probe', return_value=('missing', '')), \
                mock.patch.object(dp, '_past_deadline', side_effect=lambda: next(clock)), \
                mock.patch.object(dp, '_FRESHNESS', fresh):
            dp.fetch_victoria_county(since_date='2026-01-01')
        entry = fresh['sources'][dp.VIC_SOURCE]
        self.assertNotIn('history_from', entry)
        walk_at = entry['history_walk_at']
        self.assertLess(walk_at, dp.VIC_SCAN_FLOOR)
        self.assertEqual(entry['doc_scan_from'], 3000)


class ParagraphTest(unittest.TestCase):
    """Rows as `_oc_pdf_text_rows` gives them: (y, x, bold, text)."""

    def _visit(self, narrative):
        page = [[(762.0, 36, False, 'Bell County Public Health District')],
                [(747.1, 39, False, 'Inspections Between (inclusive):'), (747.1, 214, False, '10/18/2026 and 10/24/2026')],
                [(712.5, 36, True, 'TEMPLE')],
                [(673.8, 39, True, 'TEXAS ROADHOUSE #213 - TEMPLE'), (673.8, 319, True, '100')],
                [(660.3, 44, True, '624 N GENERAL BRUCE DR 76504')],
                [(645.0, 45, True, '10/20/2026'), (645.0, 131, True, 'Routine')]]
        page += [[(y, 39, False, t)] for y, t in narrative]
        with mock.patch.object(dp, '_oc_pdf_text_rows', return_value=[page]):
            visits, _period = dp._acr_report(b'')
        return visits[0]['paragraphs']

    def test_double_spaced_notes_stay_one_paragraph(self):
        paras = self._visit([
            (631.6, 'Routine inspection'),
            (622.6, 'Temperature readings:'),
            (613.7, 'chicken, drawer, fry station 38F'),
            (536.4, 'Complainant states two people experienced diarrhea and vomiting after eating at'),
            (520.6, 'this establishment.'),
            (489.3, 'Food consumed: Sirloin steak, onion blossom, baked potatoes, mac and cheese,'),
            (473.6, 'rolls, sweet potato and sweet tea. Both people had the same meal.'),
            (448.9, 'A routine inspection was performed at the same time.'),
            (433.2, 'All temperatures were appropriate. Kitchen was cleaned'),
            (417.5, 'and organized with proper date marking.'),
            (401.8, 'No further action required.'),
        ])
        self.assertIn('Complainant states two people experienced diarrhea and vomiting after eating at '
                      'this establishment.', paras)
        self.assertIn('Food consumed: Sirloin steak, onion blossom, baked potatoes, mac and cheese, '
                      'rolls, sweet potato and sweet tea. Both people had the same meal.', paras)
        self.assertIn('All temperatures were appropriate. Kitchen was cleaned and organized with proper '
                      'date marking. No further action required.', paras)

    def test_single_spaced_paragraphs_still_split(self):
        paras = self._visit([
            (631.6, 'FOLLOW UP INSPECTION REQUIRED'),
            (613.7, '38. Fruit flies are present in the kitchen'),
            (595.7, 'Pest control is required'),
        ])
        self.assertEqual(len(paras), 3)


class PageBreakTest(unittest.TestCase):
    """A visit cut by a page break goes on below the next page's repeated
    headings (rows as `_oc_pdf_text_rows` gives them: (y, x, bold, text))."""

    HEAD = [[(762.0, 36, False, 'Bell County Public Health District')],
            [(747.1, 39, False, 'Inspections Between (inclusive):'), (747.1, 214, False, '7/14/2024 and 7/20/2024')]]

    def _read(self, pages):
        with mock.patch.object(dp, '_oc_pdf_text_rows', return_value=pages):
            visits, _period = dp._acr_report(b'')
        return visits

    def test_2024_layout_repeats_city_and_establishment(self):
        page1 = self.HEAD + [
            [(712.5, 36, True, 'KILLEEN')],
            [(673.8, 39, True, 'POPEYES #1234'), (673.8, 319, True, '1201 W VETERANS MEMORIAL BLVD 76541')],
            [(645.0, 45, True, '2/18/2025'), (645.0, 131, True, 'Routine'), (645.0, 319, True, '85')],
            [(631.6, 39, False, 'Hand sink blocked by a cart.')],
            [(613.7, 56, False, 'Handwashing sinks, supplied and accessible - 2')],
        ]
        page2 = self.HEAD + [
            [(712.5, 36, True, 'KILLEEN')],
            [(673.8, 39, True, 'POPEYES #1234'), (673.8, 319, True, '1201 W VETERANS MEMORIAL BLVD 76541')],
            [(660.0, 56, False, 'Proper cold holding temperatures - 3')],
            [(645.0, 56, False, 'Food contact surfaces clean - 3')],
            [(630.0, 56, False, 'Floors, walls and ceilings clean - 1')],
            [(615.0, 56, False, 'Plumbing installed - 1')],
            [(600.0, 56, False, 'Toilet facilities - 2')],
            [(585.0, 56, False, 'Garbage and refuse - 1')],
            [(570.0, 56, False, 'Lighting - 1')],
            [(555.0, 56, False, 'Ventilation hoods - 1')],
        ]
        visits = self._read([page1, page2])
        self.assertEqual(len(visits), 1)
        v = visits[0]
        self.assertEqual(v['score'], 85)
        self.assertEqual(sum(p for _t, p in v['items']), 15)
        self.assertEqual(v['bad_rows'], 0)

    def test_2026_layout_repeats_the_city_only(self):
        page1 = self.HEAD + [
            [(712.5, 36, True, 'TEMPLE')],
            [(673.8, 39, True, 'ASIAN BUFFET'), (673.8, 319, True, '91')],
            [(660.3, 44, True, '3010 S 31ST ST 76502')],
            [(645.0, 45, True, '10/20/2026'), (645.0, 131, True, 'Routine')],
            [(631.6, 39, False, '1. Raw chicken stored above ready-to-eat food in the walk-in.')],
        ]
        page2 = self.HEAD + [
            [(712.5, 36, True, 'TEMPLE')],
            [(660.0, 39, False, '2. Sanitizer bucket at 0 ppm.')],
            [(645.0, 56, False, 'Food separated and protected - 2')],
            [(630.0, 56, False, 'Proper use of sanitizer - 2')],
        ]
        visits = self._read([page1, page2])
        self.assertEqual(len(visits), 1)
        v = visits[0]
        self.assertEqual(v['score'], 91)
        self.assertEqual(len(v['items']), 2)
        self.assertTrue(any(p.startswith('2. Sanitizer') for p in v['paragraphs']))

    def test_rows_under_another_establishment_do_not_join_the_last_visit(self):
        page1 = self.HEAD + [
            [(712.5, 36, True, 'TEMPLE')],
            [(673.8, 39, True, 'ASIAN BUFFET'), (673.8, 319, True, '1 MAIN ST 76502')],
            [(645.0, 45, True, '10/20/2026'), (645.0, 131, True, 'Routine'), (645.0, 319, True, '98')],
            [(630.0, 56, False, 'Proper use of sanitizer - 2')],
        ]
        page2 = self.HEAD + [
            [(712.5, 36, True, 'TEMPLE')],
            [(673.8, 39, True, 'TACO SHOP'), (673.8, 319, True, '9 ELM ST 76502')],
            [(660.0, 56, False, 'Food separated and protected - 2')],
        ]
        visits = self._read([page1, page2])
        self.assertEqual([(v['name'], len(v['items'])) for v in visits], [('ASIAN BUFFET', 1)])


class BrazosCityTest(unittest.TestCase):

    def test_town_spelled_in_any_case_reads_as_the_others(self):
        self.assertEqual(dp._brz_city('bryan'), 'Bryan')
        self.assertEqual(dp._brz_city('BRYAN'), 'Bryan')
        self.assertEqual(dp._brz_city('College Station'), 'College Station')


class WiringTest(unittest.TestCase):

    def test_sunday_refresh_reads_them(self):
        with open(os.path.join(ROOT, '.github', 'workflows', 'refresh-data.yml')) as f:
            text = f.read()
        sunday = re.search(r'SUNDAY="([^"]*)"', text).group(1).split()
        self.assertIn('bellcounty', sunday)
        self.assertIn('victoriacounty', sunday)

    def test_county_scores_are_never_rescored(self):
        self.assertIn(dp.BELL_SOURCE, jev_reader.SOURCE_TIER_SOURCES)
        self.assertIn(dp.VIC_SOURCE, jev_reader.SOURCE_TIER_SOURCES)


if __name__ == '__main__':
    unittest.main()
