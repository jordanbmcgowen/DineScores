"""Fetchers added 2026-11-30: Oklahoma (the state's inspection search, which
carries Oklahoma City and Tulsa), Mississippi (MSDH) and eight Michigan
counties (Sword Solutions), then Snohomish County WA and Anchorage AK (Accela
EnvisionConnect). Captured fixtures only, no network."""
import collections
import json
import os
import re
import sys
import unittest
from unittest import mock
from datetime import date, timedelta

sys.path.insert(0, os.path.join(os.path.dirname(__file__), '..'))
import dinescores_pipeline as dp  # noqa: E402
import jev_reader  # noqa: E402
import tests.test_hedgerow as th  # noqa: E402  (the fake portal and the state-saving base class)

FIX = os.path.join(os.path.dirname(__file__), 'fixtures')


def _read(*parts):
    with open(os.path.join(FIX, *parts), encoding='utf-8') as f:
        return f.read()


def _pipeline_source():
    with open(os.path.join(os.path.dirname(__file__), '..', 'dinescores_pipeline.py'), encoding='utf-8') as f:
        return f.read()


def _workflow_sunday():
    with open(os.path.join(os.path.dirname(__file__), '..', '.github', 'workflows', 'refresh-data.yml')) as f:
        return next(l for l in f.read().splitlines() if l.strip().startswith('SUNDAY='))


class OklahomaTest(unittest.TestCase):
    def test_list_rows_and_pager(self):
        p1 = _read('oklahoma', 'list_cimarron_p1.html')
        p2 = _read('oklahoma', 'list_cimarron_p2.html')
        rows = dp._ok_list_rows(p1)
        self.assertEqual(len(rows), 15)
        self.assertEqual(rows[0], ("BUG'S SNOW CONES", '112 E MAIN ST', 'BOISE CITY', '73933', 'CIMARRON',
                                   'dgRestaurants$ctl03$lbDetails'))
        self.assertEqual(len(dp._ok_list_rows(p2)), 3)
        self.assertEqual(dp._ok_pager(p1), (1, [('dgRestaurants$ctl19$ctl01', '2')]))
        self.assertEqual(dp._ok_next_target(p1, 1), 'dgRestaurants$ctl19$ctl01')
        # the last page links back to page 1 only
        self.assertEqual(dp._ok_pager(p2)[0], 2)
        self.assertIsNone(dp._ok_next_target(p2, 2))
        self.assertEqual(dp._ok_list_rows('<html>error</html>'), [])
        self.assertEqual(dp._ok_pager('<html>error</html>'), (None, []))

    def test_next_target_follows_the_ellipsis_of_a_full_block(self):
        def pager(cur, labels):
            cells = ''.join(
                f'<span>{l}</span>' if l == str(cur) else
                f'<a href="javascript:__doPostBack(&#39;dg$ctl19$ctl{i:02d}&#39;,&#39;&#39;)">{l}</a>'
                for i, l in enumerate(labels))
            return f'<table><tr class="dgPager" align="center"><td colspan="6">{cells}</td></tr></table>'
        block = [str(n) for n in range(1, 11)] + ['...']
        self.assertEqual(dp._ok_next_target(pager(3, block), 3), 'dg$ctl19$ctl03')
        # page 10 of the block: only the trailing '...' leads on
        self.assertEqual(dp._ok_next_target(pager(10, block), 10), 'dg$ctl19$ctl10')
        # a leading '...' (the previous block) is never "next"
        last = ['...'] + [str(n) for n in range(11, 14)]
        self.assertIsNone(dp._ok_next_target(pager(13, last), 13))

    def test_detail_groups_rows_under_their_dates(self):
        name, inspections = dp._ok_detail(_read('oklahoma', 'detail_gueras_tacos.html'))
        self.assertEqual(name, 'GUERAS TACOS')
        self.assertEqual(len(inspections), 12)
        self.assertEqual(inspections[0][0], '2026-01-28')
        self.assertEqual(len(inspections[0][1]), 3)
        self.assertEqual([d for d, _ in inspections], sorted((d for d, _ in inspections), reverse=True))
        self.assertIsNone(dp._ok_detail('<html>no grid</html>'))
        # a date with nothing under it is an unread page, never a clean visit
        page = _read('oklahoma', 'detail_drunken_pig.html')
        row = '<td>No violations reported</td><td>&nbsp;</td>'
        self.assertIn(row, page)
        broken = page.replace(row, '', 1)
        self.assertIsNone(dp._ok_detail(broken))

    def test_records_score_on_the_form_items(self):
        row = ('ON THE SQUARE BAKERY AND COFFEEHOUSE', '28 COURTHOUSE SQUARE', 'BOISE CITY', '73933', 'CIMARRON', 'x')
        recs = dp._ok_records(row, dp._ok_detail(_read('oklahoma', 'detail_bakery.html')), '2025-11-01')
        self.assertEqual([(r['inspection_date'], r['risk_score']) for r in recs],
                         [('2026-04-15', 92), ('2025-11-19', 86)])
        a, b = recs
        self.assertEqual((a['priority_violations'], a['priority_foundation_violations'], a['core_violations']), (1, 1, 1))
        self.assertEqual((b['priority_violations'], b['priority_foundation_violations'], b['core_violations']), (2, 2, 0))
        self.assertEqual(a['name'], 'On The Square Bakery And Coffeehouse')
        self.assertEqual((a['address'], a['city'], a['state'], a['zip']), ('28 Courthouse Square', 'Boise City', 'OK', '73933'))
        self.assertEqual(a['source'], 'Oklahoma State Department of Health')
        self.assertEqual(a['metro'], '')
        self.assertNotEqual(a['source_id'], b['source_id'])
        self.assertNotIn('_ok_unknown_titles', a)
        # the plumbing-and-sewage item ships under wastewater wording, never a bare sewage title
        texts = [v[2] for v in b['violations']]
        self.assertIn('Plumbing and wastewater system: cross-connections, air gaps, disposal', texts)
        self.assertFalse(any('sewage' in t.lower() for t in texts))

    def test_records_keep_only_the_window_and_clean_visits_are_100(self):
        row = ('DRUNKEN PIG, THE', '523 HART ST', 'BOISE CITY', '73933', 'CIMARRON', 'x')
        detail = dp._ok_detail(_read('oklahoma', 'detail_drunken_pig.html'))
        recs = dp._ok_records(row, detail, '2025-11-01')
        self.assertEqual([(r['name'], r['inspection_date'], r['risk_score'], r['violations']) for r in recs],
                         [('The Drunken Pig', '2026-04-28', 100, []), ('The Drunken Pig', '2025-12-17', 100, [])])
        self.assertEqual(len(dp._ok_records(row, detail, '2020-01-01')), 5)
        tulsa = dp._ok_records(('X GRILL', '1 MAIN ST', 'TULSA', '74103-1234', 'TULSA', 'x'), detail, '2026-01-01')
        self.assertEqual((tulsa[0]['metro'], tulsa[0]['zip']), ('Tulsa', '74103'))
        okc = dp._ok_records(('X GRILL', '1 MAIN ST', 'NORMAN', '', 'CLEVELAND', 'x'), detail, '2026-01-01')
        self.assertEqual((okc[0]['metro'], okc[0]['zip']), ('Oklahoma City', ''))

    def test_violations_tiers_notes_and_unknown_titles(self):
        v, unknown = dp._ok_violations([
            ('Cold holding temps; received at proper temp', 'Ham at 47F in the reach-in'),
            ('Cold holding temps; received at proper temp', 'Ham at 47F in the reach-in'),      # printed twice: one line
            ('Insects, rodents, & other pests controlled', ''),
            ('Floors,walls ceilings (premises):clean, free of litter; Removal of pests', ''),
            ('A brand new form item', ''),
            ('No violations reported', ''),
        ])
        self.assertEqual(len(v), 4)
        self.assertEqual(v[0][1:], ['priority', 'Proper cold holding temperatures: Ham at 47F in the reach-in'])
        self.assertEqual(v[1][1:], ['core', 'Insects, rodents and other pests controlled'])
        # the premises item's "removal of pests" clause is the form's wording, not a finding
        self.assertEqual(v[2][1:], ['core', 'Floors, walls and ceilings clean; premises free of litter'])
        self.assertEqual(unknown, ['A brand new form item'])
        self.assertEqual(dp._ok_violations([('No violations reported', '')]), ([], []))

    def test_no_shipped_title_reads_as_a_pest_or_sewage_finding(self):
        for shown, _tier in dp.OK_ITEMS.values():
            self.assertFalse(dp.has_active_pest_or_sewage(shown), shown)
            self.assertFalse(jev_reader.names_vermin(shown) and 'pest' not in shown.lower(), shown)
        self.assertEqual(jev_reader.cited_pest_item('Insects, rodents and other pests controlled'), 'pests_unspecified')
        self.assertIsNone(jev_reader.cited_pest_item('Insects, rodents and other pests controlled: Live roaches'))
        # an inspector's note under the pest item still reaches the rule
        v, _ = dp._ok_violations([('Insects, rodents, & other pests controlled', 'Live roaches behind the fryer')])
        self.assertTrue(dp.has_active_pest_or_sewage(v[0][2]))

    def test_names_and_exclusions(self):
        self.assertEqual(dp._ok_name('OLIVE GARDEN ITALIAN RESTAURANT, THE #1307'),
                         'The Olive Garden Italian Restaurant #1307')
        for name in ('GREEN LEAF DISPENSARY', 'JOES FOOD TRUCK', 'MOBILE TACOS', 'FIRST BAPTIST CHURCH',
                     'DOLLAR GENERAL #4411', 'WALGREENS #1', 'SENIOR CITIZENS CENTER'):
            self.assertTrue(dp.OK_EXCLUDED_NAME_RE.search(name), name)
        for name in ("CHURCH'S CHICKEN #12", 'LOVES TRUCK STOP #201', 'OLIVE GARDEN', 'CATTLEMENS STEAKHOUSE'):
            self.assertFalse(dp.OK_EXCLUDED_NAME_RE.search(name), name)

    def test_sources_are_registered(self):
        for names in (jev_reader.SOURCE_TIER_SCORE_SOURCES, jev_reader.SOURCE_TIER_SOURCES):
            self.assertIn(dp.OK_SOURCE, names)
            self.assertIn(dp.MS_SOURCE, names)


class MississippiTest(unittest.TestCase):
    def _case(self, pims, number, letter):
        fac = dp._ms_facility(_read('mississippi', f'facility_{pims}.html'))
        insp = dp._ms_inspection(_read('mississippi', f'inspection_{number}_{letter}.html'))
        hist = [h for h in fac['inspections'] if h[0] == number][0]
        row = {'pims': pims, 'name': '', 'street': '', 'city': ''}
        return row, fac, hist, insp

    def test_listing_rows(self):
        rows = dp._ms_listing_rows(_read('mississippi', 'listing_2026-10-05.html'))
        self.assertEqual(len(rows), 25)
        self.assertEqual(rows[0], {'pims': '996442', 'name': "Vowell's Marketplace", 'city': 'LOUISVILLE',
                                   'street': '403 SOUTH CHURCH STREET', 'date': '2026-10-05', 'result': 'B',
                                   'type': 'Fast Food or Delicatessen'})
        kept = [r for r in rows if r['type'] in dp.MS_SHIP_TYPES and r['result'] in dp.MS_GRADE_CAP]
        self.assertEqual(len(kept), 7)                       # schools, hospitals, processors and 'X' rows stay out
        self.assertIsNone(dp._ms_listing_rows('<html>Server Error</html>'))

    def test_facility_header_and_history(self):
        fac = dp._ms_facility(_read('mississippi', 'facility_1010341.html'))
        self.assertEqual((fac['name'], fac['street'], fac['city'], fac['zip']),
                         ('SONIC', '409 E SUNFLOWER', 'CLEVELAND', '38732'))
        self.assertEqual(fac['inspections'][0][:4], ('668185', 'Permit Type 3', 'A', '2026-10-05'))
        self.assertTrue(fac['inspections'][0][4].startswith('FacilityRecordDetailsNewInspection.aspx?PimsID=1010341'))
        self.assertIsNone(dp._ms_facility('<html>Server Error</html>'))
        # 5% of the state's pages spell the state 'Ms', '/M' or '1'; the
        # first backfill left every one of their inspections unread
        page = _read('mississippi', 'facility_1010341.html')
        self.assertIn('State:&nbsp;&nbsp;MS&nbsp;', page)
        for other in ('Ms', '', 'Miss.', '/M', '1'):
            alt = page.replace('State:&nbsp;&nbsp;MS&nbsp;', 'State:&nbsp;&nbsp;' + other + '&nbsp;')
            self.assertEqual(dp._ms_facility(alt)['zip'], '38732', other)

    def test_grade_b_caps_at_89(self):
        row, fac, hist, insp = self._case('996442', '670570', 'B')
        self.assertEqual((insp['number'], insp['grade'], insp['date']), ('670570', 'B', '2026-10-05'))
        self.assertGreaterEqual(len(insp['items']), dp.MS_MIN_ITEMS)
        rec, why = dp._ms_build(row, fac, hist, insp)
        self.assertIsNone(why)
        # two corrected items would score 93; the state's B holds it at 89
        self.assertEqual((rec['risk_score'], rec['results']), (89, 'Grade B'))
        self.assertEqual(rec['violations'], [
            ['cross_contamination', 'priority', 'Food separated and protected (corrected during the inspection)'],
            ['food_handling', 'priority_foundation', 'Proper date marking and disposition (corrected during the inspection)']])
        self.assertEqual((rec['name'], rec['address'], rec['city'], rec['state'], rec['zip']),
                         ("Vowell's Marketplace", '403 South Church Street', 'Louisville', 'MS', '39339'))
        self.assertEqual(rec['source_id'], 'ms_670570')
        self.assertTrue(rec['source_url'].endswith('FacilityRecord.aspx?PimsID=996442'))

    def test_grade_c_caps_at_79_and_the_pest_item_is_not_an_f(self):
        row, fac, hist, insp = self._case('1005121', '670708', 'C')
        rec, why = dp._ms_build(row, fac, hist, insp)
        self.assertIsNone(why)
        self.assertEqual((rec['name'], rec['risk_score'], rec['results']), ('Kentucky Fried Chicken', 79, 'Grade C'))
        self.assertEqual(rec['violations'], [
            ['pest_control', 'core', 'Insects, rodents and animals not present; no unauthorized persons (not corrected)']])
        self.assertFalse(dp.has_active_pest_or_sewage(rec['violations'][0][2]))
        # a cited pest item of unnamed kind: pest chip and "Pests found", never an F
        self.assertEqual(jev_reader.cited_pest_item(rec['violations'][0][2]), 'pests_unspecified')
        self.assertFalse(jev_reader.names_vermin(rec['violations'][0][2]))

    def test_grade_a_is_clean(self):
        row, fac, hist, insp = self._case('1010341', '668185', 'A')
        rec, why = dp._ms_build(row, fac, hist, insp)
        self.assertIsNone(why)
        self.assertEqual((rec['name'], rec['risk_score'], rec['results'], rec['violations']), ('Sonic', 100, 'Grade A', []))

    def test_a_page_that_contradicts_itself_is_unread(self):
        row, fac, hist, insp = self._case('1010341', '668185', 'A')
        # another inspection's page
        other = dict(insp, number='1')
        self.assertEqual(dp._ms_build(row, fac, hist, other), (None, 'the page is another inspection'))
        # a letter B with nothing cited, an A with something cited
        self.assertEqual(dp._ms_build(row, fac, hist, dict(insp, grade='B'))[1], 'the cited items contradict the letter')
        key, status, _cos, _rep = insp['items'][0]
        cited = dict(insp, items=[(key, 'Not In Compliance', False, False)] + insp['items'][1:])
        self.assertEqual(dp._ms_build(row, fac, hist, cited)[1], 'the cited items contradict the letter')
        self.assertEqual(dp._ms_build(row, fac, hist, dict(insp, grade='X'))[1], 'letter X')
        # a page with too few item rows is not an inspection page
        page = _read('mississippi', 'inspection_668185_A.html')
        self.assertIsNone(dp._ms_inspection(page[:len(page) // 3]))

    def test_no_item_title_reads_as_a_pest_or_sewage_finding(self):
        self.assertEqual(len(dp.MS_ITEMS), 36)
        for title, tier in dp.MS_ITEMS.values():
            self.assertIn(tier, ('priority', 'priority_foundation', 'core'))
            for note in ('not corrected', 'repeat violation, not corrected', 'corrected during the inspection'):
                self.assertFalse(dp.has_active_pest_or_sewage(f'{title} ({note})'), title)
            self.assertNotIn('sewage', title.lower())

    def test_listing_path(self):
        self.assertEqual(
            dp._ms_listing_path(date(2026, 10, 1), date(2026, 10, 31)),
            'FacilityListingDates.aspx?Start_Date=10%2F01%2F2026&End_date=10%2F31%2F2026'
            '&s_ShowToPublic=Y&FacListingPageSize=10000')


class MichiganCountiesTest(unittest.TestCase):
    def _rows(self, *names):
        out = []
        for n in names:
            out += json.loads(_read('michigan', n))
        return out

    def _details(self, header_id):
        return dp._mi_decode(_read('michigan', f'details_{header_id}.json').encode('utf-8'))

    def test_only_routine_inspections_of_restaurants_ship(self):
        rows = self._rows('locations_washtenaw_2026-10-27.json')
        self.assertEqual(len(rows), 18)
        kept = [r['Name'] for r in rows if dp._mi_ships(r)]
        # 13 routine visits, five of them schools (shipped since 2026-12-09); the five follow-ups stay out
        self.assertEqual(len(kept), 13)
        self.assertIn('ARK, THE', kept)
        self.assertEqual(sum('SCHOOL' in n for n in kept), 5)
        oakland = self._rows('locations_oakland_2026-10-28_p0.json', 'locations_oakland_2026-10-28_p1.json')
        self.assertEqual(len(oakland), 28)
        types = {r['IncidentType'] for r in oakland if dp._mi_ships(r)}
        self.assertEqual(types, {'Routine'})
        # a consultation or a complaint investigation carries no lines: never a clean 100
        for t in ('Consultation', 'Complaint Investigation', 'Enforcement Follow-Up', 'Follow-Up', '60 Day',
                  'Follow Up Inspection', 'Priority Follow Up', 'Change of Ownership',
                  'New Owner (Application Received)'):
            self.assertFalse(dp._mi_ships({'Name': 'X GRILL', 'IncidentType': t}), t)
        self.assertTrue(dp._mi_ships({'Name': 'X GRILL', 'IncidentType': 'Routine Inspection'}))
        # Muskegon County's names for the same visits
        for t in ('FULL EVALUATION', 'SEASONAL EVALUATION'):
            self.assertTrue(dp._mi_ships({'Name': 'X GRILL', 'IncidentType': t}), t)
        for t in ('FOLLOW-UP EVALUATION', 'STFU', 'ReInspection', 'Follow Up Critical'):
            self.assertFalse(dp._mi_ships({'Name': 'X GRILL', 'IncidentType': t}), t)
        self.assertFalse(dp._mi_ships({'Name': 'OAKRIDGE UPPER ELEMENTARY SCHOOL', 'IncidentType': 'SCHOOL EVALUATION'}))
        self.assertFalse(dp._mi_ships({'Name': 'X GRILL', 'IncidentType': 'Routine', 'IsDeleted': '1'}))
        for name in ('HEAR.SAY BREWING + THEATER (STFU)', 'OUR SAVIOR LUTHERAN CHURCH', 'TACO MOBILE',
                     'CATHOLIC CENTRAL HIGH CONCESSION'):
            self.assertFalse(dp._mi_ships({'Name': name, 'IncidentType': 'Routine'}), name)
        # a school's own kitchen ships since 2026-12-09
        self.assertTrue(dp._mi_ships({'Name': 'OAKLEY PARK ELEMENTARY FOOD SERVIC', 'IncidentType': 'Routine'}))
        self.assertTrue(dp._mi_ships({'Name': "CHURCH'S CHICKEN", 'IncidentType': 'Routine'}))

    def test_record_scores_the_countys_own_tiers(self):
        row = [r for r in self._rows('locations_washtenaw_2026-10-27.json') if r['HeaderID'] == '882581'][0]
        rec, unknown = dp._mi_record(row, self._details(882581), 28)
        self.assertEqual(unknown, 0)
        self.assertEqual((rec['name'], rec['address'], rec['city'], rec['state'], rec['zip']),
                         ('La Marsa', '7049 Dexter Ann Arbor Rd', 'Dexter', 'MI', '48130'))
        self.assertEqual((rec['latitude'], rec['longitude']), (42.3261, -83.87))
        self.assertEqual([v[1] for v in rec['violations']], ['priority', 'priority_foundation', 'core', 'core'])
        self.assertEqual(rec['risk_score'], 91)                      # 100 - 5 - 2 - 1 - 1
        self.assertEqual((rec['source'], rec['source_id'], rec['inspection_date'], rec['inspection_type']),
                         ('Washtenaw County Health Department', 'sw_882581', '2026-10-27', 'Routine Inspection'))
        # the inspector's words ship, not the truncated code title
        self.assertTrue(rec['violations'][0][2].startswith('Observed chicken shawarma at 101'))
        clean_row = [r for r in self._rows('locations_washtenaw_2026-10-27.json') if r['HeaderID'] == '882462'][0]
        clean, _ = dp._mi_record(clean_row, self._details(882462), 28)
        self.assertEqual((clean['name'], clean['risk_score'], clean['violations']), ('The Ark', 100, []))

    def test_oakland_writes_the_observation_in_problems(self):
        rows = self._rows('locations_oakland_2026-10-28_p0.json', 'locations_oakland_2026-10-28_p1.json')
        row = [r for r in rows if r['HeaderID'] == '882119'][0]
        rec, _ = dp._mi_record(row, self._details(882119), 65)
        self.assertEqual((rec['city'], rec['risk_score'], rec['source']),
                         ('Farmington Hills', 86, 'Oakland County Health Division'))
        pest = rec['violations'][3]
        self.assertEqual(pest[1], 'priority_foundation')
        self.assertTrue(pest[2].startswith('Observed 6 live roaches on glue boards'))
        # a real observation still reaches the text rule
        self.assertTrue(dp.has_active_pest_or_sewage(pest[2]))
        row = [r for r in rows if r['HeaderID'] == '882118'][0]
        rec, _ = dp._mi_record(row, self._details(882118), 65)
        self.assertEqual((rec['city'], rec['risk_score'], len(rec['violations'])), ('Novi', 80, 7))

    def test_line_falls_back_to_a_neutral_title(self):
        base = {'Violation': '6-501.111', 'PfcFlag': 'C', 'Comments': '', 'Items': '', 'Problems': '', 'Locations': ''}
        # a pest title on its own is never shipped as the finding's text
        self.assertEqual(dp._mi_line(dict(base, ViolationCategory='6-501.111 - Controlling Pests.')),
                         ('core', 'Food Code 6-501.111'))
        self.assertEqual(dp._mi_line(dict(base, Violation='4-601.11', ViolationCategory='4-601.11 - Equipment Clean.')),
                         ('core', 'Equipment Clean'))
        self.assertEqual(dp._mi_line(dict(base, Items='Cold food item(s)', Problems='Stored above 41 degrees F',
                                          Locations='cooler', PfcFlag='P')),
                         ('priority', 'Cold food item(s); Stored above 41 degrees F; cooler'))
        self.assertEqual(dp._mi_line(dict(base, PfcFlag='F', Comments='NO PAPER TOWELS AT THE HAND SINK. PIC CORRECTED.')),
                         ('priority_foundation', 'No paper towels at the hand sink. PIC corrected.'))
        self.assertEqual(dp._mi_line(dict(base, PfcFlag='', Comments='Mop stored in the bucket'))[0], None)
        rec, unknown = dp._mi_record(
            {'HeaderID': '1', 'Name': 'X GRILL', 'Address': '1 MAIN ST', 'City': 'TROY', 'ZipCode': '480831234',
             'IncidentDate': '2026-10-01 00:00:00', 'Latitude': '0', 'Longitude': '0', 'Compliance': 'False'},
            [dict(base, PfcFlag='', Comments='Mop stored in the bucket')], 65)
        self.assertEqual((unknown, rec['zip'], rec['latitude'], rec['results']), (1, '48083', None, 'Non-Compliant'))

    def test_cities(self):
        self.assertEqual(dp._mi_city('TOWNSHIP OF WEST BLOOMFIELD', 65), 'West Bloomfield Township')
        self.assertEqual(dp._mi_city('COMMERCE TWP', 65), 'Commerce Township')
        self.assertEqual(dp._mi_city('VILLAGE OF MILFORD', 65), 'Milford')
        self.assertEqual(dp._mi_city('Novi City', 65), 'Novi')
        self.assertEqual(dp._mi_city('TRAVERSE CITY', 40), 'Traverse City')
        self.assertEqual(dp._mi_city('GARDEN CITY', 33), 'Garden City')

    def test_decode_accepts_windows_1252_bytes(self):
        self.assertEqual(dp._mi_decode(b'[{"Comments": "HELD AT 105\xb0F"}]'), [{'Comments': 'HELD AT 105\u00b0F'}])
        self.assertEqual(dp._mi_decode('[{"Comments": "105\u00b0F"}]'.encode('utf-8')), [{'Comments': '105\u00b0F'}])

    def test_day_rows_pages_until_a_short_page(self):
        pages = [json.loads(_read('michigan', f'locations_oakland_2026-10-28_p{i}.json')) for i in (0, 1)]
        calls = []

        def fake(action, **params):
            calls.append((action, params['County'], params['from_date'], params['to_date'], params['page']))
            return pages[params['page']]
        real, dp._mi_call = dp._mi_call, fake
        try:
            rows = dp._mi_day_rows(65, '2026-10-28')
        finally:
            dp._mi_call = real
        self.assertEqual(len(rows), 28)
        self.assertEqual(calls, [('get_locations', 65, '10/28/2026', '10/28/2026', 0),
                                 ('get_locations', 65, '10/28/2026', '10/28/2026', 1)])

    def test_each_county_has_its_own_window(self):
        now = dp.datetime(2026, 11, 30)
        saved = dp._FRESHNESS
        dp._FRESHNESS = {'sources': {'Allegan County Health Department': {'latest': '2025-12-09'},
                                     'Oakland County Health Division': {'latest': '2026-11-18'}}, 'groups': {}}
        try:
            # a county a year behind is read from 30 days before its own newest inspection
            self.assertEqual(dp._mi_window_start('Allegan County Health Department', '2026-11-17', now), '2025-11-09')
            self.assertEqual(dp._mi_window_start('Oakland County Health Division', '2026-11-17', now), '2026-10-19')
            # a county with no record yet: the group's window, never later than 30 days ago
            self.assertEqual(dp._mi_window_start('Wayne County Public Health Division', '2026-11-17', now), '2026-10-31')
            self.assertEqual(dp._mi_window_start('Wayne County Public Health Division', '2025-11-01', now), '2025-11-01')
            dp._FRESHNESS['sources']['Allegan County Health Department']['latest'] = '2024-01-01'
            self.assertEqual(dp._mi_window_start('Allegan County Health Department', '2026-11-17', now), '2025-10-26')
        finally:
            dp._FRESHNESS = saved

    def test_sources_are_registered(self):
        for _county, label in dp.MI_COUNTIES.values():
            self.assertIn(label, jev_reader.SOURCE_TIER_SCORE_SOURCES)
            self.assertIn(label, jev_reader.SOURCE_TIER_SOURCES)


class _FakeSearch:
    """searchFacilities as the portal answers it: SQL LIKE '<name>%' and
    '<zip>%' (character classes work), sorted by name, at most `cap` rows."""

    def __init__(self, rows, cap=50):
        self.rows, self.cap, self.calls = sorted(rows, key=lambda r: r['FacilityName']), cap, 0

    @staticmethod
    def _like(pattern):
        out, i = '', 0
        while i < len(pattern):
            if pattern[i] == '[':
                j = pattern.index(']', i)
                out += pattern[i:j + 1]
                i = j + 1
            else:
                out += re.escape(pattern[i])
                i += 1
        return re.compile(out, re.I)

    def __call__(self, site, what, body=None, **query):
        self.calls += 1
        name, zp = self._like(body.get('FacilityName', '')), self._like(body.get('Zip', ''))
        hits = [r for r in self.rows if name.match(r['FacilityName']) and zp.match(r['CityStateZip'].split()[-1])]
        return hits[:self.cap]


class EnvisionConnectTest(unittest.TestCase):
    """Snohomish County WA and Anchorage AK (Accela EnvisionConnect)."""

    def _json(self, name):
        return json.loads(_read('envisionconnect', name))

    def _enumerate(self, rows):
        fake, real = _FakeSearch(rows), dp._ec_call
        dp._ec_call = fake
        try:
            return dp._ec_enumerate('snohomish'), fake
        finally:
            dp._ec_call = real

    def test_a_capped_search_is_split_until_every_facility_is_listed(self):
        rows, n = [], 0

        def add(name, zp='98201'):
            nonlocal n
            n += 1
            rows.append({'FacilityId': f'FA{n:07d}', 'FacilityName': name, 'CityStateZip': f'EVERETT WA {zp}'})
        for i in range(70):
            add(f'SUBWAY #{i:05d}')
        add('SUBWAY')                              # named exactly a prefix 70 others share
        for i in range(60):
            add(f'THE {chr(65 + i % 26)}{i} CAFE')
        for i in range(40):
            add(f'{chr(65 + i % 26)} DINER {i}')
        for name in ("7-ELEVEN #1", "A & W", "O'BRIEN'S", 'CAFE [OLD]', 'TACO_TIME', '100% JUICE', 'É CAFE'):
            add(name)
        (found, searches), fake = self._enumerate(rows)
        self.assertEqual(len(found), len(rows))
        self.assertEqual(searches, fake.calls)
        self.assertGreater(searches, 100)

    def test_more_than_a_page_of_one_name_is_split_on_the_zip(self):
        rows = [{'FacilityId': f'FA{i:07d}', 'FacilityName': 'CANTEEN', 'CityStateZip': f'EVERETT WA 982{i % 9:02d}'}
                for i in range(130)]
        rows.append({'FacilityId': 'FA9', 'FacilityName': 'CANTEEN', 'CityStateZip': 'EVERETT WA (none)'})
        (found, _), _fake = self._enumerate(rows)
        self.assertEqual(len(found), 131)
        # 60 places of one name in one ZIP cannot be told apart: the list is incomplete, so the run fails
        stuck = [{'FacilityId': f'FA{i:07d}', 'FacilityName': 'CANTEEN', 'CityStateZip': 'EVERETT WA 98201'}
                 for i in range(60)]
        with self.assertRaises(RuntimeError):
            self._enumerate(stuck)

    def test_place_names_and_addresses(self):
        sno, anc = dp.EC_SITES['snohomish'], dp.EC_SITES['anchorage']
        place = lambda a, c, cfg: dp._ec_place({'Address': a, 'CityStateZip': c}, cfg)
        self.assertEqual(place('617 128TH ST 101 STE ', 'EVERETT WA 98204-6371 ', sno),
                         ('617 128th St Ste 101', 'Everett', '98204'))
        self.assertEqual(place('607 SE EVERETT MALL WAY A STE ', 'LYNWOOD WA 98208 ', sno),
                         ('607 SE Everett Mall Way Ste A', 'Lynnwood', '98208'))
        self.assertEqual(place('1 MAIN ST', 'MILL CREEK WA 98052-7 ', sno), ('1 Main St', 'Mill Creek', '98052'))
        rows = {r['FacilityName']: r for r in self._json('anc_search.json')}
        self.assertEqual(dp._ec_place(rows['JALAPENOS MEXICAN RESTAURANT ANCHORAGE'], anc)[1:], ('Anchorage', '99515'))
        self.assertEqual(dp._ec_place(rows["MAD MYRNA'S"], anc)[1:], ('Anchorage', '99501'))   # '(none) AK 99501'
        self.assertEqual(place('403 W NORTHERN LIGHTS BLVD ', 'ANCHORAGE AK 9903 ', anc)[1:], ('Anchorage', ''))
        self.assertEqual(place('1 A ST', 'FT RICHARDSON AK 99505 ', anc)[1], 'JBER')
        self.assertEqual(dp._ec_place(rows['CARRS #1807 - DELI'], anc)[1], 'Eagle River')

    def test_what_ships(self):
        anc, sno = dp.EC_SITES['anchorage'], dp.EC_SITES['snohomish']
        kept = [r['FacilityName'] for r in self._json('anc_search.json') if dp._ec_facility_ships(r, anc)]
        # a coffee hut at a fixed address stays; the food truck and the dispensary do not; the school
        # ships since 2026-12-09
        self.assertEqual(kept, ["JUDY'S CAFE", 'JALAPENOS MEXICAN RESTAURANT ANCHORAGE', "MAD MYRNA'S",
                                'BEAR MOUNTAIN ESPRESSO - FIXED MOBILE', 'KLATT ELEMENTARY SCHOOL',
                                'CARRS #1807 - DELI'])
        programs = self._json('sno_programs_FA0000134.json')
        self.assertEqual([(p['PE_DESCRIPTION'], dp._ec_program_ships(p, sno)) for p in programs],
                         [('SEATING 51-150 - HIGH RISK', True), ('CATERING ENDORSEMENT', False)])
        for pe in ('MOBILE FOOD VEHICLE - HIGH RISK', 'VENDING MACHINE', 'HIGH RISK CATERING',
                   'CAMP/PARK FOOD SERVICE SEASONAL', 'SCHOOL/YOUTH CONCESSION - LOW RISK'):
            self.assertFalse(dp._ec_program_ships({'ProgramCategory': 'FOOD', 'PE_DESCRIPTION': pe}, sno), pe)
        for pe in ('SEATING 0-151+ LOW RISK', 'SEATING > 151 - MEDIUM RISK', 'BAKERY', 'SCHOOL KITCHEN'):
            self.assertTrue(dp._ec_program_ships({'ProgramCategory': 'FOOD', 'PE_DESCRIPTION': pe}, sno), pe)
        for cat in ('POOL', 'COSMETOLOGY', 'QUASI-INSTITUTIONAL'):
            self.assertFalse(dp._ec_program_ships({'ProgramCategory': cat}, anc), cat)
        self.assertTrue(dp._ec_program_ships({'ProgramCategory': 'FOOD'}, anc))

    def test_snohomish_points_and_red_items(self):
        sno = dp.EC_SITES['snohomish']
        fac = self._json('sno_search_FA0000134.json')[0]
        clean = self._json('sno_inspections_PR0006766.json')[0]
        rec, why = dp._ec_record(sno, fac, clean)
        self.assertIsNone(why)
        self.assertEqual((rec['name'], rec['address'], rec['city'], rec['state'], rec['zip']),
                         ('Delta Hotel By Marriott Seattle Everett', '3105 Pine St', 'Everett', 'WA', '98201'))
        self.assertEqual((rec['risk_score'], rec['original_score'], rec['violations'], rec['inspection_date']),
                         (100, 0, [], '2026-04-22'))
        self.assertEqual((rec['source'], rec['inspection_type'], rec['metro']),
                         ('Snohomish County Health Department', 'Routine Inspection', ''))
        self.assertTrue(rec['source_id'].startswith('sno_'))
        rec, _ = dp._ec_record(sno, fac, self._json('sno_inspection_pest.json')[0])
        self.assertEqual((rec['original_score'], rec['risk_score']), (23, 77))     # 100 - the county's points
        # item 11 is red (food safety); 32, 42 and 43 are blue
        self.assertEqual([v[1] for v in rec['violations']], ['priority', 'core', 'core', 'core'])
        self.assertEqual((rec['priority_violations'], rec['core_violations']), (1, 3))
        texts = [v[2] for v in rec['violations']]
        self.assertTrue(texts[0].startswith('Proper disposition of returned, unsafe, or contaminated; proper date '
                                            'marking high risk for Listeria: No date marking is taking place.'))
        # the quoted rule ('(WAC 246-215-06550) ... free of infestations of insects, rodents ...') is not shipped
        self.assertFalse(any('WAC' in t or 'infestations' in t for t in texts))
        self.assertTrue(texts[1].startswith('Pests and animals: In the storage area/room there is rat feces'))
        self.assertTrue(dp.has_active_pest_or_sewage(texts[1]))
        self.assertFalse(any(dp.has_active_pest_or_sewage(t) for t in texts[:1] + texts[2:]))

    def test_item_titles_alone_are_not_findings(self):
        for scale, v in (('wa-points', {'violation_code': '32', 'v_memo': '',
                                        'violation_description': '32 - Insects, rodents, animals not present; '
                                                                 'entrance controlled'}),
                         ('wa-points', {'violation_code': '45', 'v_memo': 'Mop water is dumped outside.',
                                        'violation_description': '45 - Sewage, wastewater properly disposed'}),
                         ('score', {'violation_code': '0036', 'v_memo': 'Code text with no observation.',
                                    'violation_description': 'INSECTS, RODENTS, ANIMALS NOT PRESENT',
                                    'violation_degree': 'N', 'points': 1}),
                         ('score', {'violation_code': '0050', 'v_memo': None, 'violation_degree': 'C', 'points': 4,
                                    'violation_description': 'SEWAGE AND WASTE WATER PROPERLY DISPOSED'})):
            line = dp._ec_line(v, scale)
            self.assertFalse(dp.has_active_pest_or_sewage(line[2]), line)
        self.assertEqual(dp._ec_line({'violation_code': '45', 'v_memo': 'Mop water is dumped outside.',
                                      'violation_description': '45 - Sewage, wastewater properly disposed'},
                                     'wa-points')[1:], ['core', 'Wastewater properly disposed: Mop water is dumped outside.'])
        self.assertEqual(dp._ec_line({'violation_code': '21', 'v_memo': '',
                                      'violation_description': '21 - Proper cold holding temperatures (5 points if '
                                                               '42F to 45F) '}, 'wa-points')[1:],
                         ['priority', 'Proper cold holding temperatures'])

    def test_anchorage_score_and_critical_lines(self):
        anc = dp.EC_SITES['anchorage']
        fac = self._json('anc_search.json')[0]
        insp = self._json('anc_inspections_PR0000011.json')[0]
        rec, why = dp._ec_record(anc, fac, insp)
        self.assertIsNone(why)
        self.assertEqual((rec['name'], rec['address'], rec['city'], rec['state'], rec['zip']),
                         ("Judy's Cafe", '11620 Old Seward Hwy', 'Anchorage', 'AK', '99515'))
        self.assertEqual((rec['risk_score'], rec['original_score'], rec['inspection_type']), (86, 86, 'Regular'))
        self.assertEqual(100 - sum(v['points'] for v in insp['violations']), 86)
        self.assertEqual([v[1] for v in rec['violations']], ['priority'] * 4 + ['core'])
        # the code's text is left out; the inspector's words after '***' ship, in sentence case
        first = rec['violations'][0][2]
        self.assertTrue(first.startswith('Demonstration of knowledge: The person in charge was not able to provide'), first)
        self.assertNotIn('Alaska CHARR', first)
        self.assertNotIn('*', ''.join(v[2] for v in rec['violations']))

    def test_anchorage_ships_regular_and_reinspection_visits_only(self):
        anc = dp.EC_SITES['anchorage']
        fac = self._json('anc_search.json')[0]
        out = [(i['service'], dp._ec_record(anc, fac, i)) for i in self._json('anc_inspections_PR0000445.json')]
        self.assertEqual([(s, why) for s, (rec, why) in out if rec is None],
                         [('Opening', 'service Opening'), ('Complaint', 'service Complaint')])
        (rec, _), = [r for _s, r in out if r[0] is not None]
        self.assertEqual((rec['inspection_type'], rec['risk_score'], rec['total_violations']), ('Regular', 73, 14))
        pest = [v[2] for v in rec['violations'] if v[2].startswith('Pests and animals: ')]
        self.assertEqual(len(pest), 1)
        self.assertTrue(dp.has_active_pest_or_sewage(pest[0]))       # the inspector names live roaches
        self.assertEqual(dp._ec_record(anc, fac, dict(out[0][1][0] or {}, activity_date=None))[1], 'no date')

    def test_alaska_pins_sit_in_alaska_only(self):
        self.assertTrue(dp.coords_plausible(61.2181, -149.9003, 'AK'))
        self.assertTrue(dp.coords_plausible(61.2181, -149.9003, 'Alaska'))
        self.assertFalse(dp.coords_plausible(32.78, -96.80, 'AK'))
        self.assertFalse(dp.coords_plausible(21.31, -157.86, 'AK'))
        self.assertFalse(dp.coords_plausible(61.2181, -149.9003, 'WA'))
        self.assertTrue(dp.coords_plausible(47.98, -122.20, 'WA'))

    def test_sources_are_registered(self):
        for site in dp.EC_SITES.values():
            self.assertIn(site['source'], jev_reader.SOURCE_TIER_SOURCES)
            if site['scale'] in ('ca-degree', 'oh-critical'):   # no published score: ours, from the marks
                self.assertIn(site['source'], jev_reader.SOURCE_TIER_SCORE_SOURCES)
                continue
            self.assertNotIn(site['source'], jev_reader.SOURCE_TIER_SCORE_SOURCES)
            self.assertEqual(jev_reader.score_policy(site['source'], 5), 'official')
        self.assertEqual(dp.fetch_snohomish.__doc__[:16], 'Snohomish County')


class ClayCountyTest(unittest.TestCase):
    """Clay County MO (Paragon Inspections Online, like Kansas City and Platte)."""

    def test_config_and_policy(self):
        cfg = dp.IO_PORTALS['clay']
        self.assertEqual(cfg['db'], 'mo/clayliberty/inspect.nsf')
        self.assertEqual((cfg['state'], cfg['default_city']), ('MO', 'Liberty'))
        self.assertFalse(cfg['grade'])
        self.assertEqual(cfg['city_map']['Nkc'], 'North Kansas City')
        self.assertIn(cfg['source'], jev_reader.SOURCE_TIER_SOURCES)
        self.assertIn(cfg['source'], jev_reader.SOURCE_TIER_SCORE_SOURCES)
        prefixes = [c['prefix'] for c in dp.IO_PORTALS.values()]
        self.assertEqual(len(prefixes), len(set(prefixes)), 'source ids must not collide')

    def test_dispatch_and_weekly_run(self):
        with mock.patch.object(dp, '_fetch_paragon', return_value=[]) as f:
            dp.fetch_clay(since_date='2026-11-01')
        f.assert_called_once_with('clay', '2026-11-01', None)
        with open(os.path.join(os.path.dirname(__file__), '..', '.github', 'workflows',
                               'refresh-data.yml')) as f:
            sunday = next(l for l in f.read().splitlines() if l.strip().startswith('SUNDAY='))
        self.assertIn(' clay ', sunday)


class LakeCountyILTest(unittest.TestCase):
    """Lake County IL (Tyler healthinspections.us: letter search, facility
    histories, reports that state each provision's tier)."""

    def setUp(self):
        dp._FRESHNESS_HOLDS.pop(dp.LAKE_SOURCE, None)
        dp._GROUP_STATUS.pop(dp.LAKE_GROUP, None)

    tearDown = setUp

    def test_search_rows_and_facility_history(self):
        rows = dp._lake_rows(_read('lake_il', 'search_D_november.html'))
        self.assertEqual(len(rows), 24)
        self.assertEqual(rows[:2], [('59592', "DADA'S SOUL"), ('4345', 'DAIRY QUEEN')])
        self.assertIsNone(dp._lake_rows('<html>Server Error</html>'))
        fac = dp._lake_facility(_read('lake_il', 'facility_4345.html'))
        self.assertEqual((fac['name'], fac['address'], fac['city'], fac['zip']),
                         ('DAIRY QUEEN', '306 S MAIN ST', 'WAUCONDA', '60084'))
        self.assertEqual(fac['inspections'][:2], [('5885526', '2026-11-05', 'Routine'),
                                                  ('5885269', '2026-05-14', 'Routine/Educational')])
        self.assertEqual(len(fac['inspections']), 5)
        self.assertIsNone(dp._lake_facility('<html>nothing</html>'))
        # five pages of the first backfill printed no ZIP ("MUNDELEIN, IL") or
        # no town (", IL 60047"): the first still reads, the second has no
        # town to be filed under and is left out by the fetch, not held
        page = _read('lake_il', 'facility_4345.html')
        self.assertIn('WAUCONDA, IL 60084</i>', page)
        no_zip = dp._lake_facility(page.replace('WAUCONDA, IL 60084</i>', 'WAUCONDA, IL </i>'))
        self.assertEqual((no_zip['city'], no_zip['zip']), ('WAUCONDA', ''))
        no_town = dp._lake_facility(page.replace('WAUCONDA, IL 60084</i>', ', IL 60084</i>'))
        self.assertEqual((no_town['city'], no_town['zip']), ('', '60084'))

    def test_only_routine_visits_ship(self):
        for t in ('Routine', 'Routine/Educational'):
            self.assertTrue(dp.LAKE_ROUTINE_RE.match(t), t)
        for t in ('Follow-up', 'Complaint', 'Opening', 'Closed facility', ''):
            self.assertFalse(dp.LAKE_ROUTINE_RE.match(t), t)
        self.assertTrue(dp.LAKE_CLOSED_TYPE_RE.match('Closed facility'))
        self.assertTrue(dp._lake_ships('DAIRY QUEEN'))
        # a child-care kitchen ships since 2026-12-09
        self.assertTrue(dp._lake_ships('KIDDIE ACADEMY'))
        for name in ('SHARING HANDS SOUP KITCHEN AND FOOD PANTRY', 'DOLLAR TREE #4880',
                     'GATEWAY HOUSE FOUNDATION'):
            self.assertFalse(dp._lake_ships(name), name)

    def test_report_states_the_tier_and_ships_the_inspectors_words(self):
        report, why = dp._lake_report(_read('lake_il', 'report_5885526_routine.html'))
        self.assertEqual(why, '')
        self.assertEqual(report['date'], '2026-11-05')
        self.assertEqual(report['out'], {28, 38, 54, 55})
        self.assertEqual([(l[0], l[1], l[2]) for l in report['lines']],
                         [(28, 'priority', '7-204.11'), (38, 'core', '6-501.111 (A) (B) (D)'),
                          (54, 'core', '5-501.13(A)'), (55, 'core', '6-501.114'), (55, 'core', '6-501.12')])
        fac = dp._lake_facility(_read('lake_il', 'facility_4345.html'))
        rec, unknown = dp._lake_record(fac, fac['inspections'][0], report)
        self.assertEqual(unknown, 0)
        self.assertEqual((rec['name'], rec['address'], rec['city'], rec['state'], rec['zip']),
                         ('Dairy Queen', '306 S Main St', 'Wauconda', 'IL', '60084'))
        self.assertEqual((rec['priority_violations'], rec['priority_foundation_violations'],
                          rec['core_violations'], rec['risk_score']), (1, 0, 4, 91))
        self.assertEqual(rec['source_id'], 'lkil_5885526')
        self.assertIsNone(rec['original_score'])
        pest = rec['violations'][1][2]
        self.assertTrue(pest.startswith('Drain flies are observed throughout the facility.'))
        # the provision's text names every pest and is never shipped
        self.assertFalse(any('PREMISES shall be maintained free of insects, rodents' in v[2]
                             for v in rec['violations']))
        other, why = dp._lake_report(_read('lake_il', 'report_5961263_routine.html'))
        self.assertEqual(why, '')
        self.assertEqual(sorted(l[1] for l in other['lines']),
                         ['core', 'core', 'priority', 'priority_foundation', 'priority_foundation',
                          'priority_foundation'])

    def test_a_report_that_does_not_add_up_is_unread(self):
        page = _read('lake_il', 'report_5885526_routine.html')
        # a note that the place went out of business has no compliance grid
        closed, why = dp._lake_report(_read('lake_il', 'report_5930202_closed.html'))
        self.assertIsNone(closed)
        self.assertIn('compliance marks', why)
        # one cited row gone: the rows no longer match the grid
        i = page.index('6-501.111 (A) (B) (D)')
        start = page.rfind('<table', 0, i)
        end = page.index('</table>', i) + len('</table>')
        self.assertEqual(dp._lake_report(page[:start] + page[end:]), (None, 'the cited rows are not the items marked out'))
        # the header count no longer matches the grid
        bad = dp.LAKE_RF_COUNT_RE.sub(lambda m: m.group(0)[:-1] + '4', page, count=1)
        self.assertEqual(dp._lake_report(bad)[1], 'the risk factor count is not the number of OUT items')
        self.assertEqual(dp._lake_report('<html></html>')[0], None)

    def test_fetch_ships_routine_visits_and_holds_an_unread_report(self):
        facility = _read('lake_il', 'facility_4345.html')
        report = _read('lake_il', 'report_5885526_routine.html')

        def get(url):
            if 'permitDetailID=4345' in url:
                return facility
            if 'inspectionID=5885526' in url:
                return report
            raise dp.requests.RequestException('HTTP 500')

        def letter(letter, start, end):
            return {'4345': 'DAIRY QUEEN', '59283': 'DOLLAR TREE #4880'} if letter == 'D' else {}

        with mock.patch.object(dp, '_lake_get', side_effect=get), \
                mock.patch.object(dp, '_lake_letter', side_effect=letter), \
                mock.patch.object(dp, 'LAKE_WORKERS', 1):
            recs = dp.fetch_lake_il(since_date='2026-11-01')
            self.assertEqual([(r['inspection_date'], r['inspection_type'], r['risk_score']) for r in recs],
                             [('2026-11-05', 'Routine', 91)])
            self.assertNotIn(dp.LAKE_SOURCE, dp._FRESHNESS_HOLDS)
            # a facility whose page prints no town is left out: no hold, no red run
            no_town = facility.replace('WAUCONDA, IL 60084</i>', ', IL 60084</i>')
            with mock.patch.object(dp, '_lake_get', side_effect=lambda url: no_town
                                   if 'permitDetailID' in url else get(url)):
                self.assertEqual(dp.fetch_lake_il(since_date='2026-11-01'), [])
            self.assertNotIn(dp.LAKE_SOURCE, dp._FRESHNESS_HOLDS)
            self.assertNotIn(dp.LAKE_GROUP, dp._GROUP_STATUS)
            # a longer window reaches the May visit, whose report cannot be read
            recs = dp.fetch_lake_il(since_date='2026-05-01')
        self.assertEqual([r['inspection_date'] for r in recs], ['2026-11-05'])
        self.assertEqual(list(dp._FRESHNESS_HOLDS[dp.LAKE_SOURCE]), ['2026-05-14|5885269'])
        # one unread report is held, not a red run; an unread facility page is
        self.assertNotIn(dp.LAKE_GROUP, dp._GROUP_STATUS)
        with mock.patch.object(dp, '_lake_get', side_effect=get), \
                mock.patch.object(dp, '_lake_letter', return_value={'4345': 'DAIRY QUEEN', '777': 'TACO PLACE'}), \
                mock.patch.object(dp, 'LAKE_WORKERS', 1), mock.patch.object(dp, 'LAKE_LETTERS', 'D'):
            recs = dp.fetch_lake_il(since_date='2026-11-01')
        self.assertEqual(len(recs), 1)
        self.assertEqual(dp._GROUP_STATUS[dp.LAKE_GROUP][0], 'error')
        self.assertTrue(any(k.endswith('|facility:777') for k in dp._FRESHNESS_HOLDS[dp.LAKE_SOURCE]))

    def test_registered(self):
        self.assertIn(dp.LAKE_SOURCE, jev_reader.SOURCE_TIER_SOURCES)
        self.assertIn(dp.LAKE_SOURCE, jev_reader.SOURCE_TIER_SCORE_SOURCES)
        self.assertEqual(jev_reader.tier_policy(dp.LAKE_SOURCE), 'fixed')
        with open(os.path.join(os.path.dirname(__file__), '..', '.github', 'workflows',
                               'refresh-data.yml')) as f:
            sunday = next(l for l in f.read().splitlines() if l.strip().startswith('SUNDAY='))
        self.assertIn(' lakeil ', sunday)


class CamdenCountyNJTest(unittest.TestCase):
    """Camden County NJ (Tyler healthinspections.us, New Jersey form F-35)."""

    def setUp(self):
        dp._FRESHNESS_HOLDS.pop(dp.CAM_SOURCE, None)
        dp._GROUP_STATUS.pop(dp.CAM_GROUP, None)

    tearDown = setUp

    def test_search_rows_carry_the_newest_inspection(self):
        page = _read('camden_nj', 'search_2026-11_p1.html')
        self.assertEqual(dp.CAM_MATCHED_RE.search(page).group(1), '136')
        rows = dp.CAM_ROW_RE.findall(page)
        self.assertEqual(len(rows), 10)
        self.assertEqual(rows[2], ('1666', '459389', 'ACME MARKETS', 'Food', '11/20/2026'))
        last = _read('camden_nj', 'search_2026-06_p31.html')
        self.assertEqual(len(dp.CAM_ROW_RE.findall(last)), 9)

        def get(url, referer=None):
            return page if 'start=1&' in url else last
        with mock.patch.object(dp, '_lake_get', side_effect=get):
            # 19 rows for the 136 the site states: the pages do not add up
            with mock.patch.object(dp, 'CAM_MAX_PAGES', 2):
                with self.assertRaises(RuntimeError):
                    dp._cam_chunk('2026-11-01', '2026-11-30')
        with mock.patch.object(dp, '_lake_get', return_value=last.replace('309 Facilities matched', '9 Facilities matched')):
            got = dp._cam_chunk('2026-06-01', '2026-06-30')
        self.assertEqual(len(got), 9)
        self.assertTrue(all(len(v) == 3 and v[2].startswith('2026-06-') for v in got.values()))
        with mock.patch.object(dp, '_lake_get', return_value='<html>0 Facilities matched</html>'):
            self.assertEqual(dp._cam_chunk('2026-06-01', '2026-06-30'), {})
        with mock.patch.object(dp, '_lake_get', return_value='<html>Server Error</html>'):
            with self.assertRaises(dp.requests.RequestException):
                dp._cam_chunk('2026-06-01', '2026-06-30')

    def test_facility_page(self):
        fac = dp._cam_facility(_read('camden_nj', 'facility_1666_last_three.html'))
        self.assertEqual((fac['name'], fac['address'], fac['city'], fac['zip']),
                         ('ACME MARKETS', '40 WALNUT ST', 'HADDONFIELD', '08033'))
        self.assertEqual(fac['inspections'], [('459389', '2026-11-20', 'Conditionally Satisfactory'),
                                              ('444081', '2024-09-04', 'Satisfactory')])
        self.assertIsNone(dp._cam_facility('<html>nothing</html>'))
        self.assertEqual(dp._cam_city('GLOUCESTER TWP.'), 'Gloucester Township')
        self.assertEqual(dp._cam_city('BERLIN BORO'), 'Berlin')
        self.assertEqual(dp._cam_city('CHERRY HILL'), 'Cherry Hill')

    def test_report_and_the_evaluation_cap(self):
        page = _read('camden_nj', 'report_459389_initial.html')
        report, why = dp._cam_report(page)
        self.assertEqual(why, '')
        self.assertEqual((report['date'], report['activity'], report['evaluation'], report['marks']),
                         ('2026-11-20', 'Initial Inspection', 'Conditionally Satisfactory', 24))
        self.assertEqual(report['out'], {1, 17, 30, 32})
        self.assertEqual([(l[0], l[1]) for l in report['lines']],
                         [(1, '8:24-2.1 (b)'), (17, '8:24-3.5(f)2'), (30, '8:24-4.1(e)'), (32, '8:24-6.2(k)2')])
        fac = dp._cam_facility(_read('camden_nj', 'facility_1666_last_three.html'))
        rec = dp._cam_record(fac, fac['inspections'][0], report)
        # item 1 PF, 17 (cold holding) P, 30 and 32 core: 100 - 5 - 2 - 2 = 91, capped at 79 by the evaluation
        self.assertEqual([v[1] for v in rec['violations']], ['priority_foundation', 'priority', 'core', 'core'])
        self.assertEqual((rec['risk_score'], rec['results'], rec['inspection_type']),
                         (79, 'Conditionally Satisfactory', 'Initial Inspection'))
        self.assertEqual((rec['name'], rec['city'], rec['state'], rec['source_id']),
                         ('Acme Markets', 'Haddonfield', 'NJ', 'cmnj_459389'))
        ok = dict(report, evaluation='Satisfactory')
        self.assertEqual(dp._cam_record(fac, fac['inspections'][0], ok)['risk_score'], 91)
        closed = dict(report, evaluation='Unsatisfactory')
        self.assertEqual(dp._cam_record(fac, fac['inspections'][0], closed)['risk_score'], 65)
        # the visit is dated the day the county lists it, the report's first day may be earlier
        self.assertEqual(dp._cam_record(fac, ('459389', '2026-11-23', ''), report)['inspection_date'], '2026-11-23')
        self.assertTrue(dp._cam_same_visit('2026-11-20', '2026-11-23'))
        self.assertFalse(dp._cam_same_visit('2026-11-20', '2026-11-19'))
        self.assertFalse(dp._cam_same_visit('2026-10-20', '2026-11-23'))

    def test_item_tiers(self):
        self.assertEqual(set(dp.CAM_ITEM_FDA), set(range(1, 54)))
        self.assertEqual(dp._cam_item_tier(17, 'x'), 'priority')              # cold holding
        self.assertEqual(dp._cam_item_tier(2, 'x'), 'core')                   # certified manager
        self.assertEqual(dp._cam_item_tier(45, 'x'), 'priority_foundation')   # warewashing, test strips
        self.assertEqual(dp._cam_item_tier(52, 'x'), 'core')                  # signs
        self.assertEqual(dp._cam_item_tier(46, 'Leak under the three compartment sink'), 'core')
        self.assertEqual(dp._cam_item_tier(46, 'No backflow prevention device on the mop sink'), 'priority')
        self.assertEqual(dp._cam_item_tier(47, 'x'), 'priority')              # sewage

    def test_a_report_that_does_not_add_up_is_unread(self):
        page = _read('camden_nj', 'report_459389_initial.html')
        # an item marked out with no remark ships under the form's title
        i = page.index('8:24-4.1(e)')
        start, end = page.rfind('<tr>', 0, i), page.index('</tr>', i) + len('</tr>')
        report, why = dp._cam_report(page[:start] + page[end:])
        self.assertEqual(why, '')
        self.assertEqual([(l[0], l[2]) for l in report['lines'] if l[0] == 30],
                         [(30, 'Wiping cloths properly used & stored')])
        # the pest item never ships its title ("Presence of insects/rodents minimized ...")
        i = page.index('8:24-6.2(k)2')
        start, end = page.rfind('<tr>', 0, i), page.index('</tr>', i) + len('</tr>')
        report, why = dp._cam_report(page[:start] + page[end:])
        self.assertEqual([l[2] for l in report['lines'] if l[0] == 32], ['Form item 32 marked out'])
        # a remark for an item the grid does not mark out: unread
        bad = page.replace('>\n17<br />', '>\n18<br />', 1)
        self.assertNotEqual(bad, page)
        self.assertEqual(dp._cam_report(bad), (None, 'a remark row cites an item the grid does not mark out'))
        self.assertEqual(dp._cam_report('<html></html>')[0], None)

    def test_fetch_reads_the_search_rows_inspection_too(self):
        facility = _read('camden_nj', 'facility_1666_last_three.html')
        report = _read('camden_nj', 'report_459389_initial.html')
        # the page lists an older visit only; the search row names the newest
        stale = facility.replace('inspectionID=459389', 'inspectionID=400001').replace('11/20/2026', '11/20/2023')

        def get(url, referer=None):
            if 'permitID=1666' in url:
                return stale
            if 'permitID=9' in url:
                raise dp.requests.RequestException('HTTP 500')
            if 'inspectionID=459389' in url:
                return report
            raise dp.requests.RequestException('HTTP 404')

        with mock.patch.object(dp, '_lake_get', side_effect=get), mock.patch.object(dp, 'CAM_WORKERS', 1), \
                mock.patch.object(dp, '_cam_chunk', return_value={
                    '1666': ('ACME MARKETS', '459389', '2026-11-20'),
                    '77': ('SHARING HANDS FOOD PANTRY', '1', '2026-11-20')}):
            recs = dp.fetch_camden_nj(since_date='2026-11-01')
            self.assertEqual([(r['inspection_date'], r['risk_score']) for r in recs], [('2026-11-20', 79)])
            self.assertNotIn(dp.CAM_SOURCE, dp._FRESHNESS_HOLDS)
            self.assertNotIn(dp.CAM_GROUP, dp._GROUP_STATUS)
        with mock.patch.object(dp, '_lake_get', side_effect=get), mock.patch.object(dp, 'CAM_WORKERS', 1), \
                mock.patch.object(dp, '_cam_chunk', return_value={
                    '1666': ('ACME MARKETS', '459389', '2026-11-20'), '9': ('TACO PLACE', '5', '2026-11-21')}):
            recs = dp.fetch_camden_nj(since_date='2026-11-01')
        self.assertEqual(len(recs), 1)
        self.assertEqual(dp._GROUP_STATUS[dp.CAM_GROUP][0], 'error')
        self.assertTrue(any(k.endswith('|facility:9') for k in dp._FRESHNESS_HOLDS[dp.CAM_SOURCE]))

    def test_registered(self):
        self.assertIn(dp.CAM_SOURCE, jev_reader.SOURCE_TIER_SOURCES)
        self.assertIn(dp.CAM_SOURCE, jev_reader.SOURCE_TIER_SCORE_SOURCES)
        with open(os.path.join(os.path.dirname(__file__), '..', '.github', 'workflows',
                               'refresh-data.yml')) as f:
            sunday = next(l for l in f.read().splitlines() if l.strip().startswith('SUNDAY='))
        self.assertIn(' camdennj ', sunday)


class MadisonCountyINTest(unittest.TestCase):
    ROW = {'id': 'OTc=', 'name': "PAT'S HIDEAWAY",
           'mapAddress': '2017 WEST 8TH STREET \r\nANDERSON, IN 46016 ',
           'columns': {'0': '2017 WEST 8TH STREET \r\nANDERSON, IN 46016 ',
                       '1': 'Last Inspection Date: 11-19-2026'}}

    def setUp(self):
        self.hist = json.loads(_read('madison_in', 'history_97.json'))
        self.day = (json.loads(_read('madison_in', 'search_2026-10-28_p0.json')) +
                    json.loads(_read('madison_in', 'search_2026-10-28_p1.json')))

    def test_violations(self):
        v = dp._mad_violations({
            '0': ['23 - proper date marking and disposition', 'Violation Code: 214(a),(b),or(c)',
                  'Inspector Comments: No date marking on chili '],
            '1': ['53 - toilet facilities: properly constructed, supplied, & cleaned',
                  'Violation Code: 420(a)or(b)', 'Inspector Comments: No self-closing doors '],
            '2': ['53 - toilet facilities: properly constructed, supplied, & cleaned',
                  'Violation Code: 394(a)', "Inspector Comments: No covered trash can "],
            '3': ['51 - plumbing installed; proper backflow devices', 'Violation Code: 320',
                  'Inspector Comments: Faucet drips ']})
        # one line per form item, the code reference dropped, the words kept
        self.assertEqual(len(v), 3)
        self.assertEqual(v[0][2], 'Proper date marking and disposition: No date marking on chili')
        self.assertNotIn('Violation Code', ' '.join(x[2] for x in v))
        self.assertIn('No self-closing doors No covered trash can', v[2][2])
        self.assertEqual(v[1][1], 'core')            # plumbing with no backflow in the inspector's words
        self.assertEqual(v[0][1], dp.CO_ITEM_TIERS[23])
        # a line from before the county adopted the form (a rule section number) falls to keywords
        old = dp._mad_violations({'0': ['310 - cleaning ventilation systems', 'Violation Code: 310',
                                        'Inspector Comments: Vents soiled']})
        self.assertEqual(len(old), 1)
        self.assertEqual(dp._mad_violations({}), [])
        self.assertIsNone(dp._mad_violations({'0': ['not an item line']}))
        self.assertIsNone(dp._mad_violations(None))

    def test_build_from_fixture(self):
        recs, holds = dp._mad_build(self.ROW, self.hist, '2025-11-01', '2026-11-19')
        self.assertEqual(holds, [])
        self.assertEqual([r['inspection_date'] for r in recs], ['2026-11-19', '2026-06-16', '2025-12-18'])
        first = recs[0]
        self.assertEqual((first['name'], first['address'], first['city'], first['state'], first['zip'], first['metro']),
                         ("Pat's Hideaway", '2017 West 8Th Street', 'Anderson', 'IN', '46016', ''))
        self.assertEqual(first['source_id'], 'mdin_25526')
        self.assertTrue(first['source_url'].startswith('https://madison-in.healthinspections.us/_templates/'))
        self.assertEqual(first['total_violations'], 8)          # nine cited lines, item 53 cited twice
        self.assertEqual(first['risk_score'], 100 - 5 * first['priority_violations']
                         - 2 * first['priority_foundation_violations'] - first['core_violations'])
        for r in recs:
            self.assertEqual(r['inspection_type'], 'Routine')
            for cat, tier, text in r['violations']:
                self.assertIn(tier, ('priority', 'priority_foundation', 'core'))
                self.assertNotIn('Inspector Comments', text)

    def test_listed_day_must_be_in_the_history(self):
        # the list says 11-19 and the history does not hold it yet: held, like Georgia's
        recs, holds = dp._mad_build(self.ROW, self.hist[1:], '2025-11-01', '2026-11-19')
        self.assertEqual(holds, ['2026-11-19'])
        self.assertEqual(len(recs), 2)

    def test_follow_ups_and_unreadable_visits(self):
        hist = json.loads(json.dumps(self.hist[:2]))
        hist[0]['columns']['1'] = 'Inspection Purpose: Follow-Up'
        hist[0]['violations'] = {}
        recs, holds = dp._mad_build(self.ROW, hist, '2025-11-01', '2026-11-19')
        # a follow-up that lists nothing is not a clean 100
        self.assertEqual([r['inspection_date'] for r in recs], ['2026-06-16'])
        self.assertEqual(holds, [])
        hist[1]['violations'] = {'0': ['no item number here']}
        recs, holds = dp._mad_build(self.ROW, hist, '2025-11-01', '2026-11-19')
        self.assertEqual((recs, holds), ([], ['2026-06-16']))

    def test_names_left_out(self):
        for name in ("ZION BROTHERS SUBS AND PIZZA'S - MOBILE UNIT", 'FIRST BAPTIST CHURCH'):
            row = dict(self.ROW, name=name)
            self.assertEqual(dp._mad_build(row, self.hist, '2025-11-01', '2026-11-19'), ([], []), name)
        # school and day-care kitchens ship since 2026-12-09
        for name in ('VILLAGE PANTRY #5375 - W. CROSS ST', 'PENDLETON PANTRY', 'AMERICAN LEGION POST #212 - LAPEL',
                     'ELWOOD JR SR HIGH SCHOOL', 'ANDERSON PREPARATORY ACADEMY 6-12 DAYCARE'):
            row = dict(self.ROW, name=name)
            self.assertEqual(len(dp._mad_build(row, self.hist, '2025-11-01', '2026-11-19')[0]), 3, name)

    def test_day_list_is_not_in_id_order(self):
        self.assertEqual(len(self.day), 7)
        self.assertIn('out of id order', dp._tp_order_problem(self.day, '2026-10-28'))
        self.assertEqual(dp._tp_order_problem(self.day, '2026-10-28', id_order=False), '')
        self.assertIn('listed twice', dp._tp_order_problem(self.day + self.day[:1], '2026-10-28', id_order=False))
        self.assertIn('not 2026-10-29', dp._tp_order_problem(self.day, '2026-10-29', id_order=False))

    def _day_rows(self, reads):
        """Run _tp_day_rows over `reads`, a list of day lists (one per read)."""
        pages = []
        for rows in reads:
            pages += [rows[i:i + 5] for i in range(0, len(rows), 5)] + [[]]
        calls = iter(pages)
        cfg = {'api': dp.MAD_API, 'portal': dp.MAD_PORTAL, 'group': dp.MAD_GROUP, 'unordered': True,
               'day_filters': lambda day: {'keyword': '', 'from': day, 'to': day}}
        with mock.patch.object(dp, '_tp_get_json', side_effect=lambda *a, **k: next(calls)), \
                mock.patch.object(dp, 'TP_DELAY', 0):
            rows = dp._tp_day_rows(None, cfg, '2026-10-28')
        return rows, len(list(calls))

    def test_unordered_day_is_read_twice(self):
        rows, left = self._day_rows([self.day, self.day])
        self.assertEqual((len(rows), left), (7, 0))
        # a row lost on the first read: the second and third reads agree
        rows, left = self._day_rows([self.day[:6], self.day, self.day])
        self.assertEqual((len(rows), left), (7, 0))
        # an empty day needs no second read
        rows, left = self._day_rows([[], self.day])
        self.assertEqual(rows, [])
        with self.assertRaises(RuntimeError):
            self._day_rows([self.day[:6], self.day, self.day[:5], self.day])

    def test_fetch_config(self):
        with mock.patch.object(dp, '_tp_fetch', return_value=[]) as tp:
            dp.fetch_madison_in(since_date='2026-11-01')
        cfg = tp.call_args[0][0]
        # both bounds are inclusive on this tenant: a single day is from = to
        self.assertEqual(cfg['day_filters']('2026-11-19'),
                         {'keyword': '', 'permitType': 'Retail Food', 'from': '2026-11-19', 'to': '2026-11-19'})
        self.assertTrue(cfg['unordered'])
        self.assertEqual((cfg['group'], cfg['source']), (dp.MAD_GROUP, dp.MAD_SOURCE))

    def test_registered(self):
        self.assertIn(dp.MAD_SOURCE, jev_reader.SOURCE_TIER_SOURCES)
        self.assertIn(dp.MAD_SOURCE, jev_reader.SOURCE_TIER_SCORE_SOURCES)
        with open(os.path.join(os.path.dirname(__file__), '..', '.github', 'workflows',
                               'refresh-data.yml')) as f:
            sunday = next(l for l in f.read().splitlines() if l.strip().startswith('SUNDAY='))
        self.assertIn(' madisonin ', sunday)


class CambridgeTest(unittest.TestCase):
    def setUp(self):
        self.by = {}
        for r in json.loads(_read('cambridge', 'rows_sample.json')):
            self.by.setdefault(r['id'], []).append(r)

    def test_clean_case_is_a_row_with_no_code(self):
        rec, why = dp._camb_build(self.by['1335420'])
        self.assertIsNone(why)
        self.assertEqual((rec['name'], rec['city'], rec['state'], rec['risk_score'], rec['violations']),
                         ('Van Leeuwen Ice Cream', 'Cambridge', 'MA', 100, []))
        self.assertEqual(rec['results'], 'No violations cited')
        self.assertEqual(rec['source_id'], 'cambridge_1335420')
        self.assertEqual(len(rec['zip']), 5)
        self.assertTrue(rec['latitude'] and rec['longitude'])

    def test_every_comment_ships_and_each_provision_scores_once(self):
        # Dig Inn, 2026-09-15 (shape of the city's rows): three comments under
        # one cold-holding provision, two under a cleaning one. Until
        # 2026-12-09 only the first comment of a provision shipped.
        base = dict(self.by['1335420'][0], id='1485071', business_name='Dig Inn', case_open_date='2026-09-15T00:00:00.000')
        rows = [dict(base, code_number=code, code_description=title, inpector_comments=words)
                for code, title, words in (
                    ('3-501.16 (A)(2) and (B)', 'Time/Temperature Control for Safety Food, Hot and Cold Holding (P)',
                     '2 door flip top found at 50F.'),
                    ('3-501.16 (A)(2) and (B)', 'Time/Temperature Control for Safety Food, Hot and Cold Holding (P)',
                     '2 door worktop refrigerator found at 67F.'),
                    ('3-501.16 (A)(2) and (B)', 'Time/Temperature Control for Safety Food, Hot and Cold Holding (P)',
                     'Single door flip top found at 47-48F.'),
                    ('4-601.11 (A)', 'Equipment, Food-Contact Surfaces (Pf)', 'Dishwasher found soiled in buildup.'),
                    ('4-601.11 (A)', 'Equipment, Food-Contact Surfaces (Pf)', 'No sanitizer buckets made.'),
                    ('4-601.11 (A)', 'Equipment, Food-Contact Surfaces (Pf)', ''))]
        rec, why = dp._camb_build(rows)
        self.assertIsNone(why)
        self.assertEqual([v[2] for v in rec['violations']],
                         ['2 door flip top found at 50F.', '2 door worktop refrigerator found at 67F.',
                          'Single door flip top found at 47-48F.', 'Dishwasher found soiled in buildup.',
                          'No sanitizer buckets made.'])
        self.assertEqual((rec['priority_violations'], rec['priority_foundation_violations'], rec['core_violations']),
                         (1, 1, 0))
        self.assertEqual(rec['risk_score'], 100 - 5 - 2)
        self.assertEqual(rec['total_violations'], 2)

    def test_printed_tiers_and_several_printed(self):
        rec, _ = dp._camb_build(self.by['1335863'])
        tiers = [v[1] for v in rec['violations']]
        # two (C) lines, a (P, C) plumbing line the citation does not settle, and a provision with no designation
        self.assertEqual(len(tiers), 4)
        self.assertEqual(tiers.count('core') + tiers.count('priority'), 4)
        self.assertEqual(rec['risk_score'], 100 - 5 * rec['priority_violations'] - rec['core_violations'])
        self.assertEqual(dp._camb_tier('4-302.12', 'Food Temperature Measuring Devices (Pf)', 'x'),
                         ('priority_foundation', 'Food Temperature Measuring Devices'))
        self.assertEqual(dp._camb_tier('3-501.16 *', 'Potentially Hazardous Food, Hot and Cold Holding', '')[0], 'priority')
        self.assertEqual(dp._camb_tier('8-301.11', 'Prerequisite for Operation', 'Renew food permit')[0], 'core')
        # several printed and nothing settles it: never above what the city printed
        self.assertIn(dp._camb_tier('6-501.111', 'Controlling Pests (Pf, C)', 'Seal the gap under the door')[0],
                      ('priority_foundation', 'core'))
        self.assertIn(dp._camb_tier('5-205.15', 'System Maintained in Good Repair (P, C)', 'Leak under sink')[0],
                      ('priority', 'core'))

    def test_pest_line_ships_the_inspectors_words(self):
        rec, _ = dp._camb_build(self.by['1337061'])
        texts = [v[2] for v in rec['violations']]
        self.assertTrue(any(t.startswith('Mice droppings observed') for t in texts))
        self.assertTrue(dp.has_active_pest_or_sewage(' ||| '.join(texts)))
        self.assertFalse(any('Controlling Pests' in t for t in texts))

    def test_a_provision_cited_twice_scores_once(self):
        rows = self.by['1337595']
        rec, _ = dp._camb_build(rows)
        codes = {re.sub(r'\s+', '', r['code_number']) for r in rows}
        self.assertLess(len(codes), len(rows))
        self.assertEqual(rec['total_violations'], len(codes))

    def test_email_addresses_are_removed(self):
        self.assertIn('@', ' '.join(r.get('inpector_comments') or '' for r in self.by['1339928']))
        rec, _ = dp._camb_build(self.by['1339928'])
        self.assertFalse(any('@' in v[2] for v in rec['violations']))
        self.assertTrue(any(v[2].startswith('Provide the most recent pest control report') for v in rec['violations']))

    def test_a_line_with_no_words_ships_the_title_but_never_a_pest_title(self):
        rec, _ = dp._camb_build(self.by['1342018'])
        self.assertIn('Thawing', [v[2] for v in rec['violations']])
        row = dict(self.by['1337061'][2], inpector_comments='')
        rec, _ = dp._camb_build([row])
        self.assertEqual(rec['violations'][0][2], 'Food Code 6-501.111')
        self.assertFalse(dp.has_active_pest_or_sewage(rec['violations'][0][2]))

    def test_left_out(self):
        # a school's kitchen ships since 2026-12-09, tagged
        rec, why = dp._camb_build(self.by['1335475'])
        self.assertEqual((rec['name'], dp.record_facility_kind(rec), why), ('Global Children School', 'school', None))
        self.assertEqual(dp._camb_build(self.by['1348099']), (None, 'no name or address'))
        self.assertEqual(dp._camb_build([dict(self.by['1335420'][0], case_open_date=None)]), (None, 'no date'))
        for name in ('CVS Pharmacy #240', 'Christ Church Cambridge', 'Challenger Sports Cambridge'):
            self.assertEqual(dp._camb_build([dict(self.by['1335420'][0], business_name=name)])[0], None, name)
        for name in ('16-18 Eliot St', '1780-1793 Mass Ave', '240 Albany Street',
                     '1280 Mass Ave - Intercontinental Real Estate Corp'):
            self.assertEqual(dp._camb_build([dict(self.by['1335420'][0], business_name=name)])[1],
                             'a building, not a food business' if 'Real Estate' not in name
                             else 'school, church, camp or pharmacy by name', name)
        for name in ('HUDS Lowell', 'Harvard House of Pizza', 'Club Passim', '100 Main Marketplace', '2nd Street Cafe',
                     '730 Tavern Kitchen & Patio', '1369 Coffeehouse', 'Montrose Spa', 'Peabody School'):
            self.assertIsNotNone(dp._camb_build([dict(self.by['1335420'][0], business_name=name)])[0], name)

    def test_fetch_groups_cases_and_never_holds(self):
        rows = [r for v in self.by.values() for r in v]
        with mock.patch.object(dp, '_socrata_fetch_pages', return_value=rows) as fetch, \
                mock.patch.object(dp, '_hold_freshness') as hold:
            recent = (date.today() - timedelta(days=10)).isoformat()
            out = dp.fetch_cambridge(since_date=recent)
        where = fetch.call_args[0][1]['$where']
        # a case is posted up to a month after it opens: the window never starts later than 90 days ago
        # (the bound is today's, read after the call: a fixed date here failed from 2026-12-01 on)
        self.assertNotIn(recent, where)
        self.assertRegex(where, r"^case_open_date >= '\d{4}-\d\d-\d\dT00:00:00'$")
        self.assertLessEqual(where[19:29], (date.today() - timedelta(days=dp.CAMB_REREAD_DAYS)).isoformat())
        self.assertEqual(len(out), 8)                      # Global Children School since 2026-12-09
        self.assertEqual(len({r['source_id'] for r in out}), 8)
        hold.assert_not_called()
        with mock.patch.object(dp, '_socrata_fetch_pages', return_value=rows[:5]):
            with self.assertRaises(RuntimeError):
                dp.fetch_cambridge()            # a full read that answers a handful of rows

    def test_registered(self):
        src = _pipeline_source()
        self.assertIn("(('cambridge',), CAMB_GROUP, fetch_cambridge)", src)
        self.assertIn(dp.CAMB_SOURCE, jev_reader.SOURCE_TIER_SCORE_SOURCES)
        self.assertIn(dp.CAMB_SOURCE, jev_reader.SOURCE_TIER_SOURCES)
        self.assertIn(' cambridge ', _workflow_sunday())


class BerkeleyTest(unittest.TestCase):
    def setUp(self):
        self.rows = json.loads(_read('berkeley', 'rows_sample.json'))
        self.by = {}
        for r in self.rows:
            self.by.setdefault(r['w3alcd'], []).append(r)

    def test_flags_score(self):
        rec, why = dp._berk_build(self.by['FA0000350'])
        self.assertIsNone(why)
        self.assertEqual((rec['name'], rec['address'], rec['city'], rec['state']),
                         ('La Note', '2377 Shattuck Ave', 'Berkeley', 'CA'))
        self.assertEqual(rec['risk_score'], 96)
        self.assertEqual([v[1] for v in rec['violations']], ['priority_foundation', 'priority_foundation'])
        self.assertEqual(rec['violations'][0][2], 'Improper holding temperature (minor violation)')
        self.assertEqual(rec['source_id'], 'berkeley_FA0000350_2026-10-29')
        self.assertIsNone(rec['latitude'])
        clean, _ = dp._berk_build(self.by['FA0001559'])
        self.assertEqual((clean['risk_score'], clean['violations']), (100, []))
        major, _ = dp._berk_build([dict(self.by['FA0001559'][0], major_violation_inadequate='1')])
        self.assertEqual((major['risk_score'], major['priority_violations']), (95, 1))

    def test_rows_of_one_visit_are_one_inspection(self):
        rows = self.by['FA0000228']
        self.assertEqual(len(rows), 3)
        rec, _ = dp._berk_build(rows)
        self.assertEqual(rec['risk_score'], 96)             # a flag on any of the rows counts
        self.assertEqual(rec['total_violations'], 2)

    def test_names_and_rows_left_out(self):
        self.assertEqual(dp._berk_build(self.by['FA0002786'])[0]['name'], 'Cedar Market')
        self.assertEqual(dp._berk_build(self.by['FA0000174'])[0]['name'], 'Chevron #306143')
        for raw, want in (('ISCREAM 1615', 'Iscream'), ("ANDRONICO'S COMMUNITY MARKETS #2451", "Andronico's Community Markets #2451"),
                          ('SAIGON EXPRESS 2020', 'Saigon Express 2020')):
            self.assertEqual(dp._berk_build([dict(self.by['FA0001559'][0], doing_business_as=raw)])[0]['name'], want)
        self.assertEqual(dp._berk_build(self.by['FA0003088']), (None, 'no inspection date'))
        self.assertEqual(dp._berk_build(self.by['FA0000160']), (None, 'caterer, market stall or school by name'))
        self.assertEqual(dp._berk_build([dict(self.by['FA0001559'][0], minor_violation_personal='3')]),
                         (None, 'a flag that is not 0 or 1'))

    def test_fetch_is_a_snapshot(self):
        filler = [dict(self.by['FA0001559'][0], w3alcd=f'FA9{i:06d}', doing_business_as=f'PLACE {i}',
                       inspection_date='2020-01-01T00:00:00.000') for i in range(dp.BERK_MIN_ROWS)]
        with mock.patch.object(dp, '_socrata_fetch_pages', return_value=self.rows + filler), \
                mock.patch.object(dp, '_hold_freshness') as hold:
            out = dp.fetch_berkeley(since_date='2026-06-01')
        hold.assert_not_called()
        ids = [r['source_id'] for r in out]
        self.assertEqual(len(ids), len(set(ids)))
        self.assertIn('berkeley_FA0000350_2026-10-29', ids)
        self.assertIn('berkeley_FA0002850_2026-07-16', ids)
        self.assertNotIn('berkeley_FA0000228_2026-03-23', ids)  # before the window
        self.assertFalse(any(i.startswith('berkeley_FA9') for i in ids))
        with mock.patch.object(dp, '_socrata_fetch_pages', return_value=self.rows):
            with self.assertRaises(RuntimeError):
                dp.fetch_berkeley()             # a table of a dozen rows is not the dataset

    def test_registered(self):
        src = _pipeline_source()
        self.assertIn("(('berkeley',), BERK_GROUP, fetch_berkeley)", src)
        self.assertIn(dp.BERK_SOURCE, jev_reader.SOURCE_TIER_SCORE_SOURCES)
        self.assertIn(dp.BERK_SOURCE, jev_reader.SOURCE_TIER_SOURCES)
        self.assertIn(' berkeley ', _workflow_sunday())


class BoulderCountyTest(unittest.TestCase):
    def setUp(self):
        self.by = {}
        for r in json.loads(_read('boulder', 'rows_sample.json')):
            self.by.setdefault(r['business_id'], []).append(r)

    def test_tier_bases(self):
        t = dp._boco_tier
        self.assertEqual(t('3-304.12 In-Use Utensils, Between-Use Storage (C).Observed ice scoop stored in the ice.'),
                         ('core', 'stated'))
        self.assertEqual(t('3-501.16(A)(1) Time/Temperature Control for Safety Food, Hot and Cold Holding (P), Observed'
                           ' hot hold taquitos at 125*F')[0], 'priority')
        # the state library's tier for the section the line opens with
        self.assertEqual(t('6-301.12 Hand Drying Provisions. The hand sink does not have paper towels.')[0],
                         'priority_foundation')
        self.assertEqual(t('2-102.12(A) Certified Food Protection Manager - The facility does not have one on site.')[0],
                         'core')
        self.assertEqual(t('Observed no soap. 6-301.11 Handwashing Cleanser, Availability.'), ('priority_foundation', 'section'))
        self.assertEqual(t('23. Proper date marking and disposition Observed a container of cooked beans dated 11/4'),
                         ('priority_foundation', 'item'))
        self.assertEqual(t('08 - Hands clean & properly washed  Observed employee handling soiled equipment'),
                         ('priority', 'item'))
        self.assertEqual(t('FV2 2-102.12(A) Comment: Proof of a Certified Food Protection Manager was not provided.')[0],
                         'core')
        self.assertEqual(t('Observed the back door propped open.')[1], 'keyword')
        # a designation in the observation, far from the citation, is not the line's tier
        self.assertEqual(t('Keep the cooler closed. ' + 'x' * 300 + ' 3-304.12 In-Use Utensils (P).')[1], 'keyword')

    def test_build(self):
        rec, basis = dp._boco_build(self.by['FA0000103'])
        self.assertEqual((rec['name'], rec['city'], rec['state'], rec['zip']), ('7-Eleven 1610-39738', 'Lafayette', 'CO', '80026'))
        self.assertEqual(len(rec['zip']), 5)
        self.assertEqual(rec['inspection_date'], '2026-04-06')
        self.assertEqual(rec['results'], 'Reinspection Required (55 points)')
        self.assertIsNone(rec['original_score'])            # the county's index runs the other way
        self.assertEqual(rec['total_violations'], 4)
        self.assertEqual(rec['risk_score'], 100 - 5 * rec['priority_violations']
                         - 2 * rec['priority_foundation_violations'] - rec['core_violations'])
        self.assertEqual(sum(basis.values()), 4)
        self.assertEqual(rec['source_id'], 'boulder_FA0000103_202604061137')
        self.assertTrue(rec['latitude'] and rec['longitude'] < 0)

    def test_repeated_rows_count_once(self):
        rows = self.by['FA0000101']
        self.assertEqual(len(rows), 4)
        rec, _ = dp._boco_build(rows)
        self.assertEqual(rec['total_violations'], 2)

    def test_closure_caps(self):
        rec, _ = dp._boco_build(self.by['FA0000534'])
        self.assertEqual(rec['risk_score'], dp.MHD_CLOSED_RISK_CAP)
        self.assertTrue(rec['results'].startswith('Closure'))
        again = [dict(r, result='Pass') for r in self.by['FA0000534']]
        self.assertGreater(dp._boco_build(again)[0]['risk_score'], dp.MHD_CLOSED_RISK_CAP)

    def test_notes_are_not_findings_and_no_clean_guess(self):
        base = self.by['FA0000103']
        note = dict(base[0], comment='Corrected since last inspection. PIC performing duties.', g6_act_typ='Re-Inspection')
        rec, _ = dp._boco_build([note, base[1]])
        self.assertEqual(rec['total_violations'], 1)
        # points or a failed verdict with nothing published is never a clean 100
        self.assertEqual(dp._boco_build([dict(base[0], comment='')])[0], None)
        self.assertEqual(dp._boco_build([dict(base[0], comment='', score='0', result='Reinspection Required')])[0], None)
        clean, _ = dp._boco_build([dict(base[0], comment='', score='0', result='Pass')])
        self.assertEqual((clean['risk_score'], clean['violations']), (100, []))

    def test_left_out(self):
        # a school's kitchen ships since 2026-12-09, tagged; a church's does not
        rec, _ = dp._boco_build(self.by['FA0000213'])
        self.assertEqual((rec['name'], dp.record_facility_kind(rec)), ('Angevine Middle School', 'school'))
        self.assertEqual(dp._boco_build(self.by['FA0000826']), (None, 'school or institution by name'))    # a church
        self.assertEqual(dp._boco_build(self.by['FA0000703']), (None, 'no name or address'))
        self.assertEqual(dp._boco_build([dict(self.by['FA0000103'][0], result='Voluntary Closure')]),
                         (None, 'a verdict the fetcher does not know'))
        self.assertEqual(dp._boco_build([dict(self.by['FA0000103'][0], rec_date=None)]), (None, 'no date'))

    def test_fetch_groups_by_business_and_time_and_never_holds(self):
        rows = [r for v in self.by.values() for r in v]
        with mock.patch.object(dp, '_socrata_fetch_pages', return_value=rows) as fetch, \
                mock.patch.object(dp, '_hold_freshness') as hold:
            out = dp.fetch_boulder(since_date='2026-11-20')
        self.assertNotIn('2026-11-20', fetch.call_args[0][1]['$where'])     # the county posts months late
        self.assertEqual(len(out), 6)                     # Angevine Middle School since 2026-12-09
        hold.assert_not_called()
        with mock.patch.object(dp, '_socrata_fetch_pages', return_value=rows):
            with self.assertRaises(RuntimeError):
                dp.fetch_boulder()

    def test_registered(self):
        self.assertIn("(('boulder', 'longmont'), BOCO_GROUP, fetch_boulder)", _pipeline_source())
        self.assertIn(dp.BOCO_SOURCE, jev_reader.SOURCE_TIER_SCORE_SOURCES)
        self.assertIn(dp.BOCO_SOURCE, jev_reader.SOURCE_TIER_SOURCES)
        self.assertIn(' boulder ', _workflow_sunday())


def _ala_fac(fid, name, address, ftype='Restaurant', score=91, rating='Pass/Green',
             last='2026-11-20T10:00:00-08:00'):
    return {'id': fid, 'facilityName': name, 'siteAddress': address, 'facilityType': ftype,
            'hazardScore': score, 'hazardRating': rating, 'lastInspectionDate': last,
            'latitude': 37.68, 'longitude': -121.76}


def _ala_insp(iid, when, itype='Routine Inspection', flag=True):
    return {'id': iid, 'inspectionDate': when, 'inspectionType': itype,
            'inspectionReason': ' 111-Routine Inspection', 'hasInfractions': flag,
            'hazardScore': None, 'hazardRating': 'INFO_REDACTED'}


def _ala_cited(title, severity=None, critical=False):
    return {'description': title, 'result': 'Out of Compliance', 'isCritical': critical,
            'cannedComments': [{'description': 'All food contact surfaces of utensils and equipment shall be '
                                               'clean and sanitized. (113984(e), 114097, 114099.1)',
                                'severity': severity, 'observationComment': None, 'locationComment': None}]}


class AlamedaCountyTest(th._Base):
    """The county's own Hedgerow portal: the facility row's score and placard,
    the last-inspection day's visit only."""

    def setUp(self):
        super().setUp()
        p = mock.patch.dict(dp.HH_PORTALS['alameda'], {'list_min_rows': 1, 'lag_margin_days': 0})
        p.start()
        self.addCleanup(p.stop)

    def _run(self, facilities, inspections, checklists, since='2026-11-01'):
        portal = th.Portal(dp.HH_PORTALS['alameda'], {'result': facilities}, inspections, checklists)
        return portal, th._run(portal, dp.fetch_alameda, since=since)

    def test_items(self):
        item = dp._ala_item
        self.assertEqual(item('Proper hot and cold holding temperatures')[0], 7)
        self.assertEqual(item('Adequate handwashing facilities supplied & accessi')[0], 6)
        self.assertEqual(item('Equipment, utensils and linens: storage and use')[0], 36)
        self.assertEqual(item('Equipment, utensils, linens: storage & use')[0], 36)
        self.assertEqual(item('Equipment/Utensils - approved installed clean g')[0], 35)
        self.assertEqual(item('Hot (120oF) and Cold water available Temp')[0], 21)
        self.assertEqual(item('Floor, walls, and ceilings are maintained /    clean')[0], 45)
        self.assertEqual(item('“Made in a Home Kitchen” on package / ad')[0], dp.ALA_COTTAGE)
        self.assertIsNone(item('Ingredients listed on package'))
        # the titles that ship never read as a finding on their own
        self.assertEqual(item('Sewage and wastewater properly disposed'), (22, 'Wastewater properly disposed'))
        pest = item('No rodents, insects, birds, or animals')[1]
        self.assertIn(jev_reader._item_key(pest), jev_reader._CITED_TITLE_KEYS)
        for _, _, title in dp.ALA_ITEMS:
            self.assertFalse(dp.has_active_pest_or_sewage(title), title)

        # the portal's fuller wording of the same items
        self.assertEqual(item('Approved & adequate ventilation and lighting')[0], 38)
        self.assertEqual(item('Signs and permits posted; last inspection reports and food safety '
                              'certificates available')[0], 47)
        self.assertEqual(item('Facility operating with valid permit')[0], 49)
        self.assertEqual(item('Food/Equipment Impounded or VCD (1)')[0], 50)
        self.assertIsNone(dp._ala_portal_title('Note your observations for out of compliance'))
        self.assertEqual(dp._ala_portal_title('A new item of the form'), 'A new item of the form')
        self.assertEqual(dp._ala_portal_title('Evidence of rodent droppings observed'), 'Inspection form item')

    def test_names(self):
        name = dp._ala_portal_name
        self.assertEqual(name('ROBEKS JUICE - Restaurant', 'Restaurant'), 'ROBEKS JUICE')
        self.assertEqual(name('SAFEWAY #2708 - SAFEWAY #2708 - DELI - Restaurant', 'Restaurant'), 'SAFEWAY #2708')
        self.assertEqual(name('PORT OF PERI PERI - LOS CABOS - Restaurant', 'Restaurant'), 'PORT OF PERI PERI')
        self.assertEqual(name('LA QUINTA - HIGHGATE - LA QUINTA - HIGHGATE - Coffee House', 'Coffee House'),
                         'LA QUINTA - HIGHGATE')
        self.assertEqual(name('NEPTUNE CHICKEN', 'Restaurant'), 'NEPTUNE CHICKEN')
        self.assertEqual(name('Restaurant - Restaurant', 'Restaurant'), 'Restaurant')
        self.assertFalse(dp._ala_name_ships("Eddie's Drive In Liquors"))
        self.assertFalse(dp._ala_name_ships('Cvs/Pharmacy #9876'))
        self.assertTrue(dp._ala_name_ships('Robeks Juice'))
        skipped = collections.defaultdict(int)
        fac = dp._hh_facility(dp.HH_PORTALS['alameda'],
                              _ala_fac('t1', 'TYPO HOUSE - Restaurant', '1 E 14TH ST, SAN LENADRO CA 94577'), skipped)
        self.assertEqual((fac['name'], fac['city'], fac['score']), ('Typo House', 'San Leandro', 91))

    def test_the_facility_rows_score_ships_with_the_last_days_visit(self):
        facs = [_ala_fac('f1', 'ROBEKS JUICE - Restaurant', '2300 FIRST ST #116, LIVERMORE CA 94550', score=88),
                _ala_fac('f2', 'CLEAN PLATE - CLEAN PLATE CAFE - Coffee House', '1 MAIN ST, PLEASANTON CA 94566',
                         ftype='Coffee House', score=100, last='2026-11-18T09:00:00-08:00'),
                _ala_fac('f3', 'AZIZ MARKET - Market', '2 OAK ST, OAKLAND CA 94607', ftype='Market'),
                _ala_fac('f4', 'TACO TRUCK - Vehicle', '3 OAK ST, OAKLAND CA 94607', ftype='Vehicle'),
                _ala_fac('f5', 'AM LIQUORS - Restaurant', '4 OAK ST, OAKLAND CA 94607'),
                _ala_fac('f6', 'NEVER SEEN - Restaurant', '5 OAK ST, OAKLAND CA 94607', score=None, rating=None,
                         last=None),
                _ala_fac('f7', 'NEW KIND - Ghost Kitchen', '6 OAK ST, OAKLAND CA 94607', ftype='Ghost Kitchen')]
        insps = {'f1': [_ala_insp('a2', '2026-11-20T15:10:38-08:00'),
                        _ala_insp('a1', '2026-03-02T11:00:00-08:00'),          # an earlier visit: no score to ship
                        _ala_insp('a0', '2025-04-01T11:00:00-07:00')],
                 'f2': [_ala_insp('b1', '2026-11-18T09:30:00-08:00', itype='Rescore Inspection', flag=False)]}
        checks = {'a2': [_ala_cited('Food contact surfaces: clean and sanitized', 'Minor - 2 ', critical=True),
                         _ala_cited('Food contact surfaces: clean and sanitized', 'Major - 4', critical=True),
                         _ala_cited('Demonstration of food safety knowledge', None, critical=True),
                         _ala_cited('Nonfood contact surfaces clean'),
                         _ala_cited('No rodents, insects, birds, or animals', 'Major - 4', critical=True),
                         _ala_cited('Sewage and wastewater properly disposed', 'Minor - 2', critical=True),
                         _ala_cited('Note your observations for out of compliance')],
                  'b1': []}
        portal, recs = self._run(facs, insps, checks)
        self.assertEqual(sorted(portal.lists_requested()), ['f1', 'f2'])   # market, truck, liquor store, new type: never read
        self.assertEqual(sorted(portal.checklists_requested()), ['a2', 'b1'])
        by = {r['source_id']: r for r in recs}
        self.assertEqual(sorted(by), ['alameda_a2', 'alameda_b1'])
        r = by['alameda_a2']
        self.assertEqual((r['name'], r['address'], r['city'], r['state'], r['zip']),
                         ('Robeks Juice', '2300 First St #116', 'Livermore', 'CA', '94550'))
        self.assertEqual((r['original_score'], r['risk_score'], r['results'], r['inspection_date']),
                         (88, 88, 'Green placard', '2026-11-20'))             # the county's score, never recomputed
        self.assertEqual([(v[1], v[2]) for v in r['violations']],
                         [('priority', 'Food contact surfaces: clean and sanitized'),      # cited twice: one line, the major
                          ('priority_foundation', 'Demonstration of food safety knowledge'),   # unmarked, critical on the form
                          ('core', 'Nonfood contact surfaces clean'),
                          ('priority', 'No rodents, insects, birds or animals'),
                          ('priority_foundation', 'Wastewater properly disposed')])
        self.assertFalse(any(dp.has_active_pest_or_sewage(v[2]) for v in r['violations']))
        self.assertEqual((r['source'], r['metro']), ('Alameda County Environmental Health', ''))
        self.assertIn('/disclosure/facility/f1/inspection/a2', r['source_url'])
        clean = by['alameda_b1']
        self.assertEqual((clean['name'], clean['risk_score'], clean['violations'], clean['inspection_type']),
                         ('Clean Plate', 100, [], 'Rescore Inspection'))

    def test_the_placard_caps_and_what_ships_without_a_checklist(self):
        facs = [_ala_fac('y1', 'YELLOW HOUSE - Restaurant', '1 A ST, HAYWARD CA 94541', score=84,
                         rating='Conditional Pass/Yellow'),
                _ala_fac('r1', 'RED HOUSE - Restaurant', '2 A ST, HAYWARD CA 94541', score=72, rating='Closure/Red'),
                _ala_fac('r2', 'LOW RED - Restaurant', '3 A ST, HAYWARD CA 94541', score=58, rating='Closure/Red'),
                _ala_fac('u1', 'UNPUBLISHED - Restaurant', '4 A ST, HAYWARD CA 94541', score=90),
                _ala_fac('u2', 'NEW WORD - Restaurant', '5 A ST, HAYWARD CA 94541', score=90),
                _ala_fac('u3', 'NO SCORE - Restaurant', '6 A ST, HAYWARD CA 94541', score=None),
                _ala_fac('u4', 'LATER VISIT - Restaurant', '7 A ST, HAYWARD CA 94541', score=95),
                _ala_fac('u5', 'UNSCORED CLOSURE - Restaurant', '8 A ST, HAYWARD CA 94541', score=0,
                         rating='Closure/Red')]
        when = '2026-11-20T10:30:00-08:00'
        insps = {f: [_ala_insp(f + 'i', when)] for f in ('y1', 'r1', 'r2', 'u1', 'u2', 'u3', 'u5')}
        insps['u4'] = [_ala_insp('u4new', '2026-11-27T10:00:00-08:00'),       # posted after the list was read
                       _ala_insp('u4i', when)]
        cited = [_ala_cited('Proper hot and cold holding temperatures', 'Major - 4', critical=True)]
        checks = {'y1i': cited, 'r1i': [_ala_cited('No rodents, insects, birds, or animals', 'Closure - 26', True)],
                  'r2i': cited, 'u1i': [], 'u2i': [_ala_cited('Wiping cloths: properly used and stored', 'Moderate - 3')],
                  'u3i': cited, 'u4i': cited, 'u4new': [], 'u5i': []}
        portal, recs = self._run(facs, insps, checks)
        by = {r['name']: r for r in recs}
        self.assertEqual(sorted(by), ['Later Visit', 'Low Red', 'Red House', 'Unpublished', 'Unscored Closure',
                                      'Yellow House'])
        # an empty checklist on a visit with infractions: the county's score ships, with no lines
        self.assertEqual((by['Unpublished']['risk_score'], by['Unpublished']['violations']), (90, []))
        # a closure the county did not score is still a closure
        self.assertEqual((by['Unscored Closure']['original_score'], by['Unscored Closure']['risk_score'],
                          by['Unscored Closure']['results']), (None, 65, 'Red placard (closed)'))
        self.assertEqual((by['Yellow House']['original_score'], by['Yellow House']['risk_score'],
                          by['Yellow House']['results']), (84, 79, 'Yellow placard (conditional pass)'))
        self.assertEqual((by['Red House']['risk_score'], by['Red House']['results']), (65, 'Red placard (closed)'))
        self.assertEqual(by['Red House']['violations'][0][1], 'priority')
        self.assertEqual(by['Low Red']['risk_score'], 58)                     # a cap only lowers
        self.assertEqual((by['Later Visit']['inspection_date'], by['Later Visit']['risk_score']), ('2026-11-20', 95))
        self.assertNotIn('u4new', portal.checklists_requested())
        self.assertTrue(dp._FRESHNESS_HOLDS.get(dp.ALA_SOURCE))               # the checklist with an unknown mark is held

    def test_registered(self):
        self.assertIn("(('alameda',), ALA_GROUP, fetch_alameda)", _pipeline_source())
        self.assertNotIn(dp.ALA_SOURCE, jev_reader.SOURCE_TIER_SCORE_SOURCES)  # the county's score is never recomputed
        self.assertIn(dp.ALA_SOURCE, jev_reader.SOURCE_TIER_SOURCES)
        self.assertIn(' alameda ', _workflow_sunday())
        self.assertNotIn('Market', dp.ALA_SHIP_TYPES)


class AnneArundelCountyTest(unittest.TestCase):
    def setUp(self):
        self.by = {}
        for r in json.loads(_read('annearundel', 'rows_sample.json')):
            self.by.setdefault(r['facility_name'], []).append(r)

    def test_critical_items_are_priority(self):
        rec, why = dp._aa_build(self.by["Chevy's Fresh Mex"])
        self.assertIsNone(why)
        self.assertEqual((rec['name'], rec['address'], rec['city'], rec['state'], rec['zip']),
                         ("Chevy's Fresh Mex", '2436 Solomons Island Road', 'Annapolis', 'MD', '21401'))
        self.assertEqual(rec['inspection_date'], '2026-01-20')
        self.assertEqual([v[1:] for v in rec['violations']],
                         [['priority', 'Cold holding temperature'], ['priority', 'Hot holding temperature']])
        self.assertEqual((rec['risk_score'], rec['results']), (90, '2 critical violations'))
        self.assertIsNone(rec['original_score'])
        self.assertIsNone(rec['latitude'])                     # the table has no coordinates
        self.assertTrue(rec['source_id'].startswith('annearundel_'))

    def test_clean_visit_and_town_from_zip(self):
        rec, _ = dp._aa_build(self.by["Ann's Dari Creme"])
        self.assertEqual((rec['city'], rec['risk_score'], rec['results'], rec['violations']),
                         ('Glen Burnie', 100, 'No critical violations', []))

    def test_closure_ships_whatever_the_visit_and_caps(self):
        rec, _ = dp._aa_build(self.by["Naty's Tex-Mex Cuisine"])
        self.assertEqual((rec['risk_score'], rec['results']), (dp.AA_CLOSURE_CAP, 'Closed by the health department'))
        self.assertEqual(rec['inspection_type'], 'Other Type')
        reopened, _ = dp._aa_build(self.by['Bavarian Brauhaus'])
        self.assertEqual((reopened['risk_score'], reopened['results']), (100, 'Re-opened'))

    def test_rows_of_one_day_are_one_inspection(self):
        rows = self.by['El Salto Mexican Restaurant']
        self.assertEqual(len(rows), 2)
        rec, _ = dp._aa_build(rows)
        self.assertEqual((rec['total_violations'], rec['risk_score'], rec['city']), (3, 85, 'Brooklyn Park'))
        self.assertEqual(dp._aa_build(rows[::-1])[0]['risk_score'], 85)

    def test_left_out(self):
        # the county's SCHOOL type ships since 2026-12-09, tagged
        rec, why = dp._aa_build(self.by["Harry's Lunch Box"])
        self.assertEqual((rec['facility_type'], rec['facility_kind'], why), ('School', 'school', None))
        self.assertEqual(dp._aa_build(self.by["3B's Bakery & Grill"]), (None, 'not a full inspection'))
        self.assertEqual(dp._aa_build(self.by["Adepa's Kitchen"]), (None, 'not a full inspection'))
        self.assertEqual(dp._aa_build(self.by['Hibachi Sushi Supreme Buffet']), (None, 'a ZIP outside the county'))
        base = self.by["Chevy's Fresh Mex"][0]
        self.assertEqual(dp._aa_build([dict(base, date=None)]), (None, 'no date'))
        self.assertEqual(dp._aa_build([dict(base, facility_address=' ')]), (None, 'no name or address'))
        self.assertEqual(dp._aa_build([dict(base, critical_item_1='Maybe')]), (None, 'a mark the fetcher does not know'))
        self.assertEqual(dp._aa_build([dict(base, business_code='ROLLER RINK')]), (None, 'not a restaurant by type'))

    def test_titles_never_read_as_findings(self):
        for _, title in dp.AA_ITEMS:
            self.assertFalse(dp.has_active_pest_or_sewage(title), title)
        self.assertNotIn('ewage', ' '.join(t for _, t in dp.AA_ITEMS))

    def _features(self):
        return [{'attributes': r} for v in self.by.values() for r in v]

    def test_fetch_reads_the_whole_table_and_never_holds(self):
        with mock.patch.object(dp, 'AA_MIN_ROWS', 5), mock.patch.object(dp, 'AA_REREAD_DAYS', 100000), \
                mock.patch.object(dp, '_arcgis_query_all', return_value=self._features()) as fetch, \
                mock.patch.object(dp, '_hold_freshness') as hold:
            out = dp.fetch_anne_arundel(since_date='2026-11-20')
        self.assertEqual(fetch.call_args[0], (dp.AA_LAYER,))
        self.assertEqual(fetch.call_args[1], {'object_id_field': 'FID'})
        self.assertEqual(len(out), 6)                     # the school since 2026-12-09
        self.assertEqual([r['inspection_date'] for r in out], sorted(r['inspection_date'] for r in out))
        hold.assert_not_called()
        with mock.patch.object(dp, 'AA_MIN_ROWS', 5), mock.patch.object(dp, 'AA_REREAD_DAYS', 0), \
                mock.patch.object(dp, '_arcgis_query_all', return_value=self._features()):
            self.assertEqual([r['name'] for r in dp.fetch_anne_arundel(since_date='2026-06-01')], ['Bavarian Brauhaus'])
        with mock.patch.object(dp, '_arcgis_query_all', return_value=self._features()):
            with self.assertRaises(RuntimeError):                  # a table this small has changed
                dp.fetch_anne_arundel()

    def test_fetch_raises_when_a_column_goes(self):
        feats = self._features()
        for f in feats:
            f['attributes'] = {k: v for k, v in f['attributes'].items() if k != 'critical_item_9'}
        with mock.patch.object(dp, 'AA_MIN_ROWS', 5), mock.patch.object(dp, '_arcgis_query_all', return_value=feats):
            with self.assertRaises(RuntimeError):
                dp.fetch_anne_arundel(since_date='2025-01-01')

    def test_registered(self):
        self.assertIn("(('annearundel', 'annapolis'), AA_GROUP, fetch_anne_arundel)", _pipeline_source())
        self.assertIn(dp.AA_SOURCE, jev_reader.SOURCE_TIER_SCORE_SOURCES)
        self.assertIn(dp.AA_SOURCE, jev_reader.SOURCE_TIER_SOURCES)
        self.assertIn(' annearundel ', _workflow_sunday())


class SiouxFallsTest(unittest.TestCase):
    def setUp(self):
        data = json.loads(_read('siouxfalls', 'layers_sample.json'))
        self.site_features, self.violation_features = data['sites'], data['violations']
        self.sites = {}
        for f in self.site_features:
            self.sites[f['attributes']['SITE_NAME']] = dict(f['attributes'], _geometry=f['geometry'] or {})
        self.lines = {}
        for f in self.violation_features:
            self.lines.setdefault(dp._sxf_control(f['attributes']['CONTROL']), []).append(f['attributes'])

    def test_scored_inspection_with_its_lines(self):
        rec, why = dp._sxf_build(self.sites['RM DM CONCESSIONS'], 1, self.lines)
        self.assertIsNone(why)
        self.assertEqual((rec['name'], rec['address'], rec['city'], rec['state']),
                         ('Rm Dm Concessions', '4000 N Bobhalla Dr', 'Sioux Falls', 'SD'))
        self.assertEqual(rec['inspection_date'], '2026-08-22')
        self.assertEqual((rec['original_score'], rec['risk_score'], rec['results']), (95, 95, 'Score 95'))
        self.assertEqual((rec['priority_violations'], rec['core_violations']), (1, 1))
        lines = [v[2] for v in rec['violations']]
        self.assertTrue(lines[0].startswith('Pests and animals: Fly strips can not be used'))
        self.assertTrue(lines[1].startswith('Dishwashing facilities: Sanitizer test kit'))
        self.assertEqual(rec['source_id'], 'siouxfalls_8004608')
        self.assertTrue(rec['latitude'] > 43 and rec['longitude'] < -96)

    def test_comment_rows_are_not_findings(self):
        # the inspector's remark ships as a note (2026-12-09), never a finding
        rec, _ = dp._sxf_build(self.sites['RM DM CONCESSIONS'], 2, self.lines)
        self.assertEqual((rec['risk_score'], rec['total_violations'], rec['inspection_date']), (100, 0, '2026-05-07'))
        self.assertEqual(rec['violations'], [['note', 'note', 'Only operates in the fall.']])

    def test_unscored_visit_is_left_out(self):
        site = self.sites['HAMPTON INN']
        self.assertEqual(dp._sxf_build(site, 1, self.lines)[0]['risk_score'], 100)
        self.assertEqual(dp._sxf_build(site, 2, self.lines), (None, 'not scored (a follow-up or other visit)'))

    def test_left_out(self):
        # the city's SCHL type (Axtell Park Middle School's flex building) ships since 2026-12-09, tagged
        rec, why = dp._sxf_build(self.sites['AXTELL PARK (FLEX STRUCTURE)'], 1, self.lines)
        self.assertEqual((rec['facility_type'], rec['facility_kind'], why), ('SCHL', 'school', None))
        self.assertEqual(dp._sxf_build(self.sites['GOBBLERS ROOST CAFE'], 1, self.lines), (None, 'no name or address'))
        site = self.sites['RM DM CONCESSIONS']
        self.assertEqual(dp._sxf_build(dict(site, SITE_NAME='TACO KING (MOBILE)'), 1, self.lines),
                         (None, 'not a restaurant by type'))
        self.assertEqual(dp._sxf_build(dict(site, INSP_DATE1=None), 1, self.lines), (None, 'no inspection in this slot'))
        # a score below 100 whose lines are not in the table is unread, never a guess
        self.assertEqual(dp._sxf_build(site, 1, {}), (None, 'a score without its lines'))
        self.assertEqual(dp._sxf_build(dict(site, SCORE1=0), 1, self.lines), (None, 'a score the fetcher cannot read'))
        self.assertEqual(dp._sxf_build(dict(site, SCORE1=140), 1, self.lines), (None, 'a score the fetcher cannot read'))

    def test_pest_and_sewage_titles_never_reach_the_text_rule(self):
        rows = [{'TXT_VCODE': '44', 'CRITICAL': 'Y', 'VIOLATION': 'INSECT RODENT ANIMAL CONTROL',
                 'DESCRIPTION': 'Rear door noted propped open.'},
                {'TXT_VCODE': '36', 'CRITICAL': 'Y', 'VIOLATION': 'SEWAGE AND WASTE WATER DISPOSAL', 'DESCRIPTION': ''},
                {'TXT_VCODE': '99', 'CRITICAL': 'N', 'VIOLATION': 'EVIDENCE OF RODENT DROPPINGS', 'DESCRIPTION': 'x'}]
        lines = dp._sxf_lines(rows)
        self.assertEqual([v[2] for v in lines], ['Pests and animals: Rear door noted propped open.',
                                                'Wastewater disposal', 'Inspection item: x'])
        self.assertEqual([v[1] for v in lines], ['priority', 'priority', 'core'])
        self.assertFalse(dp.has_active_pest_or_sewage(' ||| '.join(v[2] for v in lines)))
        # the inspector's own words still do
        live = dp._sxf_lines([dict(rows[0], DESCRIPTION='Live cockroaches noted under the dish machine.')])
        self.assertTrue(dp.has_active_pest_or_sewage(live[0][2]))
        for title in dp.SXF_ITEM_TITLES.values():
            self.assertFalse(dp.has_active_pest_or_sewage(title), title)

    def _layers(self, layer_url, **kwargs):
        return self.site_features if layer_url == dp.SXF_SITES_LAYER else self.violation_features

    def test_fetch_reads_both_layers_and_never_holds(self):
        with mock.patch.object(dp, 'SXF_MIN_SITES', 2), mock.patch.object(dp, 'SXF_REREAD_DAYS', 100000), \
                mock.patch.object(dp, '_arcgis_query_all', side_effect=self._layers) as fetch, \
                mock.patch.object(dp, '_hold_freshness') as hold:
            out = dp.fetch_sioux_falls(since_date='2026-11-20')
        self.assertEqual([c[0][0] for c in fetch.call_args_list], [dp.SXF_SITES_LAYER, dp.SXF_VIOLATIONS_LAYER])
        self.assertEqual([(r['name'], r['risk_score']) for r in out],
                         [('Axtell Park (Flex Structure)', 100), ('Rm Dm Concessions', 100), ('Hampton Inn', 100),
                          ('Rm Dm Concessions', 95), ('Axtell Park (Flex Structure)', 100)])
        hold.assert_not_called()
        with mock.patch.object(dp, '_arcgis_query_all', side_effect=self._layers):
            with self.assertRaises(RuntimeError):                  # a layer this small has changed
                dp.fetch_sioux_falls()
        with mock.patch.object(dp, 'SXF_MIN_SITES', 2), \
                mock.patch.object(dp, '_arcgis_query_all',
                                  side_effect=lambda u, **k: self.site_features if u == dp.SXF_SITES_LAYER else []):
            with self.assertRaises(RuntimeError):                  # no lines at all is never "all clean"
                dp.fetch_sioux_falls(since_date='2025-11-01')

    def test_registered(self):
        self.assertIn("(('siouxfalls',), SXF_GROUP, fetch_sioux_falls)", _pipeline_source())
        self.assertIn(dp.SXF_SOURCE, jev_reader.SOURCE_TIER_SOURCES)
        self.assertNotIn(dp.SXF_SOURCE, jev_reader.SOURCE_TIER_SCORE_SOURCES)     # the city's score is the score
        self.assertIn(' siouxfalls ', _workflow_sunday() + ' ')


class MendocinoCountyTest(unittest.TestCase):
    def setUp(self):
        data = json.loads(_read('mendocino', 'sample.json'))
        self.rows, self.histories, self.reports, self.keys = (
            data['rows'], data['histories'], data['reports'], data['keys'])
        self.by_name = {r['name']: r for r in self.rows}

    def _report(self, key):
        return self.reports[self.keys[key]]

    def test_report_grid_and_observations(self):
        rep, why = dp._mendo_report(self._report('burger_king'))
        self.assertEqual(why, '')
        self.assertEqual((rep['form'], rep['type'], rep['date']),
                         ('Permanent Food Inspection Report', 'Routine', '2026-09-03'))
        self.assertEqual(sorted(rep['out']), [13, 35, 47, 50])
        self.assertEqual([(o[0], o[2]) for o in rep['obs']], [(13, 'Major'), (35, 'Minor'), (47, 'Minor'), (50, '')])
        lines, suspended = dp._mendo_lines(rep)
        self.assertFalse(suspended)
        # Major is priority; a minor on items 24 and up is core
        self.assertEqual([v[1] for v in lines], ['priority', 'core', 'core', 'core'])
        self.assertTrue(lines[0][2].startswith('The ice machine in rear storage room'))

    def test_minor_risk_factor_items_and_the_inspectors_pest_words(self):
        rep, _ = dp._mendo_report(self._report('bernillos'))
        lines, _ = dp._mendo_lines(rep)
        self.assertEqual([v[1] for v in lines], ['priority_foundation', 'priority_foundation'])
        self.assertEqual(lines[0][2], 'Hot water measured 113 F after 1 minute.')
        self.assertTrue(dp.has_active_pest_or_sewage(lines[1][2]))           # recorded droppings

    def test_notes_under_an_item_marked_in_are_not_findings(self):
        rep, why = dp._mendo_report(self._report('notes_only'))
        self.assertEqual((why, rep['out']), ('', {}))
        self.assertEqual([o[0] for o in rep['obs']], [34, 44, 44])
        self.assertEqual(dp._mendo_lines(rep), ([], False))
        # ... unless the inspector gave it a Severity and left the box on In
        page = self._report('notes_only').replace(
            '<strong>Observation: </strong>Dishwasher was repaired',
            '<strong>Severity: </strong>Minor<br><strong>Observation: </strong>Dishwasher leaks', 1)
        lines, _ = dp._mendo_lines(dp._mendo_report(page)[0])
        self.assertEqual([(v[1], v[2][:16]) for v in lines], [('core', 'Dishwasher leaks')])

    def test_other_forms_and_unreadable_pages(self):
        self.assertEqual(dp._mendo_report(self._report('mobile')), ({'form': 'Mobile Food Inspection Report'}, ''))
        self.assertEqual(dp._mendo_report(self._report('other_program'))[0]['form'],
                         'Other Program Element Inspection Report')
        self.assertEqual(dp._mendo_report('<html>Server Error</html>'), (None, 'not a report page'))
        clean = self._report('clean')
        self.assertEqual(dp._mendo_report(clean)[0]['out'], {})
        # a grid that is not filled in is never a clean inspection
        blank = clean.replace('box_checked', 'box_unchecked')
        self.assertEqual(dp._mendo_report(blank), (None, 'only 0 boxes are ticked on the grid'))
        short = re.sub(r'<tr>\s*<td style="text-align: left;">\s*52\..*?</tr>', '', clean, flags=re.S)
        self.assertEqual(dp._mendo_report(short), (None, 'the grid has 51 items, not 52'))

    def test_marked_item_without_words_ships_a_safe_title(self):
        rep, _ = dp._mendo_report(self._report('bernillos'))
        rep = dict(rep, obs=[], out={22: 'Sewage and wastewater properly disposed',
                                     23: 'No rodents, insects, birds, or animals',
                                     44: 'Premises; personal/cleaning items; vermin-proofing',
                                     51: 'Permit Suspension', 52: 'Multiple Major Critical Risk Violations'})
        lines, suspended = dp._mendo_lines(rep)
        self.assertTrue(suspended)
        self.assertEqual([v[2] for v in lines][:2], ['Wastewater properly disposed',
                                                    'No rodents, insects, birds or animals'])
        self.assertEqual(len(lines), 3)                                     # 51 and 52 are not lines
        self.assertFalse(dp.has_active_pest_or_sewage(' ||| '.join(v[2] for v in lines)))
        rec = dp._mendo_record(self.by_name["Bernillo's Inc"], 'ABC', 'x.cfm', rep)
        self.assertEqual((rec['risk_score'], rec['results']), (65, 'Permit suspended'))

    def test_names_left_out(self):
        for name in ('Mendocino Presbyterian Church', 'Fort Bragg USD - Bus Garage',
                     'Little Lake Grange #670', 'Camp Navarro', 'Dollar Tree #05853', 'El Cora Mexican Food Truck',
                     'South Coast Seniors, Inc', 'Safeway Fuel Center #965'):
            self.assertFalse(dp._mendo_ships(name), name)
        # school kitchens ship since 2026-12-09
        for name in ('Ukiah High School', 'FBUSD Diedrich Center'):
            self.assertTrue(dp._mendo_ships(name), name)
        # a vendor the county files with no premises has nowhere to be shown
        rep, _ = dp._mendo_report(self._report('clean'))
        row = dict(self.by_name["Bernillo's Inc"], mapAddress='0 General County \r\nMendocino County, CA 95482')
        self.assertIsNone(dp._mendo_record(row, 'ABC', 'x.cfm', rep))
        for name in ("Bernillo's Inc", 'Campbell Bros Confusion Hill LLC', 'The Gualala Hotel & Restaurant'):
            self.assertTrue(dp._mendo_ships(name), name)

    def _json(self, session, url, group, referer):
        if '/search/' in url:
            page = int(url.rsplit('/', 1)[1])
            return self.rows[page:page + 2]                # overlapping pages, as the site answers
        return self.histories.get(url.rsplit('/', 1)[1])

    def _page(self, url, referer=None):
        m = re.search(r'inspectionID=([0-9A-F-]+)', url)
        if not m or m.group(1) not in self.reports:
            raise dp.requests.RequestException('HTTP 500')
        return self.reports[m.group(1)]

    def test_fetch_lists_twice_reads_reports_and_holds_the_unread(self):
        with mock.patch.object(dp, '_tp_get_json', side_effect=self._json) as get, \
                mock.patch.object(dp, '_lake_get', side_effect=self._page), \
                mock.patch.object(dp, 'TP_DELAY', 0), mock.patch.object(dp, 'MENDO_WORKERS', 1), \
                mock.patch.object(dp, 'MENDO_CHUNK_DAYS', 100000), \
                mock.patch.object(dp, '_hold_freshness') as hold, \
                mock.patch.object(dp, '_set_group_status') as status:
            out = dp.fetch_mendocino(since_date='2026-06-01')
        searches = [c[0][1] for c in get.call_args_list if '/search/' in c[0][1]]
        self.assertEqual(len(searches), 10)                # two reads of five pages (four rows, then empty)
        self.assertEqual([(r['name'], r['inspection_date'], r['risk_score']) for r in out],
                         [('Burger King 7431 WI', '2026-09-03', 92), ('Surf Motel & Gardens', '2026-10-09', 100),
                          ("Bernillo's Inc", '2026-10-30', 96)])
        rec = out[0]
        self.assertEqual((rec['address'], rec['city'], rec['state'], rec['zip']),
                         ('1355 S Main St', 'Willits', 'CA', '95490'))
        self.assertEqual(rec['source_id'], 'mendocino_5c53a479-92ab-4635-bb8f-2b672b836134')
        self.assertIn('_templates/571/_report_full.cfm?inspectionID=5C53A479', rec['source_url'])
        # Burger King's 10-23 report did not load: dropped and held on its own
        self.assertEqual([(c[0][1], c[1]['key'][:8], c[1]['counted']) for c in hold.call_args_list],
                         [('2026-10-23', '4FBEE23A', True)])
        status.assert_not_called()                         # one unread report is held, not a red run

    def test_fetch_raises_when_the_list_keeps_shifting(self):
        calls = {'n': 0}

        def shifting(session, url, group, referer):
            page = int(url.rsplit('/', 1)[1])
            if page == 0:
                calls['n'] += 1
            return self.rows[calls['n'] % 3:][page:page + 2]

        with mock.patch.object(dp, '_tp_get_json', side_effect=shifting), mock.patch.object(dp, 'TP_DELAY', 0), \
                mock.patch.object(dp, 'MENDO_CHUNK_DAYS', 100000):
            with self.assertRaises(RuntimeError):
                dp.fetch_mendocino(since_date='2026-06-01')
        with mock.patch.object(dp, '_tp_get_json', return_value=None), mock.patch.object(dp, 'TP_DELAY', 0):
            with self.assertRaises(RuntimeError):                  # an unread list page is never an empty list
                dp.fetch_mendocino(since_date='2026-06-01')

    def test_registered(self):
        self.assertIn("(('mendocino',), MENDO_GROUP, fetch_mendocino)", _pipeline_source())
        self.assertIn(dp.MENDO_SOURCE, jev_reader.SOURCE_TIER_SOURCES)
        self.assertIn(dp.MENDO_SOURCE, jev_reader.SOURCE_TIER_SCORE_SOURCES)
        self.assertIn(' mendocino ', _workflow_sunday() + ' ')


class ColumbiaMOTest(unittest.TestCase):
    def setUp(self):
        data = json.loads(_read('columbiamo', 'sample.json'))
        self.rows = {r['name']: r for r in data['rows']}
        self.histories = data['histories']

    def _build(self, name, ship_from=None, day=None):
        row = self.rows[name]
        return dp._como_build(row, self.histories[row['id']], ship_from, day)

    def test_routine_inspections_only_scored_on_the_food_code_tier(self):
        recs, holds = self._build('PAPPOS PIZZAERIA AND PUB', day='2026-11-20')
        self.assertEqual(holds, [])                          # the listed day (a re-inspection) is in the history
        self.assertEqual([(r['inspection_date'], r['inspection_type'], r['risk_score']) for r in recs],
                         [('2026-11-13', 'Routine', 84), ('2026-04-15', 'Routine', 89)])
        rec = recs[0]
        self.assertEqual((rec['name'], rec['address'], rec['city'], rec['state'], rec['zip']),
                         ('Pappos Pizzaeria And Pub', '10 W Nifong Blvd Ste 125', 'Columbia', 'MO', '65203'))
        self.assertEqual((rec['priority_violations'], rec['priority_foundation_violations'], rec['core_violations']),
                         (0, 6, 4))
        self.assertEqual(rec['source_id'], 'como_105735')
        self.assertTrue(rec['violations'][0][2].startswith('Dented cans in dry storage area.'))
        # every line is the inspector's comment, never the citation's title
        self.assertFalse(any('PREMISES shall' in v[2] or v[2].startswith('3-') for v in rec['violations']))

    def test_attempts_and_clean_routines(self):
        recs, _ = self._build('SHORTWAVE COFFEE')
        self.assertEqual([(r['inspection_date'], r['risk_score']) for r in recs], [('2026-11-18', 99)])
        recs, _ = self._build('COTTONWOODS RV PARK')
        self.assertEqual([(r['inspection_date'], r['risk_score'], r['violations']) for r in recs],
                         [('2026-11-25', 100, []), ('2026-05-08', 100, [])])
        # the window's start and a listed day missing from the history
        recs, holds = self._build('COTTONWOODS RV PARK', ship_from='2026-06-01', day='2026-11-27')
        self.assertEqual(([r['inspection_date'] for r in recs], holds), (['2026-11-25'], ['2026-11-27']))

    def test_tier_from_the_section_the_paragraph_or_keywords(self):
        self.assertEqual(dp._como_tier('4-202.16 - Nonfood-contact surfaces. ...', 'x'), ('core', 'code'))
        self.assertEqual(dp._como_tier('4-501.114 - Chemical Sanitization. ...', 'x'), ('priority', 'code'))
        whole = dp._como_tier('6-501.12 - Cleaning, Frequency and Restrictions. (A) PHYSICAL FACILITIES shall', 'x')
        self.assertEqual(whole, ('core', 'code'))
        self.assertEqual(dp._como_tier('99-999.99 - A local rule', 'Dust on the ceiling vent')[1], 'keyword')
        self.assertEqual(dp._como_tier(None, 'Dust on the ceiling vent')[1], 'keyword')

    def test_unreadable_entries_hold_and_titles_are_safe(self):
        self.assertEqual(dp._como_violations({'0': 'not a list'}), (None, 0))
        lines, by_keyword = dp._como_violations({'0': [
            '18 - Physical Facilities', '6-501.111 - Controlling Pests. The PREMISES shall be maintained free of '
            'insects, rodents and other pests.', 'Corrected during inspection?: No', 'Repeat: No', 'Comments: ']})
        self.assertEqual([v[2] for v in lines], ['Physical Facilities'])
        self.assertFalse(dp.has_active_pest_or_sewage(lines[0][2]))
        row = self.rows['COTTONWOODS RV PARK']
        hist = [dict(self.histories[row['id']][0], violations={'0': 'not a list'})]
        self.assertEqual(dp._como_build(row, hist, None, None), ([], ['2026-11-25']))
        placeholder = [dict(self.histories[row['id']][0], inspectionId=0)]
        self.assertEqual(dp._como_build(row, placeholder, None, None), ([], ['2026-11-25']))

    def test_names_left_out(self):
        # a care home's kitchen ships since 2026-12-09, tagged
        recs, holds = self._build('SOLSTICE SENIOR LIVING')
        self.assertEqual((len(recs), holds, dp.record_facility_kind(recs[0])), (1, [], 'care'))
        for name in ('Rockbridge Child Dev. Ctr', 'West Jr High', 'Kindercare'):
            self.assertTrue(dp._como_ships(name), name)
        for name in ('Alpha Gamma Rho Kitchen', 'Columbia Manor', 'Hallsville Primary', 'Trinity Lutheran',
                     'Harrisburg Football Field', 'Shelter Insurance',
                     'Columbia Career Center', 'Kona Ice Mobile', 'Southern Boone Middle',
                     'Cacc Hickman Culinary', 'Gentry Ms Indoor Concessons',
                     'Lenoir Woods Slater Kitchen', 'The Villas At Blue Ridge', 'Bluffs, The',
                     'Dollar General #10546', 'Walgreens', 'CENTRAL BANK OF BOONE County',
                     'Salvation Army - Harbor H', 'Columbia Independent', 'Stephens'):
            self.assertFalse(dp._como_ships(name), name)
        for name in ("Shakespeare's Pizza", 'Pi Pizzeria', 'Flatbranch Pub & Brewery', 'Hy-Vee Bakery/Deli',
                     "Peggy Jean's Pies-Stadium", 'Ms Pizza', 'Highball', "Stephen's/ Star Cafe",
                     'Elk\'s Lodge', 'Breaktime #3001'):
            self.assertTrue(dp._como_ships(name), name)

    def test_fetch_filters_floor_and_format_guard(self):
        with mock.patch.object(dp, '_tp_fetch', return_value=[]) as tp:
            dp.fetch_columbia_mo(since_date='2999-01-01')
        cfg, since = tp.call_args[0][0], tp.call_args[0][1]
        self.assertLess(since, date.today().isoformat())             # never later than three weeks ago
        self.assertEqual(cfg['day_filters']('2026-11-20'),
                         {'keyword': '', 'permitType': 'Retail Food', 'from': '2026-11-20', 'to': '2026-11-20'})
        self.assertNotIn('unordered', cfg)
        self.assertEqual((cfg['group'], cfg['source']), ('Columbia MO', 'Columbia/Boone County Public Health'))

        def no_sections(cfg, since, limit):
            dp._COMO_TIER_STATS.update(lines=200, keyword=150)
            return []

        with mock.patch.object(dp, '_tp_fetch', side_effect=no_sections):
            with self.assertRaises(RuntimeError):                    # the citations lost their sections
                dp.fetch_columbia_mo(since_date='2026-11-01')

    def test_registered(self):
        self.assertIn("(('columbiamo', 'boonecounty'), COMO_GROUP, fetch_columbia_mo)", _pipeline_source())
        self.assertIn(dp.COMO_SOURCE, jev_reader.SOURCE_TIER_SOURCES)
        self.assertIn(dp.COMO_SOURCE, jev_reader.SOURCE_TIER_SCORE_SOURCES)
        self.assertIn(' columbiamo ', _workflow_sunday() + ' ')

# ── Hedgerow portals, second group (District 10 MI, Monroe County MI, Bloomington MN) ──

def _hh2_fac(fid, name, address, last='2026-11-20T10:00:00-05:00', ftype=None):
    return {'id': fid, 'facilityName': name, 'siteAddress': address, 'facilityType': ftype,
            'lastInspectionDate': last, 'latitude': 43.9, 'longitude': -85.8,
            'hazardScore': None, 'hazardRating': 'INFO_REDACTED'}


def _hh2_insp(iid, when, itype='Risk Based Inspection', reason=' Routine', flag=None):
    row = {'id': iid, 'inspectionDate': when, 'inspectionType': itype, 'inspectionReason': reason,
           'inspectionNumber': 'INSP-' + iid, 'hazardRating': 'INFO_REDACTED'}
    if flag is not None:
        row['hasInfractions'] = flag
    return row


def _hh2_item(title, severity, obs='', result='Out of Compliance', loc=None):
    return {'description': title, 'result': result,
            'cannedComments': [{'description': '3-501.16 (A) Except during preparation ...',
                                'severity': severity, 'observationComment': obs, 'locationComment': loc}]}


class HedgerowSecondGroupTest(th._Base):
    def setUp(self):
        super().setUp()
        for slug in ('dhd10', 'monroemi', 'bloomingtonmn'):
            p = mock.patch.dict(dp.HH_PORTALS[slug], {'list_min_rows': 1, 'lag_margin_days': 0})
            p.start()
            self.addCleanup(p.stop)

    def _run(self, slug, fetcher, facilities, inspections, checklists, since='2026-11-01'):
        portal = th.Portal(dp.HH_PORTALS[slug], {'result': facilities}, inspections, checklists)
        return portal, th._run(portal, fetcher, since=since)

    def test_district_10_ships_routine_visits_scored_on_the_stated_severity(self):
        facs = [_hh2_fac('f1', 'Village Restaurant LLC', '825 Michigan Ave, Baldwin MI 49304'),
                _hh2_fac('f2', 'Bear Lake Community Church', '1 Main St, Bear Lake MI 49614'),
                _hh2_fac('f3', "Big Tuck's Food Truck", ''),
                _hh2_fac('f4', 'Colley Concessions', '2 Fair St, Hart MI 49420'),
                _hh2_fac('f5', 'Subway 4252', '9 State St, Big Rapids MI 49307'),
                _hh2_fac('f6', 'Out Of State Diner', '4 Elm St, Toledo OH 43601')]
        insps = {'f1': [_hh2_insp('a1', '2026-11-20T12:25:15-05:00', flag=True),
                        _hh2_insp('a2', '2026-11-29T13:55:56-05:00', reason=' Follow-up', flag=True),
                        _hh2_insp('a0', '2025-06-11T09:00:00-04:00', flag=True)],
                 'f5': [_hh2_insp('b1', '2026-11-19T10:43:04-05:00', flag=False)]}
        checks = {'a1': [_hh2_item('Proper hot holding temperatures', 'Priority', 'Refried beans at 112F', loc='Crockpot'),
                         _hh2_item('Food-contact surfaces: cleaned and sanitized', 'Priority Foundation', 'Can opener blade soiled',
                                   result='Corrected During Inspection'),
                         _hh2_item('Certification of managerial employee', 'LAW', 'No certified food manager on staff'),
                         _hh2_item('Insects, rodents, & animals not present/outer openings protected', 'Core',
                                   'Back door has a gap at the bottom'),
                         _hh2_item('Sewage & waste water properly disposed', 'Core', 'Mop water dumped outside')],
                  'b1': []}
        portal, recs = self._run('dhd10', dp.fetch_dhd10, facs, insps, checks)
        self.assertEqual(sorted(portal.lists_requested()), ['f1', 'f5'])     # church, truck, concessions, Ohio: never read
        self.assertEqual(sorted(portal.checklists_requested()), ['a1', 'b1'])  # the follow-up and the old visit are not read
        by = {r['source_id']: r for r in recs}
        self.assertEqual(sorted(by), ['dhd10_a1', 'dhd10_b1'])
        r = by['dhd10_a1']
        self.assertEqual((r['name'], r['address'], r['city'], r['state'], r['zip']),
                         ('Village Restaurant LLC', '825 Michigan Ave', 'Baldwin', 'MI', '49304'))
        self.assertEqual([v[1] for v in r['violations']],
                         ['priority', 'priority_foundation', 'core', 'core', 'core'])   # LAW is core
        self.assertEqual(r['risk_score'], 100 - 5 - 2 - 3)
        self.assertIsNone(r['original_score'])
        self.assertEqual((r['results'], r['metro'], r['source']), ('', '', 'District Health Department #10 (MI)'))
        texts = [v[2] for v in r['violations']]
        self.assertEqual(texts[0], 'Proper hot holding temperatures: Refried beans at 112F (Crockpot)')
        self.assertEqual(texts[3], 'Pests and animals: Back door has a gap at the bottom')
        self.assertEqual(texts[4], 'Wastewater properly disposed: Mop water dumped outside')
        self.assertFalse(any(dp.has_active_pest_or_sewage(t) for t in texts))
        clean = by['dhd10_b1']                      # the row says no infractions: a clean visit
        self.assertEqual((clean['risk_score'], clean['violations']), (100, []))

    def test_an_empty_checklist_on_a_row_with_infractions_and_a_citation_of_no_severity_never_ship(self):
        facs = [_hh2_fac('f1', 'Casa Nueva', '7983 US 131 Hwy, Kalkaska MI 49646'),
                _hh2_fac('f2', 'Murphys Tavern', '1 Lake St, Luther MI 49656')]
        insps = {'f1': [_hh2_insp('u1', '2026-11-18T10:00:00-05:00', flag=True)],
                 'f2': [_hh2_insp('u2', '2026-11-17T10:00:00-05:00', flag=True)]}
        checks = {'u1': [], 'u2': [_hh2_item('Personal cleanliness', None, 'Cook without a hair restraint')]}
        _, recs = self._run('dhd10', dp.fetch_dhd10, facs, insps, checks)
        self.assertEqual(recs, [])
        held = dp._FRESHNESS_HOLDS.get('District Health Department #10 (MI)')
        self.assertTrue(held)                       # both are held for the next run, neither is a clean 100

    def test_monroe_reads_the_whole_form_and_leaves_follow_ups_out(self):
        grid = [{'description': f'Item {n}', 'result': 'In Compliance', 'cannedComments': []} for n in range(50)]
        facs = [_hh2_fac('m1', 'Ida Tavern', '2895 Lewis, Ida MI 48140', ftype='50 Seats or Less'),
                _hh2_fac('m2', 'Front Street Diner', '9 Front St, Monroe MI 48161', ftype='51 Seats or More'),
                _hh2_fac('m3', 'Fair Lemonade', '1 Fair Rd, Monroe MI 48161', ftype='TFU (profit)'),
                _hh2_fac('m4', 'Elks Lodge', '2 Oak, Monroe MI 48161', ftype='Civic Organizations, Churches, other Non-profits'),
                _hh2_fac('m5', 'Jefferson High', '3 Dixie, Monroe MI 48162', ftype='Low Risk, Catering and Schools'),
                _hh2_fac('m6', 'Pin Seekers', '15261 S. Dixie Hwy, Monroe MI 48161', ftype='51 Seats or More')]
        insps = {'m1': [_hh2_insp('r1', '2026-11-24T15:12:45-05:00', itype='Routine Inspection with Follow Up',
                                  reason=' Follow up, Routine')],
                 'm2': [_hh2_insp('r2', '2026-11-10T11:00:00-05:00', itype='Routine Inspection'),
                        _hh2_insp('r3', '2026-11-17T16:12:56-05:00', itype='Email/Phone/Text Follow Up',
                                  reason=' 1st Follow Up'),
                        _hh2_insp('r4', '2026-11-20T11:41:01-05:00', itype='Routine Follow Up At Facility',
                                  reason=' 1st Follow Up')],
                 'm6': [_hh2_insp('r5', '2026-11-19T09:00:00-05:00', itype='Routine Inspection')]}
        checks = {'r1': grid + [_hh2_item(' Food separated and protected', 'Priority', 'Beef above ready to eat foods')],
                  'r2': grid,             # every item answered In Compliance: a clean visit, read not assumed
                  'r5': []}               # nothing answered: not published, never a clean 100
        portal, recs = self._run('monroemi', dp.fetch_monroe_mi, facs, insps, checks)
        self.assertEqual(sorted(portal.lists_requested()), ['m1', 'm2', 'm6'])
        self.assertEqual(sorted(portal.checklists_requested()), ['r1', 'r2', 'r5'])
        by = {r['source_id']: r for r in recs}
        self.assertEqual(sorted(by), ['monmi_r1', 'monmi_r2'])
        self.assertEqual((by['monmi_r1']['risk_score'], by['monmi_r1']['inspection_type']),
                         (95, 'Routine Inspection with Follow Up'))
        self.assertEqual((by['monmi_r2']['risk_score'], by['monmi_r2']['violations']), (100, []))
        self.assertEqual(by['monmi_r1']['city'], 'Ida')

    def test_bloomington_cuts_the_licence_area_and_reads_minnesota_priorities(self):
        facs = [_hh2_fac('b1', 'Benihana-Restaurant', '8000 24TH AVE S, BLOOMINGTON MN 55425'),
                _hh2_fac('b2', 'Benihana-sushi', '8000 24TH AVE S, BLOOMINGTON MN 55425'),
                _hh2_fac('b3', "Chevy's Fresh-Mex-Bar", '2251 KILLEBREW DR, BLOOMINGTON MN 55425'),
                _hh2_fac('b4', 'Best Buy HQ-2nd Floor Micromarket', '7601 PENN AVE S, RICHFIELD MN 55423'),
                _hh2_fac('b5', 'Oak Grove-School Kitchen', '1 OAK ST, BLOOMINGTON MN 55420'),
                _hh2_fac('b6', 'El Jalisquillo -Sticker 141 License Plate number ABC123', '9 A ST, BLOOMINGTON MN 55420'),
                _hh2_fac('b7', 'TACO BELL #29688', '6500 LYNDALE AVE S, RICHFIELD MN 55423'),
                _hh2_fac('b8', '7-Eleven', '1 E 66TH ST, RICHFIELD MN 55423'),
                _hh2_fac('b9', 'Thai Basil House-', '9 W 98TH ST, BLOOMINGTON MN 55420'),
                _hh2_fac('b10', "Kohl's #257-Grocery", '1 W 78TH ST, BLOOMINGTON MN 55420'),
                _hh2_fac('b11', 'Cub Foods #31364-Meat Market', '2 W 78TH ST, BLOOMINGTON MN 55420'),
                _hh2_fac('b12', 'Cub Foods #31364-Deli', '2 W 78TH ST, BLOOMINGTON MN 55420'),
                _hh2_fac('b13', 'Seagate Technology -Restaurant', '3 W 78TH ST, BLOOMINGTON MN 55420'),
                _hh2_fac('b14', 'Friendship Village of Bloomington-Oak Terrace Restaurant', '4 W 78TH ST, BLOOMINGTON MN 55420')]
        cfg, skipped = dp.HH_PORTALS['bloomingtonmn'], collections.defaultdict(int)
        self.assertEqual([(dp._hh_facility(cfg, f, skipped) or {}).get('name') for f in facs],
                         ['Benihana', 'Benihana', "Chevy's Fresh-Mex", None, 'Oak Grove', None, 'Taco Bell #29688',
                          '7-Eleven', 'Thai Basil House', None, None, 'Cub Foods #31364', None, None])
        # a school kitchen ships since 2026-12-09; its licence area is its type, so it keeps its kind
        school = dp._hh_facility(cfg, facs[4], collections.defaultdict(int))
        self.assertEqual(dp.institution_kind(school['name'], school['type'], 'MN'), 'school')
        self.assertEqual((skipped['grocery shelves'], skipped['staff cafeteria, care home or shop']), (2, 2))
        insps = {'b1': [_hh2_insp('k1', '2026-11-12T10:00:00-06:00', itype='Inspection', reason=' Routine Inspection', flag=True)],
                 'b2': [_hh2_insp('k2', '2026-11-12T11:00:00-06:00', itype='Inspection', reason=' Routine Inspection', flag=False)],
                 'b7': [_hh2_insp('k3', '2026-11-13T10:00:00-06:00', itype='Inspection', reason=' Follow-up Inspection', flag=False),
                        _hh2_insp('k4', '2026-11-05T10:00:00-06:00', itype='Inspection', reason=' Routine Inspection', flag=True)]}
        checks = {'k1': [_hh2_item('Proper cold holding temperatures', 'P1', 'Guacamole at 42 dF'),
                         _hh2_item('Certified Food Protection Manager', 'P3', 'Certificate expired'),
                         _hh2_item('Adequate handwashing sinks properly supplied and accessible', 'P2', 'No soap at the bar sink')],
                  'k2': [],
                  'k4': [_hh2_item('Proper hot holding temperatures', 'Critical', 'Nacho cheese at 106 dF')]}
        _, recs = self._run('bloomingtonmn', dp.fetch_bloomington_mn, facs, insps, checks)
        by = {r['source_id']: r for r in recs}
        self.assertEqual(sorted(by), ['blmn_k1', 'blmn_k2'])       # k3 is a follow-up, k4 states no known priority
        r = by['blmn_k1']
        self.assertEqual((r['name'], r['address'], r['city'], r['metro']),
                         ('Benihana', '8000 24th Ave S', 'Bloomington', 'Minneapolis'))
        self.assertEqual([v[1] for v in r['violations']], ['priority', 'core', 'priority_foundation'])
        self.assertEqual(r['risk_score'], 92)
        # the sushi counter is the same restaurant: one id, so the worst visit of the day is the one kept
        self.assertEqual(dp.make_restaurant_id(r['name'], r['address'], r['city']),
                         dp.make_restaurant_id(by['blmn_k2']['name'], by['blmn_k2']['address'], by['blmn_k2']['city']))

    def test_one_observation_cited_under_two_paragraphs_counts_once(self):
        obs = 'Two of the three handwashing sinks were being used for other purposes'
        sink = _hh2_item('Handwashing sinks properly supplied and accessible', 'Core', obs, loc='Handwashing Sinks')
        sink['cannedComments'].append(dict(sink['cannedComments'][0], severity='Priority Foundation'))
        other = _hh2_item('Handwashing sinks properly supplied and accessible', 'Priority Foundation',
                          'No paper towels at the bar sink', loc='Bar')
        got = dp._hh_violations([sink, other], dp.HH_PORTALS['monroemi'])
        self.assertEqual([(v[1], v[2]) for v in got],
                         [('priority_foundation', f'Handwashing sinks properly supplied and accessible: {obs} (Handwashing Sinks)'),
                          ('priority_foundation',
                           'Handwashing sinks properly supplied and accessible: No paper towels at the bar sink (Bar)')])
        # Pima keeps a repeated citation as its own line: the county's count is its own.
        self.assertEqual(len(dp._hh_violations([sink], dp.HH_PORTALS['pima'])), 2)

    def test_kitchens_that_are_not_restaurants_go_by_name(self):
        for name in ('Camp Henry', 'Little Eden Camp', 'Garfield Township Hall',
                     'Mason County Eastern 3-6',
                     'Kalkaska Memorial Health Center', 'The Ladder Community Center', 'Onekama Lions Club',
                     'Monroe County Educational Center/Transition Center Kitchen',
                     'First Baptist Church', 'Hot Dog Concessions'):
            self.assertFalse(dp._hh2_name_ships(name), name)
        # school, senior-centre and care-home kitchens ship since 2026-12-09
        for name in ('Mason County Central Sr High', 'Luther Senior Citizens Center',
                     'Newaygo County Commission on Aging', 'Harborside Senior Living LLC'):
            self.assertTrue(dp._hh2_name_ships(name), name)
        for name in ('Campfire Grill at Ludington KOA', 'Best Bear Lodge & Campground', 'VFW Post 4249',
                     "Olga's Kitchen", 'Schoolhouse Lunchroom', 'West Shore Community College',
                     'Big Rapids Bowling Center', 'Cadillac Bpo Elks Lodge#680', 'Village Restaurant LLC'):
            self.assertTrue(dp._hh2_name_ships(name), name)

    def test_the_first_group_is_untouched_by_the_new_keys(self):
        item = [_hh2_item('Insects, rodents, & animals not present/outer openings protected', None, 'Gap under the door')]
        got = dp._hh_violations(item, dp.HH_PORTALS['pima'])
        self.assertEqual(len(got), 1)                               # no severity required, classifier tier
        self.assertTrue(got[0][2].startswith('Insects, rodents, & animals not present/outer openings'))
        for slug in ('pima', 'lubbock', 'mesquite', 'wichitafalls'):
            for key in ('require_severity', 'severity_map', 'title_rewrites', 'ship_type_re', 'ship_reason_re',
                        'name_ships'):
                self.assertNotIn(key, dp.HH_PORTALS[slug])

    def test_registered(self):
        src = _pipeline_source()
        sunday = _workflow_sunday().replace('"', ' ') + ' '
        for slug, fn in (('dhd10', 'fetch_dhd10'), ('monroemi', 'fetch_monroe_mi'),
                         ('bloomingtonmn', 'fetch_bloomington_mn')):
            cfg = dp.HH_PORTALS[slug]
            self.assertIn(f"(('{slug}',), HH_PORTALS['{slug}']['group'], {fn})", src)
            self.assertIn(cfg['source'], jev_reader.SOURCE_TIER_SOURCES)
            self.assertIn(cfg['source'], jev_reader.SOURCE_TIER_SCORE_SOURCES)
            self.assertIn(f' {slug} ', sunday)
            self.assertFalse(cfg['official_score'])
            self.assertTrue(cfg['require_severity'])



# ── Nevada County CA (Hedgerow portal, no score: Major / Minor marks) ──

def _neva_fac(fid, name, address, ftype='Food Facility', last='2026-11-16T10:00:00-08:00'):
    return {'id': fid, 'facilityName': name, 'siteAddress': address, 'facilityType': ftype,
            'hazardScore': 0, 'hazardRating': 'Unassessed', 'lastInspectionDate': last,
            'latitude': 39.22, 'longitude': -121.06}


def _neva_insp(iid, when, reason=' Routine Inspection', flag=True):
    return {'id': iid, 'inspectionDate': when, 'inspectionType': 'Routine Inspection',
            'inspectionReason': reason, 'hasInfractions': flag,
            'hazardScore': None, 'hazardRating': 'INFO_REDACTED'}


class NevadaCountyTest(th._Base):
    def setUp(self):
        super().setUp()
        p = mock.patch.dict(dp.HH_PORTALS['nevadaca'], {'list_min_rows': 1, 'lag_margin_days': 0})
        p.start()
        self.addCleanup(p.stop)

    def _run(self, facilities, inspections, checklists, since='2026-11-01'):
        portal = th.Portal(dp.HH_PORTALS['nevadaca'], {'result': facilities}, inspections, checklists)
        return portal, th._run(portal, dp.fetch_nevada_ca, since=since)

    def test_routine_visits_scored_on_the_major_minor_mark(self):
        facs = [_neva_fac('f1', 'Sunrise Cafe - Food Facility', '216 Broad St, Nevada City CA 95959'),
                _neva_fac('f2', 'Pastime Club - Bar', '10096 Donner Pass Rd, Truckee CA 96161', ftype='Bar'),
                _neva_fac('f3', 'Rainbow Market - Retail Market', '1 Main St, Grass Valley CA 95945',
                          ftype='Retail Market'),
                _neva_fac('f4', 'Camp Gold Hollow - Food Facility', '2 Lake Rd, Nevada City CA 95959'),
                _neva_fac('f5', 'Wolf Creek Care Center - Food Facility', '3 Elm St, Grass Valley CA 95945'),
                _neva_fac('f6', 'Union Hill School - School Kitchen', '4 Oak St, Grass Valley CA 95945',
                          ftype='School Kitchen')]
        insps = {'f1': [_neva_insp('a1', '2026-11-16T12:25:15-08:00'),
                        _neva_insp('a2', '2026-11-20T09:00:00-08:00', reason=' Follow-up Inspection')],
                 'f2': [_neva_insp('b1', '2026-11-13T10:43:04-08:00', flag=False)]}
        checks = {'a1': [_ala_cited('Proper hot and cold holding temperatures', 'Major', critical=True),
                         _ala_cited('Adequate handwashing facilities supplied & accessible', 'Minor', critical=True),
                         _ala_cited('No rodents, insects, birds, or animals', 'Minor', critical=True),
                         _ala_cited('Floors, walls and ceilings: built, maintained, and clean'),
                         _ala_cited('Floors, walls and ceilings: built, maintained, and clean'),
                         _ala_cited('Financially Complaint')],
                  'b1': []}
        portal, recs = self._run(facs, insps, checks)
        # market and camp: never read; the care home and the school are since 2026-12-09
        self.assertEqual(sorted(portal.lists_requested()), ['f1', 'f2', 'f5', 'f6'])
        self.assertEqual(sorted(portal.checklists_requested()), ['a1', 'b1'])  # the follow-up is not read
        by = {r['source_id']: r for r in recs}
        cafe = by['nevca_a1']
        self.assertEqual((cafe['name'], cafe['city'], cafe['state']), ('Sunrise Cafe', 'Nevada City', 'CA'))
        self.assertEqual([(v[1], v[2]) for v in cafe['violations']], [
            ('priority', 'Proper hot and cold holding temperatures'),
            ('priority_foundation', 'Adequate handwashing facilities supplied and accessible'),
            ('priority_foundation', 'No rodents, insects, birds or animals'),
            ('core', 'Floors, walls and ceilings: built, maintained, clean')])   # once; the fee item is no line
        self.assertEqual(cafe['risk_score'], 100 - 5 - 2 - 2 - 1)
        self.assertIsNone(cafe['original_score'])
        self.assertFalse(dp.has_active_pest_or_sewage(' ||| '.join(v[2] for v in cafe['violations'])))
        bar = by['nevca_b1']
        self.assertEqual((bar['name'], bar['risk_score'], bar['violations']), ('Pastime Club', 100, []))

    def test_an_unknown_mark_or_an_unpublished_checklist_is_not_shipped(self):
        facs = [_neva_fac('f1', 'Sunrise Cafe - Food Facility', '216 Broad St, Nevada City CA 95959'),
                _neva_fac('f2', 'Meze Eatery - Food Facility', '106 Mill St, Grass Valley CA 95945')]
        insps = {'f1': [_neva_insp('a1', '2026-11-16T12:25:15-08:00')],
                 'f2': [_neva_insp('b1', '2026-11-13T10:43:04-08:00', flag=True)]}
        checks = {'a1': [_ala_cited('Proper cooling methods', 'Severe', critical=True)],
                  'b1': []}                      # the row says there were infractions
        _, recs = self._run(facs, insps, checks)
        self.assertEqual(recs, [])
        sev = dp._neva_severity
        self.assertEqual(sev('Major', {'isCritical': True}), 'priority')
        self.assertEqual(sev('Minor', {'isCritical': True}), 'priority_foundation')
        self.assertEqual(sev('Minor', {'isCritical': False}), 'core')
        self.assertEqual(sev('', {'isCritical': False}), 'core')
        self.assertIsNone(sev('Severe', {'isCritical': True}))

    def test_names(self):
        self.assertEqual(dp._neva_name('Wolf Craft Collective LLC - Food Facility 16-49 seats', 'Food Facility'),
                         'Wolf Craft Collective LLC')
        self.assertEqual(dp._neva_name('Lake of the Pines Association- Clubhouse - Food Facility', 'Food Facility'),
                         'Lake of the Pines Association- Clubhouse')
        self.assertEqual(dp._neva_name('Smoked at The Owl Tavern', 'Bar'), 'Smoked at The Owl Tavern')
        for name in ('Eskaton Village - Grass Valley', 'HASCO Stations, LLC #8089', 'Grass Valley Chevron',
                     'Bear Ridge Youth Camp'):
            self.assertFalse(dp._neva_name_ships(name), name)
        # a hospital's kitchen ships since 2026-12-09
        for name in ('Grass Valley Elks Lodge #538', 'Northridge Of Nevada City', 'Back Porch Market',
                     'Sierra Nevada Memorial Hospital'):
            self.assertTrue(dp._neva_name_ships(name), name)

    def test_registered(self):
        cfg = dp.HH_PORTALS['nevadaca']
        self.assertIn("(('nevadaca',), NEVA_GROUP, fetch_nevada_ca)", _pipeline_source())
        self.assertIn(cfg['source'], jev_reader.SOURCE_TIER_SOURCES)
        self.assertIn(cfg['source'], jev_reader.SOURCE_TIER_SCORE_SOURCES)
        self.assertIn(' nevadaca ', _workflow_sunday().replace('"', ' ') + ' ')
        self.assertFalse(cfg['official_score'])
        self.assertNotIn('score_from_facility', cfg)


if __name__ == '__main__':
    unittest.main()
