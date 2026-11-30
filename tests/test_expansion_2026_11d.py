"""Fetchers added 2026-11-30: Oklahoma (the state's inspection search, which
carries Oklahoma City and Tulsa), Mississippi (MSDH) and eight Michigan
counties (Sword Solutions). Captured fixtures only, no network."""
import json
import os
import sys
import unittest
from datetime import date

sys.path.insert(0, os.path.join(os.path.dirname(__file__), '..'))
import dinescores_pipeline as dp  # noqa: E402
import jev_reader  # noqa: E402

FIX = os.path.join(os.path.dirname(__file__), 'fixtures')


def _read(*parts):
    with open(os.path.join(FIX, *parts), encoding='utf-8') as f:
        return f.read()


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
        # 13 routine visits, five of them schools; the five follow-ups stay out
        self.assertEqual(len(kept), 8)
        self.assertIn('ARK, THE', kept)
        self.assertFalse(any('SCHOOL' in n for n in kept))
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
                     'CATHOLIC CENTRAL HIGH CONCESSION', 'OAKLEY PARK ELEMENTARY FOOD SERVIC'):
            self.assertFalse(dp._mi_ships({'Name': name, 'IncidentType': 'Routine'}), name)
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


if __name__ == '__main__':
    unittest.main()
