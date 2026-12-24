"""Sacramento County on the MyHealthDepartment portal: the county's own
reports, joined to its open layer for each visit's type and result. HELD:
the config is not registered (nothing runs it) until the owner picks how
Sacramento is graded. The layer here is a stand-in; places are made up."""
import datetime as dt
import os
import sys
import unittest
from unittest import mock

sys.path.insert(0, os.path.join(os.path.dirname(__file__), '..'))
import dinescores_pipeline as dp  # noqa: E402

CFG = dp.SACP_CONFIG
DAY = '2026-12-10'


def _ms(day):
    return int(dt.datetime.strptime(day, '%Y-%m-%d').replace(tzinfo=dt.timezone.utc).timestamp() * 1000)


FACILITIES = [
    {'attributes': {'Facility_ID': 'FA1', 'Facility_Name': 'SAMPLE TEN ROOM',
                    'Facility_Address': '1010 10th St, Sacramento 95814-3502'},
     'geometry': {'x': -121.49, 'y': 38.58}},
    {'attributes': {'Facility_ID': 'FA2', 'Facility_Name': "SAMPLE BUD'S BUFFET",
                    'Facility_Address': '1016 10th St Ste 2, Sacramento 95814-3502'},
     'geometry': {'x': -121.49, 'y': 38.58}},
    {'attributes': {'Facility_ID': 'FA3', 'Facility_Name': 'SAMPLE SUBS',
                    'Facility_Address': '195 Blue Ravine Rd Ste 300, Folsom 95630'},
     'geometry': {'x': -121.15, 'y': 38.66}},
    {'attributes': {'Facility_ID': 'FA4', 'Facility_Name': 'SAMPLE SUBS',
                    'Facility_Address': '195 Blue Ravine Rd Ste 700, Folsom 95630'},
     'geometry': {'x': -121.15, 'y': 38.66}},
]
VISITS = [
    ('FA1', DAY, 'ROUTINE', 'PASS'),
    ('FA2', DAY, 'FOLLOW-UP', 'PASS'),
    ('FA3', DAY, 'ROUTINE', 'CONDITIONAL PASS'),
    ('FA4', '2026-11-02', 'ROUTINE', 'CLOSED'),
]


def _layer(url, where=None, out_fields=None, **kw):
    if url.endswith('/0'):
        return FACILITIES * 1200           # past SACP_MIN_FACILITIES; the index keeps them apart by id
    return [{'attributes': {'Facility_ID': f, 'Inspection_Date': _ms(d), 'Inspection_Type': t,
                            'Inspection_Result': r}} for f, d, t, r in VISITS
            if f"'{d[:4]}-01-01'" in (where or '')]


def _row(name, street, city='SACRAMENTO ', day=DAY, **kw):
    row = {'inspectionID': f'GUID-{name}-{street}-{day}', 'establishmentName': name, 'addressLine1': street,
           'city': city, 'state': 'CA', 'zip': '95814', 'inspectionDate': f'{day}T00:00:00.000Z',
           'purpose': None, 'programName': 'FOOD PROTECTION', 'permitType': 'RESTAURANT',
           'inspectionType': 'Retail Food Facility', 'score': 0}
    row.update(kw)
    return row


class Base(unittest.TestCase):

    def setUp(self):
        dp._SACP_LAYER.update(facilities=None, years={})
        for target, value in ((dp, '_arcgis_query_all'),):
            p = mock.patch.object(target, value, side_effect=_layer)
            p.start()
            self.addCleanup(p.stop)
        p = mock.patch.object(dp, '_sacp_places', return_value={
            'samplegoneplace|77|sacramento': ['Sample Gone Place', '77 K St Ste 1', 'Sacramento']})
        p.start()
        self.addCleanup(p.stop)
        self.addCleanup(lambda: dp._SACP_LAYER.update(facilities=None, years={}))

    def place(self, *a, **kw):
        row = _row(*a, **kw)
        parsed = dp._parse_mhd_record(row, 'sacramento', CFG['display_name'], 'Sacramento', 'CA', 'none', 'Sacramento')
        return dp._sacp_place(parsed, row)


class PlaceTests(Base):

    def test_a_visit_ships_under_the_layers_spelling_with_its_type_and_result(self):
        r = self.place('Sample Ten Room', '1010 10TH ST')
        # exactly what fetch_sacramento ships for the facility, so the id is the stored one
        self.assertEqual((r['name'], r['address'], r['city'], r['zip']),
                         ('Sample Ten Room', '1010 10Th St', 'Sacramento', '95814'))
        self.assertEqual(r['_sacp'], {'facility': 'FA1', 'type': 'ROUTINE', 'result': 'PASS', 'listed': True})
        self.assertEqual((r['latitude'], r['longitude']), (38.58, -121.49))
        r = self.place("SAMPLE BUD'S BUFFET", '1016 10th St')
        self.assertEqual((r['name'], r['address']), ("Sample Bud's Buffet", '1016 10Th St Ste 2'))
        self.assertEqual(r['_sacp']['type'], 'FOLLOW-UP')

    def test_two_facilities_of_one_name_and_house_are_told_apart_by_the_street(self):
        self.assertEqual(self.place('SAMPLE SUBS', '195 Blue Ravine Rd Ste 300', city='Folsom')['_sacp']['facility'],
                         'FA3')
        r = self.place('SAMPLE SUBS', '195 Blue Ravine Rd Ste 700', city='Folsom', day='2026-11-02')
        self.assertEqual((r['_sacp']['facility'], r['_sacp']['result']), ('FA4', 'CLOSED'))

    def test_a_facility_the_layer_lists_without_that_visit(self):
        r = self.place('Sample Ten Room', '1010 10th St', day='2026-12-20')
        self.assertEqual(r['_sacp'], {'facility': 'FA1', 'type': '', 'result': '', 'listed': False})
        self.assertEqual(r['name'], 'Sample Ten Room')

    def test_a_place_the_layer_no_longer_lists_takes_its_stored_spelling(self):
        r = self.place('SAMPLE GONE PLACE', '77 K ST')
        self.assertEqual((r['name'], r['address'], r['city']), ('Sample Gone Place', '77 K St Ste 1', 'Sacramento'))
        self.assertEqual(r['_sacp'], {'facility': '', 'type': '', 'result': '', 'listed': False})
        r = self.place('SAMPLE NEW CAFE', '5 FRONT ST', city='ELK GROVE')
        self.assertEqual((r['name'], r['address'], r['city']), ('Sample New Cafe', '5 Front St', 'Elk Grove'))

    def test_a_short_layer_stops_the_read(self):
        dp._SACP_LAYER.update(facilities=None, years={})
        with mock.patch.object(dp, '_arcgis_query_all', return_value=FACILITIES):
            with self.assertRaises(RuntimeError):
                dp._sacp_facilities()


class LineTests(unittest.TestCase):

    def test_the_section_list_goes_and_the_inspectors_words_stay(self):
        self.assertEqual(dp._sacp_line('14b: 114097, 114099.1, 114185.3 (a-c) MAJOR VIOLATION: Dishes washed with '
                                       '0 ppm chlorine sanitizer. Corrected at time of inspection.'),
                         '14b: MAJOR VIOLATION: Dishes washed with 0 ppm chlorine sanitizer. Corrected at time of '
                         'inspection.')
        self.assertEqual(dp._sacp_line('44d: 114256, 114256.1. Employee personal items stored over food.'),
                         '44d: Employee personal items stored over food.')

    def test_a_line_with_no_words_gets_its_form_items_title(self):
        self.assertEqual(dp._sacp_line('7: 113996, 113998, 114037'), '7: Proper hot and cold holding temperatures')
        self.assertEqual(dp._sacp_line('22: 114197'), '22: Wastewater properly disposed')
        # the vermin item in the registered wording: a pest chip, never an F by itself
        pest = dp._sacp_line('23: 114259, 114259.1')
        self.assertEqual(pest, f'23: {dp.MHD_PEST_ITEM_TITLE}')
        self.assertFalse(dp.has_active_pest_or_sewage(pest))

    def test_what_an_inspector_saw_reaches_the_text_rule(self):
        line = dp._sacp_line('23: 114259, 114259.1 MAJOR VIOLATION: Live cockroaches observed behind the cook line.')
        self.assertTrue(dp.has_active_pest_or_sewage(line))
        self.assertFalse(dp.has_active_pest_or_sewage(dp._sacp_line('23: 114259 About 3 flies observed inside kitchen.')))

    def test_tiers_and_the_score(self):
        t = dp._sacp_form_tier
        self.assertEqual(t('7: MAJOR VIOLATION: Sliced tomato at 70F.'), ('priority', 'stated'))
        self.assertEqual(t('7: Shredded cheese measured 46F.'), ('priority_foundation', 'item'))
        self.assertEqual(t('1b: Facility lacks a food safety certificate.'), ('priority_foundation', 'item'))
        self.assertEqual(t('33: Ice buildup inside chest freezer.'), ('core', 'item'))
        self.assertEqual(t('Kitchen needs cleaning.'), (None, None))
        s = dp._sacp_form_score
        # a major 5, another risk factor item 2, a good practice item 1; an item once; 14a and 14b are two
        self.assertEqual(s(['14b: MAJOR VIOLATION: 0 ppm sanitizer.', '14a: slime in soda gun', '14a: slime in ice machine',
                            '33: dirty shelf', '7: cheese at 46F']), 90)
        self.assertEqual(s(['7: cheese at 46F', '7: MAJOR VIOLATION: tomato at 70F']), 95)
        self.assertIsNone(s([]))


def _rec(kind, result, lines=(), listed=True, facility='FA1', day=DAY, risk=None):
    v = [['x', dp._sacp_form_tier(line)[0] or 'core', line] for line in lines]
    return {'name': 'Sample Ten Room', 'address': '1010 10Th St', 'city': 'Sacramento', 'state': 'CA',
            'inspection_date': day, 'violations': v, 'source_id': f'GUID-{kind}-{result}-{day}',
            'risk_score': risk if risk is not None else (dp._sacp_form_score(list(lines)) if lines else 100),
            'original_score': None, 'results': '', 'inspection_type': 'Retail Food Facility',
            '_sacp': {'facility': facility, 'type': kind, 'result': result, 'listed': listed}}


class PostTests(unittest.TestCase):
    today = dt.date(2026, 12, 24)

    def post(self, *recs):
        with mock.patch.object(dp, '_hold_freshness') as hold:
            out = dp._sacp_post(list(recs), 'Sacramento County', today=self.today)
        return out, hold

    def test_a_routine_pass_is_graded_on_its_findings(self):
        out, _ = self.post(_rec('ROUTINE', 'PASS', ['7: MAJOR VIOLATION: tomato at 70F', '33: dirty shelf']))
        self.assertEqual([(r['risk_score'], r['results'], r['inspection_type']) for r in out], [(94, 'Pass', 'Routine')])
        self.assertNotIn('_sacp', out[0])
        self.assertNotIn('followup_status', out[0])

    def test_a_conditional_pass_is_a_c_at_best_and_a_closure_an_f(self):
        out, _ = self.post(_rec('ROUTINE', 'CONDITIONAL PASS', ['7: MAJOR VIOLATION: a', '6: MAJOR VIOLATION: b']),
                           _rec('ROUTINE', 'CLOSED', ['21: No hot water in the facility.']),
                           _rec('ROUTINE', 'CONDITIONAL PASS', ['7: x'], risk=60))
        self.assertEqual([r['risk_score'] for r in out], [79, 65, 60])       # a cap only lowers
        self.assertEqual(out[1]['results'], 'Closed')

    def test_a_closure_for_a_fire_changes_no_grade_unless_a_hazard_is_recorded(self):
        out, _ = self.post(_rec('ROUTINE', 'CLOSED', ['45: Facility closed due to a kitchen fire.']),
                           _rec('ROUTINE', 'CLOSED', ['45: Closed due to a fire; rodent droppings on the shelves.']))
        self.assertEqual([r['risk_score'] for r in out], [99, 65])

    def test_a_follow_up_never_lifts_a_grade(self):
        out, _ = self.post(_rec('FOLLOW-UP', 'PASS'),                               # everything corrected
                           _rec('FOLLOW-UP', 'PASS', ['21: Hot water still 78F.']),  # items open
                           _rec('FOLLOW-UP', 'CLOSED', ['22: Sewage backing up in the kitchen.']))
        self.assertEqual(len(out), 2)
        self.assertEqual((out[0]['followup_status'], out[0]['risk_score'], out[0]['violations'], out[0]['results']),
                         ('violations_corrected', None, [], 'Violations corrected'))
        self.assertEqual((out[1]['risk_score'], out[1]['results'], out[1]['inspection_type']), (65, 'Closed', 'Follow-Up'))

    def test_visits_that_are_not_inspections_ship_nothing(self):
        out, _ = self.post(_rec('ROUTINE', 'NOT APPLICABLE'), _rec('ATTEMPTED - UNABLE TO INSPECT', ''),
                           _rec('INITIAL/PERMIT (EH)', 'PASS', ['48: Plan check approved.']))
        self.assertEqual(out, [])

    def test_a_visit_the_layer_does_not_list(self):
        recent = _rec('', '', ['7: cheese at 46F'], listed=False, day='2026-12-22')
        old_cited = _rec('', '', ['7: cheese at 46F'], listed=False, day='2026-10-01')
        old_empty = _rec('', '', listed=False, day='2026-10-01')
        gone = _rec('', '', ['33: dirty shelf'], listed=False, facility='', day='2026-12-22')
        out, hold = self.post(recent, old_cited, old_empty, gone)
        # a recent one whose facility is listed waits for the layer, uncounted
        hold.assert_called_once()
        self.assertEqual(hold.call_args.args[:2], ('Sacramento County Health Dept', '2026-12-22'))
        self.assertIs(hold.call_args.kwargs.get('counted'), False)
        # an older one, or a place the layer dropped, is graded on what it lists; an empty one is left out
        self.assertEqual([(r['inspection_date'], r['risk_score'], r['inspection_type']) for r in out],
                         [('2026-10-01', 98, 'Inspection'), ('2026-12-22', 99, 'Inspection')])


class HeldTests(Base):

    def test_nothing_can_run_the_reader_before_the_owner_has_picked(self):
        self.assertNotIn('ca:sacramento', dp.MHD_METRO_JURISDICTIONS)
        self.assertFalse(any(c.get('path') == 'sacramento' or c.get('post') == 'sacramento'
                             for c in dp.MHD_METRO_JURISDICTIONS.values()))
        self.assertNotIn('sacramentoportal', dp.MHD_METRO_SLUG_GROUPS)
        with open(os.path.join(os.path.dirname(__file__), '..', '.github', 'workflows', 'refresh-data.yml')) as f:
            text = f.read()
        sunday = next(line for line in text.splitlines() if line.strip().startswith('SUNDAY="'))
        self.assertIn('sacramento', sunday.split('"')[1].split())           # the open layer's reader still runs

    def test_the_whole_reader_on_stand_in_rows(self):
        rows = [_row('Sample Ten Room', '1010 10TH ST'),
                _row("SAMPLE BUD'S BUFFET", '1016 10th St'),
                _row('SAMPLE SUBS', '195 Blue Ravine Rd Ste 300', city='Folsom', zip='95630'),
                _row('SAMPLE POOL', '1 Pool Way', programName='RECREATIONAL HEALTH', permitType='REC HEALTH PERMIT-SPA'),
                _row('SAMPLE LITTLE LEAGUE', '9 Field Rd', permitType='SEASONAL HIGH RISK')]
        with mock.patch.object(dp, '_mhd_fetch_window', return_value=rows), \
                mock.patch.object(dp.time, 'sleep'), \
                mock.patch.object(dp, '_hold_freshness'), \
                mock.patch.object(dp, 'SKIP_KNOWN_INSPECTIONS', False):
            out = dp._fetch_mhd_jurisdiction_api(object(), 'ca:sacramento', CFG, since_date=DAY, until_date=DAY,
                                                 fetch_violations=False)
        got = {r['name']: r for r in out}
        self.assertEqual(sorted(got), ["Sample Bud's Buffet", 'Sample Subs', 'Sample Ten Room'])
        self.assertEqual(got['Sample Ten Room']['source'], 'Sacramento County Health Dept')
        self.assertEqual(got['Sample Ten Room']['supersedes_source_id'], 'sac_')
        self.assertEqual((got['Sample Ten Room']['results'], got['Sample Ten Room']['inspection_type']),
                         ('Pass', 'Routine'))
        self.assertEqual(got["Sample Bud's Buffet"]['followup_status'], 'violations_corrected')
        self.assertEqual(got['Sample Subs']['results'], 'Conditional Pass')
        self.assertTrue(all('_sacp' not in r for r in out))
        # the stored ids: the layer's spelling is what fetch_sacramento hashes
        self.assertEqual(dp.make_restaurant_id(got['Sample Ten Room']['name'], got['Sample Ten Room']['address'],
                                               got['Sample Ten Room']['city']),
                         dp.make_restaurant_id('Sample Ten Room', '1010 10Th St', 'Sacramento'))

    def test_the_tables_name_the_readers(self):
        self.assertIs(dp.MHD_PLACE_REWRITERS[CFG['place_rewrite']], dp._sacp_place)
        self.assertIs(dp.MHD_LINE_REWRITERS[CFG['line_rewrite']], dp._sacp_line)
        self.assertIs(dp.MHD_TIER_READERS[CFG['tiers']], dp._sacp_form_tier)
        self.assertIs(dp.MHD_FORM_SCORERS[CFG['tiers']], dp._sacp_form_score)
        self.assertIs(dp.MHD_POST_STEPS[CFG['post']], dp._sacp_post)


class TableTests(unittest.TestCase):

    def test_the_committed_place_table_loads_and_its_keys_are_its_places(self):
        places = dp._sacp_places(dp.SACP_PLACES_PATH)
        self.assertGreaterEqual(len(places), 5000)
        for key, (name, address, city) in list(places.items())[:200]:
            self.assertEqual(dp._kkm_key(name, address, city), key)

    def test_a_missing_table_only_costs_the_fallback(self):
        self.assertEqual(dp._sacp_places(os.path.join(os.path.dirname(__file__), 'no-such-table.json')), {})


if __name__ == '__main__':
    unittest.main()
