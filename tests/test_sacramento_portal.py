"""Sacramento County on the MyHealthDepartment portal: the county's own
reports, joined to its open layer for each visit's type and result.
Switched on 2026-12-24 (the owner's pick: grade on the findings). The layer
here is a stand-in; places are made up."""
import datetime as dt
import json
import os
import sqlite3
import sys
import tempfile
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
    {'attributes': {'Facility_ID': 'FA5', 'Facility_Name': 'SAMPLE PHO',
                    'Facility_Address': '55 Stockton Blvd, Sacramento 95824'},
     'geometry': {'x': -121.44, 'y': 38.51}},
    {'attributes': {'Facility_ID': 'FA6', 'Facility_Name': 'SAMPLE HOTEL',
                    'Facility_Address': '66 Arden Way, Sacramento 95815'},
     'geometry': {'x': -121.42, 'y': 38.60}},
    {'attributes': {'Facility_ID': 'FA7', 'Facility_Name': 'SAMPLE TAVERN',
                    'Facility_Address': '77 J St, Sacramento 95814'},
     'geometry': {'x': -121.49, 'y': 38.58}},
    {'attributes': {'Facility_ID': 'FA8', 'Facility_Name': 'SAMPLE CHURCH',
                    'Facility_Address': '88 Micron Ave, Sacramento 95827'},
     'geometry': {'x': -121.33, 'y': 38.55}},
]
VISITS = [
    ('FA1', DAY, 'ROUTINE', 'PASS'),
    ('FA1', '2026-10-05', 'ATTEMPTED - UNABLE TO INSPECT', 'PASS'),
    ('FA1', '2026-09-01', 'ROUTINE', 'CONDITIONAL PASS'),
    ('FA2', DAY, 'FOLLOW-UP', 'PASS'),
    ('FA2', '2026-12-08', 'ROUTINE', 'CLOSED'),
    ('FA3', DAY, 'ROUTINE', 'CONDITIONAL PASS'),
    ('FA3', DAY, 'ROUTINE', 'IN COMPLIANCE'),          # its bar, the same day
    ('FA3', DAY, 'INITIAL/PERMIT (EH)', 'MINOR VIOLATIONS'),
    ('FA4', '2026-11-02', 'ROUTINE', 'CLOSED'),
    ('FA4', '2026-11-02', 'FOLLOW-UP', 'PASS'),        # closed and reopened that day
    ('FA4', '2025-12-30', 'FOLLOW-UP', 'CLOSED'),
    ('FA4', '2026-01-03', 'FOLLOW-UP', 'REINSTATEMENT OF PERMIT FOLLOWING SUSPENSION'),
    # The layer also files a facility's stormwater and pool reports under its
    # food permit (2026-12-27): a stormwater ROUTINE the day of a food follow-up,
    ('FA5', '2026-06-01', 'ROUTINE', 'CLOSED'),
    ('FA5', '2026-06-04', 'ROUTINE', 'MINOR VIOLATIONS', 'SW-5'),
    ('FA5', '2026-06-04', 'FOLLOW-UP', 'PASS', 'FU-5'),
    # a pool suspended the day of a food routine, and a pool suspended alone,
    ('FA6', '2026-07-01', 'ROUTINE', 'SUSPENSION OF PERMIT TO OPERATE'),
    ('FA6', '2026-07-08', 'FOLLOW-UP', 'REINSTATEMENT OF PERMIT FOLLOWING SUSPENSION'),
    ('FA6', '2026-07-20', 'FOLLOW-UP', 'PASS'),
    ('FA6', '2026-08-03', 'ROUTINE', 'PASS', 'FOOD-6'),
    ('FA6', '2026-08-03', 'ROUTINE', 'SUSPENSION OF PERMIT TO OPERATE', 'POOL-6'),
    # two food reports of one day, a satellite facility's own report (no placard)
    ('FA7', '2026-09-09', 'ROUTINE', 'CONDITIONAL PASS', 'KITCHEN-7'),
    ('FA7', '2026-09-09', 'ROUTINE', 'PASS', 'BAR-7'),
    ('FA8', '2026-10-10', 'ROUTINE', 'MINOR VIOLATIONS', 'SAT-8'),
    # a food routine the county left with no placard result, beside a stormwater report
    ('FA7', '2026-11-19', 'ROUTINE', 'NOT APPLICABLE', 'NA-7'),
    ('FA7', '2026-11-19', 'ROUTINE', 'IN COMPLIANCE', 'SW-7'),
]
PRINTABLE = 'https://inspections.myhealthdepartment.com/sacramento/print/?task=getPrintable&path=sacramento&pKey={}'
GUIDS = {'SW-5': '5D7E0A3C-0000-4000-8000-000000000005', 'FU-5': '5D7E0A3C-0000-4000-8000-0000000000F5',
         'FOOD-6': '6D7E0A3C-0000-4000-8000-000000000006', 'POOL-6': '6D7E0A3C-0000-4000-8000-0000000000B6',
         'KITCHEN-7': '7D7E0A3C-0000-4000-8000-000000000007', 'BAR-7': '7D7E0A3C-0000-4000-8000-0000000000B7',
         'SAT-8': '8D7E0A3C-0000-4000-8000-000000000008', 'NA-7': '7D7E0A3C-0000-4000-8000-0000000000A7',
         'SW-7': '7D7E0A3C-0000-4000-8000-0000000000C7'}


def _layer(url, where=None, out_fields=None, **kw):
    if url.endswith('/0'):
        return FACILITIES * 1200           # past SACP_MIN_FACILITIES; the index keeps them apart by id
    return [{'attributes': {'Facility_ID': f, 'Inspection_Date': _ms(d), 'Inspection_Type': t,
                            'Inspection_Result': r,
                            'Inspection_Report': PRINTABLE.format(GUIDS[g[0]]) if g else None}}
            for f, d, t, r, *g in VISITS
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
        dp._SACP_LAYER.update(facilities=None, years={}, days={}, reports={})
        for target, value in ((dp, '_arcgis_query_all'),):
            p = mock.patch.object(target, value, side_effect=_layer)
            p.start()
            self.addCleanup(p.stop)
        p = mock.patch.object(dp, '_sacp_places', return_value={
            'samplegoneplace|77|sacramento': ['Sample Gone Place', '77 K St Ste 1', 'Sacramento']})
        p.start()
        self.addCleanup(p.stop)
        self.addCleanup(lambda: dp._SACP_LAYER.update(facilities=None, years={}, days={}, reports={}))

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
        # the visit before it: the routine visit of September (an attempted visit is none)
        self.assertEqual(r['_sacp'], {'facility': 'FA1', 'type': 'ROUTINE', 'result': 'PASS', 'listed': True,
                                      'reopened': False, 'prior': ('2026-09-01', 'CONDITIONAL PASS')})
        self.assertEqual((r['latitude'], r['longitude']), (38.58, -121.49))
        r = self.place("SAMPLE BUD'S BUFFET", '1016 10th St')
        self.assertEqual((r['name'], r['address']), ("Sample Bud's Buffet", '1016 10Th St Ste 2'))
        self.assertEqual(r['_sacp']['type'], 'FOLLOW-UP')
        self.assertEqual(r['_sacp']['prior'], ('2026-12-08', 'CLOSED'))

    def test_two_facilities_of_one_name_and_house_are_told_apart_by_the_street(self):
        self.assertEqual(self.place('SAMPLE SUBS', '195 Blue Ravine Rd Ste 300', city='Folsom')['_sacp']['facility'],
                         'FA3')
        r = self.place('SAMPLE SUBS', '195 Blue Ravine Rd Ste 700', city='Folsom', day='2026-11-02')
        self.assertEqual((r['_sacp']['facility'], r['_sacp']['result']), ('FA4', 'CLOSED'))

    def test_a_days_lead_visit_is_an_inspection_at_the_days_worst_result(self):
        visits = dp._sacp_visits(2026)
        # a restaurant and its bar, and a permit visit, on one day: the conditional pass leads
        self.assertEqual(visits[('FA3', DAY)], ('ROUTINE', 'CONDITIONAL PASS', False))
        # closed and reopened the same day: the closure leads, and the day says so
        self.assertEqual(visits[('FA4', '2026-11-02')], ('ROUTINE', 'CLOSED', True))
        self.assertEqual(visits[('FA2', DAY)], ('FOLLOW-UP', 'PASS', False))
        c = dp._sacp_visit_class
        self.assertEqual([c('ROUTINE', 'PASS'), c('COMPLAINT', 'MINOR VIOLATIONS'), c('FOLLOW-UP', 'CLOSED')],
                         ['visit', 'visit', 'followup'])
        for kind, result in (('INITIAL/PERMIT (EH)', 'PASS'), ('ATTEMPTED - UNABLE TO INSPECT', 'PASS'),
                             ('ROUTINE', 'NOT APPLICABLE'), ('CUPA SINGLE', 'PASS'),
                             ('ROUTINE', 'MOBILE FOOD FACILITY PERMIT NOT APPROVED'),
                             ('ROUTINE', 'INCOMPLETE BUSINESS PLAN - RETURNED TO SENDER')):
            self.assertEqual(c(kind, result), 'none', (kind, result))

    def test_the_visit_before_is_looked_up_across_the_new_year(self):
        self.assertEqual(dp._sacp_prior('FA4', '2026-01-03'), ('2025-12-30', 'CLOSED'))
        self.assertIsNone(dp._sacp_prior('FA4', '2025-12-30'))
        self.assertEqual(dp._sacp_prior('FA2', DAY), ('2026-12-08', 'CLOSED'))

    def test_a_facility_the_layer_lists_without_that_visit(self):
        r = self.place('Sample Ten Room', '1010 10th St', day='2026-12-20')
        self.assertEqual(r['_sacp'], {'facility': 'FA1', 'type': '', 'result': '', 'listed': False,
                                      'reopened': False, 'prior': None})
        self.assertEqual(r['name'], 'Sample Ten Room')

    def test_a_place_the_layer_no_longer_lists_takes_its_stored_spelling(self):
        r = self.place('SAMPLE GONE PLACE', '77 K ST')
        self.assertEqual((r['name'], r['address'], r['city']), ('Sample Gone Place', '77 K St Ste 1', 'Sacramento'))
        self.assertEqual(r['_sacp'], {'facility': '', 'type': '', 'result': '', 'listed': False,
                                      'reopened': False, 'prior': None})
        r = self.place('SAMPLE NEW CAFE', '5 FRONT ST', city='ELK GROVE')
        self.assertEqual((r['name'], r['address'], r['city']), ('Sample New Cafe', '5 Front St', 'Elk Grove'))

    def test_a_short_layer_stops_the_read(self):
        dp._SACP_LAYER.update(facilities=None, years={}, days={}, reports={})
        with mock.patch.object(dp, '_arcgis_query_all', return_value=FACILITIES):
            with self.assertRaises(RuntimeError):
                dp._sacp_facilities()


class OtherReportsTests(Base):
    """The layer lists a facility's stormwater and pool reports beside its
    food inspections, with words of their own; the portal lists only food."""

    def test_a_stormwater_routine_never_makes_a_food_follow_up_a_routine_visit(self):
        visits = dp._sacp_visits(2026)
        self.assertEqual(visits[('FA5', '2026-06-04')], ('FOLLOW-UP', 'PASS', False))
        # found by its day alone, and by its own id
        r = self.place('SAMPLE PHO', '55 Stockton Blvd', day='2026-06-04')
        self.assertEqual((r['_sacp']['type'], r['_sacp']['result']), ('FOLLOW-UP', 'PASS'))
        r = self.place('SAMPLE PHO', '55 Stockton Blvd', day='2026-06-04', inspectionID=GUIDS['FU-5'].lower())
        self.assertEqual((r['_sacp']['type'], r['_sacp']['result'], r['_sacp']['prior']),
                         ('FOLLOW-UP', 'PASS', ('2026-06-01', 'CLOSED')))

    def test_a_pools_suspension_is_never_the_kitchens_closure(self):
        visits = dp._sacp_visits(2026)
        # the day of a food routine: the routine, not closed
        self.assertEqual(visits[('FA6', '2026-08-03')], ('ROUTINE', 'PASS', False))
        # a pool suspended or reinstated alone: no kitchen visit that day
        self.assertNotIn(('FA6', '2026-07-01'), visits)
        self.assertNotIn(('FA6', '2026-07-08'), visits)
        # so a food follow-up after it is not "after a closure"
        self.assertIsNone(dp._sacp_prior('FA6', '2026-07-20'))
        r = self.place('SAMPLE HOTEL', '66 Arden Way', day='2026-08-03', inspectionID=GUIDS['FOOD-6'])
        self.assertEqual((r['_sacp']['result'], r['_sacp']['reopened']), ('PASS', False))
        out = dp._sacp_post([dict(r, risk_score=96, original_score=96,
                                  violations=[['core', 'x', '40: Wet wiping cloths on counter.']])], 'Sacramento County')
        self.assertEqual([x['risk_score'] for x in out], [96])

    def test_each_report_takes_its_own_result(self):
        visits = dp._sacp_visits(2026)
        self.assertEqual(visits[('FA7', '2026-09-09')], ('ROUTINE', 'CONDITIONAL PASS', False))
        r = self.place('SAMPLE TAVERN', '77 J St', day='2026-09-09', inspectionID=GUIDS['BAR-7'])
        self.assertEqual(r['_sacp']['result'], 'PASS')
        r = self.place('SAMPLE TAVERN', '77 J St', day='2026-09-09', inspectionID=GUIDS['KITCHEN-7'])
        self.assertEqual(r['_sacp']['result'], 'CONDITIONAL PASS')
        # an id of another day or another facility is not this report's
        r = self.place('SAMPLE TAVERN', '77 J St', day='2026-09-09', inspectionID=GUIDS['SAT-8'])
        self.assertEqual(r['_sacp']['result'], 'CONDITIONAL PASS')

    def test_a_satellite_facilitys_own_report_has_no_placard_and_is_still_a_visit(self):
        visits = dp._sacp_visits(2026)
        self.assertEqual(visits[('FA8', '2026-10-10')], ('ROUTINE', 'MINOR VIOLATIONS', False))
        r = self.place('SAMPLE CHURCH', '88 Micron Ave', day='2026-10-10', inspectionID=GUIDS['SAT-8'])
        self.assertEqual((r['_sacp']['listed'], r['_sacp']['type'], r['_sacp']['result']),
                         (True, 'ROUTINE', 'MINOR VIOLATIONS'))

    def test_a_routine_left_without_a_placard_result_reads_as_its_day_did(self):
        # graded as the day's routine, as before the join (not dropped as 'none')
        r = self.place('SAMPLE TAVERN', '77 J St', day='2026-11-19', inspectionID=GUIDS['NA-7'])
        self.assertEqual((r['_sacp']['type'], r['_sacp']['result']), ('ROUTINE', 'IN COMPLIANCE'))
        out = dp._sacp_post([dict(r, risk_score=96, original_score=96,
                                  violations=[['core', 'x', '40: Wet wiping cloths on counter.']])], 'Sacramento County')
        self.assertEqual([x['risk_score'] for x in out], [96])

    def test_the_report_id_is_read_from_the_printable_link(self):
        self.assertEqual(dp._sacp_report_key(PRINTABLE.format(GUIDS['SW-5'].lower())), GUIDS['SW-5'])
        self.assertEqual(dp._sacp_report_key(' ' + GUIDS['SW-5'].lower()), GUIDS['SW-5'])
        self.assertEqual(dp._sacp_report_key(None), '')


class LayerReaderTests(unittest.TestCase):
    """fetch_sacramento, the layer's own reader (retired 2026-12-24, kept for
    a by-hand run): a day's placard result, never a stormwater or pool report."""

    def test_a_day_ships_its_placard_result_and_a_day_without_one_ships_nothing(self):
        rows = [('FA5', '2026-06-04', 'ROUTINE', 'MINOR VIOLATIONS'), ('FA5', '2026-06-04', 'FOLLOW-UP', 'PASS'),
                ('FA6', '2026-07-01', 'ROUTINE', 'SUSPENSION OF PERMIT TO OPERATE'),
                ('FA8', '2026-10-10', 'ROUTINE', 'IN COMPLIANCE'),
                ('FA7', '2026-09-09', 'ROUTINE', 'PASS'), ('FA7', '2026-09-09', 'ROUTINE', 'CONDITIONAL PASS')]

        def layer(url, where=None, out_fields=None, **kw):
            if url.endswith('/0'):
                return FACILITIES
            return [{'attributes': {'Facility_ID': f, 'Inspection_Date': _ms(d), 'Inspection_Type': t,
                                    'Inspection_Result': r}} for f, d, t, r in rows]
        with mock.patch.object(dp, '_arcgis_query_all', side_effect=layer):
            out = {r['source_id']: r for r in dp.fetch_sacramento('2026-01-01')}
        self.assertEqual(sorted(out), ['sac_FA5_2026-06-04', 'sac_FA7_2026-09-09'])
        self.assertEqual((out['sac_FA5_2026-06-04']['inspection_type'], out['sac_FA5_2026-06-04']['results'],
                          out['sac_FA5_2026-06-04']['risk_score']), ('FOLLOW-UP', 'Pass', 100))
        self.assertEqual((out['sac_FA7_2026-09-09']['results'], out['sac_FA7_2026-09-09']['risk_score']),
                         ('Conditional Pass', 70))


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

    def test_a_bracketed_repeat_mark_ships_as_the_sites_own_words(self):
        # the detail parser no longer takes '<REPEAT VIOLATION>' for a tag (tests/test_mhd_untag.py)
        page = ('<h3 class="observations-header">Observations &amp; Corrective Actions</h3>'
                '<p class="observations-text">30b: 114089 Bulk food containers lack labeling. Correct in 7 days. '
                '<REPEAT VIOLATION><br /><br />1b: 113947 Facility lacks a valid food manager certificate. '
                '<REPEAT VIOLATION> Obtain in 30 days.</p>')
        self.assertEqual([dp._sacp_line(t) for t in dp._mhd_parse_detail_html(page)],
                         ['30b: Bulk food containers lack labeling. Correct in 7 days. Repeat violation.',
                          '1b: Facility lacks a valid food manager certificate. Obtain in 30 days. '
                          'Repeat violation.'])
        self.assertEqual(dp._sacp_line('39: Reach in cooler lacks a visible thermometer <repeat violation>'),
                         '39: Reach in cooler lacks a visible thermometer. Repeat violation.')
        # typed as plain words it stays as typed, and the mark never moves a tier
        typed = '41: Sink drain line is leaky. REPEAT VIOLATION. Correct within 7 days.'
        self.assertEqual(dp._sacp_line(typed), typed)
        self.assertEqual(dp._sacp_form_tier(dp._sacp_line('7: MAJOR VIOLATION: Tomato at 52F. <REPEAT VIOLATION>')),
                         ('priority', 'stated'))
        # a line with only the mark: its item's title; the registered pest wording stays whole
        self.assertEqual(dp._sacp_line('22: 114197 <REPEAT VIOLATION>'),
                         '22: Wastewater properly disposed. Repeat violation.')
        self.assertEqual(dp._sacp_line('23: 114259 <REPEAT VIOLATION>'), f'23: {dp.MHD_PEST_ITEM_TITLE}')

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


def _rec(kind, result, lines=(), listed=True, facility='FA1', day=DAY, risk=None, prior=None, reopened=False):
    v = [['x', dp._sacp_form_tier(line)[0] or 'core', line] for line in lines]
    return {'name': 'Sample Ten Room', 'address': '1010 10Th St', 'city': 'Sacramento', 'state': 'CA',
            'inspection_date': day, 'violations': v, 'source_id': f'GUID-{kind}-{result}-{day}-{len(v)}',
            'source': 'Sacramento County Health Dept', 'supersedes_source_id': 'sac_',
            'source_url': 'https://inspections.myhealthdepartment.com/sacramento/inspection/?inspectionID=x',
            'risk_score': risk if risk is not None else (dp._sacp_form_score(list(lines)) if lines else 100),
            'original_score': None, 'results': '', 'inspection_type': 'Retail Food Facility',
            '_sacp': {'facility': facility, 'type': kind, 'result': result, 'listed': listed,
                      'reopened': reopened, 'prior': prior}}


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
                           _rec('INITIAL/PERMIT (EH)', 'PASS', ['48: Plan check approved.']),
                           _rec('ROUTINE', 'MOBILE FOOD FACILITY PERMIT NOT APPROVED'),
                           _rec('CUPA SINGLE', 'PASS'))
        self.assertEqual(out, [])

    def test_after_a_closure_a_follow_up_is_still_closed_or_the_reopening(self):
        closed = ('2026-12-08', 'CLOSED')
        out, _ = self.post(_rec('FOLLOW-UP', 'CLOSED', ['21: Still no hot water.'], prior=closed),
                           _rec('FOLLOW-UP', 'PASS', ['33: dirty shelf'], prior=closed),
                           _rec('FOLLOW-UP', 'CONDITIONAL PASS', prior=('2026-12-08', 'SUSPENSION OF PERMIT TO OPERATE')),
                           _rec('ROUTINE', 'PASS', ['33: dirty shelf'], prior=closed))
        # still closed: nothing; then the reopenings (whatever they still list); a routine visit is graded
        self.assertEqual([(r.get('followup_status'), r['risk_score'], r['results']) for r in out],
                         [('cleared_to_reopen', None, 'Cleared to reopen'),
                          ('cleared_to_reopen', None, 'Cleared to reopen'), (None, 99, 'Pass')])
        self.assertEqual(out[0]['violations'], [])

    def test_a_reinstated_permit_is_a_reopening_whatever_the_visit_is_called(self):
        result = 'REINSTATEMENT OF PERMIT FOLLOWING SUSPENSION'
        out, _ = self.post(_rec('FOLLOW-UP', result), _rec('/GFCI PHONE APPROVAL', result), _rec('ROUTINE', result))
        self.assertEqual([r['followup_status'] for r in out], ['cleared_to_reopen'] * 3)
        self.assertTrue(all(r['risk_score'] is None and r['violations'] == [] for r in out))

    def test_closed_and_reopened_the_same_day(self):
        # two reports that day: the one that cites most is the closure, the other the reopening
        out, _ = self.post(_rec('ROUTINE', 'CLOSED', reopened=True),
                           _rec('ROUTINE', 'CLOSED', ['21: No hot water in the facility.'], reopened=True))
        self.assertEqual(sorted((r.get('followup_status') or '', r['risk_score'] or 0) for r in out),
                         [('', 65), ('cleared_to_reopen', 0)])
        # one report: the closure, and a reopening that links the county's page
        out, _ = self.post(_rec('ROUTINE', 'CLOSED', ['22: Sewage backing up in the kitchen.'], reopened=True))
        self.assertEqual([(r.get('followup_status'), r['risk_score']) for r in out],
                         [(None, 65), ('cleared_to_reopen', None)])
        event = out[1]
        self.assertEqual(event['source_url'], dp.SACP_PAGE)
        self.assertIn(dp.SACP_PAGE, dp.FOLLOWUP_DATASET_URLS)
        self.assertNotEqual(event['source_id'], out[0]['source_id'])
        self.assertNotIn('supersedes_source_id', event)
        self.assertEqual((event['violations'], event['inspection_type']), ([], 'Follow-Up'))
        self.assertIsNotNone(dp._d1_followup_row('0123456789abcdef', event))
        # a closure for a fire is not a health closure: nothing to reopen from
        out, _ = self.post(_rec('ROUTINE', 'CLOSED', ['45: Facility closed due to a kitchen fire.'], reopened=True))
        self.assertEqual([r.get('followup_status') for r in out], [None])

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


class SwitchedOnTests(Base):

    def test_the_reader_runs_on_sundays_in_place_of_the_open_layers(self):
        self.assertIs(dp.MHD_METRO_JURISDICTIONS['ca:sacramento'], CFG)
        self.assertNotIn('sacramento', dp.MHD_METRO_JURISDICTIONS)      # that slug is the open layer's reader
        self.assertEqual(dp.MHD_METRO_SLUG_GROUPS['sacramentoportal'], ['ca:sacramento'])
        self.assertEqual(dp._mhd_metro_keys(['sacramentoportal']), ['ca:sacramento'])
        self.assertEqual((CFG['supersedes'], CFG['supersedes_source']), ('sac_', dp.SACP_OLD_SOURCE))
        with open(os.path.join(os.path.dirname(__file__), '..', '.github', 'workflows', 'refresh-data.yml')) as f:
            text = f.read()
        sunday = next(line for line in text.splitlines() if line.strip().startswith('SUNDAY="')).split('"')[1].split()
        self.assertIn('sacramentoportal', sunday)
        self.assertNotIn('sacramento', sunday)          # never both in one period: second copies of every visit
        for name in ('THURSDAY', 'WEDNESDAY'):
            line = next((x for x in text.splitlines() if x.strip().startswith(f'{name}="')), '')
            self.assertNotIn('sacramento', (line.split('"') + [''])[1].split())
        # the reader's tiers are the source's own: never re-tiered from a category
        import jev_reader as jr
        self.assertEqual(jr.tier_policy('Sacramento County Health Dept'), 'fixed')
        self.assertEqual(jr.score_policy('Sacramento County Health Dept'), 'source_tiers')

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
        self.assertEqual(got['Sample Ten Room']['supersedes_source'], 'Sacramento County Open Data')
        self.assertEqual((got['Sample Ten Room']['results'], got['Sample Ten Room']['inspection_type']),
                         ('Pass', 'Routine'))
        # the follow-up after the closure of two days before is the reopening
        self.assertEqual(got["Sample Bud's Buffet"]['followup_status'], 'cleared_to_reopen')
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


def _stored(day, score, result='Pass', kind='ROUTINE', fid='FA1'):
    """A visit as fetch_sacramento stored it: a made-up score for the result word."""
    return {'name': 'Sample Ten Room', 'address': '1010 10Th St', 'city': 'Sacramento', 'state': 'CA', 'zip': '95814',
            'latitude': 38.58, 'longitude': -121.49, 'inspection_date': day, 'original_score': None,
            'risk_score': score, 'priority_violations': 0, 'priority_foundation_violations': 0,
            'core_violations': 0, 'total_violations': 0, 'violations': [], 'inspection_type': kind,
            'results': result, 'source': dp.SACP_OLD_SOURCE, 'metro': 'Sacramento',
            'source_url': f"{dp.SACRAMENTO_BASE}/1/query?where=Facility_ID%3D%27{fid}%27", 'source_id': f'sac_{fid}_{day}'}


def _portal(day, score, guid, lines=('33: Ice buildup inside chest freezer.',), **extra):
    rec = _stored(day, score)
    rec.update(violations=[('equipment', 'core', t) for t in lines], core_violations=len(lines),
               total_violations=len(lines), inspection_type='Routine', source='Sacramento County Health Dept',
               source_url=f'https://inspections.myhealthdepartment.com/sacramento/inspection/?inspectionID={guid}',
               source_id=guid, supersedes_source_id='sac_', supersedes_source=dp.SACP_OLD_SOURCE)
    rec.update(extra)
    return rec


class SupersedeTests(unittest.TestCase):
    """The open layer's copy of a visit gives way to the portal's report of
    it, also where the layer's made-up score for the day was the lower one."""

    def setUp(self):
        self.db = sqlite3.connect(':memory:')
        self.addCleanup(self.db.close)
        self.rid = dp.make_restaurant_id('Sample Ten Room', '1010 10Th St', 'Sacramento')

    def run_sql(self, records):
        fd, path = tempfile.mkstemp(suffix='.sql')
        os.close(fd)
        self.addCleanup(os.remove, path)
        dp.write_d1_sql(records, path)
        with open(path) as f:
            sql = f.read()
        self.db.executescript(sql)
        return sql

    def place(self):
        return self.db.execute('SELECT inspection_date, risk_score, weighted_score, vetted_grade, source, '
                               'inspection_count FROM restaurants WHERE id = ?', (self.rid,)).fetchone()

    def rows(self):
        return self.db.execute('SELECT inspection_date, source_id, risk_score FROM inspections '
                               'WHERE restaurant_id = ? ORDER BY inspection_date, source_id', (self.rid,)).fetchall()

    def test_a_layer_score_worse_than_the_reports_does_not_stand(self):
        # 'Critical Violations' read 60, an F; the county's report of that visit lists two core items
        self.run_sql([_stored('2026-12-10', 60, 'Critical Violations')])
        self.assertEqual(self.place()[:4], ('2026-12-10', 60, 60, 'F'))
        sql = self.run_sql([_portal('2026-12-10', 98, 'GUID-1', lines=('33: a', '44: b'))])
        self.assertIn("restaurants.source IN ('Sacramento County Open Data')", sql)
        self.assertEqual(self.rows(), [('2026-12-10', 'GUID-1', 98)])
        self.assertEqual(self.place(), ('2026-12-10', 98, 98, 'A', 'Sacramento County Health Dept', 1))
        # a second load changes nothing
        self.run_sql([_portal('2026-12-10', 98, 'GUID-1', lines=('33: a', '44: b'))])
        self.assertEqual(self.place(), ('2026-12-10', 98, 98, 'A', 'Sacramento County Health Dept', 1))

    def test_the_portals_own_worse_report_of_a_day_still_stands(self):
        self.run_sql([_portal('2026-12-10', 79, 'GUID-1')])
        self.run_sql([_portal('2026-12-10', 95, 'GUID-2')])     # the bar's report of the same day, posted later
        self.assertEqual(self.place()[:2], ('2026-12-10', 79))
        self.assertEqual(len(self.rows()), 2)

    def test_an_older_day_read_again_moves_the_blend_and_not_the_newest_visit(self):
        self.run_sql([_stored('2026-06-01', 100), _stored('2026-12-10', 100)])
        self.run_sql([_portal('2026-12-10', 96, 'GUID-2')])
        self.assertEqual(self.place()[:3], ('2026-12-10', 96, 97))            # 0.6 * 96 + 0.3 * 100, renormalised
        self.run_sql([_portal('2026-06-01', 80, 'GUID-1')])                   # a history chunk
        self.assertEqual(self.rows(), [('2026-06-01', 'GUID-1', 80), ('2026-12-10', 'GUID-2', 96)])
        self.assertEqual(self.place()[:4], ('2026-12-10', 96, 91, 'A'))

    def test_a_file_with_no_such_record_keeps_the_upsert_as_it_was(self):
        sql = self.run_sql([_stored('2026-12-10', 100)])
        self.assertNotIn('restaurants.source IN', sql)


class DataJsTests(unittest.TestCase):

    def merge(self, old, new):
        d = tempfile.mkdtemp()
        self.addCleanup(lambda: [os.remove(os.path.join(d, f)) for f in os.listdir(d)] and os.rmdir(d))
        path = os.path.join(d, 'data.js')
        dp.write_data_js(old, path)
        dp.write_data_js(new, path, merge_from=path)
        with open(path, encoding='utf-8') as f:
            recs = json.loads(f.read().split('window.DATA = ', 1)[1].rstrip().rstrip(';'))
        return next(r for r in recs if r['n'] == 'Sample Ten Room')

    def test_the_layers_copy_of_the_newest_day_gives_way(self):
        rec = self.merge([_stored('2026-06-01', 100), _stored('2026-12-10', 60, 'Critical Violations')],
                         [_portal('2026-12-10', 98, 'GUID-1', lines=('33: a', '44: b'))])
        self.assertEqual((rec['d'], rec['rs'], rec['src']), ('2026-12-10', 98, 'Sacramento County Health Dept'))
        self.assertEqual(rec['h'][:2], [['2026-12-10', 98], ['2026-06-01', 100]])
        self.assertEqual(rec['vg'], 'A')
        self.assertNotIn('_sups', rec)

    def test_another_sources_worse_report_of_the_day_still_stands(self):
        rec = self.merge([_portal('2026-12-10', 79, 'GUID-1')], [_portal('2026-12-10', 95, 'GUID-2')])
        self.assertEqual(rec['rs'], 79)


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
