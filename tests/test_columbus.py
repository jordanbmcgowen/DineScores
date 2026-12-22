"""Columbus Public Health OH (EnvisionConnect ECO portal, critical / non-critical lines)."""
import os
import sys
import unittest

sys.path.insert(0, os.path.join(os.path.dirname(__file__), '..'))
import dinescores_pipeline as p  # noqa: E402

FAC = {'FacilityId': 'FA0000001', 'FacilityName': 'BUCKEYE NOODLE HOUSE', 'Address': '100 N HIGH ST ',
       'CityStateZip': 'COLUMBUS OH 43215 '}


def line(degree, title, memo=''):
    return {'violation_degree': degree, 'violation_description': title,
            'violation_text': 'Standard text.', 'v_memo': memo}


def insp(lines, service='INSPECTION - STANDARD / CCP', date='2026-11-20T00:00:00', oid='o-1'):
    return {'activity_date': date, 'service': service, 'Oid': oid, 'violations': lines}


class ColumbusTest(unittest.TestCase):
    cfg = p.EC_SITES['columbus']

    def test_scored_on_critical_marks_each_item_once(self):
        rec, why = p._ec_record(self.cfg, FAC, insp([
            line('C', 'TCS, 41°F cold holding', 'Rice at 50F in the reach-in.'),
            line('N', 'TCS, 41°F cold holding', 'Second cooler at 44F.'),
            line('N', 'Facilities: Cleaning: Frequency', 'Grease on the hood filters.'),
            line('N', 'Facilities: Cleaning: Frequency', 'Debris under the fryer.'),
        ]))
        self.assertIsNone(why)
        self.assertEqual(rec['risk_score'], 100 - 5 - 1)
        self.assertEqual(rec['priority_violations'], 1)
        self.assertEqual(rec['total_violations'], 4)
        self.assertIsNone(rec['original_score'])
        self.assertEqual((rec['city'], rec['zip'], rec['state']), ('Columbus', '43215', 'OH'))
        self.assertEqual(rec['violations'][0][2], 'TCS, 41°F cold holding: Rice at 50F in the reach-in.')

    def test_cut_title_loses_its_cut_word(self):
        rec, _ = p._ec_record(self.cfg, FAC, insp([
            line('N', 'Physical facilities: numbers and capacities.Handwa', 'No soap at the hand sink.')]))
        self.assertTrue(rec['violations'][0][2].startswith('Physical facilities: numbers and capacities: No soap'))

    def test_pest_title_never_travels_alone(self):
        rec, _ = p._ec_record(self.cfg, FAC, insp([line('C', 'Facilities: Pest control', 'Observed live cockroaches by the dish machine.')]))
        self.assertTrue(rec['violations'][0][2].startswith(p.HH_PEST_TITLE))
        self.assertTrue(p.has_active_pest_or_sewage(rec['violations'][0][2]))

    def test_followup_with_nothing_listed_is_corrected(self):
        rec, why = p._ec_record(self.cfg, FAC, insp([], service='INSPECTION - FOLLOW-UP'))
        self.assertIsNone(why)
        self.assertEqual(rec['followup_status'], 'violations_corrected')
        self.assertIsNone(rec['risk_score'])
        self.assertIn(rec['source_url'], p.FOLLOWUP_DATASET_URLS)

    def test_followup_with_items_open_ships_nothing(self):
        rec, why = p._ec_record(self.cfg, FAC, insp([line('C', 'TCS, 41°F cold holding', 'x')],
                                                     service='INSPECTION - FOLLOW-UP'))
        self.assertIsNone(rec)
        self.assertIn('follow-up', why)

    def test_preoperation_and_plan_visits_ship_nothing(self):
        for svc in ('INSPECTION - PRE-OPERATION', 'INSPECTION - PLAN & SITE', 'INSPECTION - COMPLAINT / INVESTIGATION'):
            rec, _ = p._ec_record(self.cfg, FAC, insp([], service=svc))
            self.assertIsNone(rec, svc)

    def test_thirty_day_visit_is_graded(self):
        rec, _ = p._ec_record(self.cfg, FAC, insp([], service='INSPECTION - 30 DAY'))
        self.assertEqual(rec['risk_score'], 100)
        self.assertNotIn('followup_status', rec)

    def test_programs_and_names(self):
        self.assertTrue(p._ec_program_ships({'ProgramCategory': 'Food Service Operation'}, self.cfg))
        self.assertFalse(p._ec_program_ships({'ProgramCategory': 'Swimming Pool'}, self.cfg))
        retail = p.EC_SITES['columbusretail']
        self.assertTrue(p._ec_program_ships({'ProgramCategory': 'Retail Food Establishment'}, retail))
        ships = lambda n, c=self.cfg: p._ec_facility_ships({'FacilityName': n}, c)
        for name in ('ALL SEASON FOOD TRUCK', 'COTA VENDING', 'GH CONCESSIONS - PIZZA', 'OSU FOOTBALL STADIUM',
                     'BENTOS CATERING', 'FRANKLIN COUNTY JAIL'):
            self.assertFalse(ships(name), name)
        for name in ('BUCKEYE NOODLE HOUSE', 'CALIFORNIA PIZZA KITCHEN', 'DK DINER/CATERERS THREE'):
            self.assertTrue(ships(name), name)
        for name in ('SPEEDWAY 45265', 'DOLLAR GENERAL #10722', 'CVS PHARMACY #3407'):
            self.assertFalse(ships(name, retail), name)
        self.assertTrue(ships('KROGER #273', retail))

    def test_detail_link_uses_the_press_agents_route(self):
        url = p.ec_detail_url(p.EC_SITES['columbusretail'], 'FA1', 'PR2')
        self.assertEqual(url, 'https://col-eco-prod.envisionconnect.com/#/pa2/detail/FA1/PR2')
        self.assertTrue(p.ec_detail_url(p.EC_SITES['snohomish'], 'FA1', 'PR2').endswith('/#/pa1/detail/FA1/PR2'))


if __name__ == '__main__':
    unittest.main()
