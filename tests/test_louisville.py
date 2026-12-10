"""Louisville Metro: the official score, plus the lines the city publishes
for the inspections it counts as failed (LOUISVILLE_FAILED_LAYER)."""
import unittest
from datetime import datetime, timedelta
from unittest import mock

import dinescores_pipeline as dp
import jev_reader


def _insp(iid, date, score, name='JADE GARDEN'):
    return {'attributes': {
        'EstablishmentID': 1, 'InspectionID': iid, 'Ins_TypeDesc': 'REGULAR',
        'EstablishmentName': name, 'Address': '123 MAIN ST', 'City': 'LOUISVILLE',
        'State': 'KY', 'Zip': '40202', 'InspectionDate': date, 'score': score, 'Grade': 'A'}}


def _line(iid, item, desc, crit, comment, oid=0):
    return {'attributes': {
        'InspectionID': iid, 'InspectionDate': 0, 'score': 0, 'InspTypeSpecificViolID': item,
        'ViolationDesc': desc, 'critical_yn': crit, 'Insp_Viol_Comments': comment, 'ObjectId': oid}}


INSPECTIONS = [_insp(101, '2026-11-20', 88), _insp(102, '2026-11-21', 97, name='CAFE ONE')]
FAILED = [
    _line(101, 58, 'INSECTS, RODENTS AND ANIMALS NOT PRESENT', 'Yes',
          'Presence of insects. (Several live roaches observed in the dish area)', 1),
    _line(101, 53, 'SEWAGE AND WASTEWATER PROPERLY DISPOSED', 'Yes',
          'Sewage and waste water not disposed of in an approved manner. Waste water leak at kitchen hand sink.', 2),
    _line(101, 56, 'Physical facilities installed, maintained and clean', 'No',
          'ES: Pisos sucios debajo del equipo.  EN: Floors dirty under the equipment.', 3),
    _line(101, 21, 'PROPER COLD HOLDING TEMPERATURES', 'Yes', '', 4),
    _line(999, 21, 'PROPER COLD HOLDING TEMPERATURES', 'Yes', 'Not in the window list.', 5),
]


class LineTest(unittest.TestCase):
    def test_sewage_sentence_is_worded_on_waste_water(self):
        self.assertEqual(
            dp._lou_comment('Sewage and waste water not disposed of in an approved manner. (Prep sink drain clogged)'),
            'Wastewater not disposed of in an approved manner. (Prep sink drain clogged)')
        # the inspector's own words keep the word
        self.assertIn('sewage backup', dp._lou_comment(
            'Sewage and waste water not disposed of in an approved manner. (Drain clogged - sewage backup)'))

    def test_english_half_of_a_bilingual_comment(self):
        self.assertEqual(dp._lou_comment('EN: Mop water not disposed of.  ES: El agua de fregar no se desecha.'),
                         'Mop water not disposed of.')
        self.assertEqual(dp._lou_comment('ES: Sin agua corriente  EN: No running water.'), 'No running water.')
        self.assertEqual(dp._lou_comment('No hot water available.'), 'No hot water available.')

    def test_lines_tiers_and_titles(self):
        lines, counts = dp._lou_violations([f['attributes'] for f in FAILED[:4]])
        texts = [v[2] for v in lines]
        self.assertEqual(counts, [3, 0, 1])
        self.assertEqual([v[1] for v in lines], ['priority', 'priority', 'core', 'priority'])
        # sorted by item: cold holding (21, no comment) ships its title
        self.assertEqual(texts[0], 'Proper cold holding temperatures')
        self.assertTrue(texts[1].startswith('Wastewater not disposed'))
        self.assertEqual(texts[2], 'Floors dirty under the equipment.')
        self.assertIn('live roaches', texts[3])

    def test_pest_and_sewage_titles_alone_force_no_f(self):
        lines, _ = dp._lou_violations([
            _line(1, 58, 'INSECTS, RODENTS AND ANIMALS NOT PRESENT', 'Yes', '')['attributes'],
            _line(1, 53, 'SEWAGE AND WASTEWATER PROPERLY DISPOSED', 'Yes', '')['attributes'],
            _line(1, 53, 'SEWAGE AND WASTEWATER PROPERLY DISPOSED', 'Yes',
                  'Sewage and waste water not disposed of in an approved manner. Leak on hand sink drain line.')['attributes']])
        self.assertEqual(sorted(v[2] for v in lines)[:2],
                         ['Insects, rodents, and animals not present', 'Wastewater not disposed of in an approved '
                          'manner. Leak on hand sink drain line.'])
        self.assertFalse(dp._text_forces_f(dp.build_violation_text([tuple(v) for v in lines])))

    def test_recorded_roaches_still_force_the_f(self):
        lines, _ = dp._lou_violations([FAILED[0]['attributes']])
        self.assertTrue(dp._text_forces_f(dp.build_violation_text([tuple(v) for v in lines])))

    def test_jev_never_retiers_or_rescores(self):
        self.assertEqual(jev_reader.tier_policy('Louisville Metro Open Data'), 'fixed')
        self.assertEqual(jev_reader.score_policy('Louisville Metro Open Data', 88), 'official')


class FetchTest(unittest.TestCase):
    def _fetch(self, failed=FAILED, since='2026-11-15'):
        calls = []

        def query(url, where=None, out_fields=None, page_size=None):
            calls.append((url, where))
            if dp.LOUISVILLE_FAILED_LAYER in url:
                if isinstance(failed, Exception):
                    raise failed
                return failed
            return INSPECTIONS
        with mock.patch.object(dp, '_arcgis_query_all', side_effect=query):
            return dp.fetch_louisville(since_date=since), calls

    def test_lines_join_by_inspection_and_the_score_stays(self):
        recs, _ = self._fetch()
        by = {r['source_id']: r for r in recs}
        jade, cafe = by['lou_101'], by['lou_102']
        self.assertEqual(jade['risk_score'], 88)
        self.assertEqual(jade['original_score'], 88)
        self.assertEqual(len(jade['violations']), 4)
        self.assertEqual((jade['priority_violations'], jade['core_violations']), (3, 1))
        self.assertEqual(jade['total_violations'], 4)
        self.assertEqual(cafe['violations'], [])
        self.assertEqual(cafe['risk_score'], 97)

    def test_an_unreadable_lines_layer_ships_nothing(self):
        with self.assertRaises(RuntimeError):
            self._fetch(failed=OSError('timed out'))

    def test_every_run_rereads_recent_days(self):
        old = (datetime.now() - timedelta(days=60)).strftime('%Y-%m-%d')
        recent = (datetime.now() - timedelta(days=2)).strftime('%Y-%m-%d')
        floor = (datetime.now() - timedelta(days=dp.LOUISVILLE_REREAD_DAYS)).strftime('%Y-%m-%d')
        _, calls = self._fetch(since=recent)
        self.assertIn(f"InspectionDate >= '{floor}'", calls[0][1])
        self.assertIn(f"DATE '{floor}'", calls[1][1])
        _, calls = self._fetch(since=old)
        self.assertIn(f"InspectionDate >= '{old}'", calls[0][1])


if __name__ == '__main__':
    unittest.main()
