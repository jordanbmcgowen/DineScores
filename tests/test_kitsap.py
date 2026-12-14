"""Kitsap County WA: establishment pages read into records (made-up places)."""
import unittest

import dinescores_pipeline as P


def _row(date, score, cell):
    return (f'<tr><td class="col-date">{date}</td><td class="col-score">{score}</td>'
            f'<td>BREMERTON</td><td>{cell}</td><td class="col-action">'
            f'<input type="image" name="GridViewAppStatus$ctl02$btnSelect" /></td></tr>')


RED = '<span style="color:Red">{}</span>'
BLUE = '<span style="color:Blue">{}</span>'

PAGE = ('<table id="GridViewAppStatus">'
        + _row('11/4/2026', '97.50', 'ROUTINE INSPECTION. ' + RED.format('Improper cold holding temperatures.'))
        + _row('10/1/2026', '100.00', 'ROUTINE INSPECTION. No violations present at time of inspection.')
        + _row('9/2/2026', '99.25', 'FOLLOWUP INSPECTION. ' + BLUE.format('Food contact surfaces unclean.'))
        + _row('8/5/2026', 'N/A', 'COMPLAINT INSPECTION. ')
        + _row('7/7/2026', '95.00', 'ROUTINE INSPECTION. ' + RED.format('PIC certified, code compliant, correct answers.')
               + ' ' + BLUE.format('Presence of pests not effectively controlled.'))
        + _row('6/9/2026', '&nbsp;', '<span style="color:Red ">ESTABLISHMENT CLOSURE: closed during inspection due to '
               'imminent health hazard. Inadequate handwashing facilities. Floors, walls or ceilings unclean or in disrepair.</span>')
        + '</table>')

EST = {'id': 'PR0001', 'name': 'Example Cafe', 'address': '100 Main St', 'city': 'Bremerton', 'zip': '98310',
       'lat': 47.5, 'lon': -122.6, 'kind': ''}


class KitsapTest(unittest.TestCase):
    def records(self):
        out = []
        for day, score, cell in P._kit_page_rows(PAGE):
            rec, _why = P._kit_record(EST, day, score, cell)
            if rec:
                out.append(rec)
        return {r['inspection_date']: r for r in out}

    def test_rows_and_visit_kinds(self):
        recs = self.records()
        self.assertEqual(sorted(recs), ['2026-06-09', '2026-07-07', '2026-10-01', '2026-11-04'])

    def test_points_from_score(self):
        r = self.records()['2026-11-04']
        self.assertEqual(r['original_score'], 10)
        self.assertEqual(r['risk_score'], 90)
        self.assertEqual(r['violations'][0][1], 'priority')
        self.assertEqual(self.records()['2026-10-01']['risk_score'], 100)

    def test_rewordings(self):
        lines = [v[2] for v in self.records()['2026-07-07']['violations']]
        self.assertIn('Insects, rodents, and animals not present', lines)
        self.assertTrue(any(l.startswith('Person in charge') for l in lines))
        tiers = [v[1] for v in self.records()['2026-07-07']['violations']]
        self.assertEqual(sorted(tiers), ['core', 'priority'])

    def test_unscored_closure(self):
        r = self.records()['2026-06-09']
        self.assertEqual(r['results'], 'Closed')
        self.assertEqual(r['risk_score'], P.VERDICT_FAIL_RISK_CAP)
        self.assertIsNone(r['original_score'])
        self.assertEqual([v[1] for v in r['violations']], ['priority', 'core'])

    def test_inconsistent_score_is_unread(self):
        with self.assertRaises(ValueError):
            P._kit_record(EST, '2026-11-04', '97.50', 'ROUTINE INSPECTION. No violations present.')
        with self.assertRaises(ValueError):
            P._kit_record(EST, '2026-11-04', '97.30', 'ROUTINE INSPECTION. ' + RED.format('Improper cooling procedures.'))

    def test_establishment_scope(self):
        base = {'EstID': ' PR0002 ', 'EstName': 'TACO PLACE LLC', 'Street': '1 Bay St', 'Address2': '',
                'City': 'PORT ORCHARD', 'Zipcode': '98366-1234'}
        est, _ = P._kit_establishment(dict(base, Type='RESTAURANT'), {'x': -122.6, 'y': 47.5})
        self.assertEqual((est['id'], est['name'], est['city'], est['zip']), ('PR0002', 'Taco Place', 'Port Orchard', '98366'))
        self.assertIsNone(P._kit_establishment(dict(base, Type='MOBILE UNIT'), None)[0])
        school, _ = P._kit_establishment(dict(base, Type='SCHOOL/WARMING KITCHEN', EstName='OAK ELEMENTARY'), None)
        self.assertEqual(school['kind'], 'school')

    def test_store_department(self):
        a = {'EstID': 'PR0003', 'EstName': 'FRESH MART #12 (DELI)', 'Street': '5 Elm St', 'Address2': '',
             'City': 'SILVERDALE', 'Zipcode': '98383', 'Type': 'GROCERY'}
        est, _ = P._kit_establishment(a, None)
        self.assertEqual((est['name'], est['dept']), ('Fresh Mart #12', 'Deli'))
        rec, _ = P._kit_record(est, '2026-11-04', '100.00', 'ROUTINE INSPECTION. No violations present.')
        self.assertEqual(rec['inspection_type'], 'Routine (Deli)')

    def test_empty_page(self):
        self.assertEqual(P._kit_page_rows('<p>There are no inspection scores available at this time.</p>'), [])


if __name__ == '__main__':
    unittest.main()
