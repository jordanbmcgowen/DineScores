"""Laclede County MO: the county's list of each place's latest visit
(made-up places)."""
import unittest
from unittest import mock

import dinescores_pipeline as P


def _p(name, *lines):
    return ('<p class="wp-block-paragraph"><strong>' + name + '</strong><br>'
            + '<br>'.join(lines) + '</p>\n')


ENTRIES = [
    _p('Example Grill', '100 N. Main Ave., Lebanon', '11/03/2026', 'Routine',
       'Critical Items: (1) Raw eggs stored over salad mix. (2) No soap at hand sink',
       'Non-Critical Items: (1) Floor tiles damaged'),
    _p('Sample Cafe', '20 W. Elm St. Conway', '10/09 /2026', 'Routine',
       'Critical Items:&nbsp; 0', 'Non-Critical Items: 0'),
    _p('Example Food Truck', '5 Benage Dr., Lebanon', '07/07/2026', 'Temporary',
       'Critical Items: 0', 'Non-Critical Items: 0'),
    _p('Far Away Diner', '9 Main St., Springfield', '08/01/2026', 'Routine',
       'Critical Items: 0', 'Non-Critical Items: 0'),
    _p('Box Stand', 'HC 2 Box 660, Lebanon', '08/02/2026', 'Routine',
       'Critical Items: 0', 'Non-Critical Items: 0'),
    _p('Example Market', '550 N. Jefferson, Lebanon', '11/20/2026',
       'Deli - Routine Critical Items: (1) Sliced ham held at 50F Non-Critical Items: 0',
       'Bakery - Routine Critical Items: 0 Non-Critical Items: (1) Dusty shelves'),
    _p('Example Senior Center', '306 Hwy T, Stoutland', '08/12/2026', 'Routine',
       'Critical Items: 0', 'Non-Critical Items: 0'),
    _p('Old Place', '1 Elm St., Lebanon', '03/01/2023', 'Routine',
       'Critical Items: 0', 'Non-Critical Items: 0'),
]
FILLER = [_p(f'Filler Place {i}', f'{100 + i} Elm St., Lebanon', '01/05/2026', 'Routine',
             'Critical Items: 0', 'Non-Critical Items: 0') for i in range(P.LCL_MIN_ENTRIES)]
PAGE = '<p>intro Critical Items</p><h3 id="restaurants">Restaurants</h3>' + ''.join(ENTRIES + FILLER)


class LacledeTest(unittest.TestCase):
    def records(self, page=PAGE):
        with mock.patch.object(P, '_lcl_get', lambda url: page):
            recs = P.fetch_laclede_mo(since_date='2026-06-01')
        return {(r['name'], r['inspection_type']): r for r in recs}

    def test_scope(self):
        names = {k[0] for k in self.records()}
        self.assertIn('Example Grill', names)
        self.assertIn('Sample Cafe', names)
        for out in ('Example Food Truck', 'Far Away Diner', 'Box Stand', 'Old Place'):
            self.assertNotIn(out, names)

    def test_score_and_lines(self):
        r = self.records()[('Example Grill', 'Routine')]
        self.assertEqual(r['inspection_date'], '2026-11-03')
        self.assertEqual((r['priority_violations'], r['core_violations']), (2, 1))
        self.assertEqual(r['risk_score'], 89)
        self.assertEqual([v[1] for v in r['violations']], ['priority', 'priority', 'core'])
        self.assertEqual(r['city'], 'Lebanon')
        self.assertEqual(r['zip'], '65536')
        s = self.records()[('Sample Cafe', 'Routine')]
        self.assertEqual((s['inspection_date'], s['risk_score'], s['city']), ('2026-10-09', 100, 'Conway'))

    def test_departments(self):
        recs = self.records()
        deli = recs[('Example Market', 'Routine (Deli)')]
        bakery = recs[('Example Market', 'Routine (Bakery)')]
        self.assertEqual((deli['risk_score'], bakery['risk_score']), (95, 99))
        self.assertNotEqual(deli['source_id'], bakery['source_id'])

    def test_kind(self):
        self.assertEqual(self.records()[('Example Senior Center', 'Routine')].get('facility_kind'), 'senior')

    def test_short_list_raises(self):
        with self.assertRaises(RuntimeError):
            self.records('<h3 id="restaurants"></h3>' + ''.join(ENTRIES))


if __name__ == '__main__':
    unittest.main()
