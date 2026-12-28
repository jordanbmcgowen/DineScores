"""New York State from the full inspection file (2hcc-shji): rows in the
file's shape, one per cited item (made-up places)."""
import unittest
from unittest import mock

import dinescores_pipeline as P


def row(op, day, item, desc=None, critical=False, crit=0, noncrit=0, kind='Inspection',
        name='EXAMPLE DINER', county='ALBANY', comments='', lat='42.65', lng='-73.75'):
    r = {
        'facility': name, 'operation_name': name, 'address': '1 EXAMPLE ROAD,  ALBANY',
        'date_of_inspection': f'{day}T00:00:00.000', 'violation_item': item,
        'critical_violation': 'Critical Violation' if critical else 'Not Critical Violation',
        'total_critical_violations': str(crit), 'total_noncritical_violations': str(noncrit),
        'county': county, 'facility_address': '1 EXAMPLE ROAD', 'facility_city': 'ALBANY',
        'facility_postal_zipcode': '12205-1234', 'facility_municipality': 'COLONIE',
        'nys_health_operation_id': op, 'inspection_type': kind, 'inspection_comments': comments,
        'latitude': lat, 'longitude': lng,
    }
    if desc is not None:
        r['violation_description'] = desc
    return r


ROWS = [
    row('900001', '2026-11-16', '10B', 'Non-food contact surfaces are improperly maintained', crit=1, noncrit=2,
        comments='Hot holding ok.|Please be aware that any violation of the NYS Sanitary Code Subpart 14-1 '
                 'may be subject to a civil penalty up to $2,000 per day.'),
    row('900001', '2026-11-16', '5E', 'Enough refrigerated storage is not present to keep foods below 45\ufffdF',
        critical=True, crit=1, noncrit=2),
    row('900001', '2026-11-16', '8F', 'Improper thawing procedures used', crit=1, noncrit=2),
    row('900001', '2026-11-16', '8F', 'Improper thawing procedures used', crit=1, noncrit=2),
    row('900001', '2025-06-02', 'None', name='EXAMPLE DINER'),
    row('900002', '2026-11-25', 'None', name='Example Cafe'),
    row('900002', '2026-11-25', '2C', 'Food workers do not wash hands', critical=True, crit=1, kind='Re-Inspection',
        name='Example Cafe'),
    row('900003', '2026-11-20', 'None', name='EXAMPLE BRONX GRILL', county='BRONX'),
]


class NysFullFileTests(unittest.TestCase):
    def test_group_and_record(self):
        visits = {v['source_id']: v for v in P._nys_group(ROWS)}
        self.assertEqual(set(visits), {'nys_900001_2026-11-16', 'nys_900001_2025-06-02', 'nys_900002_2026-11-25',
                                       'nys_900002_2026-11-25_re-inspection', 'nys_900003_2026-11-20'})
        rec = P._nys_record(visits['nys_900001_2026-11-16']['rows'], 'nys_900001_2026-11-16')
        self.assertEqual((rec['name'], rec['address'], rec['city'], rec['zip'], rec['state']),
                         ('Example Diner', '1 Example Road', 'Colonie', '12205', 'NY'))
        self.assertEqual((rec['risk_score'], rec['priority_violations'], rec['core_violations']), (93, 1, 2))
        items = [v for v in rec['violations'] if v[2].startswith('Item ')]
        # sorted by item number, each line once, the degree sign mended
        self.assertEqual([v[2].split(':')[0] for v in items], ['Item 5E', 'Item 8F', 'Item 10B'])
        self.assertEqual([v[1] for v in items], ['priority', 'core', 'core'])
        self.assertIn('45\u00b0F', items[0][2])
        notes = [v for v in rec['violations'] if v[0] == 'note']
        self.assertEqual([n[2] for n in notes], ['Hot holding ok.'])
        self.assertEqual(rec['source_url'], 'https://health.data.ny.gov/resource/2hcc-shji.json?'
                         'nys_health_operation_id=900001&date_of_inspection=2026-11-16T00%3A00%3A00.000')
        self.assertEqual((rec['latitude'], rec['longitude']), (42.65, -73.75))
        clean = P._nys_record(visits['nys_900001_2025-06-02']['rows'], 'nys_900001_2025-06-02')
        self.assertEqual((clean['risk_score'], clean['violations']), (100, []))
        # the same day's routine visit keeps the plain id
        routine = visits['nys_900002_2026-11-25']['rows']
        self.assertEqual(routine[0]['inspection_type'], 'Inspection')

    def test_text_items_match(self):
        # the last-inspection file's text reads to the same lines
        text = ('Item  5E-  Critical Violation [RED] Enough refrigerated storage is not present to keep foods '
                'below 45\ufffdF; Item  8F-   Improper thawing procedures used; Item 10B-   Non-food contact '
                'surfaces are improperly maintained;')
        visits = {v['source_id']: v for v in P._nys_group(ROWS)}
        rec = P._nys_record(visits['nys_900001_2026-11-16']['rows'], 'nys_900001_2026-11-16')
        self.assertEqual([list(x) for x in P._nys_text_items(text)],
                         [v for v in rec['violations'] if v[2].startswith('Item ')])

    def test_coords(self):
        self.assertEqual(P._nys_coords('42.6', '73.7'), (42.6, -73.7))     # dropped minus
        self.assertEqual(P._nys_coords('4265', '-73.7'), (None, None))
        self.assertEqual(P._nys_coords(None, None), (None, None))

    def test_fetch(self):
        calls = []

        def pages(url, params, limit):
            calls.append((url, dict(params), limit))
            return list(ROWS)
        with mock.patch.object(P, '_socrata_fetch_pages', side_effect=pages):
            recs = P.fetch_nys(since_date='2025-01-01', until_date='2026-12-31')
        self.assertEqual(calls[0][0], P.NYS_URL)
        self.assertEqual(calls[0][1]['$where'], "date_of_inspection >= '2025-01-01' AND "
                                                "date_of_inspection <= '2026-12-31T23:59:59'")
        ids = [r['source_id'] for r in recs]
        self.assertNotIn('nys_900003_2026-11-20', ids)      # NYC borough
        self.assertEqual(len(ids), 4)
        self.assertEqual(ids[-1], 'nys_900001_2025-06-02')   # newest first

    def test_cap_drops_the_cut_day(self):
        with mock.patch.object(P, '_socrata_fetch_pages', return_value=list(ROWS[:5])):
            recs = P.fetch_nys(since_date='2025-01-01', limit=5)
        self.assertNotIn('nys_900001_2025-06-02', [r['source_id'] for r in recs])

    def test_default_floor(self):
        with mock.patch.object(P, '_socrata_fetch_pages', return_value=[]) as m, \
                mock.patch.dict('os.environ', {'BACKFILL_UNTIL_DATE': '', 'NYS_UNTIL_DATE': ''}):
            P.fetch_nys()
        self.assertEqual(m.call_args[0][1]['$where'], f"date_of_inspection >= '{P.NYS_HISTORY_START}'")


if __name__ == '__main__':
    unittest.main()
