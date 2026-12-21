"""Polk County MO: monthly tables read into records (made-up places)."""
import unittest
from unittest import mock

import dinescores_pipeline as P

HEAD = ('<tr><th>Date</th><th>Establishment Name</th><th>Address</th><th>Inspection Type</th>'
        '<th>Core Violations</th><th>Comments</th><th>Priority Violations</th><th>Comments</th>'
        '<th>Follow Up Date(s)</th></tr>')


def _row(*cells):
    return '<tr>' + ''.join(f'<td>{c}</td>' for c in cells) + '</tr>'


NOV = '<table>' + HEAD + ''.join([
    _row('11/3/2026', 'Example Grill, LLC', '100 N. Main Ave, Bolivar, MO-65613', 'Routine',
         'Floors dirty, wall damaged; floors dirty', 'Fixed during visit',
         'Cold holding at 50F, no soap at hand sink', 'Corrected on site', '11/17/2026'),
    _row('11/17/2026', 'Example Grill', '100 N Main Ave, Bolivar', 'Follow-up',
         'No violations cited.', '', 'No violations cited.', '', ''),
    _row('11/5/2026', 'Sample Cafe', '20 W Elm St', 'ROUTINE', 'N/A', '', 'No priority violations cited', '', ''),
    _row('11/6/2026', 'Sample Cafe', '20 W Elm St, Pleasant Hope, MO 65725', 'Routine', 'None', '', 'None', '', ''),
    _row('11/7/2026', 'Dollar General #1', '5 Hwy P, Halfway 65663', 'Routine', '', '', '', '', ''),
    _row('11/8/2026', 'Far Away Diner', '9 Main St, Wheatland, MO 65779', 'Routine', '', '', '', '', ''),
    _row('11/9/2026', 'Event Stand', 'Operating at the fair', 'Routine', '', '', '', '', ''),
    _row('', '', '', '', '', '', '', '', ''),
    _row('11/10/2026', 'Example Elementary School', '1 School Rd, Bolivar 65613', '', '', '', '', '', ''),
]) + '</table>'

OLD = ('<table><tr><th>Date</th><th>Name</th><th>Type</th><th>Pass/Fail</th><th>Comments</th></tr>'
       + _row('11/1/2024', 'Old Place', 'Routine', 'Pass', '') + '</table>')

INDEX = ('<a href="https://polkcountyhealthcenter.org/november-2026/">November 2026</a>'
         '<a href="https://polkcountyhealthcenter.org/old-month/">November 2024</a>'
         + ''.join(f'<a href="https://polkcountyhealthcenter.org/m{i}/">January {2010 + i}</a>' for i in range(12)))


def _get(url):
    if url == P.PLK_INDEX_URL:
        return INDEX
    if url.endswith('/november-2026/'):
        return NOV
    return OLD


class PolkTest(unittest.TestCase):
    def records(self):
        with mock.patch.object(P, '_plk_get', _get):
            recs = P.fetch_polk_mo(since_date='2026-11-01')
        return {(r['name'], r['inspection_date']): r for r in recs}

    def test_months_and_layout(self):
        self.assertEqual(P._plk_months(INDEX)[0], ('2026-11', 'https://polkcountyhealthcenter.org/november-2026/'))
        with self.assertRaises(ValueError):
            P._plk_rows(OLD)

    def test_routine_only_and_scope(self):
        self.assertEqual(sorted(self.records()), [
            ('Example Elementary School', '2026-11-10'), ('Example Grill', '2026-11-03'),
            ('Sample Cafe', '2026-11-05'), ('Sample Cafe', '2026-11-06')])

    def test_score_each_item_once(self):
        r = self.records()[('Example Grill', '2026-11-03')]
        self.assertEqual(r['risk_score'], 100 - 5 * 2 - 2)
        self.assertEqual([v[1] for v in r['violations']],
                         ['priority', 'priority', 'core', 'core', P.NOTE_TIER_ON_CITED, P.NOTE_TIER_ON_CITED])
        self.assertEqual(r['city'], 'Bolivar')

    def test_town_borrowed_and_clean(self):
        r = self.records()[('Sample Cafe', '2026-11-05')]
        self.assertEqual((r['city'], r['zip'], r['risk_score'], r['violations']), ('Pleasant Hope', '65725', 100, []))

    def test_school_tagged(self):
        self.assertEqual(self.records()[('Example Elementary School', '2026-11-10')].get('facility_kind'), 'school')


if __name__ == '__main__':
    unittest.main()
