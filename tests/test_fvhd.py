"""Farmington Valley Health District CT: town rating pages into records
(markup in the site's shape, made-up places)."""
import unittest
from unittest import mock

import dinescores_pipeline as P


def item(name, paras):
    ps = ''.join(f'<p>{p}</p>' for p in paras)
    return (f'<div class="accordion"><div id="accordion-1" class="accordion-item">'
            f'<a id="accordion-1-label" class="accordion-title plain" href="#x"><button class="toggle"></button>'
            f'<span>{name}</span></a><div class="accordion-inner">{ps}</div></div></div>')


PAGE = ('<h2>A &#8211; Excellent</h2>'
        + item('Example Bistro', ['12 Main St ', '<strong>Current Rating: A </strong>&#8211; 9/9/2026',
                                  '<span style="text-decoration: underline;">History</span>',
                                  '<strong>C </strong>&#8211; 4/24/2026', '<strong>U </strong>&#8211; 2/7/2024'])
        + item('Example Pretzels (Foodcourt)', ['Westfarms Mall', '<strong>Current Rating: B</strong> &#8211; 11/<strong>9/2026</strong>'])
        + item('Example Elementary School', ['30 School Rd', '<strong>Current Rating: A &#8211; </strong>3/3/26'])
        + item('Camp Example', ['791 West Hill Rd', '<strong>Current Rating: A </strong>&#8211; 6/26/2026'])
        + item('Example Food Truck', ['Mobile', '<strong>Current Rating: A </strong>&#8211; 7/2/2026']))


class FvhdTest(unittest.TestCase):
    def test_items(self):
        items = P._fvhd_items(PAGE)
        self.assertEqual(items[0][:3], ('Example Bistro', '12 Main St',
                                        [('A', '2026-09-09'), ('C', '2026-04-24'), ('U', '2024-02-07')]))
        self.assertEqual(items[1][1:3], ('Westfarms Mall', [('B', '2026-11-09')]))
        self.assertEqual(items[2][2], [('A', '2026-03-03')])

    def test_fetch(self):
        class R:
            status_code, text = 200, PAGE
        with mock.patch.object(P.requests.Session, 'get', return_value=R()), mock.patch.object(P, 'FVHD_DELAY', 0), \
                mock.patch.object(P, 'FVHD_TOWNS', {'avon': 'Avon'}), mock.patch.object(P, 'FVHD_MIN_PLACES', 1):
            recs = P.fetch_fvhd(since_date='2025-01-01')
        got = sorted((r['name'], r['inspection_date'], r['risk_score'], r['results']) for r in recs)
        self.assertEqual(got, [('Example Bistro', '2026-04-24', 75, 'Rating C'),
                               ('Example Bistro', '2026-09-09', 95, 'Rating A'),
                               ('Example Elementary School', '2026-03-03', 95, 'Rating A'),
                               ('Example Pretzels (Foodcourt)', '2026-11-09', 85, 'Rating B')])
        school = [r for r in recs if r['name'] == 'Example Elementary School'][0]
        self.assertEqual((school['city'], school['state'], school['facility_kind'], school['metro']),
                         ('Avon', 'CT', 'school', 'Hartford'))
        self.assertEqual(school['source_url'], P.FVHD_BASE + 'avon/')


if __name__ == '__main__':
    unittest.main()
