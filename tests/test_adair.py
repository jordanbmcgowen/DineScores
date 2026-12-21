"""Adair County MO: establishment pages read into records (made-up places)."""
import unittest

import dinescores_pipeline as P


def _visit(label, critical, non):
    def ol(items):
        return '<ol>' + ''.join(f'<li>{i}</li>' for i in items) + '</ol>'
    return ('<div class="pp-accordion-item"><div class="pp-accordion-button">'
            f'<span class="pp-accordion-button-label" itemprop="name description">{label}</span></div>'
            '<div class="pp-accordion-content fl-clearfix">'
            f'<h4>Critical Items</h4>{ol(critical)}<h4>Non-Critical Items</h4>{ol(non)}'
            '</div>\n</div>')


def _page(name, street, town_line, visits):
    return ('<div class="fl-rich-text">\n<p><strong>' + name + '<br/></strong>' + street + '<br/>'
            + town_line + '</p>\n<p>Phone (555) 555-0100</p></div>' + ''.join(visits))


PAGE = _page('Example Diner, LLC', '100 N. Main St.', 'Kirksville, MO 63501', [
    _visit('11/4/26 - Routine Inspection',
           ['3-501.16 Cold holding at 50F. Corrected.', '3-501.16 Second cooler at 48F.'],
           ['6-501.12 Floors dirty under fryer.', 'None']),
    _visit('11/12/26 - Follow Up', ['None'], ['None']),
    _visit('3/9/23', ['Ordinance - food handler cards missing.'], ['None']),
    _visit('', [], []),
    _visit('5/1/25 - Routine Inspection', ['None'], ['None']),
])


class AdairTest(unittest.TestCase):
    def records(self):
        est, why = P._adr_establishment('example-diner', PAGE)
        self.assertIsNone(why)
        out = [P._adr_record(est, d, t, lines) for d, t, lines in P._adr_visits(PAGE)]
        return {r['inspection_date']: r for r in out if r}

    def test_place(self):
        est, _ = P._adr_establishment('example-diner', PAGE)
        self.assertEqual(est['name'], 'Example Diner')
        self.assertEqual(est['city'], 'Kirksville')
        self.assertEqual(est['zip'], '63501')

    def test_routine_only_and_untyped_label(self):
        self.assertEqual(sorted(self.records()), ['2023-03-09', '2025-05-01', '2026-11-04'])

    def test_each_section_once(self):
        r = self.records()['2026-11-04']
        self.assertEqual(r['risk_score'], 94)
        self.assertEqual([v[1] for v in r['violations']], ['priority', 'priority', 'core'])
        self.assertEqual(self.records()['2025-05-01']['risk_score'], 100)

    def test_ordinance_is_core(self):
        r = self.records()['2023-03-09']
        self.assertEqual(r['risk_score'], 99)
        self.assertTrue(r['violations'][0][2].startswith('County ordinance:'))

    def test_out_of_county_and_excluded(self):
        far = _page('Traveling Tacos', '1 Elm St', 'Columbia, MO 65201', [])
        self.assertIsNone(P._adr_establishment('t', far)[0])
        gas = _page('Corner Gas', '1 Elm St', 'Kirksville, MO 63501', [])
        self.assertIsNone(P._adr_establishment('g', gas)[0])


if __name__ == '__main__':
    unittest.main()
