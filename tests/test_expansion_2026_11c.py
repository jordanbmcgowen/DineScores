"""Fetchers added 2026-11-29: Pennsylvania (PDA), Philadelphia, Montgomery
County PA and North Carolina. Captured fixtures only, no network."""
import csv
import glob
import json
import os
import sys
import unittest

sys.path.insert(0, os.path.join(os.path.dirname(__file__), '..'))
import dinescores_pipeline as dp  # noqa: E402

FIX = os.path.join(os.path.dirname(__file__), 'fixtures')


def _read(*parts):
    with open(os.path.join(FIX, *parts), encoding='utf-8') as f:
        return f.read()


class PennsylvaniaTest(unittest.TestCase):
    def test_rows_parse_and_skip_nested_past_inspections(self):
        rows = dp._pa_rows(_read('pennsylvania', 'search_2026-11-21.html'))
        self.assertEqual(len(rows), 7)
        self.assertNotIn(None, rows)
        self.assertEqual([r['count'] for r in rows], [0, 0, 0, 1, 4, 0, 4])
        self.assertTrue(all(r['date'] == '2026-11-21' for r in rows))
        self.assertEqual(len(dp._pa_rows(_read('pennsylvania', 'search_2026-11-17_page2.html'))), 15)

    def test_violations_postbacks(self):
        date, fac, items = dp._pa_parse_violations(_read('pennsylvania', 'violations_2026-11-21_ctl06.html'))
        self.assertEqual(date, '2026-11-21')
        self.assertIn("Infinito", fac)
        self.assertEqual(len(items), 4)
        self.assertEqual(items[0][0], '3 - 305.14')
        _, _, one = dp._pa_parse_violations(_read('pennsylvania', 'violations_2026-11-21_ctl05.html'))
        self.assertEqual([c for c, _, _ in one], ['3 - 501.16(A1)'])
        self.assertIsNone(dp._pa_parse_violations('<html>no panel</html>'))
        # the header prints the date unpadded: 11/3/2025
        date, fac, items = dp._pa_parse_violations(_read('pennsylvania', 'violations_2025-11-03_unpadded.html'))
        self.assertEqual((date, len(items)), ('2025-11-03', 1))
        self.assertIn('BISTRO', fac)

    def test_code_tiers(self):
        self.assertEqual(dp._pa_code_tier('3 - 501.16(A1)'), 'priority')
        self.assertEqual(dp._pa_code_tier('4 - 601.11(A)'), 'priority_foundation')
        self.assertEqual(dp._pa_code_tier('4 - 601.11(B-C)'), 'core')
        self.assertEqual(dp._pa_code_tier('46.1201 (a)'), 'core')
        self.assertIsNone(dp._pa_code_tier('6 - 501.111'))     # not in the table: keyword tier

    def test_address(self):
        self.assertEqual(dp._pa_parse_address('359 SEMINARY ST  CASSVILLE, PA 16623'),
                         ('359 Seminary St', 'Cassville', '16623'))
        self.assertIsNone(dp._pa_parse_address('1 MAIN ST  NEWARK, DE 19711'))

    def _row(self, **kw):
        row = {'name': "JOE'S DINER", 'address': '10 MAIN ST  YORK, PA 17401', 'phone': '',
               'date': '2026-11-21', 'type': 'Regular', 'compliance': 'In', 'jurisdiction': 'York',
               'link': None, 'count': 0, 'violations': []}
        row.update(kw)
        return row

    def test_build(self):
        rec, why = dp._pa_build(self._row())
        self.assertIsNone(why)
        self.assertEqual((rec['risk_score'], rec['city'], rec['state']), (100, 'York', 'PA'))
        self.assertTrue(rec['source_id'].startswith('pa_'))
        # an Out of compliance verdict caps the score at a C, whatever the citations
        rec, _ = dp._pa_build(self._row(compliance='Out'))
        self.assertEqual((rec['risk_score'], rec['results']), (dp.PA_OUT_RISK_CAP, 'Out of compliance'))
        rec, _ = dp._pa_build(self._row(violations=[('3 - 501.16(A1)', 'Cold holding', 'milk at 50F')]))
        self.assertEqual((rec['risk_score'], rec['priority_violations']), (95, 1))
        self.assertEqual(dp._pa_build(self._row(type='Opening'))[0], None)
        self.assertEqual(dp._pa_build(self._row(name='LINCOLN ELEMENTARY SCHOOL'))[0], None)


class PhiladelphiaTest(unittest.TestCase):
    def test_search_rows(self):
        rows = dp._phl_rows(_read('philadelphia', 'search_2026-06-02_1.html'))
        self.assertEqual(len(rows), 20)
        self.assertEqual(rows[0]['date'], '2026-06-02')

    def test_facility_page(self):
        blocks = dp._phl_parse_facility(_read('philadelphia', 'estab_55th_deli.html'))
        self.assertEqual(len(blocks), 4)
        self.assertEqual(blocks[0]['template'], 'RetailFood')
        self.assertIn(8, blocks[0]['items'])
        self.assertIsNone(dp._phl_parse_facility('<html></html>'))

    def test_report_grid(self):
        self.assertEqual(dp._phl_report_outs(_read('philadelphia', 'report_amalfi.html')),
                         [8, 38, 39, 42, 45, 49, 53])
        self.assertIsNone(dp._phl_report_outs('<html></html>'))

    def test_item_tiers(self):
        self.assertEqual(dp.fda2013_item_tier(1), dp.CO_ITEM_TIERS.get(1))
        self.assertEqual(dp.fda2013_item_tier(28), dp.CO_ITEM_TIERS.get(30) or dp.FDA_FORM_EXTRA_TIERS.get(30))
        self.assertIsNone(dp.fda2013_item_tier(56))
        v = dp._phl_violations({49: ['Hand sink leaking under the basin'], 56: ['City licence'],
                                 8: ['No soap at the hand sink']})
        self.assertEqual(len(v), 2)                          # item 56 is a city ordinance
        plumbing = [x for x in v if x[2].startswith('Hand sink leaking')][0]
        self.assertEqual(plumbing[1], 'core')
        back = dp._phl_violations({49: ['No backflow preventer on the hose bib']})
        self.assertNotEqual(back[0][1], 'core')


class MontgomeryPaTest(unittest.TestCase):
    def test_violations(self):
        v = dp._mc_violations({'0': ['40 - personal cleanliness', 'Comments: no hair restraint'],
                               '1': ['51 - plumbing installed; proper backflow devices', 'Comments: leak']})
        self.assertEqual(len(v), 2)
        self.assertEqual(v[1][1], 'core')
        self.assertIn('no hair restraint', v[0][2])
        self.assertIsNone(dp._mc_violations({'0': ['not an item line']}))

    def test_build_from_fixture(self):
        rows = json.loads(_read("montgomery_pa", "search_2026-11-17_0.json"))
        shipped = 0
        for row in rows:
            fn = os.path.join(FIX, 'montgomery_pa', 'history_%s.json' % row['id'].replace('=', '_'))
            if not os.path.exists(fn):
                continue
            recs, holds = dp._mc_build(row, json.loads(_read(fn)), '2026-11-01', '2026-11-17')
            self.assertEqual(holds, [])
            for r in recs:
                self.assertEqual((r['state'], r['metro']), ('PA', 'Philadelphia'))
                self.assertTrue(0 <= r['risk_score'] <= 100)
                self.assertTrue(r['source_id'].startswith('mcpa_'))
            shipped += len(recs)
        self.assertGreater(shipped, 0)

    def test_closed_and_not_inspected(self):
        self.assertTrue(dp.MC_CLOSED_RE.search('The facility is hereby closed until further notice'))
        self.assertTrue(dp.MC_NOT_INSPECTED_RE.search('No inspection was conducted, facility closed for the day'))


class NorthCarolinaTest(unittest.TestCase):
    def setUp(self):
        with open(os.path.join(FIX, 'north_carolina', 'mecklenburg.csv'), encoding='utf-8-sig') as f:
            self.rows = list(csv.reader(f))

    def test_header(self):
        self.assertEqual([h.strip() for h in self.rows[0][:len(dp.NC_CSV_HEADER)]], dp.NC_CSV_HEADER)

    def test_records(self):
        recs = [dp._nc_record(r, 'Mecklenburg') for r in self.rows[1:]]
        shipped = [r for r, _ in recs if r]
        self.assertGreater(len(shipped), 10)
        for r in shipped:
            self.assertEqual((r['state'], r['metro']), ('NC', 'Charlotte'))
            self.assertIn(r['inspection_type'], dp.NC_SHIP_TYPES.values())
            self.assertEqual(r['risk_score'], int(r['original_score']))
        cabo = [r for r in shipped if r['name'] == 'Cabo Fish Taco'][0]
        self.assertEqual((cabo['inspection_date'], cabo['risk_score']), ('2026-11-25', 94))
        # child care (type 42) and the other non-restaurant types are left out
        self.assertTrue(all(w is None or w.startswith('establishment type') for _, w in recs))

    def test_floor_keeps_a_b_a_b(self):
        row = ['11/25/2026', 'B', '89.50', '1', 'X GRILL', '1 MAIN ST', '', 'DURHAM', 'NC', '27701', '123', '1']
        rec, _ = dp._nc_record(row, 'Durham')
        self.assertEqual((rec['risk_score'], rec['metro']), (89, 'Raleigh-Durham'))


if __name__ == '__main__':
    unittest.main()
