"""Baltimore City MD: the Health Department's Jadian portal, one PDF report
per inspection. Fixtures captured 2026-12-06; reports.json holds the
positioned text runs of four reports (names of people removed)."""
import json
import os
import sys
import unittest
from unittest import mock

sys.path.insert(0, os.path.join(os.path.dirname(__file__), '..'))

import dinescores_pipeline as dp  # noqa: E402
import jev_reader  # noqa: E402

FIX = os.path.join(os.path.dirname(__file__), 'fixtures', 'baltimore')


def _fix(name):
    with open(os.path.join(FIX, name), encoding='utf-8') as f:
        return f.read()


def _pages(key):
    return [[tuple(r) for r in page] for page in json.loads(_fix('reports.json'))[key]]


FAC = {'name': '7-ELEVEN', 'address': '55 MARKET PL', 'code': 'CONVENIENCE STORE - CHAIN', 'zip': '21202'}


class BaltimoreReportTest(unittest.TestCase):

    def test_closure_report(self):
        rep = dp._bal_report_pages(_pages('closure'))
        self.assertEqual(rep['date'], '2026-12-03')
        self.assertEqual(rep['purposes'], {'Comprehensive'})
        self.assertEqual(len(rep['critical']), 11)
        self.assertEqual([i for i, s in rep['critical'].items() if s == 'OUT'], ['2'])
        self.assertEqual(rep['grp'], {'22', '23', '25', '30', '31'})
        self.assertEqual((rep['zip'], rep['street']), ('21202', '55 MARKET PL'))
        rec, why = dp._bal_build(FAC, '2026-12-03', rep)
        self.assertIsNone(why)
        # 100 - 5 (item 2) - 5 core items = 90, capped by the closure order
        self.assertEqual(rec['risk_score'], 65)
        self.assertEqual((rec['priority_violations'], rec['core_violations']), (1, 5))
        self.assertIn('Closed', rec['results'])
        texts = [v[2] for v in rec['violations']]
        # the regulation's sentence never ships; the department's wording and
        # the inspector's words do, and the recorded droppings read as an F
        self.assertFalse(any('person-in-charge shall' in t for t in texts))
        self.assertFalse(any('[10.15.03' in t for t in texts))
        self.assertTrue(any(t.startswith('Evidence of rodent infestation RODENT DROPPINGS') for t in texts))
        self.assertTrue(any(dp.has_active_pest_or_sewage(t) for t in texts))
        self.assertEqual((rec['city'], rec['state'], rec['metro']), ('Baltimore', 'MD', 'Baltimore'))

    def test_monitoring_report(self):
        rep = dp._bal_report_pages(_pages('monitoring'))
        self.assertEqual(rep['purposes'], {'Monitoring'})
        rec, why = dp._bal_build({'name': '& PIZZA', 'address': '1201 S CHARLES ST', 'zip': '21230'},
                                 '2026-05-08', rep)
        # 6a cold holding OUT (corrected on site, still cited), items 13, 19, 25, 30
        self.assertEqual(rec['risk_score'], 100 - 5 - 4)
        self.assertEqual(rec['violations'][0][1], 'priority')
        self.assertFalse(any(dp.has_active_pest_or_sewage(v[2]) for v in rec['violations']))

    def test_not_shipped(self):
        rep = dp._bal_report_pages(_pages('followup'))
        rec, why = dp._bal_build(FAC, rep['date'], rep)
        self.assertIsNone(rec)
        self.assertFalse(why.startswith('unread'))
        rep = dp._bal_report_pages(_pages('opening'))
        rec, why = dp._bal_build(FAC, rep['date'], rep)
        self.assertIsNone(rec)
        self.assertIn('opening', why)
        # a report with no purpose ticked ships when its grid reads
        rep = dp._bal_report_pages(_pages('closure'))
        rep['purposes'] = set()
        rec, why = dp._bal_build(FAC, '2026-12-03', rep)
        self.assertIsNotNone(rec, why)
        self.assertEqual(rec['risk_score'], dp._bal_build(FAC, '2026-12-03', dp._bal_report_pages(_pages('closure')))[0]['risk_score'])
        # a report of another day is unread
        rep = dp._bal_report_pages(_pages('closure'))
        self.assertTrue(dp._bal_build(FAC, '2026-12-02', rep)[1].startswith('unread'))
        # a grid whose critical items cannot be read is unread, never clean
        broken = [[r for r in page if r[2].strip() not in ('IN', 'OUT', 'N/A', 'N/O')] for page in _pages('closure')]
        rep = dp._bal_report_pages(broken)
        self.assertTrue(dp._bal_build(FAC, '2026-12-03', rep)[1].startswith('unread'))

    def test_line(self):
        self.assertEqual(
            dp._bal_line('22', 'The person-in-charge shall ensure that effective control measures are used to '
                               'eliminate rodents, flies, roaches, and other vermin from the building '
                               '[10.15.03.20E(1)]. Evidence of rodent infestation OBSERVED DROPPINGS. '
                               'Corrected On Site: []'),
            'Evidence of rodent infestation OBSERVED DROPPINGS')
        self.assertEqual(dp._bal_line('22', 'The person-in-charge shall keep out vermin [10.15.03.20E(1)].'),
                         'Insects, rodents, and animals not present')
        self.assertEqual(dp._bal_line('14', 'Rule [10.15.03.06B]. Label is missing[select1, 2, 3] X'),
                         'Label is missing X')


class BaltimorePortalTest(unittest.TestCase):

    def test_pages(self):
        rows = dp._bal_rows(_fix('results.html'))
        self.assertEqual(rows[0], {'name': '1919', 'address': '1919 FLEET ST', 'code': 'BAR',
                                   'district': '01', 'ctl': 'ctl02'})
        self.assertEqual(dp._bal_reports(_fix('detail.html')), [('2026-02-07', 'ctl02'), ('2021-12-23', 'ctl03')])
        self.assertEqual(dp._bal_split_address('100 LIGHT 16th floor ST'), ('100', 'LIGHT'))
        self.assertEqual(dp._bal_split_address('1201 S CHARLES ST'), ('1201', 'CHARLES'))

    def test_fetch(self):
        facilities = {
            ('7-ELEVEN', '55 MARKET PL'): dict(FAC, district='11', ctl='ctl02'),
            ('& PIZZA', '1201 S CHARLES ST'): {'name': '& PIZZA', 'address': '1201 S CHARLES ST',
                                               'code': 'RESTAURANT', 'zip': '21230'},
            ('A1 FOOD DUDE [M-0111]', '816 STILES ST'): {'name': 'A1 FOOD DUDE [M-0111]', 'address': '816 STILES ST',
                                                         'code': 'MV - FT', 'zip': '21202'},
        }
        reports = {'7-ELEVEN': [('2026-12-03', 'closure'), ('2026-11-20', 'followup'), ('2025-01-01', 'old')],
                   '& PIZZA': [('2026-11-25', 'monitoring')]}
        pages = {'closure': _pages('closure'), 'followup': _pages('followup'), 'monitoring': _pages('monitoring')}
        # the monitoring fixture is dated 2026-05-08: listed as 2026-11-25 it is unread and held
        with mock.patch.object(dp, '_bal_list', return_value=(facilities, [])), \
                mock.patch.object(dp, '_bal_open', side_effect=lambda s, f: f['name']), \
                mock.patch.object(dp, '_bal_reports', side_effect=lambda d: reports[d]), \
                mock.patch.object(dp, '_bal_pdf', side_effect=lambda s, d, ctl: ctl), \
                mock.patch.object(dp, '_bal_pdf_pages', side_effect=lambda key: pages[key]), \
                mock.patch.object(dp, 'BAL_DELAY', 0), \
                mock.patch.object(dp, 'datetime', wraps=dp.datetime) as dt, \
                mock.patch.dict(dp._FRESHNESS_HOLDS, clear=True):
            dt.now.return_value = dp.datetime(2026, 12, 6)
            out = dp.fetch_baltimore(since_date='2026-11-15')
            held = str(dp._FRESHNESS_HOLDS.get(dp.BAL_SOURCE))
        self.assertEqual([(r['name'], r['inspection_date'], r['risk_score']) for r in out],
                         [('7-Eleven', '2026-12-03', 65)])
        self.assertIn('2026-11-25', held)

    def _list(self, fails):
        """_bal_list over three ZIPs; fails[zip] = how many reads of it fail."""
        tries = {}

        def read(zip5):
            tries[zip5] = tries.get(zip5, 0) + 1
            if tries[zip5] <= fails.get(zip5, 0):
                return None
            return [{'name': f'PLACE {zip5}', 'address': '1 MAIN ST', 'code': 'RESTAURANT',
                     'district': '01', 'ctl': 'ctl02'}]
        with mock.patch.object(dp, 'BAL_ZIPS', ('21201', '21202', '21231')), \
                mock.patch.object(dp, 'BAL_MIN_FACILITIES', 1), \
                mock.patch.object(dp, '_bal_list_zip', side_effect=read), \
                mock.patch.object(dp.time, 'sleep'):
            return dp._bal_list(), tries

    def test_list_zip_read_again_alone(self):
        # 2026-12-11: 21201 timed out beside five other ZIPs and the whole list was lost
        (facilities, unread), tries = self._list({'21201': 1})
        self.assertEqual(unread, [])
        self.assertEqual(len(facilities), 3)
        self.assertEqual(tries['21201'], 2)

    def test_list_zip_still_unread_ships_the_rest(self):
        (facilities, unread), _ = self._list({'21201': 2})
        self.assertEqual(unread, ['21201'])
        self.assertEqual(sorted(f['zip'] for f in facilities.values()), ['21202', '21231'])

    def test_list_raises_when_many_zips_unread(self):
        with mock.patch.object(dp, 'BAL_LIST_UNREAD_MAX', 1):
            with self.assertRaises(RuntimeError):
                self._list({'21201': 2, '21202': 2})

    def test_fetch_holds_an_unread_zip(self):
        facilities = {('& PIZZA', '1201 S CHARLES ST'): {'name': '& PIZZA', 'address': '1201 S CHARLES ST',
                                                         'code': 'RESTAURANT', 'zip': '21230'}}
        saved = (dict(dp._GROUP_STATUS), dict(dp._GROUP_NOTES))
        try:
            with mock.patch.object(dp, '_bal_list', return_value=(facilities, ['21201'])), \
                    mock.patch.object(dp, '_bal_open', side_effect=lambda s, f: f['name']), \
                    mock.patch.object(dp, '_bal_reports', return_value=[]), \
                    mock.patch.object(dp, '_hold_window_start') as hold:
                out = dp.fetch_baltimore(since_date='2026-11-15')
                status = dp._GROUP_STATUS.get(dp.BAL_GROUP)
        finally:
            dp._GROUP_STATUS.clear()
            dp._GROUP_STATUS.update(saved[0])
            dp._GROUP_NOTES.clear()
            dp._GROUP_NOTES.update(saved[1])
        self.assertEqual(out, [])
        self.assertEqual(hold.call_args.kwargs['key'], 'zip:21201')
        self.assertEqual(status[0], 'error')
        self.assertIn('21201', status[1])

    def test_registered(self):
        self.assertIn(dp.BAL_SOURCE, jev_reader.SOURCE_TIER_SCORE_SOURCES)
        self.assertIn(dp.BAL_SOURCE, jev_reader.SOURCE_TIER_SOURCES)
        self.assertIn('RESTAURANT', dp.BAL_SHIP_CODES)
        self.assertNotIn('MV - FT', dp.BAL_SHIP_CODES)
        with open(os.path.join(os.path.dirname(__file__), '..', '.github', 'workflows',
                               'refresh-data.yml')) as f:
            text = f.read()
        self.assertIn('baltimore', [w.strip('"') for w in text.split()])


if __name__ == '__main__':
    unittest.main()
