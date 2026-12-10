"""Jefferson County AL (Birmingham): the county's score list and permit
pages on www.jcdh.org. Fixtures captured 2026-12-06."""
import os
import sys
import unittest
from unittest import mock

sys.path.insert(0, os.path.join(os.path.dirname(__file__), '..'))

import dinescores_pipeline as dp  # noqa: E402
import jev_reader  # noqa: E402

FIX = os.path.join(os.path.dirname(__file__), 'fixtures', 'jefferson_al')


def _read(name):
    with open(os.path.join(FIX, name), encoding='utf-8') as f:
        return f.read()


class JeffersonCountyALTest(unittest.TestCase):

    def setUp(self):
        dp._FRESHNESS_HOLDS.pop(dp.JCDH_SOURCE, None)
        dp._GROUP_STATUS.pop(dp.JCDH_GROUP, None)

    tearDown = setUp

    def test_list_rows(self):
        rows = dp._jcdh_rows(_read('list_letter_e.html'))
        self.assertEqual(len(rows), 50)
        self.assertEqual(rows[0], {'permit': '27005', 'insp': '11', 'score': 98,
                                   'name': 'E & J CONCESSIONS @ CHEFS WORKSHOP',
                                   'address': '3439 LORNA LN HOOVER 35216', 'date': '2026-10-08'})

    def test_detail_both_layouts(self):
        d = dp._jcdh_detail(_read('detail_17727.html'))
        self.assertEqual(d['name'], 'East of the Mississippi Diner')
        (new, old) = d['inspections']
        self.assertEqual((new['date'], new['score'], new['deducted']), ('2026-10-20', 89, 11))
        self.assertEqual((old['date'], old['score'], old['deducted']), ('2026-03-24', 96, 4))
        # The older layout prints a critical row in red; the newer has a column.
        crit = [v for v in new['violations'] if v[1] == 'priority']
        self.assertEqual([v[2][:8] for v in crit], ['JCDH 2.2', 'JCDH 2.2'])
        self.assertTrue(all(v[1] == 'core' for v in old['violations']))
        texts = [v[2] for v in new['violations']]
        # The standard text never ships beside the inspector's words.
        self.assertIn('4-602.12 Grease accumulation inside oven', texts)
        self.assertIn('4-601.11(B) Food debris on exterior of equipment doors and handles; '
                      'Debris inside of warming units', texts)
        self.assertFalse(any('Clean non-food contact' in t for t in texts))

    def test_score_ships_as_the_countys(self):
        d = dp._jcdh_detail(_read('detail_28034.html'))
        (insp,) = d['inspections']
        self.assertEqual((insp['score'], insp['deducted']), (94, 8))
        self.assertFalse(insp['unread'])
        cos = [v[2] for v in insp['violations'] if v[2].startswith('6-301.12')]
        self.assertEqual(cos, ['6-301.12 Observed no available paper towels at the handwashing sink'])
        # A citation with no words of its own ships its standard text.
        self.assertTrue(any(v[2].startswith('ADPH 420-3-22') or v[2].startswith('420-3-22')
                            for v in insp['violations']))

    def test_clean_inspection(self):
        d = dp._jcdh_detail(_read('detail_29966.html'))
        self.assertEqual([(i['score'], i['violations'], i['unread']) for i in d['inspections']],
                         [(100, [], False)])

    def test_pest_standard_text_never_ships_alone(self):
        self.assertEqual(dp._jcdh_line('6-501.111', '', 'Control pests by routinely inspecting the premises '
                                                       'for evidence of insects and rodents.'),
                         'Food Code 6-501.111')
        self.assertEqual(dp._jcdh_line('6-501.111(C)', 'Live roach seen near hand sink', 'Control pests'),
                         '6-501.111(C) Live roach seen near hand sink')

    def test_address_and_names(self):
        self.assertEqual(dp._jcdh_split_address('3103 ENSLEY AVE BIRMINGHAM 35208'),
                         ('3103 ENSLEY AVE', 'Birmingham', '35208'))
        self.assertEqual(dp._jcdh_split_address('1031 MONTGOMERY HWY VESTAVIA HILLS 35216'),
                         ('1031 MONTGOMERY HWY', 'Vestavia Hills', '35216'))
        self.assertEqual(dp._jcdh_split_address('4000 MORGAN RD MCCALLA 35111')[1], 'McCalla')
        self.assertIsNone(dp._jcdh_split_address('NO ZIP HERE'))
        for name in ('RUSTYS BARBEQUE - CATERING', 'EL TACO LOCO TRUCK #1', 'DOLLAR GENERAL #31793',
                     'LEEDS HIGH SCHOOL CONCESSION'):
            self.assertFalse(dp._jcdh_ships(name), name)
        # school, child-care, senior and care-home kitchens ship since 2026-12-09
        for name in ('EAST OF THE MISSISSIPPI DINER', 'SAMFORD UNIVERSITY CHICK-FIL-A', 'TRATTORIA CENTRALE',
                     'HISSHO SUSHI @ CHILDRENS OF ALABAMA', 'WAFFLE HOUSE #664',
                     'KIDZ KINGDOM LEARNING CENTER', 'WEE WILLIES CHILD DEVELOPMENT CENTER',
                     'CLAY SENIOR ACTIVITY CENTER', 'LEEDS PRIMARY SCHOOL', 'OAK KNOLL HEALTH & REHAB'):
            self.assertTrue(dp._jcdh_ships(name), name)

    def _run(self, listed, pages, since='2026-03-01'):
        with mock.patch.object(dp, '_jcdh_list', return_value=(listed, True)), \
                mock.patch.object(dp, '_jcdh_request', side_effect=lambda url, *a, **k: pages[url]), \
                mock.patch.object(dp, 'JCDH_DELAY', 0):
            return dp.fetch_jefferson_al(since_date=since)

    def test_fetch(self):
        url = dp.JCDH_DETAIL_URL
        listed = [
            {'permit': '17727', 'insp': '74', 'score': 89, 'name': 'East of the Mississippi Diner',
             'address': '3103 ENSLEY AVE BIRMINGHAM 35208', 'date': '2026-10-20'},
            {'permit': '17727', 'insp': '53', 'score': 96, 'name': 'East of the Mississippi Diner',
             'address': '3103 ENSLEY AVE BIRMINGHAM 35208', 'date': '2026-03-24'},
            {'permit': '29966', 'insp': '2', 'score': 100, 'name': 'TPS TO GO PIZZA',
             'address': '9394 HWY 31 N KIMBERLY 35091', 'date': '2026-11-02'},
            # Listed but not on its page: unread and held.
            {'permit': '29966', 'insp': '3', 'score': 90, 'name': 'TPS TO GO PIZZA',
             'address': '9394 HWY 31 N KIMBERLY 35091', 'date': '2026-11-20'},
            # Out of scope by name: never read.
            {'permit': '1', 'insp': '1', 'score': 95, 'name': 'EL TACO LOCO TRUCK #1',
             'address': '1 MAIN ST LEEDS 35094', 'date': '2026-11-01'},
        ]
        pages = {url.format('17727', '74'): _read('detail_17727.html'),
                 url.format('29966', '2'): _read('detail_29966.html')}
        out = self._run(listed, pages)
        self.assertEqual([(r['inspection_date'], r['risk_score'], r['city']) for r in out],
                         [('2026-03-24', 96, 'Birmingham'), ('2026-10-20', 89, 'Birmingham'),
                          ('2026-11-02', 100, 'Kimberly')])
        rec = out[1]
        self.assertEqual(rec['source'], dp.JCDH_SOURCE)
        self.assertEqual(rec['source_id'], 'jcdh_17727_2026-10-20')
        self.assertEqual((rec['state'], rec['zip'], rec['metro']), ('AL', '35208', 'Birmingham'))
        self.assertEqual(rec['priority_violations'], 2)
        self.assertEqual(rec['inspection_type'], 'Routine')
        self.assertIn('2026-11-20|29966', str(dp._FRESHNESS_HOLDS.get(dp.JCDH_SOURCE)))

    def test_list_sorts_until_newest_first(self):
        """The date sort toggles and the page's starting order changed on
        2026-12-06: whatever order page 1 opens in, the list is read newest
        first, and an order that never turns raises."""
        def page(dates):
            rows = ''.join(
                f'<tr><td>{i}</td><td><a href="x?InspNbr={i}">9{i}</a></td><td>'
                f'<span class="searchScoreBusName">P{i}</span><span class="searchAddressBus">'
                f'1 MAIN ST BIRMINGHAM 35203</span></td><td class="hiddencol">{d}</td></tr>'
                for i, d in enumerate(dates))
            return f'<input type="hidden" name="__VIEWSTATE" id="v" value="x" />{rows}'
        today = dp.datetime.now()
        new = [(today - dp.timedelta(days=d)).strftime('%m/%d/%Y') for d in (1, 2, 3)]
        old = [(today - dp.timedelta(days=d)).strftime('%m/%d/%Y') for d in (365, 364, 363)]
        for opening, sorts in ((page(new), []), (page(old), [page(new)]),
                               (page(new[::-1]), [page(old), page(new)])):
            calls = iter([opening] + sorts)
            with mock.patch.object(dp, '_jcdh_request', side_effect=lambda *a, **k: next(calls)):
                rows, complete = dp._jcdh_list((today - dp.timedelta(days=10)).strftime('%Y-%m-%d'))
            self.assertTrue(complete)
            self.assertEqual(len(rows), 3)
            self.assertGreater(rows[0]['date'], rows[-1]['date'])
        calls = iter([page(old)] * 5)
        with mock.patch.object(dp, '_jcdh_request', side_effect=lambda *a, **k: next(calls)):
            with self.assertRaisesRegex(RuntimeError, 'not newest first'):
                dp._jcdh_list('2026-01-01')

    def test_registered(self):
        self.assertIn(dp.JCDH_SOURCE, jev_reader.SOURCE_TIER_SOURCES)
        self.assertNotIn(dp.JCDH_SOURCE, jev_reader.SOURCE_TIER_SCORE_SOURCES)   # the county's score ships
        with open(os.path.join(os.path.dirname(__file__), '..', '.github', 'workflows',
                               'refresh-data.yml')) as f:
            sunday = next(l for l in f.read().splitlines() if l.strip().startswith('SUNDAY='))
        self.assertIn('birmingham', sunday.replace('"', ' ').split())


if __name__ == '__main__':
    unittest.main()
