"""Solano County CA: the licence roster and a facility page's visits into
records (markup in the site's shape, made-up places)."""
import logging
import unittest
from unittest import mock

import dinescores_pipeline as P
import jev_reader

PRE = 'ctl00_PlaceHolderMain_inspectionPreviousItemList_gdvPreviousInspectionList_ctl'


def major(n, k, label, words):
    return (f"<span id='{PRE}{n:02d}_lblMajorViolations{k}' class='ACA_Hide'>{words}</span>"
            f"<a id='88{n}{k}' href='javascript:void(0);' onclick=\"ShowInspectionMajorViolationHelpText('x',this.id);"
            f"return false;\" class='NotShowLoading'>{label}</a>")


def visit(n, day, kind, majors=()):
    cell = ''.join(major(n, k, label, words) for k, (label, words) in enumerate(majors)) \
        or 'No major violations observed'
    return (f'<tr class="ACA_TabRow_{"Odd" if n % 2 else "Even"} ACA_TabRow_Odd_FontSize">'
            f'<td class="ACA_AlignLeftOrRightTop"><div class="ACA_CapListStyle">'
            f'<span id="{PRE}{n:02d}_lblInspectionDate">{day}</span></div></td>'
            f'<td class="ACA_AlignLeftOrRightTop"><div class="ACA_CapListStyle">'
            f'<span id="{PRE}{n:02d}_lblInspectionTypeText"><a id="t{n}" href="javascript:void(0);" '
            f'class="NotShowLoading">{kind}</a></span>\n</div></td>'
            f'<td class="ACA_AlignLeftOrRightTop" style="width:470px;"><div class="ACA_CapListStyle">'
            f'<span id="{PRE}{n:02d}_lblMajorViolations">{cell}</span>\n</div></td></tr>')


def page(visits, total=None, more=False):
    rows = ''.join(visit(n + 2, *v) for n, v in enumerate(visits))
    nxt = ('<a href="javascript:__doPostBack(&#39;ctl00$PlaceHolderMain$inspectionPreviousItemList$'
           'gdvPreviousInspectionList$ctl13$ctl04&#39;,&#39;&#39;)">Next &gt;</a>') if more else ''
    return ('<html><script>var x = "<tr class=\\"ACA_TabRow_Odd\\">";</script>'
            '<h1>Food Facility Inspection</h1><span>Food Facility Details</span>'
            f'<span>Showing 1-{len(visits)} of {total or len(visits)}</span><table>{rows}</table>{nxt}</html>')


COLD = ('7 Proper hot &amp; cold holding temperatures',
        '- 40 plus containers of ranch on the storage rack were found at 72°F for 4 plus hours. All the products were '
        'voluntarily condemned and disposed. \r\n\r\n- A container of whole milk was found at 46°F. \r\n\r\n'
        'Potentially hazardous foods shall be held at or below 41/ 45°F or at or above 135°F. 113996, 113998, 114037, '
        '114343(a)')
SINK = ('6 Adequate handwash facilities supplied &amp; accessible',
        'Handwashing soap &amp; towels/drying device shall be provided in dispensers; dispensers shall be maintained in '
        'good repair. 113953.2\r\n\r\nPaper towels unavailable at front handwash sink. Call 707.555.0123 to schedule a '
        'reinspection.')

ROW = {'License Number': '100019-16F-1', 'License Type': 'Business', 'Business Name': "EXAMPLE GIANT HAMBURGERS",
       'Address': '2525  EXAMPLE Blvd                VALLEJO CA 94590                United States'}


class PageTest(unittest.TestCase):
    def test_visits_and_their_major_violations(self):
        visits, total, nxt = P._sln_page(page([('09/23/2026', 'Routine Inspection'),
                                               ('05/30/2023', 'Follow-up Inspection'),
                                               ('5/22/2023', 'Routine Inspection', [COLD, SINK])], total=14, more=True))
        self.assertEqual(total, 14)
        self.assertTrue(nxt.endswith('gdvPreviousInspectionList$ctl13$ctl04'))
        self.assertEqual([(v[0], v[1], len(v[2])) for v in visits],
                         [('2026-09-23', 'Routine Inspection', 0), ('2023-05-30', 'Follow-up Inspection', 0),
                          ('2023-05-22', 'Routine Inspection', 2)])
        label, words = visits[2][2][0]
        self.assertEqual(label, '7 Proper hot & cold holding temperatures')
        self.assertIn('ranch on the storage rack', words)

    def test_a_row_the_reader_does_not_know_never_reads_as_clean(self):
        odd = page([('09/23/2026', 'Routine Inspection')]).replace('No major violations observed', 'See report')
        with self.assertRaises(P._SlnUnread):
            P._sln_page(odd)

    def test_the_rule_paragraph_goes_wherever_it_sits(self):
        self.assertEqual(P._sln_words(P._sln_text(COLD[1])),
                         '40 plus containers of ranch on the storage rack were found at 72°F for 4 plus hours. '
                         'All the products were voluntarily condemned and disposed. '
                         'A container of whole milk was found at 46°F.')
        # the rule first, and a sentence that gives a phone number
        self.assertEqual(P._sln_words(P._sln_text(SINK[1])), 'Paper towels unavailable at front handwash sink.')


class PlaceTest(unittest.TestCase):
    def place(self, **changes):
        return P._sln_place({**ROW, **changes})

    def test_a_roster_row(self):
        place, why = self.place()
        self.assertEqual(why, '')
        self.assertEqual((place['licence'], place['name'], place['address'], place['city'], place['zip']),
                         ('100019-16F-1', 'Example Giant Hamburgers', '2525 Example Blvd', 'Vallejo', '94590'))
        self.assertEqual(self.place(**{'License Number': 'EH-FDP-24-000123', 'Business Name': 'HABIT BURGER THE',
                                       'Address': '10  TOWN SQUARE                SUISUN CA 94585'})[0]['name'],
                         'The Habit Burger')
        self.assertEqual(self.place(Address='10  TOWN SQUARE                SUISUN CA 94585')[0]['city'], 'Suisun City')

    def test_only_food_facility_licences(self):
        for number in ('100200-16V-1', '100300-36P-2', '100400-42G-1', 'EH-CTG-PMT-23-00012', '100500-49T-1',
                       'EH-PSP-24-00007', '100600-16R-1'):
            self.assertEqual(self.place(**{'License Number': number}), (None, 'not a food facility licence'), number)

    def test_scope(self):
        for name in ('TACOS EXAMPLE (LIC: 4WT3964)', 'EXAMPLE BBQ TRUCK LIC#26943K3', 'EXAMPLE CATERING',
                     'CANTEEN EXAMPLE 1684', "VALLEJO FARMER'S MARKET (NON-AG)", 'EXAMPLE LITTLE LEAGUE',
                     'ILLEGAL FOOD VENDORS', 'TEST'):
            self.assertEqual(self.place(**{'Business Name': name})[1], 'a truck, caterer, stand or market day by name',
                             name)
        self.assertEqual(self.place(Address='4129                UNITED Ave                MT DORA FL 32757')[1],
                         'no street address')
        self.assertEqual(self.place(Address='1  MAIN St                SACRAMENTO CA 95814')[1],
                         'an address outside the county')
        self.assertEqual(self.place(Address='--CONV--                DIXON CA 95620')[1], 'no street address')
        self.assertEqual(self.place(**{'Business Name': 'EXAMPLE ELEMENTARY SCHOOL'})[0]['kind'], 'school')


class RecordTest(unittest.TestCase):
    def setUp(self):
        self.place = P._sln_place(ROW)[0]

    def record(self, majors=(), day='05/22/2023'):
        visits, _total, _nxt = P._sln_page(page([(day, 'Routine Inspection', list(majors))]))
        return P._sln_record(self.place, visits[0])

    def test_a_clean_visit(self):
        rec = self.record()
        self.assertEqual((rec['risk_score'], rec['violations'], rec['results']), (100, [], 'No major violations'))
        self.assertEqual((rec['name'], rec['city'], rec['state'], rec['zip'], rec['source']),
                         ('Example Giant Hamburgers', 'Vallejo', 'CA', '94590', P.SLN_SOURCE))
        self.assertEqual(rec['source_url'], 'https://aca-prod.accela.com/SOLANOCO/GeneralProperty/'
                                            'FoodFacilityInspectionDetail.aspx?LicenseeNumber=100019-16F-1'
                                            '&LicenseeType=Business')
        self.assertEqual(rec['source_id'], 'sln_10001916F1_20230522')

    def test_five_points_a_major_item(self):
        rec = self.record([COLD, SINK])
        self.assertEqual((rec['risk_score'], rec['priority_violations'], rec['total_violations']), (90, 2, 2))
        self.assertEqual([v[1] for v in rec['violations']], ['priority', 'priority'])
        self.assertEqual(rec['violations'][0][2], '6: Paper towels unavailable at front handwash sink.')
        self.assertTrue(rec['violations'][1][2].startswith('7: 40 plus containers of ranch'))
        self.assertNotIn('shall', ' '.join(v[2] for v in rec['violations']))
        # the same item listed twice counts once
        again = self.record([COLD, COLD, (COLD[0], 'Sliced tomatoes at 51°F.')])
        self.assertEqual((again['risk_score'], again['total_violations']), (95, 1))
        self.assertIn('Sliced tomatoes at 51°F.', again['violations'][0][2])

    def test_a_pest_item_with_no_words_ships_the_registered_title(self):
        rec = self.record([('23 No rodents, insects, birds, or animals',
                            'Each food facility shall be kept free of vermin. 114259.1')])
        self.assertEqual(rec['violations'][0][2], P.SJQ_PEST_TITLE)
        self.assertEqual(jev_reader.cited_pest_item(rec['violations'][0][2]), 'pests_unspecified')

    def test_a_closure_caps_at_an_f(self):
        rec = self.record([('21 Hot &amp; cold water available', 'No hot water. The facility is closed until hot water '
                                                               'is restored.')])
        self.assertEqual((rec['risk_score'], rec['results']), (65, 'Closed'))


class FetchTest(unittest.TestCase):
    def setUp(self):
        logging.disable(logging.CRITICAL)
        self.addCleanup(logging.disable, logging.NOTSET)
        test = self
        filler = [{'License Number': f'{200000 + n}-36P-1', 'Business Name': f'POOL {n}',
                   'Address': '1  MAIN St                VALLEJO CA 94590'} for n in range(P.SLN_MIN_ROSTER)]
        food = [{'License Number': f'{300000 + n}-16F-1', 'Business Name': f'OLD PLACE {n}',
                 'Address': f'{n + 1}  ELM St                DIXON CA 95620'} for n in range(P.SLN_MIN_FOOD)]
        self.rows = [ROW, {**ROW, 'License Number': 'EH-FDP-24-000050', 'Business Name': 'EXAMPLE TAQUERIA',
                           'Address': '5  OAK St                FAIRFIELD CA 94533'}] + food + filler
        self.pages = {
            '100019-16F-1': [('2026-12-04', 'Routine Inspection', [COLD]), ('2026-12-10', 'Follow-up Inspection', []),
                             ('2026-03-01', 'Routine Inspection', [])],
            'EH-FDP-24-000050': [('2026-12-01', 'Mobile Food Facility Routine Inspection', [])],
        }
        self.opened, self.broken, self.slow, self.blocked = [], set(), set(), False
        self.window_holds, self.status = [], []

        class Session:
            def roster(self):
                if test.blocked:
                    raise P._DnvBlocked('HTTP 403')
                return list(test.rows)

            def facility(self, licence, since):
                test.opened.append(licence)
                if licence in test.slow:
                    raise P.requests.exceptions.ReadTimeout('read timed out')
                if licence in test.broken:
                    raise RuntimeError('HTTP 500')
                return [(d, k, [(lab, P._sln_text(w)) for lab, w in m]) for d, k, m in test.pages.get(licence, [])]

        for name, fake in (('_SlnSession', Session),
                           ('_hold_window_start', lambda src, start, counted=True, key='', advance=False:
                            self.window_holds.append((counted, key))),
                           ('_set_group_status', lambda group, status, detail='': self.status.append(status)),
                           ('_note_source_lag', lambda group, newest: None),
                           ('_past_deadline', lambda: False),
                           ('_backfill_until', lambda prefix='': None)):
            patcher = mock.patch.object(P, name, fake)
            patcher.start()
            self.addCleanup(patcher.stop)
        sleeper = mock.patch.object(P.time, 'sleep', lambda s: None)
        sleeper.start()
        self.addCleanup(sleeper.stop)

    def test_routine_visits_in_the_window(self):
        recs = P.fetch_solano(since_date='2026-12-01')
        self.assertEqual(len(self.opened), 2 + P.SLN_MIN_FOOD)          # every food facility, no pool
        # the follow-up ships nothing, the March visit is before the window, the truck's page ships nothing
        self.assertEqual([(r['name'], r['inspection_date'], r['risk_score']) for r in recs],
                         [('Example Giant Hamburgers', '2026-12-04', 95)])
        self.assertEqual((self.window_holds, self.status), ([], []))

    def test_a_page_that_does_not_open_holds_the_window(self):
        self.broken.add('100019-16F-1')
        self.assertEqual(P.fetch_solano(since_date='2026-12-01'), [])
        self.assertEqual(self.window_holds, [(True, 'facilities')])

    def test_a_page_the_server_does_not_finish_is_asked_once(self):
        # the server was still building the page: asking again only starts its work again
        self.slow.add('100019-16F-1')
        self.broken.add('EH-FDP-24-000050')
        self.assertEqual(P.fetch_solano(since_date='2026-12-01'), [])
        self.assertEqual(self.opened.count('100019-16F-1'), 1)
        self.assertEqual(self.opened.count('EH-FDP-24-000050'), P.SLN_TRIES)       # any other failure is retried
        self.assertEqual(self.window_holds, [(True, 'facilities')])

    def test_the_readers_own_clock_leaves_the_rest_for_the_next_run(self):
        fresh = {'sources': {}}
        with mock.patch.object(P, '_FRESHNESS', fresh), mock.patch.object(P, 'SLN_MAX_MINUTES', -1), \
                mock.patch.object(P, 'SLN_WORKERS', 1), mock.patch.dict(P._GROUP_NOTES, {}, clear=True):
            self.assertEqual(P.fetch_solano(since_date='2026-12-01'), [])
            # not a failure: no hold, no status, a note, and a mark at the first facility not reached
            self.assertEqual((self.opened, self.window_holds, self.status), ([], [], []))
            self.assertEqual(fresh['sources'][P.SLN_SOURCE]['round_at'], '100019-16F-1')
            self.assertIn(f'0 of {2 + P.SLN_MIN_FOOD} facilities reached', P._GROUP_NOTES[P.SLN_GROUP])
        # the next run starts at the mark; going all the way round clears it
        fresh['sources'][P.SLN_SOURCE]['round_at'] = 'EH-FDP-24-000050'
        with mock.patch.object(P, '_FRESHNESS', fresh), mock.patch.object(P, 'SLN_WORKERS', 1):
            recs = P.fetch_solano(since_date='2026-12-01')
        self.assertEqual((self.opened[0], self.opened[1]), ('EH-FDP-24-000050', '100019-16F-1'))
        self.assertEqual(len(recs), 1)
        self.assertNotIn('round_at', fresh['sources'][P.SLN_SOURCE])

    def test_a_history_chunk_reads_its_slice_to_the_runs_own_deadline(self):
        with mock.patch.object(P, 'SLN_MAX_MINUTES', -1), \
                mock.patch.object(P, '_backfill_until', lambda prefix='': '2026-12-24'), \
                mock.patch.dict(P.os.environ, {'FACILITY_SLICE': '0/4'}):
            recs = P.fetch_solano(since_date='2026-12-01')
        self.assertEqual(len(self.opened), -(-(2 + P.SLN_MIN_FOOD) // 4))           # a quarter of the list, all of it
        self.assertEqual([r['name'] for r in recs], ['Example Giant Hamburgers'])
        self.assertEqual((self.window_holds, self.status), ([], []))

    def test_a_refusal_ships_nothing_and_a_short_roster_raises(self):
        self.blocked = True
        self.assertEqual(P.fetch_solano(since_date='2026-12-01'), [])
        self.assertEqual((self.status, self.window_holds), (['blocked'], [(False, 'list')]))
        self.blocked = False
        self.rows = self.rows[:50]
        with self.assertRaisesRegex(RuntimeError, 'licence list has 50 rows'):
            P.fetch_solano(since_date='2026-12-01')


class RegistrationTest(unittest.TestCase):
    def test_dispatched_scored_on_its_tiers_and_noted(self):
        with open(P.__file__, encoding='utf-8') as f:
            self.assertIn("(('solano', 'solanocounty', 'vallejo'), SLN_GROUP, fetch_solano)", f.read())
        self.assertIn(P.SLN_SOURCE, jev_reader.SOURCE_TIER_SCORE_SOURCES)
        self.assertIn(P.SLN_SOURCE, jev_reader.SOURCE_TIER_SOURCES)
        with open('src/sourceNotes.js', encoding='utf-8') as f:
            self.assertIn(f"'{P.SLN_SOURCE}':", f.read())
        with open('.github/workflows/refresh-data.yml', encoding='utf-8') as f:
            sunday = next(line for line in f.read().splitlines() if line.strip().startswith('SUNDAY='))
        self.assertIn(' solano', sunday)


if __name__ == '__main__':
    unittest.main()
