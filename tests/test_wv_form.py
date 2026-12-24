"""West Virginia's county health departments on the MyHealthDepartment
portal: the FDA form with the Food Code section on every line, the
department's standard advice after 'Corrective Actions:', and no score."""
import os
import sys
import unittest
from unittest import mock

sys.path.insert(0, os.path.join(os.path.dirname(__file__), '..'))
sys.path.insert(0, os.path.dirname(__file__))
import dinescores_pipeline as dp  # noqa: E402
from test_mhd_buckets import FakeSearch, _run, _row as _search_row  # noqa: E402

# Lines as the portals print them (sampled 2026-11-30).
CANS = '13: 3-202.15 There are damaged cans observed. Corrective Actions: Discard any damaged boxes of food.'
DOOR = ('38: 6-202.15 Back door has gaps, and knats are prevalent in kitchen Corrective Actions: To prevent '
        'the entrance of insects and rodents make appropriate repairs.')
DOOR_BARE = ('38: 6-202.15 Corrective Actions: To prevent the entrance of insects and rodents make '
             'appropriate repairs.')
GREASE_BARE = ('49: 4-601.11(C) Corrective Actions: Clean and remove all encrusted grease deposits and '
               'encrusted soil accumulations from food contact surfaces of equipment.')
MOUSE = '38: 6-501.111 Mouse droppings observed in the pantry.'
COLD = '22: 3-501.16 (Cold) Temped TCS foods in the top of the prep cooler at greater than 41*F.'
FLOOR_1 = ('55: 6-501.11 Floor tiles broken by the fryer. Corrective Actions: Maintain the physical '
           'facilities so they are in good repair at all times.')
FLOOR_2 = ('55: 6-501.12 Walls dusty behind the line. Corrective Actions: Clean the physical facilities at '
           'a frequency necessary to keep them clean.')
CARDS = ('57: 8-304.11 No food handler cards on site. Corrective Actions: Obtain or produce food handlers '
         'cards.')


class WestVirginiaLineTest(unittest.TestCase):
    def test_the_standard_advice_is_cut_off(self):
        self.assertEqual(dp._wv_line(CANS), '13: 3-202.15 There are damaged cans observed.')
        self.assertEqual(dp._wv_line(DOOR), '38: 6-202.15 Back door has gaps, and knats are prevalent in kitchen')
        # a line with no advice is left as it is
        self.assertEqual(dp._wv_line(MOUSE), MOUSE)
        self.assertEqual(dp._wv_line(''), '')

    def test_a_line_with_no_words_keeps_the_advice_unless_it_names_pests(self):
        self.assertEqual(dp._wv_line(GREASE_BARE),
                         '49: 4-601.11(C) Clean and remove all encrusted grease deposits and encrusted soil '
                         'accumulations from food contact surfaces of equipment.')
        # the door advice names insects and rodents nobody saw
        self.assertEqual(dp._wv_line(DOOR_BARE), '38: 6-202.15 Food Code 6-202.15')
        self.assertEqual(dp._wv_line('57: 8-304.11'), '57: 8-304.11 Food Code 8-304.11')
        for advice in ('Provide proper pest control by trapping or other approved means.',
                       'Clean up all pest activity evidence.',
                       'Repair the system so that sewage is conveyed to the point of disposal.'):
            self.assertEqual(dp._wv_line(f'38: 6-501.111 Corrective Actions: {advice}'),
                             '38: 6-501.111 Food Code 6-501.111', advice)

    def test_the_advice_never_reaches_the_text_rule(self):
        for advice in ('To prevent the entrance of insects and rodents make appropriate repairs.',
                       'Clean up all pest activity evidence.',
                       'Remove dead or trapped birds, insects, rodents and other pests.'):
            for line in (f'38: 6-501.111 Door propped open. Corrective Actions: {advice}',
                         f'38: 6-501.111 Corrective Actions: {advice}'):
                self.assertFalse(dp.has_active_pest_or_sewage(dp._wv_line(line)), line)
        # what the inspector wrote still does
        self.assertTrue(dp.has_active_pest_or_sewage(dp._wv_line(
            MOUSE + ' Corrective Actions: Provide proper pest control.')))


class WestVirginiaTierTest(unittest.TestCase):
    def test_the_food_code_section_gives_the_tier(self):
        for line, tier in ((CANS, 'priority_foundation'), (DOOR, 'core'), (COLD, 'priority'),
                           (FLOOR_1, 'core'), ('16: 4-601.11(A) Slicer blade soiled.', 'priority_foundation'),
                           ('49: 4-601.11(C) Shelving dusty.', 'core')):
            self.assertEqual(dp._wv_form_tier(dp._wv_line(line)), (tier, 'stated'), line)

    def test_else_the_form_items_usual_tier(self):
        # 6-501.111 holds paragraphs of several tiers and the line names none
        self.assertEqual(dp._wv_form_tier(MOUSE), ('core', 'item'))
        self.assertEqual(dp._wv_form_tier(dp._wv_line(CARDS)), ('core', 'item'))      # the state's own item
        self.assertEqual(dp._wv_form_tier('28: 7-202.12(A)(2) Sanitizer bucket at 0 ppm.'), ('priority', 'item'))
        # plumbing: core unless the words name backflow
        self.assertEqual(dp._wv_form_tier('51: 5-205.99 Faucet dripping at the 3 bay.'), ('core', 'item'))
        self.assertEqual(dp._wv_form_tier('51: 5-205.99 No backflow preventer on the mop sink.'),
                         ('priority', 'item'))
        # no item number: keywords
        self.assertEqual(dp._wv_form_tier('Observed general disrepair.'), (None, None))
        self.assertEqual(dp._wv_form_tier(''), (None, None))

    def test_each_item_counts_once_at_its_most_severe_line(self):
        lines = [dp._wv_line(t) for t in (COLD, FLOOR_1, FLOOR_2, CANS)]
        self.assertEqual(dp._wv_form_score(lines), 100 - 5 - 1 - 2)
        self.assertEqual(dp._wv_form_score(['16: 4-601.11(A) Slicer blade soiled.',
                                            '16: 4-602.11(E) Ice machine has build up.']), 98)
        self.assertIsNone(dp._wv_form_score([]))

    def test_registered_on_the_portal(self):
        self.assertIs(dp.MHD_TIER_READERS['wv-form'], dp._wv_form_tier)
        self.assertIs(dp.MHD_FORM_SCORERS['wv-form'], dp._wv_form_score)
        self.assertIs(dp.MHD_LINE_REWRITERS['wv-form'], dp._wv_line)


WV = [k for k, c in dp.MHD_METRO_JURISDICTIONS.items() if c.get('group') == dp.MHD_WV_GROUP]


def _row(iid, purpose='Routine', permit='Food Service Establishment (21-50 Seats)', program='Food'):
    return {'inspectionID': iid, 'programName': program, 'purpose': purpose, 'permitType': permit,
            'state': 'WV', 'city': 'Charleston'}


class WestVirginiaConfigTest(unittest.TestCase):
    def test_every_department_has_the_same_shape(self):
        self.assertEqual(dp.MHD_METRO_SLUG_GROUPS['westvirginia'], WV)
        self.assertGreaterEqual(len(WV), 10)
        names = set()
        for key in WV:
            cfg = dp.MHD_METRO_JURISDICTIONS[key]
            self.assertEqual((cfg['state'], cfg['score_scale'], cfg['tiers'], cfg['line_rewrite'],
                              cfg['programs'], cfg['metro']),
                             ('WV', 'none', 'wv-form', 'wv-form', ['Food'], ''), key)
            self.assertEqual(cfg['clean_share_max'], 0.9, key)
            self.assertTrue(cfg['display_name'].endswith(' WV'), key)
            # the key is never the bare portal slug: 'berkeley' is a city in California
            self.assertEqual(key, 'wv:' + cfg['path'])
            self.assertEqual(dp._mhd_path(key, cfg), cfg['path'])
            names.add(cfg['display_name'])
        self.assertEqual(len(names), len(WV))
        self.assertEqual(list(dp._mhd_metro_groups(dp._mhd_metro_keys(['westvirginia']))),
                         ['MHD West Virginia counties'])

    def test_the_tenants_that_show_no_findings_are_not_read(self):
        paths = {c['path'] for c in dp.MHD_METRO_JURISDICTIONS.values() if c.get('group') == dp.MHD_WV_GROUP}
        # 18 of 2026-11-30; Monroe, Nicholas, Boone and Taylor counties of 2026-12-02; Hardy County of 2026-12-24
        self.assertEqual(len(paths), 23)
        self.assertFalse(paths & {'wv-mineral', 'wv-wheeling-ohio'})

    def test_a_california_city_slug_does_not_reach_them(self):
        for slug in ('berkeley', 'marion', 'hancock', 'fayette', 'lewis'):
            self.assertEqual([k for k in dp._mhd_metro_keys([slug]) if k.startswith('wv:')], [], slug)

    def test_they_run_on_thursday_after_ohio(self):
        with open(os.path.join(os.path.dirname(__file__), '..', '.github', 'workflows',
                               'refresh-data.yml'), encoding='utf-8') as f:
            wf = f.read()
        self.assertRegex(wf, r'THURSDAY="ohio westvirginia[ "]')
        for line in wf.splitlines():
            if line.strip().startswith(('SUNDAY=', 'MIDWEEK=')):
                self.assertNotIn('westvirginia', line.split())

    def _kept(self, rows):
        cfg = dp.MHD_METRO_JURISDICTIONS['wv:kanawhacharleston']
        progs = {p.lower() for p in cfg['programs']}
        allow = {p.lower() for p in cfg['purpose_allow']}
        return [r['inspectionID'] for r in rows
                if not dp._mhd_row_rejection(r, progs, (), dp._mhd_exclude_patterns(cfg), (), allow)]

    def test_row_filters(self):
        rows = [
            _row('ROUTINE'), _row('FU', 'Follow-Up'),
            _row('BAR', permit='Bar or Tavern (With Liquor License: 51-75 Seating)'),
            _row('LIQUOR', permit='Food Establishment (0 to 20 seats w/ ABCA License)'),
            _row('GROCERY', permit='Retail Food Establishment (2 checkouts)'),
            # one-topic visits
            _row('OPENING', 'Opening'), _row('CONSULT', 'Consultation'), _row('COMPLAINT', 'Complaint'),
            _row('OTHER', 'Other'),
            # not a restaurant
            _row('TRUCK', permit='Mobile Food Unit '), _row('VEND', permit='Vending Machine'),
            _row('SCHOOL', permit='School Cafeteria (Fee Exempt Facilities)'),
            _row('CHURCH', permit='Food Establishment Fee Exempt'),
            _row('DAYCARE', permit='Family Day Care (Family 7-12 Kids)'),
            _row('JAIL', permit='Institution (0-20 Seating)'),
            # other programs on the same slug
            _row('HOTEL', permit='Hotel/Motel (81 + Rooms)', program='Hotel'),
            _row('TATTOO', permit='Tattoo Studio', program='Body Art'),
            _row('KIDS', permit='Child Care Center', program='Childcare'),
        ]
        # a school cafeteria ships since 2026-12-09, tagged as a school
        self.assertEqual(self._kept(rows), ['ROUTINE', 'FU', 'BAR', 'LIQUOR', 'GROCERY', 'SCHOOL'])

    def test_the_reader_never_moves_a_form_tier(self):
        import jev_reader as jr
        for name in ('Kanawha-Charleston WV', 'Berkeley County WV'):
            self.assertEqual(jr.tier_policy(name + ' Health Dept'), 'fixed', name)
            self.assertEqual(jr.score_policy(name + ' Health Dept'), 'source_tiers', name)


class CleanShareTest(unittest.TestCase):
    """A department whose reports almost never show an observation is not
    publishing its findings: its empty reports are not clean visits."""

    def setUp(self):
        dp._FRESHNESS_HOLDS.clear()
        dp._MHD_DETAIL_FAILED.clear()
        self.addCleanup(dp._FRESHNESS_HOLDS.clear)
        self.addCleanup(dp._MHD_DETAIL_FAILED.clear)

    def _recs(self, clean, cited):
        recs = [{'source_id': f'C{i}', 'inspection_date': f'2026-11-{10 + i % 9:02d}', 'violations': [],
                 'source': 'Mineral County WV Health Dept'} for i in range(clean)]
        recs += [{'source_id': f'V{i}', 'inspection_date': '2026-11-12',
                  'violations': [['other', 'core', '55: 6-501.12 Floor dirty.']],
                  'source': 'Mineral County WV Health Dept'} for i in range(cited)]
        return recs

    def test_an_ordinary_department_ships_everything(self):
        recs = self._recs(clean=15, cited=5)
        self.assertEqual(dp._mhd_check_clean_share(recs, 0.9, 'Kanawha-Charleston WV'), recs)
        self.assertEqual(dp._MHD_DETAIL_FAILED, {})
        # exactly at the limit is still inside it
        recs = self._recs(clean=18, cited=2)
        self.assertEqual(len(dp._mhd_check_clean_share(recs, 0.9, 'Kanawha-Charleston WV')), 20)

    def test_a_small_sample_proves_nothing(self):
        recs = self._recs(clean=19, cited=0)
        self.assertEqual(dp._mhd_check_clean_share(recs, 0.9, 'Lewis County WV'), recs)
        self.assertEqual(dp._MHD_DETAIL_FAILED, {})

    def test_a_department_that_shows_nothing_ships_no_clean_visit(self):
        recs = self._recs(clean=29, cited=1)
        kept = dp._mhd_check_clean_share(recs, 0.9, 'Mineral County WV')
        self.assertEqual([r['source_id'] for r in kept], ['V0'])       # what is cited is real
        self.assertEqual(dp._MHD_DETAIL_FAILED['Mineral County WV'][:2], (29, 30))
        # the run goes red and the window is held for the dropped reports
        holds = dp._FRESHNESS_HOLDS['Mineral County WV Health Dept']
        self.assertEqual(len(holds), 29)
        self.assertEqual(min(holds)[:10], '2026-11-10')
        self.assertTrue(all(counted for counted, _ in holds.values()))


class WestVirginiaFetchTest(unittest.TestCase):
    """One day of Kanawha-Charleston through the real jurisdiction reader and
    the real detail scorer; only the HTTP calls are replaced."""
    DAY = '2026-11-17 to 2026-11-17'
    PAGES = {'A': [COLD, FLOOR_1, FLOOR_2, DOOR, GREASE_BARE], 'MOUSE': [MOUSE], 'SCHOOL': [FLOOR_1]}

    def _rows(self):
        rows = []
        for iid, purpose, permit in (
                ('A', 'Routine', 'Food Service Establishment (Over 80 Seats)'),
                ('MOUSE', 'Follow-Up', 'Food Service Establishment (0-20 Seats)'),
                ('SCHOOL', 'Routine', 'School Cafeteria (Fee Exempt Facilities)'),
                ('OPENING', 'Opening', 'Food Service Establishment (0-20 Seats)')):
            r = _search_row(iid, name=f'Diner {iid}', addr=f'{len(rows) + 1} Capitol St', city='Charleston',
                            program='Food', purpose=purpose, state='WV',
                            date='2026-11-17T00:00:00.000Z', score=0)
            r['permitType'] = permit
            rows.append(r)
        return rows

    def test_a_day_of_kanawha_charleston(self):
        cfg = dp.MHD_METRO_JURISDICTIONS['wv:kanawhacharleston']
        fake = FakeSearch({(self.DAY, '', ''): self._rows()})
        asked = []

        def detail(session, path, inspection_id):
            asked.append((path, inspection_id))
            return list(self.PAGES[inspection_id])
        with mock.patch.object(dp, '_mhd_fetch_inspection_detail', side_effect=detail), \
             mock.patch.object(dp, '_mhd_session', return_value=None), \
             mock.patch.object(dp, '_mhd_is_inspection_page', return_value=True):
            recs = {r['source_id']: r for r in _run('wv:kanawhacharleston', cfg, fake, fetch_violations=True,
                                                    since_date='2026-11-17', until_date='2026-11-17')}
        self.assertEqual(sorted(recs), ['A', 'MOUSE', 'SCHOOL'])
        # the request goes to the portal's slug, not the table key
        self.assertEqual(sorted(asked), [('kanawhacharleston', 'A'), ('kanawhacharleston', 'MOUSE'),
                                         ('kanawhacharleston', 'SCHOOL')])
        # a school cafeteria ships (2026-12-09), graded like any kitchen and tagged
        self.assertEqual(dp.record_facility_kind(recs['SCHOOL']), 'school')
        self.assertEqual(dp.record_facility_kind(recs['A']), '')
        a = recs['A']
        self.assertEqual(a['risk_score'], 100 - 5 - 1 - 1 - 1)      # items 22, 55 (once), 38 and 49
        self.assertEqual([v[1] for v in a['violations']], ['priority', 'core', 'core', 'core', 'core'])
        texts = [v[2] for v in a['violations']]
        self.assertFalse(any('Corrective Action' in t for t in texts))
        self.assertEqual(texts[3], '38: 6-202.15 Back door has gaps, and knats are prevalent in kitchen')
        self.assertTrue(texts[4].startswith('49: 4-601.11(C) Clean and remove all encrusted grease'))
        self.assertEqual((a['city'], a['state'], a['metro'], a['source']),
                         ('Charleston', 'WV', '', 'Kanawha-Charleston WV Health Dept'))
        self.assertIsNone(a.get('original_score'))
        self.assertFalse(dp.has_active_pest_or_sewage('|||'.join(texts)))
        self.assertTrue(dp.has_active_pest_or_sewage(recs['MOUSE']['violations'][0][2]))


if __name__ == '__main__':
    unittest.main()
