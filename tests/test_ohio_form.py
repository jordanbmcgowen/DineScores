"""Ohio's Standard Inspection Report on the MyHealthDepartment portals: a
line's tier comes from its form item (the 2017 FDA form renumbered), and an
inspection counts each item once."""
import os
import sys
import unittest
from unittest import mock

sys.path.insert(0, os.path.join(os.path.dirname(__file__), '..'))
sys.path.insert(0, os.path.dirname(__file__))
import dinescores_pipeline as dp  # noqa: E402
from test_mhd_buckets import FakeSearch, _run, _row as _search_row  # noqa: E402

FIXTURES = os.path.join(os.path.dirname(__file__), 'fixtures', 'mhd')


class OhioFormTierTest(unittest.TestCase):
    def test_items_map_onto_the_fda_form(self):
        # 1-29 are the FDA form's own numbers
        self.assertEqual([dp._oh_fda_item(n) for n in (1, 8, 22, 29)], [1, 8, 22, 29])
        # 30-37 are Ohio's own; 38 and 39 are the FDA's 30 and 31; 40-63 its 33-56
        self.assertEqual([dp._oh_fda_item(n) for n in (30, 35, 37)], [None, None, None])
        self.assertEqual([dp._oh_fda_item(n) for n in (38, 39, 40, 45, 62, 63)], [30, 31, 33, 38, 55, 56])
        self.assertEqual([dp._oh_fda_item(n) for n in (0, 64, 66, 99)], [None] * 4)

    def test_a_line_takes_its_items_usual_tier(self):
        cases = {
            '02: 3717-1-02.4(A)(3) Facility does not have an employee with manager certification.': 'core',
            '08: 3717-1-02.2 (C) Food employee(s) did not wash hands when required. **Observed two employees': 'priority',
            '22: 3717-1-03.4(F)(1)(b) TCS foods not being cold held at the proper temperature. **Milk at 47F': 'priority',
            '23: 3717-1-03.4(G) Ready-to-eat, TCS food not properly date marked.': 'priority_foundation',
            '45: 3717-1-06.4(K) Presence of live insects, rodents, and other pests. **Fruit flies at bar': 'core',
            '62: 3717-1-06.4(B) Facility not maintained clean. **Observed build up beneath shelving': 'core',
            '66: 3701-21-25(K) FSO/RFE did not have a person in charge per shift with certification.': 'core',
            '37: 3717-1-08.1 Variance not followed.': 'priority_foundation',
        }
        for line, tier in cases.items():
            self.assertEqual(dp._oh_form_tier(line), (tier, 'item'), line)

    def test_ohios_own_process_items_and_bare_lines_stay_on_keywords(self):
        for line in ('35: 3717-1-03.2(C) Critical control point: raw chicken stored over lettuce.',
                     '31: Heat treatment dispensing freezer not cleaned at the required frequency.',
                     'Observed general disrepair.', ''):
            self.assertEqual(dp._oh_form_tier(line), (None, None), line)

    def test_plumbing_is_core_unless_the_line_names_backflow(self):
        self.assertEqual(dp._oh_form_tier('58: 3717-1-05.1(S) Plumbing system not properly maintained or '
                                          'repaired. **Observed a leak under the three compartment sink.'),
                         ('core', 'item'))
        self.assertEqual(dp._oh_form_tier('58: 3717-1-05.1(H) Backflow prevention device not installed '
                                          'where required. **No vacuum breaker on mop sink faucet.'),
                         ('priority', 'item'))

    def test_score_counts_each_item_once_at_its_most_severe_line(self):
        with open(os.path.join(FIXTURES, 'detail_ccbh.html'), encoding='utf-8') as f:
            lines = dp._mhd_parse_detail_html(f.read())
        # items 02 (core), 08 twice (priority), 62 twice (core), 66 (core)
        self.assertEqual([ln[:2] for ln in lines], ['02', '08', '08', '62', '62', '66'])
        self.assertEqual(dp._oh_form_score(lines), 100 - 5 - 1 - 1 - 1)
        # a line each would have counted the handwashing lapse and the floor twice
        per_line = [(c, dp._oh_form_tier(t)[0] or s, t) for c, s, t in map(dp.classify_violation, lines)]
        self.assertEqual(dp.calc_risk_score(per_line)[0], 100 - 5 - 5 - 1 - 1 - 1 - 1)

    def test_score_of_loose_lines_and_of_nothing(self):
        self.assertIsNone(dp._oh_form_score([]))
        # two lines with no item number count on their own, on keywords
        loose = ['Observed general disrepair of the floor tiles.', 'Observed general disrepair of the ceiling.']
        expected = dp.calc_risk_score([dp.classify_violation(t) for t in loose])[0]
        self.assertEqual(dp._oh_form_score(loose), expected)

    def test_registered_as_a_portal_tier_reader_and_scorer(self):
        self.assertIs(dp.MHD_TIER_READERS['ohio-form'], dp._oh_form_tier)
        self.assertIs(dp.MHD_FORM_SCORERS['ohio-form'], dp._oh_form_score)


OHIO = [k for k, c in dp.MHD_METRO_JURISDICTIONS.items() if c.get('group') == dp.MHD_OHIO_GROUP]


def _row(iid, purpose='Standard', permit='Commercial FSO < 25000 sq. ft. - Risk Level 4', program='Food'):
    return {'inspectionID': iid, 'programName': program, 'purpose': purpose, 'permitType': permit,
            'state': 'OH', 'city': 'Elyria'}


class OhioDistrictConfigTest(unittest.TestCase):
    """The 39 health districts of 2026-11-30: one shape, their own group and
    their own Thursday run."""

    def test_every_district_has_the_same_shape(self):
        # 39 of 2026-11-30; Madison, Henry and Highland counties (2026-12-02); Jackson and Morgan,
        # then Van Wert County and the city of Cleveland (2026-12-24)
        self.assertEqual(len(OHIO), 46)
        self.assertEqual(dp.MHD_METRO_SLUG_GROUPS['ohio'], OHIO)
        for key in OHIO:
            cfg = dp.MHD_METRO_JURISDICTIONS[key]
            self.assertEqual((cfg['state'], cfg['score_scale'], cfg['tiers'], cfg['programs']),
                             ('OH', 'none', 'ohio-form', ['Food']), key)
            self.assertTrue(cfg['display_name'].endswith(' OH'), key)
            self.assertEqual(cfg['clean_share_max'], 0.9, key)
            self.assertIn(cfg['metro'], ('', 'Cleveland'), key)
        # the portals whose date filter is ignored are read as permit lists, in a group of their own
        for key in ('oh_lake', 'oh_geauga', 'oh_toledolucas'):
            cfg = dp.MHD_METRO_JURISDICTIONS[key]
            self.assertEqual((cfg['group'], cfg['tiers']), (dp.MHD_PERMIT_GROUP, 'ohio-form'), key)
            self.assertTrue(cfg['permit_list'], key)
            self.assertNotIn(key, OHIO)
        # Cleveland's date filter works once a search string is sent: bucket mode
        self.assertEqual(dp.MHD_METRO_JURISDICTIONS['oh_cleveland']['search_terms'], ['441', 'Cleveland'])

    def test_summit_county_is_scored_on_the_form_too(self):
        self.assertEqual(dp.MHD_METRO_JURISDICTIONS['scph']['tiers'], 'ohio-form')
        self.assertEqual(dp.MHD_METRO_JURISDICTIONS['scph']['group'], dp.MHD_MIDWEEK_GROUP)

    def test_they_run_as_one_group_on_thursday(self):
        self.assertEqual(list(dp._mhd_metro_groups(dp._mhd_metro_keys(['ohio']))), ['MHD Ohio counties'])
        with open(os.path.join(os.path.dirname(__file__), '..', '.github', 'workflows',
                               'refresh-data.yml'), encoding='utf-8') as f:
            wf = f.read()
        self.assertIn("- cron: '17 9 * * 4'", wf)
        self.assertRegex(wf, r'THURSDAY="ohio[ "]')
        self.assertIn('"$SCHEDULE" = "17 9 * * 4"', wf)
        # and on no other day
        for line in wf.splitlines():
            if line.strip().startswith(('SUNDAY=', 'MIDWEEK=')):
                self.assertNotIn('ohio', line.split())

    def _kept(self, rows):
        cfg = dp.MHD_METRO_JURISDICTIONS['oh_lorain']
        progs = {p.lower() for p in cfg['programs']}
        ex = dp._mhd_exclude_patterns(cfg)
        return [r['inspectionID'] for r in rows if not dp._mhd_row_rejection(r, progs, (), ex, (), ())]

    def test_row_filters(self):
        rows = [
            _row('STD'), _row('CCP', 'Standard,CCP'), _row('FU', 'Follow-Up'),
            _row('STD-COMPLAINT', 'Standard,CCP,Complaint'), _row('30', 'Standard,30 Day'),
            _row('RFE', permit='Commercial RFE > 25000 sq. ft. - Risk Level 4'),
            _row('LICKING', permit='Commercial FSO < 25000 sq. ft. (Risk Level IV)'),
            _row('SEASONAL', permit='Seasonal Commercial FSO < 25000 sq. ft. - Risk Level 3'),
            _row('NO-PURPOSE', ''),
            # one-topic visits: each would read as a clean 100
            _row('COMPLAINT', 'Complaint'), _row('CONSULT', 'Consultation'),
            _row('PRE', 'Pre-licensing'), _row('PRE2', 'Standard,Pre-licensing'),
            _row('COMPLAINT-CONSULT', 'Complaint,Consultation'),
            # not a place to eat at a known address, or a school / church / hospital kitchen
            _row('SCHOOL', permit='Non-Commercial FSO < 25000 sq. ft. - Risk Level 4'),
            _row('SCHOOL2', permit='Seasonal Non-Commercial FSO < 25000 sq. ft. (Risk Level III)'),
            _row('VEND', permit='Vending'), _row('MICRO', permit='Micro-Market - Risk Level 1'),
            _row('TRUCK', permit='Mobile FSO - High Risk'),
            # other programs on the same slug
            _row('POOL', permit='Swimming Pool', program='Recreational Water'),
            _row('TATTOO', permit='Tattoo Only Establishment', program='Body Art'),
            _row('CAMP', permit='Resident Camp', program='Campground'),
        ]
        self.assertEqual(self._kept(rows), ['STD', 'CCP', 'FU', 'STD-COMPLAINT', '30', 'RFE', 'LICKING',
                                            'SEASONAL', 'NO-PURPOSE'])

    def test_town_spellings_are_one_town(self):
        cmap = {dp._mhd_norm_city(k): v for k, v in dp.MHD_OH_CITY_MAP.items()}
        for raw, town in (('WEST CHESTER TOWNSHIP', 'West Chester'), ('Liberty Twp', 'Liberty Township'),
                          ('N CANTON', 'North Canton'), ('Mt Vernon', 'Mount Vernon'),
                          ('Aurora City', 'Aurora')):
            self.assertEqual(cmap[dp._mhd_norm_city(raw)], town)
        self.assertNotIn(dp._mhd_norm_city('Mantua Township'), cmap)

    def test_lines_sampled_from_the_new_districts(self):
        # Hamilton and Butler counties, 2026-11: with and without the code title
        roach = ('45: 3717-1-06.4(K) Observed live and dead roaches and frass in facility, especially '
                 'by 3 comp, clean storage, and mixers.')
        flies = ('45: 3717-1-06.4(K) Presence of live insects, rodents, and other pests. Observed small '
                 'flies in the prep area of the facility.')
        self.assertEqual(dp._oh_form_tier(roach), ('core', 'item'))
        self.assertTrue(dp.has_active_pest_or_sewage(roach))      # the words still reach the text rule
        self.assertFalse(dp.has_active_pest_or_sewage(flies))     # the code title alone is not a finding
        self.assertEqual(dp._oh_form_tier('22: 3717-1-03.4(F)(1)(b) TCS foods not being cold held at the '
                                          'proper temperature. Observed a package of pork at 81F.'),
                         ('priority', 'item'))
        self.assertEqual(dp._oh_form_tier('58: 3717-1-05.1(J)(Repeat) No air gap or approved backflow '
                                          'prevention device on the plumbing system.'), ('priority', 'item'))
        self.assertEqual(dp._oh_form_tier('58: 3717-1-05.1(S) Observed the spray off hose next to the dish '
                                          'machine to be leaking. Repair the leak.'), ('core', 'item'))

    def test_the_reader_never_moves_a_form_tier(self):
        import jev_reader as jr
        for name in ('Hamilton County OH', 'Summit County OH', 'Harrison County OH'):
            self.assertEqual(jr.tier_policy(name + ' Health Dept'), 'fixed', name)
            self.assertEqual(jr.score_policy(name + ' Health Dept'), 'source_tiers', name)
        # the portals without a form reader are unchanged
        self.assertEqual(jr.tier_policy('Yolo County Health Dept'), 'free')
        self.assertEqual(jr.score_policy('Yolo County Health Dept'), 'computed')
        self.assertEqual(jr.score_policy('Multnomah County Health Dept', 92), 'official')


class OhioDistrictFetchTest(unittest.TestCase):
    """One day of Butler County through the real jurisdiction reader and the
    real detail scorer; only the HTTP calls are replaced."""
    DAY = '2026-11-18 to 2026-11-18'
    PAGES = {
        # a handwashing lapse cited twice and a dirty floor cited twice: three items, not five lines
        'A': ['08: 3717-1-02.2 (C) Food employee(s) did not wash hands when required. Observed cook.',
              '08: 3717-1-02.2 (B) Improper handwashing procedure. Observed a five second rinse.',
              '62: 3717-1-06.4(B) Facility not maintained clean. Observed build up under the fryer.',
              '62: 3717-1-06.4(A) Physical facilities not maintained in good repair. Cracked floor tile.',
              '23: 3717-1-03.4(G) Ready-to-eat, TCS food not properly date marked.'],
        'CLEAN': [],
        'SCHOOL': ['23: 3717-1-03.4(G) Ready-to-eat, TCS food not properly date marked.'],
    }

    def _rows(self):
        rows = []
        for iid, city, purpose, permit in (
                ('A', 'WEST CHESTER TOWNSHIP', 'Standard,CCP', 'Commercial FSO < 25000 sq. ft. - Risk Level 4'),
                ('CLEAN', 'Liberty Twp', 'Follow-Up', 'Commercial RFE < 25000 sq. ft. - Risk Level 1'),
                ('SCHOOL', 'Fairfield', 'Standard', 'Non-Commercial FSO < 25000 sq. ft. - Risk Level 3'),
                ('CONSULT', 'Fairfield', 'Consultation', 'Commercial FSO < 25000 sq. ft. - Risk Level 3')):
            r = _search_row(iid, name=f'Diner {iid}', addr=f'{len(rows) + 1} Tylersville Rd', city=city,
                            program='Food', purpose=purpose, state='OH',
                            date='2026-11-18T00:00:00.000Z', score=0)
            r['permitType'] = permit
            rows.append(r)
        return rows

    def test_a_day_of_butler_county(self):
        cfg = dp.MHD_METRO_JURISDICTIONS['oh_butler']
        fake = FakeSearch({(self.DAY, '', ''): self._rows()})
        asked = []

        def detail(session, path, inspection_id):
            asked.append((path, inspection_id))
            return list(self.PAGES[inspection_id])
        with mock.patch.object(dp, '_mhd_fetch_inspection_detail', side_effect=detail), \
             mock.patch.object(dp, '_mhd_session', return_value=None), \
             mock.patch.object(dp, '_mhd_is_inspection_page', return_value=True):
            recs = {r['source_id']: r for r in _run('oh_butler', cfg, fake, fetch_violations=True,
                                                    since_date='2026-11-18', until_date='2026-11-18')}
        # the consultation is never opened; the school kitchen is since 2026-12-09
        self.assertEqual(sorted(recs), ['A', 'CLEAN', 'SCHOOL'])
        self.assertEqual(sorted(asked), [('oh_butler', 'A'), ('oh_butler', 'CLEAN'), ('oh_butler', 'SCHOOL')])
        self.assertEqual(dp.record_facility_kind(recs['SCHOOL']), 'school')
        a = recs['A']
        self.assertEqual(a['risk_score'], 100 - 5 - 1 - 2)          # items 08, 62 and 23 once each
        self.assertEqual([v[1] for v in a['violations']],
                         ['priority', 'priority', 'core', 'core', 'priority_foundation'])
        self.assertEqual((a['city'], a['state'], a['metro']), ('West Chester', 'OH', ''))
        self.assertEqual(a['source'], 'Butler County OH Health Dept')
        self.assertIsNone(a.get('original_score'))                  # the portal's 0 is "no score"
        self.assertEqual(recs['CLEAN']['risk_score'], 100)
        self.assertEqual(recs['CLEAN']['city'], 'Liberty Township')


if __name__ == '__main__':
    unittest.main()
