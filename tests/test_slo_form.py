"""San Luis Obispo County CA on the MyHealthDepartment portal: California's
form, the county's score published as the points deducted (a negative
number since May 2025), the visit named in histPurpose and a list of CalCode
sections pasted in front of some lines."""
import os
import re
import sys
import unittest
from unittest import mock

sys.path.insert(0, os.path.join(os.path.dirname(__file__), '..'))
sys.path.insert(0, os.path.dirname(__file__))
import dinescores_pipeline as dp  # noqa: E402
from test_mhd_buckets import FakeSearch, _run, _row as _search_row  # noqa: E402

KEY = 'ca-san-luis-county'

# Lines as the portal prints them (sampled 2026-11-30).
SINK = ('6: 113953, 113953.1, 113953.2, 114067(f), 114143(e) Observed a roll cart with utensils on it blocking '
        'the scullery hand sink. The handwash sink must always be easily accessible, clean, and readily '
        'available for use.')
TOWELS = '6: Observed broken paper towel dispenser at hand wash sink in the back. Repair or replace dispenser.'
COOLER = ('36: 114074, 114081, 114119, 114161, 114172, 114178, 114179, 1141185.2, 114185.3, 114185.3, 114185.4, '
          '114185.5 -Measured a reach in cooler between 43F and 45F. Repair the cooler.')
DOORS = ('44: 114257, 114257.1., 113953.1 (b-d), 114123, 114143 (a,b), Exception 114125, 114279, 114281, '
         '114282, 114256, 114256.1., 114259, 114259.2, 114259.3 Observed the front doors propped open. The '
         'facility must be maintained fully enclosed at all times to prevent the entrance of vermin, including '
         'flying insects.')
FLY = ('23: 113903, 114259, 114259.1, 114259.4, 114259.5 Observed a fly in the facility. Also observed the '
       'front door propped open. Maintain the facility fully enclosed to maintain the facility free from '
       'vermin including flying insects.')
FLIES = ('23: REPEAT VIOLATION: Observed flies inside food facility. Ensure all vermin are removed by safe. '
         'legal and effective means.')
CARDBOARD = ('35: Observed cardboard being used to line shelving. Discontinue this practice. Cardboard can '
             'harbor vermin. Ensure all equipment is smooth, nonabsorbent, easily cleanable and commercial '
             'grade.')
DROPPINGS = ('23: Observed rodent droppings underneath shelving in dry storage area. No other evidence of '
             'rodents observed in facility. Ensure all evidence of rodents is removed by safe, legal and '
             'effective means.')
FOIL = '33: 1. Observed aluminum foil used as a shelf liner. 2. Observed a build of grime on equipment.'
GLOVES = '5b: Observed staff donning gloves without washing their hands prior.'
CARDS = '24: Renew expired Food Handler cards, as applicable.'
SEE = '54: See comments in sections 35 and 36.'
SEE_MAJOR = '53: See violations in 5b, 6, and 14.'
SEE_TITLE = '54: 54 45. Floor, Wall, and Ceiling Finishes'


class LineTest(unittest.TestCase):
    def test_the_list_of_code_sections_is_cut_off(self):
        self.assertEqual(dp._ca_line(SINK),
                         '6: Observed a roll cart with utensils on it blocking the scullery hand sink. The '
                         'handwash sink must always be easily accessible, clean, and readily available for use.')
        self.assertEqual(dp._ca_line(COOLER),
                         '36: Measured a reach in cooler between 43F and 45F. Repair the cooler.')
        self.assertTrue(dp._ca_line(DOORS).startswith('44: Observed the front doors propped open.'))
        self.assertEqual(dp._ca_line('1: 113947 -No person on site could describe manual warewashing.'),
                         '1: No person on site could describe manual warewashing.')

    def test_a_line_without_a_list_is_left_alone(self):
        for line in (TOWELS, FLIES, CARDS, GLOVES, FOIL):
            self.assertEqual(dp._ca_line(line), line)
        # a numbered list is the inspector's, not a code section
        self.assertTrue(dp._ca_line(FOIL).startswith('33: 1. Observed aluminum foil'))
        self.assertEqual(dp._ca_line(''), '')
        self.assertEqual(dp._ca_line('no item number'), 'no item number')

    def test_a_line_that_is_only_the_list_ships_its_first_section(self):
        self.assertEqual(dp._ca_line('7: 113996, 113998, 114037'), '7: CalCode 113996')

    def test_the_countys_standard_advice_does_not_trip_the_text_rule(self):
        # doors, flies and cardboard all print the word vermin
        for line in (DOORS, FLY, FLIES, CARDBOARD):
            self.assertFalse(dp.has_active_pest_or_sewage(dp._ca_line(line)), line)
        self.assertTrue(dp.has_active_pest_or_sewage(dp._ca_line(DROPPINGS)))

    def test_tiers_are_labels_from_the_form_item(self):
        for line, tier in ((SINK, 'priority_foundation'), (GLOVES, 'priority_foundation'),
                           (FLY, 'priority_foundation'), (CARDS, 'core'), (COOLER, 'core'), (DOORS, 'core')):
            self.assertEqual(dp._ca_form_tier(dp._ca_line(line)), (tier, 'item'), line)
        for text in ('', 'Floor dirty', '99: nothing', '0: nothing'):
            self.assertEqual(dp._ca_form_tier(text), (None, None), text)

    def test_registered_on_the_portal(self):
        self.assertIs(dp.MHD_LINE_REWRITERS['ca-form'], dp._ca_line)
        self.assertIs(dp.MHD_TIER_READERS['ca-form'], dp._ca_form_tier)
        # the county's points are the score: nothing recomputes it
        self.assertNotIn('ca-form', dp.MHD_FORM_SCORERS)

    def test_the_cross_reference_items_are_not_findings(self):
        drop = re.compile(dp.MHD_METRO_JURISDICTIONS[KEY]['observation_exclude'])
        for line in (SEE, SEE_MAJOR, SEE_TITLE, '54: 44, 45'):
            self.assertTrue(drop.search(line), line)
        for line in (GLOVES, '5a: Observed employee change tasks without washing hands.', SINK, FLY,
                     '45: Observed debris underneath equipment.'):
            self.assertFalse(drop.search(line), line)


class ScaleTest(unittest.TestCase):
    def _risk(self, score):
        row = _search_row('X', score=score, state='CA', city='Paso Robles', program='Retail Food Safety')
        rec = dp._parse_mhd_record(row, KEY, 'San Luis Obispo County', 'San Luis Obispo', 'CA',
                                   score_scale='neg-points', metro='')
        return rec['risk_score'], rec.get('original_score')

    def test_the_points_deducted_come_off_100(self):
        self.assertEqual(self._risk(0), (100, 0))
        self.assertEqual(self._risk(-5), (95, -5))
        self.assertEqual(self._risk(-22), (78, -22))
        self.assertEqual(self._risk(-64), (36, -64))
        self.assertEqual(self._risk(-140), (0, -140))

    def test_a_positive_number_is_the_old_100_point_score(self):
        # before May 2025 the county scored out of 100
        self.assertEqual(self._risk(96), (96, 96))

    def test_the_score_is_trusted_through_the_detail_pass(self):
        self.assertIn('neg-points', dp.MHD_TRUSTED_SCORE_SCALES)


class ConfigTest(unittest.TestCase):
    def test_shape(self):
        cfg = dp.MHD_METRO_JURISDICTIONS[KEY]
        self.assertEqual((cfg['state'], cfg['score_scale'], cfg['tiers'], cfg['line_rewrite'], cfg['programs'],
                          cfg['metro'], cfg['group']),
                         ('CA', 'neg-points', 'ca-form', 'ca-form', ['Retail Food Safety'], '',
                          'MHD metros (Thursday)'))
        self.assertEqual(dp._mhd_metro_keys(['sanluisobispo']), [KEY])

    def test_it_runs_on_thursday(self):
        with open(os.path.join(os.path.dirname(__file__), '..', '.github', 'workflows',
                               'refresh-data.yml'), encoding='utf-8') as f:
            wf = f.read()
        self.assertIn('sanluisobispo', re.search(r'THURSDAY="([^"]+)"', wf).group(1).split())
        for line in wf.splitlines():
            if line.strip().startswith(('SUNDAY=', 'MIDWEEK=')):
                self.assertNotIn('sanluisobispo', line.split())

    @staticmethod
    def _row(iid, visit='Routine Inspection', permit='Restaurant - Seating 11 - 50 - Full Prep',
             program='Retail Food Safety', state='CA'):
        r = _search_row(iid, program=program, purpose='', state=state, score=-5)
        r['permitType'], r['histPurpose'] = permit, visit
        return r

    def test_row_filters(self):
        row = self._row
        rows = [
            row('ROUTINE'), row('BAR', permit='Bar / Pub - No Prep'),
            row('DELI', permit='Retail Mkt - 150 - 5,000 SF - Full Prep'),
            row('TENANT', permit='Dependent Food Service Operator - Full Prep'),
            # the visit before a permit, and the one that looks at what was open
            row('OPENING', 'Opening Inspection'), row('REINSPECT', 'Reinspection'), row('UNNAMED', ''),
            # not a restaurant
            row('PACKAGED', permit='Retail Mkt - Under 150 SF - Minimal Prep'),
            row('CATERER', permit='Catering Operation - Full Prep'), row('HOST', permit='Host Facility'),
            row('BNB', permit='Bed & Breakfast'), row('EVENT', permit='Temporary Food Event - Organizer Fee'),
            row('SCHOOL', permit='Schools - Institutes - Full Prep'),
            row('QUARTERLY', permit='Food Facility - Quarterly Inspection'),
            # a mistyped state would ship as its own state
            row('TYPO', state='RD'),
            # other programs on the same slug
            row('POOL', permit='2 Pools / Spas Site - Year-Round Operation', program='Recreational Health'),
            row('TATTOO', permit='Body Art Facility', program='Body Art'),
        ]
        cfg = dp.MHD_METRO_JURISDICTIONS[KEY]
        progs = {p.lower() for p in cfg['programs']}
        kept = [r['inspectionID'] for r in rows
                if not dp._mhd_row_rejection(r, progs, (), dp._mhd_exclude_patterns(cfg), (), ())]
        self.assertEqual(kept, ['ROUTINE', 'BAR', 'DELI', 'TENANT', 'SCHOOL'])   # schools since 2026-12-09

    def test_the_reader_never_moves_a_tier_or_the_countys_score(self):
        import jev_reader as jr
        self.assertEqual(jr.tier_policy('San Luis Obispo County Health Dept'), 'fixed')
        self.assertEqual(jr.score_policy('San Luis Obispo County Health Dept', -22), 'official')
        self.assertEqual(jr.score_policy('San Luis Obispo County Health Dept', 0), 'official')


class FetchTest(unittest.TestCase):
    """One day through the real jurisdiction reader and the real detail
    scorer; only the HTTP calls are replaced."""
    DAY = '2026-11-17 to 2026-11-17'
    PAGES = {'A': [SINK, FLY, COOLER, DOORS, SEE], 'CLEAN': [], 'RODENT': [DROPPINGS, SEE_MAJOR]}

    def _rows(self):
        rows = []
        for iid, visit, permit, score, city in (
                ('A', 'Routine Inspection', 'Restaurant - Seating Over 50 - Full Prep', -22, 'San  Luis Obispo'),
                ('CLEAN', 'Routine Inspection', 'Bar / Pub - No Prep', 0, 'Paso Robles'),
                ('RODENT', 'Routine Inspection', 'Restaurant - Seating 11 - 50 - Moderate Prep', -8,
                 'Atascadero'),
                ('OPENING', 'Opening Inspection', 'Restaurant - Seating 11 - 50 - Full Prep', 0, 'Nipomo'),
                ('CATERER', 'Routine Inspection', 'Catering Operation - Full Prep', -3, 'Templeton')):
            r = _search_row(iid, name=f'Cantina {iid}', addr=f'{len(rows) + 1} Higuera St', city=city,
                            program='Retail Food Safety', purpose='', state='CA',
                            date='2026-11-17T00:00:00.000Z', score=score)
            r['permitType'], r['histPurpose'] = permit, visit
            rows.append(r)
        return rows

    def test_a_day_of_san_luis_obispo(self):
        cfg = dp.MHD_METRO_JURISDICTIONS[KEY]
        fake = FakeSearch({(self.DAY, '', ''): self._rows()})

        def detail(session, path, inspection_id):
            return list(self.PAGES[inspection_id])
        with mock.patch.object(dp, '_mhd_fetch_inspection_detail', side_effect=detail), \
             mock.patch.object(dp, '_mhd_session', return_value=None), \
             mock.patch.object(dp, '_mhd_is_inspection_page', return_value=True):
            recs = {r['source_id']: r for r in _run(KEY, cfg, fake, fetch_violations=True,
                                                    since_date='2026-11-17', until_date='2026-11-17')}
        self.assertEqual(sorted(recs), ['A', 'CLEAN', 'RODENT'])
        a = recs['A']
        # the county's points, whatever the lines add up to
        self.assertEqual((a['risk_score'], a['original_score']), (78, -22))
        texts = [v[2] for v in a['violations']]
        self.assertEqual(len(texts), 4)                               # the item 54 cross-reference is gone
        self.assertEqual([v[1] for v in a['violations']],
                         ['priority_foundation', 'priority_foundation', 'core', 'core'])
        self.assertFalse(any(re.match(r'\d+: 11\d{4}', t) for t in texts))
        self.assertFalse(dp.has_active_pest_or_sewage('|||'.join(texts)))
        self.assertEqual((a['city'], a['state'], a['metro'], a['source']),
                         ('San Luis Obispo', 'CA', '', 'San Luis Obispo County Health Dept'))
        # 0 points is a perfect inspection here, not "not scored"
        self.assertEqual((recs['CLEAN']['risk_score'], recs['CLEAN']['original_score']), (100, 0))
        rodent = recs['RODENT']
        self.assertEqual(rodent['risk_score'], 92)
        self.assertEqual(len(rodent['violations']), 1)
        self.assertTrue(dp.has_active_pest_or_sewage(rodent['violations'][0][2]))


if __name__ == '__main__':
    unittest.main()
