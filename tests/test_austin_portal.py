"""Austin / Travis County on the MyHealthDepartment portal ('aph', since
2026-12-24): the department's own reports, with every cited item in the
inspector's words, in place of the open dataset's score-only rows. A portal
row ships under the place's stored id, and the dataset's copy of a visit is
taken out of D1 when the portal's copy is written. Places are made up."""
import json
import os
import sqlite3
import sys
import tempfile
import unittest
from unittest import mock

sys.path.insert(0, os.path.join(os.path.dirname(__file__), '..'))
import dinescores_pipeline as dp  # noqa: E402
import jev_reader  # noqa: E402

CFG = dp.MHD_METRO_JURISDICTIONS['aph']


def _row(name, address, city='Austin', **kw):
    row = {'inspectionID': 'A1B2C3D4-0000-0000-0000-00000000000A', 'establishmentName': name,
           'addressLine1': address, 'city': city, 'state': 'TX', 'zip': '78704',
           'inspectionDate': '2026-11-10T00:00:00.000Z', 'purpose': 'Routine',
           'programName': 'Food', 'permitType': 'Food',
           'inspectionType': '2017 FDA Food Inspection', 'score': 91}
    row.update(kw)
    return row


STORED = {
    'samplegrillthe|3808|austin': ['Sample Grill, The', '3808 S Congress Ave', 'Austin'],
    'pfsampledonuts|2700|pflugerville': ['PF - Sample Donuts', '2700 W Pecan St', 'Pflugerville'],
}


class PlaceTests(unittest.TestCase):

    def setUp(self):
        p = mock.patch.object(dp, '_aph_places', return_value=STORED)
        p.start()
        self.addCleanup(p.stop)

    def place(self, name, address, city='Austin', **kw):
        row = _row(name, address, city, **kw)
        parsed = dp._parse_mhd_record(row, 'aph', CFG['display_name'], 'Austin', 'TX', '100', '')
        out = dp._aph_place(parsed, row)
        return out and (out['name'], out['address'], out['city'])

    def test_a_row_ships_as_the_open_dataset_reader_typed_the_place(self):
        # the old reader: the name as typed unless all capitals, the street title-cased
        self.assertEqual(self.place("Sample Joe's Taqueria #2", "1625 E 6TH ST"),
                         ("Sample Joe's Taqueria #2", '1625 E 6Th St', 'Austin'))
        self.assertEqual(self.place("SAMPLE JOE'S BBQ", "900 O'NEIL'S WAY"),
                         ("Sample Joe's Bbq", "900 O'Neil's Way", 'Austin'))
        old = dp.fetch_austin.__name__ and dp.make_restaurant_id(
            dp._dfw_hole_title("Sample Joe's Taqueria #2"), '1625 E 6Th St', 'Austin')
        got = self.place("Sample Joe's Taqueria #2", "1625 E 6TH ST")
        self.assertEqual(dp.make_restaurant_id(*got), old)

    def test_the_town_is_read_as_the_dataset_reader_read_it(self):
        self.assertEqual(self.place('Sample Cafe', '5 Main St', 'BEE CAVES')[2], 'Bee Cave')
        self.assertEqual(self.place('Sample Cafe', '5 Main St', 'DEL VALLE')[2], 'Del Valle')
        self.assertEqual(self.place('Sample Cafe', '5 Main St', '')[2], 'Austin')

    def test_a_row_typed_another_way_ships_under_the_stored_spelling(self):
        self.assertEqual(self.place('SAMPLE GRILL, THE', '3808 S. CONGRESS AVE.'),
                         ('Sample Grill, The', '3808 S Congress Ave', 'Austin'))
        self.assertEqual(self.place('PF - Sample Donuts', '2700 W Pecan St Ste 4', 'PFLUGERVILLE'),
                         ('PF - Sample Donuts', '2700 W Pecan St', 'Pflugerville'))

    def test_a_row_with_no_name_ships_nothing(self):
        self.assertIsNone(self.place('', '1 Main St'))


class LineTests(unittest.TestCase):

    def test_the_bracketed_tag_goes_and_the_rest_ships_whole(self):
        line = ('28: 7-201.11 Observed poisonous or toxic materials stored where contamination of food '
                'can occur. Observed sani bucket stored above food on shelf. '
                'Corrective Actions: [CORRECTIVE ACTION] Store chemicals below food. COS manager moved bucket.')
        out = dp._aph_line(line)
        self.assertNotIn('[CORRECTIVE ACTION]', out)
        self.assertIn('Observed sani bucket stored above food on shelf.', out)
        self.assertIn('Corrective Actions: Store chemicals below food. COS manager moved bucket.', out)
        self.assertEqual(dp._aph_line('8: 2-301.14 Observed x. Corrective Actions: [CORRECTVE ACTION] Wash hands.'),
                         '8: 2-301.14 Observed x. Corrective Actions: Wash hands.')

    def test_the_standard_sewage_sentences_read_as_waste_water(self):
        line = ('52: 5-402.13 Observed sewage that was not conveyed to the point of disposal and sewage '
                'system was not constructed, maintained and operated according to law - leak under three '
                'compartment sink. Corrective Actions: [CORRECTIVE ACTION] Repair affected plumbing fixture '
                'to dispose of sewage properly.')
        out = dp._aph_line(line)
        self.assertNotIn('sewage', out.lower())
        self.assertIn('leak under three compartment sink', out)
        self.assertFalse(dp.has_active_pest_or_sewage(dp.finding_text(out)))
        out = dp._aph_line('52: 5-402.11 Observed a direct connection between the sewage system and a drain '
                           'originating from equipment in which food is placed. Observed a faucet lacking a '
                           'backflow device.')
        self.assertNotIn('sewage', out.lower())
        self.assertIn('faucet lacking a backflow device', out)

    def test_the_sections_other_standard_sentence_and_the_short_form_read_as_waste_water(self):
        # 2026-12-25: Jev read both as sewage seen, eleven F's in Austin
        # (a leak under a three-compartment sink, a hand sink's drain pipe)
        out = dp._aph_line('52: 5-402.13 Observed sewage that was not disposed through an approved facility, '
                           'leak at 3-compartment sink plumbing Corrective Actions: [CORRECTIVE ACTION] Repair '
                           'affected plumbing fixture so that it drains properly.')
        self.assertEqual(out, '52: 5-402.13 Observed waste water that was not disposed through an approved '
                              'facility, leak at 3-compartment sink plumbing Corrective Actions: Repair affected '
                              'plumbing fixture so that it drains properly.')
        out = dp._aph_line('52: 5-402.13 Observed sewage that was not conveyed to the point of disposal; '
                           'observed pipe of hand sink half outside the drain. Corrective Actions: Repair '
                           'affected plumbing fixture so that it drains properly.')
        self.assertTrue(out.startswith('52: 5-402.13 Observed waste water that was not conveyed to the point '
                                       'of disposal; observed pipe of hand sink'))
        self.assertNotIn('sewage', out.lower())
        # the long form keeps the wording it has shipped with since 2026-12-24
        self.assertIn('as the law requires', dp._aph_line(
            '52: 5-402.13 Observed sewage that was not conveyed to the point of disposal and sewage system '
            'was not constructed, maintained, and operated according to law.'))
        # the inspector's own sewage after the standard sentence still reads
        kept = dp._aph_line('52: 5-402.13 Observed sewage that was not disposed through an approved facility. '
                            'Sewage backing up from the floor drain onto the kitchen floor. Corrective Actions: '
                            'Repair affected plumbing fixture so that it drains properly.')
        self.assertIn('Sewage backing up from the floor drain', kept)
        self.assertTrue(dp.has_active_pest_or_sewage(dp.finding_text(kept)))

    def test_the_sentence_with_a_slash_reads_as_dirty_water(self):
        # three places stood as F's on 2026-12-26 for a leak under a sink
        cases = (
            ('52: 5-402.13 Observed sewage/leaking dirty water that was not conveyed to the point of disposal and '
             'sewage system was not constructed, maintained and operated according to law: observed steady leak '
             'underneath sink near dish pit area leaking. Corrective Actions: Repair affected plumbing fixture so '
             'that it drains properly.',
             'Observed leaking dirty water that was not conveyed to the point of disposal as the law requires: '
             'observed steady leak underneath sink'),
            ('52: 5-402.13 Observed sewage / dirty water leaking from drainpipe. Corrective Actions: Repair '
             'affected plumbing fixture so that it drains properly.', 'Observed dirty water leaking from drainpipe.'),
            ('52: 5-402.13 Observed sewage/leaking dirty water that was not disposed through an approved '
             'facility-Dirty water leaking from drain pipe located underneath 3 compartment sink. Corrective '
             'Actions: Repair affected plumbing fixture so that it drains properly.',
             'Observed leaking dirty water that was not disposed through an approved facility-Dirty water leaking'),
            ('52: 5-402.13 Observed sewage or leaking dirty water that was not conveyed to the point of disposal: '
             'observed leaking water in and around area of drain pipe. Corrective Actions: Repair affected '
             'plumbing fixture to dispose of sewage or dirty water properly.',
             'Observed leaking dirty water that was not conveyed to the point of disposal: observed leaking water'),
        )
        for line, shipped in cases:
            out = dp._aph_line(line)
            self.assertIn(shipped, out)
            self.assertNotIn('sewage', out.lower(), out)
            self.assertFalse(dp.has_active_pest_or_sewage(dp.finding_text(out)), out)
        # what an inspector types into the sentence stays, the sentence's second half does not
        out = dp._aph_line('52: 5-402.13 Observed sewage from three bay sink that was not conveyed to the point of '
                           'disposal and sewage system was not constructed, maintained and operated to be in good '
                           'repair Corrective Actions: Repair affected plumbing fixture so that it drains properly.')
        self.assertIn('Observed sewage from three bay sink that was not conveyed to the point of disposal as the '
                      'law requires', out)
        # sewage seen, after the slash sentence, is still sewage
        out = dp._aph_line('52: 5-402.13 Observed sewage/leaking dirty water that was not conveyed to the point of '
                           'disposal: sewage backing up from the floor drain onto the kitchen floor.')
        self.assertTrue(dp.has_active_pest_or_sewage(dp.finding_text(out)))

    def test_what_an_inspector_wrote_about_sewage_or_pests_stays(self):
        sewage = dp._aph_line('52: 5-402.13 Observed sewage backing up from the floor drain in the kitchen. '
                              'Corrective Actions: [CORRECTIVE ACTION] Repair affected plumbing fixture to '
                              'dispose of sewage properly.')
        self.assertIn('Observed sewage backing up from the floor drain', sewage)
        self.assertTrue(dp.has_active_pest_or_sewage(dp.finding_text(sewage)))
        roaches = dp._aph_line('38: 6-501.111 Establishment failed to eliminate the presence of pests. '
                               '[observed live roaches under the prep sink] Corrective Actions: '
                               '[CORRECTIVE ACTION] Eliminate pests; remove evidence of pests.')
        self.assertIn('[observed live roaches under the prep sink]', roaches)
        self.assertTrue(dp.has_active_pest_or_sewage(dp.finding_text(roaches)))

    def test_the_standard_pest_sentences_alone_force_nothing(self):
        for line in (
                '38: 6-501.111 Establishment failed to eliminate the presence of pests. Corrective Actions: '
                '[CORRECTIVE ACTION] Eliminate pests; remove evidence of pests.',
                '38: 6-501.112 Establishment failed to remove dead or trapped birds, insects, rodents or other '
                'pests from the premises at a frequency that prevented the accumulation, decomposition, or the '
                'attraction of pests. Corrective Actions: [CORRECTIVE ACTION] Eliminate pests; remove evidence '
                'of pests.',
                '38: 6-202.15 Observed outer openings not protected against the entry of pests. Corrective '
                'Actions: [CORRECTIVE ACTION] Repair identified area that will potentially allow for the entry '
                'of insects or rodents.'):
            out = dp._aph_line(line)
            self.assertFalse(dp.has_active_pest_or_sewage(dp.finding_text(out)), out)
            self.assertFalse(jev_reader.names_vermin(dp.finding_text(out)), out)
        self.assertIn('dead or trapped pests from the premises', dp._aph_line(
            '38: 6-501.112 Establishment failed to remove dead or trapped birds, insects, rodents or other '
            'pests from the premises.'))

    def test_a_line_takes_the_food_code_tier_else_its_form_items(self):
        self.assertEqual(dp._aph_form_tier('28: 7-201.11 Observed toxic materials stored above food.'),
                         ('priority', 'stated'))
        # a Texas rule, not a Food Code section: the form item's usual tier
        self.assertEqual(dp._aph_form_tier('2: 228.31(a) Establishment failed to post the certificate.')[1], 'item')
        # the form's lettered permit item reads as item 1
        self.assertEqual(dp._aph_form_tier('1a: 8-301.11 Observed establishment operating without a valid permit.'),
                         dp._aph_form_tier('1: 8-301.11 Observed establishment operating without a valid permit.'))
        self.assertIsNotNone(dp._aph_form_tier('1a: 8-301.11 Observed x.')[0])
        self.assertEqual(dp._aph_form_score(['1a: 8-301.11 Observed x.', '1a: 8-301.11 Observed y.']),
                         dp._aph_form_score(['1: 8-301.11 Observed x.']))


class TableTests(unittest.TestCase):

    def test_the_committed_table_loads_and_its_keys_are_its_places(self):
        places = dp._aph_places(dp.APH_PLACES_PATH)
        self.assertGreaterEqual(len(places), dp.APH_PLACES_MIN)
        for key, (name, address, city) in list(places.items())[:200]:
            self.assertEqual(dp._kkm_key(name, address, city), key)

    def test_a_missing_or_short_table_stops_the_tenant(self):
        with self.assertRaises(OSError):
            dp._aph_places(os.path.join(tempfile.gettempdir(), 'no-such-austin-table.json'))
        with tempfile.NamedTemporaryFile('w', suffix='.json', delete=False) as f:
            json.dump({'places': STORED}, f)
        try:
            with self.assertRaises(RuntimeError):
                dp._aph_places(f.name)
        finally:
            os.unlink(f.name)


class ConfigTests(unittest.TestCase):

    def keep(self):
        return dict(programs={'food'}, inspection_types={'2017 fda food inspection'},
                    purpose_allow={'routine', 'follow-up'}, exclude=dp._mhd_exclude_patterns(CFG))

    def test_only_the_food_inspection_form_ships(self):
        self.assertEqual(dp._mhd_metro_keys(['austinportal']), ['aph'])
        self.assertEqual(CFG['score_scale'], '100')
        self.assertEqual(CFG['metro'], '')
        self.assertIs(dp.MHD_PLACE_REWRITERS[CFG['place_rewrite']], dp._aph_place)
        self.assertIs(dp.MHD_LINE_REWRITERS[CFG['line_rewrite']], dp._aph_line)
        self.assertIs(dp.MHD_TIER_READERS[CFG['tiers']], dp._aph_form_tier)
        self.assertEqual(dp._mhd_row_rejection(_row('A', '1 B St'), **self.keep()), '')
        self.assertEqual(dp._mhd_row_rejection(_row('A', '1 B St', purpose='Follow-Up'), **self.keep()), '')
        self.assertEqual(dp._mhd_row_rejection(
            _row('A', '1 B St', inspectionType='Mobile Vendor Permit', permitType='Mobile Food'), **self.keep()), 'type')
        self.assertEqual(dp._mhd_row_rejection(_row('A', '1 B St', inspectionType='Preopening'), **self.keep()), 'type')
        self.assertEqual(dp._mhd_row_rejection(
            _row('A Pool', '1 B St', programName='Pools, Spas, Water Features', inspectionType='Pool/Spa'),
            **self.keep()), 'program')

    def test_the_score_is_the_departments_and_never_recomputed(self):
        self.assertEqual(jev_reader.tier_policy('Austin-Travis County Health Dept'), 'fixed')

    def test_the_weekly_list_reads_the_portal_not_the_dataset(self):
        with open(os.path.join(os.path.dirname(__file__), '..', '.github', 'workflows', 'refresh-data.yml')) as f:
            text = f.read()
        sunday = next(line for line in text.splitlines() if line.strip().startswith('SUNDAY="'))
        slugs = sunday.split('"')[1].split()
        self.assertIn('austinportal', slugs)
        self.assertNotIn('austin', slugs)

    def test_the_fetch_ships_the_stored_place_and_marks_the_copy_to_replace(self):
        rows = [_row('SAMPLE GRILL, THE', '3808 S. CONGRESS AVE.'),
                _row('COA - Sample Tacos', '100 Lot St', inspectionType='Mobile Vendor Permit',
                     permitType='Mobile Food', inspectionID='A1B2C3D4-0000-0000-0000-00000000000B')]
        with mock.patch.object(dp, '_aph_places', return_value=STORED), \
                mock.patch.object(dp, '_mhd_fetch_window', return_value=rows), \
                mock.patch.object(dp.time, 'sleep'), \
                mock.patch.object(dp, 'SKIP_KNOWN_INSPECTIONS', False):
            out = dp._fetch_mhd_jurisdiction_api(object(), 'aph', CFG, since_date='2026-11-10',
                                                 until_date='2026-11-10', fetch_violations=False)
        self.assertEqual([(r['name'], r['address'], r['city']) for r in out],
                         [('Sample Grill, The', '3808 S Congress Ave', 'Austin')])
        self.assertEqual(out[0]['source'], 'Austin-Travis County Health Dept')
        self.assertEqual(out[0]['supersedes_source_id'], 'atx_')
        self.assertEqual((out[0]['risk_score'], out[0]['original_score']), (91, 91))

    def test_a_history_chunk_reads_known_days_again(self):
        row = _row('SAMPLE GRILL, THE', '3808 S. CONGRESS AVE.')
        rid = dp.make_restaurant_id('Sample Grill, The', '3808 S Congress Ave', 'Austin')

        def fetch(backfill):
            with mock.patch.object(dp, '_aph_places', return_value=STORED), \
                    mock.patch.object(dp, '_mhd_fetch_window', return_value=[row]), \
                    mock.patch.object(dp.time, 'sleep'), \
                    mock.patch.object(dp, 'SKIP_KNOWN_INSPECTIONS', {(rid, '2026-11-10')}), \
                    mock.patch.object(dp, '_backfill_until', return_value=backfill):
                return dp._fetch_mhd_jurisdiction_api(object(), 'aph', CFG, since_date='2026-11-10',
                                                      until_date='2026-11-10', fetch_violations=False)
        self.assertEqual(len(fetch(None)), 0)            # a weekly run skips a stored day
        self.assertEqual(len(fetch('2026-11-10')), 1)    # a history chunk replaces its score-only copy


COMMENTS = [
    'CFM: Jane Placeholder, EXP: 9/22/26',
    'Observed the establishment operating with an expired food manager certificate. Please make sure to obtain '
    'a valid certificate within 10 business days (by Dec. 15, 2026). Also, observed the reach in cooler at 56F. '
    'The establishment has until 12/15/26 to pay the reinspection fees. Payment can be made in person at 1520 '
    'Sample Ln. For questions, contact (512) 555-0100.',
    '**A REINSPECTION FEE IS REQUIRED TO BE PAID BY THE OPERATOR**. Two reinspection items were observed.',
    'Reinspection Items:',
    'Submit proof of a valid CFM certificate to [email] or text (737) 555-0199.',
    'At the time of the inspection, the inspector met with the CFM, Dan, and walked the kitchen.',
    'Thank you.',
]


class NotesTests(unittest.TestCase):
    """The page's "Additional Comments" ship as the inspector's notes."""

    def notes(self, paragraphs):
        return [n[2] for n in dp._aph_notes(paragraphs)]

    def test_names_contacts_and_fee_sentences_never_ship(self):
        out = dp._aph_notes(COMMENTS)
        self.assertTrue(all(n[0] == dp.NOTE_CATEGORY and n[1] == dp.NOTE_TIER for n in out))
        text = ' | '.join(n[2] for n in out)
        for gone in ('Placeholder', 'Dan', '555', '[email]', 'fee', 'FEE', 'Payment', 'Sample Ln', 'Thank',
                     'Reinspection Items'):
            self.assertNotIn(gone, text, gone)
        self.assertIn('Observed the establishment operating with an expired food manager certificate.', text)
        self.assertIn('Also, observed the reach in cooler at 56F.', text)
        self.assertIn('Two reinspection items were observed.', text)

    def test_a_date_like_dec_15_does_not_break_a_sentence(self):
        (note,) = self.notes([COMMENTS[1]])
        self.assertIn('within 10 business days (by Dec. 15, 2026).', note)
        self.assertNotIn(' 15, 2026). The', note.replace('(by Dec. 15, 2026).', ''))

    def test_what_the_place_is_told_to_do_sits_after_the_advice_label(self):
        (note,) = self.notes([COMMENTS[1]])
        head, _, tail = note.partition(' Corrective action: ')
        self.assertEqual(head, 'Observed the establishment operating with an expired food manager certificate.')
        self.assertTrue(tail.startswith('Please make sure to obtain a valid certificate'))
        # what was seen after the instruction is still read as a finding
        self.assertIn('observed the reach in cooler at 56F', dp.finding_text(note))
        self.assertNotIn('Please make sure', dp.finding_text(note))

    def test_an_instruction_that_names_pests_forces_nothing_and_a_sighting_does(self):
        (task,) = dp._aph_notes(['- Eliminate presence of pests (German roaches) - increase pest control visits, '
                                 'remove all evidence of pests.'])
        self.assertTrue(task[2].startswith('Corrective action: Eliminate presence of pests'))
        self.assertIsNone(dp._text_cap(dp.build_violation_text([tuple(task)])))
        (seen,) = dp._aph_notes(['Observed live roaches under the prep sink and on the wall by the fryer.'])
        self.assertEqual(dp._text_cap(dp.build_violation_text([tuple(seen)])), 'F')

    def test_the_departments_own_abbreviations_are_not_names(self):
        self.assertEqual(self.notes(['No CFM observed at the time of inspection. Not SIPPO compliant at time of '
                                     'inspection. An unused TPHC container seal was observed on the prep table.']),
                         ['No CFM observed at the time of inspection. Not SIPPO compliant at time of inspection. '
                          'An unused TPHC container seal was observed on the prep table.'])

    def test_the_city_and_the_county_by_name_are_not_people(self):
        for kept in ('Observed no variance on file and advised CFM to establish one with the City Of Austin.',
                     'Must have 2 restrooms available when there are 20 or more seats, per Austin city code 10-3-122.',
                     'Per Travis County requirements, post the permit.',
                     'City of Pflugerville building permit observed.',
                     'Lastly, the inspector conducted a walkthrough of the store.'):
            self.assertEqual(self.notes([kept]), [kept], kept)
        # a bare 'Austin' can be a first name, and a name after the phrase still drops the sentence
        for gone in ('Spoke with Austin about cooling.', 'CFM: Jane Austin Placeholder, EXP: 9/22/26',
                     'City of Austin Placeholder said so.'):
            self.assertEqual(self.notes([gone]), [], gone)

    def test_a_suspended_permit_is_said(self):
        (note,) = self.notes(['***Permit suspended for 3rd failure (score below 70) within 36 months. Cease all '
                              'operations, no further operations permitted until approval is received from '
                              'Environmental Health Services Division. Do not remove closure sign, do not cover '
                              'closure sign or legal charges may be filed.'])
        self.assertEqual(note, 'Permit suspended for 3rd failure (score below 70) within 36 months. Cease all '
                               'operations, no further operations permitted until approval is received from '
                               'Environmental Health Services Division.')

    def test_a_permit_suspended_in_the_comments_is_a_closure(self):
        closed = dp._aph_closed
        self.assertTrue(closed(['***Permit suspended for 3rd failure (score below 70) within 36 months. Cease all '
                                'operations, no further operations permitted until approval is received.']))
        self.assertTrue(closed(["Food establishment's permit is suspended until compliance meeting is scheduled."]))
        self.assertTrue(closed(['No hot water in the building.', 'Establishment must remain closed until hot water '
                                                                 'is restored and the inspector has verified it.']))
        self.assertTrue(closed(['Establishment is closed due to sewage backing up in the kitchen.']))
        self.assertTrue(closed(['PIC placed establishment under self-closure due to multiple imminent health and '
                                'safety issues. Establishment must remain closed until approved to re-open.']))
        self.assertTrue(closed(['No hot water. Establishment must cease operations until hot water is restored.']))
        self.assertTrue(closed(['Establishment must close immediately.']))
        self.assertTrue(closed(['Establishment was closed by the inspector due to no water.']))
        # an order that stops one thing, or the hour of the visit, is not a closure: the five comments that
        # stood as closures on 2026-12-26 at places the department scored 75 to 93
        for paragraphs in (['Walk-in cooler not maintaining temperature. Ambient temperature of the cooler was 56F. '
                            'Establishment must cease using the walk-in cooler until it has been repaired and '
                            'verified by a health officer.'],
                           ['Establishment must cease reduced oxygen packaging of Swordfish.'],
                           ['Establishment must cease using unpasteurized eggs for "eggs to order" (not fully '
                            'cooked to FDA requirements - over easy, sunny side up).'],
                           ['Observed no hand sink in food preparation area. Establishment must cease food '
                            'preparation due to no kitchen facilities.'],
                           ['Establishment was closed for service but prepping during time of inspection.'],
                           ['Establishment was closed to the public at time of inspection.'],
                           ['Establishment must close gaps under the rear door.'],
                           ['Establishment is closed for the day on Mondays.']):
            self.assertFalse(closed(paragraphs), paragraphs)
        # a warning, a condition, a lifted suspension, one cooler, a season or building work is not a closure
        for paragraphs in (['Failure to correct may result in permit suspension.'],
                           ['Permit will be suspended if a third failing score occurs within 36 months.'],
                           ['If hot water is not restored the establishment must close.'],
                           ['Permit suspension was lifted. Establishment may reopen.'],
                           ['Reach-in cooler may not be used until reinspection is completed.'],
                           ['Bar area closed for the season.'],
                           ['The establishment was closed for remodel; construction work ongoing. Establishment '
                            'must remain closed until final inspection.'],
                           []):
            self.assertFalse(closed(paragraphs), paragraphs)

    def fetch(self, rows, pages):
        def detail(session, path, inspection_id, retry_count=0):
            lines, comments = pages[inspection_id]
            texts = dp._MHDObservations(lines)
            texts.comments = list(comments)
            return texts
        with mock.patch.object(dp, '_aph_places', return_value=STORED), \
                mock.patch.object(dp, '_mhd_fetch_window', return_value=rows), \
                mock.patch.object(dp, '_mhd_fetch_inspection_detail', side_effect=detail), \
                mock.patch.object(dp, '_mhd_session', return_value=object()), \
                mock.patch.object(dp.time, 'sleep'), \
                mock.patch.object(dp, 'SKIP_KNOWN_INSPECTIONS', False):
            return dp._fetch_mhd_jurisdiction_api(object(), 'aph', CFG, since_date='2026-11-10',
                                                  until_date='2026-11-10', fetch_violations=True)

    def test_the_notes_join_a_visits_lines_and_are_not_counted_as_cited_items(self):
        self.assertIs(dp.MHD_NOTE_READERS[CFG['notes']], dp._aph_notes)
        a, b = 'A1B2C3D4-0000-0000-0000-00000000000A', 'A1B2C3D4-0000-0000-0000-00000000000C'
        rows = [_row('SAMPLE GRILL, THE', '3808 S. CONGRESS AVE.', inspectionID=a, score=96),
                _row('PF - Sample Donuts', '2700 W Pecan St', 'Pflugerville', inspectionID=b, score=None)]
        cited = ('22: 3-501.16(A)(2) Observed improper cold hold of TCS foods, < 4 hours. Observed milk at 45 F. '
                 'Corrective Actions: [CORRECTIVE ACTION] Immediately chill to 41°F or less.')
        out = self.fetch(rows, {a: ([cited], COMMENTS[:2]), b: ([], ['Observed cut tomatoes on the prep table.'])})
        # the visit the department did not score cites nothing: a note does not make it a graded visit
        self.assertEqual([r['name'] for r in out], ['Sample Grill, The'])
        (rec,) = out
        self.assertEqual((rec['risk_score'], rec['original_score'], rec['total_violations']), (96, 96, 1))
        self.assertNotIn('_mhd_notes', rec)
        self.assertEqual([v[0] == dp.NOTE_CATEGORY for v in rec['violations']], [False, True])
        self.assertIn('< 4 hours. Observed milk at 45 F.', rec['violations'][0][2])
        self.assertTrue(rec['violations'][1][2].startswith('Observed the establishment operating with an expired'))
        self.assertNotIn('Placeholder', json.dumps(rec))

    def test_a_visit_that_suspends_the_permit_is_capped_at_an_f(self):
        self.assertIs(dp.MHD_COMMENT_CLOSURES[CFG['comment_closure']], dp._aph_closed)
        a, b = 'A1B2C3D4-0000-0000-0000-00000000000A', 'A1B2C3D4-0000-0000-0000-00000000000C'
        rows = [_row('SAMPLE GRILL, THE', '3808 S. CONGRESS AVE.', inspectionID=a, score=84),
                _row('PF - Sample Donuts', '2700 W Pecan St', 'Pflugerville', inspectionID=b, score=84)]
        line = '31: 5-103.11 Observed no hot water at any sink. Corrective Actions: Provide hot water.'
        out = self.fetch(rows, {
            a: ([line], ['Permit suspended for lack of hot water. Cease all operations until approval is received '
                         'from the inspector.']),
            b: ([line], ['Failure to restore hot water may result in permit suspension.'])})
        by = {r['name']: r for r in out}
        closed, warned = by['Sample Grill, The'], by['PF - Sample Donuts']
        self.assertEqual((closed['risk_score'], closed['original_score'], closed['results']), (65, 84, 'Closed'))
        self.assertEqual(warned['risk_score'], 84)
        self.assertNotEqual(warned.get('results'), 'Closed')
        self.assertFalse(any(k.startswith('_mhd_comment') or k == '_mhd_notes' for r in out for k in r))
        self.assertIn('Permit suspended for lack of hot water.', closed['violations'][-1][2])


def _insp(day, score, source_id, lines=(), **extra):
    rec = {'name': 'Sample Grill, The', 'address': '3808 S Congress Ave', 'city': 'Austin', 'state': 'TX',
           'zip': '78704', 'latitude': 30.23, 'longitude': -97.76, 'inspection_date': day,
           'original_score': score, 'risk_score': score,
           'violations': [('food_handling', 'core', t) for t in lines],
           'inspection_type': 'Routine Inspection', 'results': '',
           'source': 'Austin Open Data', 'source_url': '', 'metro': '', 'source_id': source_id}
    rec.update(extra)
    return rec


class SupersedeTests(unittest.TestCase):
    """The dataset's copy of a visit leaves D1 when the portal's is written."""

    def setUp(self):
        self.db = sqlite3.connect(':memory:')
        self.addCleanup(self.db.close)
        self.rid = dp.make_restaurant_id('Sample Grill, The', '3808 S Congress Ave', 'Austin')

    def run_sql(self, records):
        fd, path = tempfile.mkstemp(suffix='.sql')
        os.close(fd)
        self.addCleanup(os.remove, path)
        dp.write_d1_sql(records, path)
        with open(path) as f:
            sql = f.read()
        self.db.executescript(sql)
        return sql

    def rows(self):
        return self.db.execute('SELECT inspection_date, source_id, risk_score FROM inspections '
                               'WHERE restaurant_id = ? ORDER BY inspection_date, source_id', (self.rid,)).fetchall()

    def portal(self, day, score, guid, **extra):
        return _insp(day, score, guid, lines=('16: 4-601.11(A) Observed ice machine with mold-like substance.',),
                     inspection_type='2017 FDA Food Inspection', source='Austin-Travis County Health Dept',
                     source_url=f'https://inspections.myhealthdepartment.com/aph/inspection/?inspectionID={guid}',
                     supersedes_source_id='atx_', **extra)

    def test_the_same_days_dataset_row_is_replaced_and_other_days_stay(self):
        self.run_sql([_insp('2026-02-03', 99, 'atx_10708625_2026-02-03'),
                      _insp('2026-08-19', 88, 'atx_10708625_2026-08-19')])
        self.assertEqual(len(self.rows()), 2)
        sql = self.run_sql([self.portal('2026-08-19', 88, 'GUID-1')])
        self.assertIn("LIKE 'atx\\_%' ESCAPE", sql)
        self.assertEqual(self.rows(), [('2026-02-03', 'atx_10708625_2026-02-03', 99), ('2026-08-19', 'GUID-1', 88)])
        count, source, summaries = self.db.execute(
            'SELECT inspection_count, source, summaries FROM restaurants WHERE id = ?', (self.rid,)).fetchone()
        self.assertEqual(count, 2)                        # the visit is stored once
        self.assertEqual(source, 'Austin-Travis County Health Dept')
        # loading the file again changes nothing
        self.run_sql([self.portal('2026-08-19', 88, 'GUID-1')])
        self.assertEqual(len(self.rows()), 2)

    def test_the_grade_does_not_move_when_a_copy_is_replaced(self):
        self.run_sql([_insp('2026-02-03', 99, 'atx_1_2026-02-03'), _insp('2026-08-19', 88, 'atx_1_2026-08-19')])
        before = self.db.execute('SELECT weighted_score, vetted_grade FROM restaurants WHERE id = ?',
                                 (self.rid,)).fetchone()
        self.run_sql([self.portal('2026-08-19', 88, 'GUID-1'), self.portal('2026-02-03', 99, 'GUID-0')])
        after = self.db.execute('SELECT weighted_score, vetted_grade FROM restaurants WHERE id = ?',
                                (self.rid,)).fetchone()
        self.assertEqual(before, after)
        self.assertEqual([r[1] for r in self.rows()], ['GUID-0', 'GUID-1'])

    def test_another_sources_rows_and_other_places_are_never_touched(self):
        other = _insp('2026-08-19', 90, 'atx_2_2026-08-19', name='Sample Other Cafe', address='5 Main St')
        other_id = dp.make_restaurant_id('Sample Other Cafe', '5 Main St', 'Austin')
        self.run_sql([_insp('2026-08-19', 88, 'somefeed_1_2026-08-19'), other])
        self.run_sql([self.portal('2026-08-19', 88, 'GUID-1')])
        self.assertEqual([r[1] for r in self.rows()], ['GUID-1', 'somefeed_1_2026-08-19'])
        self.assertEqual(self.db.execute('SELECT COUNT(*) FROM inspections WHERE restaurant_id = ?',
                                         (other_id,)).fetchone()[0], 1)

    def test_a_record_that_supersedes_nothing_writes_no_delete(self):
        sql = self.run_sql([_insp('2026-08-19', 88, 'atx_1_2026-08-19')])
        self.assertNotIn('DELETE FROM inspections WHERE id IN', sql)
        self.assertEqual(dp._d1_supersede_sql([('', '2026-08-19', 'atx_'), ('r1', 'not a day', 'atx_')]), [])


if __name__ == '__main__':
    unittest.main()
