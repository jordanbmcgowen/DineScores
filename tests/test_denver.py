"""Denver CO (the Department of Public Health & Environment's facility
records on the city's Accela Citizen Access site, one report PDF per
inspection). The fixtures are the PDF reader's rows of six reports captured
2026-12-12 (tests/fixtures/denver, gzipped JSON, the shape _dnv_report takes
as `pages`), with every facility's name, address, facility id and inspection
number replaced by made-up ones, the signature rows blanked and the people
named in the inspectors' words renamed 'Sample'. Every name in this file is
made up."""
import collections
import copy
import gzip
import json
import os
import re
import sys
import unittest
from unittest import mock

sys.path.insert(0, os.path.join(os.path.dirname(__file__), '..'))

import dinescores_pipeline as dp  # noqa: E402
import jev_reader  # noqa: E402

FIX = os.path.join(os.path.dirname(__file__), 'fixtures', 'denver')
PLACE = {'name': 'Sample Kitchen', 'address': '100 Main St', 'city': 'Denver', 'zip': '80202', 'kind': ''}


def _pages(label):
    with gzip.open(os.path.join(FIX, f'report_{label}.json.gz'), 'rt', encoding='utf-8') as f:
        return json.load(f)


def _report(label):
    rep, why = dp._dnv_report(pages=_pages(label))
    assert why == '', why
    return rep


def _texts(rec):
    return [line[2] for line in rec['violations']]


class DenverReportTest(unittest.TestCase):

    def test_clean_routine_report(self):
        rep = _report('clean')
        self.assertEqual((rep['type'], rep['kind'], rep['number'], rep['status'], rep['date']),
                         ('Routine - Food/Cannabis', 'routine', '9000001', 'Reinspection Not Required',
                          '2026-04-08'))
        self.assertEqual((rep['facility_id'], rep['name'], rep['address']),
                         ('2026-DDPHEFAC-0000001', 'Food - SAMPLE KITCHEN ONE (100 MAIN ST)',
                          '100 MAIN ST, DENVER, CO 80202'))
        # every sub-item of the form carries a mark, none a violation
        self.assertEqual(set(rep['grid']), set(dp.DNV_GRID_ITEMS))
        self.assertEqual(collections.Counter(rep['grid'].values()), {'C': 32, 'NA': 3, 'NO': 27})
        self.assertEqual((rep['violations'], rep['unknown'], dp._dnv_unread(rep)), ([], 0, ''))
        self.assertFalse(any(rep['flags'].values()))

    def test_both_layouts_read_the_same_grid(self):
        # the grid moved in January 2026: 'mixed' is a 2025 report
        for label in ('mixed', 'violations', 'closure', 'reopening', 'ordinance'):
            rep = _report(label)
            self.assertEqual(set(rep['grid']), set(dp.DNV_GRID_ITEMS), label)
            self.assertEqual(dp._dnv_unread(rep), '', label)

    def test_violations_are_the_sub_items_the_grid_marks(self):
        rep = _report('violations')
        cited = sorted(k for k, mark in rep['grid'].items() if mark in ('V', 'VC'))
        self.assertEqual(cited, [(5, 'c'), (6, 'b'), (7, 'a'), (8, 'a'), (8, 'c'), (9, 'b'), (11, 'c'), (14, 'c')])
        self.assertEqual(sorted((v['section'], v['letter']) for v in rep['violations']), cited)
        self.assertEqual(sorted(k for k, mark in rep['grid'].items() if mark == 'VC'),
                         [(6, 'b'), (8, 'a'), (8, 'c')])
        # the starred citation is the foodborne illness risk factor
        stars = {(v['section'], v['letter']): [c['star'] for c in v['cites']] for v in rep['violations']}
        self.assertEqual(stars[(6, 'b')], [True])
        self.assertEqual(stars[(7, 'a')], [False])

    def test_a_listed_violation_the_grid_does_not_mark_leaves_the_report_unread(self):
        rep = _report('mixed')
        rep['violations'].pop()
        self.assertEqual(dp._dnv_unread(rep), "the violations listed are not the grid's")
        rep = _report('mixed')
        rep['unknown'] = 1
        self.assertEqual(dp._dnv_unread(rep), 'a section the reader does not know')

    def test_a_missing_page_is_not_read(self):
        pages = _pages('violations')
        self.assertEqual(dp._dnv_report(pages=pages[:-1]), (None, 'pages missing'))
        self.assertEqual(dp._dnv_report(pages=pages[:1] + pages[2:]), (None, 'pages missing'))
        self.assertEqual(dp._dnv_report(pages=_pages('clean')[:1] + pages[1:])[0], None)

    def test_a_grid_that_lost_its_marks_is_not_filled_in(self):
        pages = _pages('clean')
        pages[0] = [[run for run in row if run[3].strip() not in dp.DNV_MARKS or run[1] < 300] for row in pages[0]]
        pages[0] = [row for row in pages[0] if row]
        rep, why = dp._dnv_report(pages=pages)
        self.assertEqual(why, '')
        self.assertEqual(dp._dnv_unread(rep), 'grid not filled in')

    def test_not_a_pdf(self):
        rep, why = dp._dnv_report(b'<html>Just a moment...</html>')
        self.assertIsNone(rep)
        self.assertTrue(why)

    def test_section_labels(self):
        self.assertEqual(dp._dnv_section_of('07A. Pest Control. Evidence of insects or rodents')[0], 'violation')
        self.assertEqual(dp._dnv_section_of('Closure for Imminent Health Hazard Notes:'),
                         ('notes', 'Closure for Imminent Health Hazard'))
        # the heading two live reports were left unread for
        self.assertEqual(dp._dnv_section_of('Name of Commissary: '), ('skip', None))
        self.assertEqual(dp._dnv_section_of('Complaint Record ID:'), ('skip', None))
        self.assertEqual(dp._dnv_section_of('Inspected By:'), ('signature', None))
        self.assertEqual(dp._dnv_section_of('23-6: It shall be unlawful')[0], 'ordinance')
        self.assertEqual(dp._dnv_section_of('Brand New Section:'), ('unknown', None))

    def test_an_ordinance_heading_is_a_note_not_a_violation(self):
        rep = _report('ordinance')
        self.assertEqual([(v['section'], v['letter']) for v in rep['violations']], [(3, 'd'), (6, 'c')])
        self.assertIn('', [label for label, _paras in rep['notes']])
        self.assertTrue(rep['flags']['time orders issued'])

    def test_a_manager_row_ends_the_address(self):
        pages = _pages('clean')
        for rows in pages:
            at = next(i for i, row in enumerate(rows) if any(t.startswith('Address') for (_y, _x, _b, t) in row))
            y = rows[at][0][0] - 6.0
            rows.insert(at + 1, [[y, 18.0, 0, 'Manager:'], [y, 90.0, 0, 'PAT SAMPLETON']])
        rep, why = dp._dnv_report(pages=pages)
        self.assertEqual(why, '')
        self.assertEqual(rep['address'], '100 MAIN ST, DENVER, CO 80202')
        self.assertNotIn('SAMPLETON', repr(rep))

    def test_the_signature_rows_are_never_kept(self):
        for label in ('clean', 'violations', 'closure'):
            rep = _report(label)
            text = repr(rep)
            self.assertNotIn('XXXX', text, label)
            self.assertNotIn('Received By', text, label)


class DenverReaderSwitchTest(unittest.TestCase):

    def test_array_strings_reads_a_bracket_inside_a_tj_string(self):
        content = b'BT /F1 9 Tf 1 0 0 1 72 700 Tm [(until hot wa]ter) -20 ( is restored)] TJ ET\n'
        objs = [b'<< /Type /Catalog /Pages 2 0 R >>',
                b'<< /Type /Pages /Kids [4 0 R] /Count 1 >>',
                b'<< /Type /Font /Subtype /Type1 /BaseFont /Helvetica >>',
                b'<< /Type /Page /Parent 2 0 R /Resources << /Font << /F1 3 0 R >> >> /Contents 5 0 R >>',
                b'<< /Length %d >>\nstream\n' % len(content) + content + b'\nendstream']
        pdf = b'%PDF-1.4\n' + b''.join(b'%d 0 obj\n' % (i + 1) + body + b'\nendobj\n'
                                        for i, body in enumerate(objs)) + b'trailer << /Root 1 0 R >>\n%%EOF\n'

        def text(**kw):
            return ''.join(t for page in dp._oc_pdf_text_rows(pdf, **kw) for row in page for (_y, _x, _b, t) in row)
        self.assertEqual(text(array_strings=True), 'until hot wa]ter is restored')
        # the default reader is unchanged for every other PDF source
        self.assertNotIn('restored', text())


class DenverLinesTest(unittest.TestCase):

    def test_tiers_and_score(self):
        rep = _report('mixed')
        lines, pv, pfv, cv = dp._dnv_lines(rep)
        # 3c starred (priority), 4c a critical sub-item with no star (priority
        # foundation), 12b and 13a in sections 9-15 (core)
        self.assertEqual([(line[1], line[2][:3]) for line in lines],
                         [('priority', '3c:'), ('priority_foundation', '4c:'), ('core', '12b'), ('core', '13a')])
        self.assertEqual((pv, pfv, cv), (1, 1, 2))
        rec = dp._dnv_record(rep, PLACE, 'capID1=A')
        self.assertEqual((rec['risk_score'], rec['priority_violations'], rec['priority_foundation_violations'],
                          rec['core_violations'], rec['total_violations']), (91, 1, 1, 2, 4))
        # 'Reinspection Required' is the department's word and caps nothing
        self.assertEqual((rec['results'], rec['inspection_type']), ('Reinspection Required', 'Routine'))
        self.assertEqual((rec['source_id'], rec['inspection_date'], rec['original_score']),
                         ('denver_9000006', '2025-06-25', None))
        self.assertEqual((rec['source'], rec['state'], rec['metro']), (dp.DNV_SOURCE, 'CO', ''))
        self.assertTrue(rec['source_url'].endswith('/DENVER/Cap/CapDetail.aspx?capID1=A'))

    def test_a_corrected_sub_item_says_so(self):
        rep = _report('mixed')
        lines = {line[2].split(':')[0]: line[2] for line in dp._dnv_lines(rep)[0]}
        self.assertEqual(rep['grid'][(4, 'c')], 'VC')
        self.assertIn('correct', lines['4c'].lower())
        self.assertNotIn('Corrected during inspection', lines['12b'])

    def test_a_cited_sub_item_with_no_citation_takes_the_forms_tier_and_title(self):
        lines, pv, pfv, cv = dp._dnv_lines(_report('ordinance'))
        self.assertEqual(lines[0][1:], ['priority', '3d: Food Temperature Control. Reach required cooking '
                                                    'temperature. Corrected during inspection.'])
        self.assertEqual((pv, pfv, cv), (1, 1, 0))

    def test_each_sub_item_counts_once_at_its_most_severe_citation(self):
        rep = _report('mixed')
        v = next(v for v in rep['violations'] if (v['section'], v['letter']) == (4, 'c'))
        v['cites'].append({'star': True, 'code': '4-408', 'title': '', 'statement': 'Sanitizer not in place.',
                           'words': ['No sanitizer bucket at the bar.']})
        lines, pv, pfv, cv = dp._dnv_lines(rep)
        self.assertEqual((len(lines), pv, pfv, cv), (5, 2, 0, 2))

    def test_droppings_in_the_inspectors_words_reach_the_text_rule(self):
        lines = dp._dnv_lines(_report('violations'))[0]
        pest = next(line[2] for line in lines if line[2].startswith('7a:'))
        self.assertIn('rodent droppings were observed', pest)
        self.assertTrue(dp.has_active_pest_or_sewage(pest))

    def test_a_citation_with_no_words_never_names_pests_or_sewage(self):
        self.assertEqual(dp._dnv_fallback((7, 'a'), '8-102', 'Evidence of insects or rodents was observed.',
                                          'Pest Control. Evidence of insects or rodents'),
                         dp.MHD_PEST_ITEM_TITLE)
        self.assertEqual(dp._dnv_fallback((5, 'd'), '5-403', 'Sewage was not properly disposed.',
                                          'Water, sewage, Plumbing Systems. Sewage'), 'Wastewater properly disposed')
        # a standard sentence that names pests gives way to the title, then the code
        self.assertEqual(dp._dnv_fallback((14, 'c'), '6-501', 'Doors shall be kept closed to keep out rodents '
                                                              'and insects.', 'Physical Facilities. Floors, walls, '
                                                                              'ceilings in disrepair'),
                         'Physical Facilities. Floors, walls, ceilings in disrepair')
        self.assertEqual(dp._dnv_fallback((14, 'c'), '6-501', 'Rodent droppings were observed.',
                                          'Pests: rodent droppings observed'), 'Food Code 6-501')
        self.assertEqual(dp._dnv_fallback((12, 'b'), '4-409', 'Nonfood contact surfaces are not clean.', 'x'),
                         'Nonfood contact surfaces are not clean.')
        for key in list(dp.DNV_PEST_ITEMS) + [dp.DNV_SEWAGE_ITEM]:
            self.assertFalse(dp.has_active_pest_or_sewage(dp._dnv_fallback(key, '1-1', 'Rodents.', 'Sewage')))


class DenverNotesTest(unittest.TestCase):

    def test_comments_and_enforcement_notes_ship_as_notes(self):
        rec = dp._dnv_record(_report('closure'), PLACE, 'q', 'health')
        notes = [line for line in rec['violations'] if line[0] == dp.NOTE_CATEGORY]
        self.assertEqual(len(rec['violations']) - len(notes), 1)
        self.assertTrue(any(n[2].startswith('Closure for Imminent Health Hazard: FACILITY IS ORDERED TO CEASE '
                                            'ALL FOOD HANDLING') for n in notes))
        self.assertTrue(any(n[2].startswith('Operating with an Imminent Health Hazard: ') for n in notes))
        # notes are not findings: the counts are the cited lines'
        self.assertEqual(rec['total_violations'], 1)

    def test_staff_names_and_report_handling_sentences_never_ship(self):
        rep = _report('violations')
        # the fixture's comments name two (made-up) co-authors and an investigator
        self.assertIn('J. Sample', ' '.join(rep['comments']))
        self.assertIn('Investigator Sample went', repr(rep))
        shipped = ' '.join(_texts(dp._dnv_record(rep, PLACE, 'q', 'health')))
        self.assertNotIn('J. Sample', shipped)
        self.assertNotIn('K. Sample', shipped)
        self.assertNotIn('co-authored', shipped)
        self.assertNotIn('Investigator Sample', shipped)
        self.assertIn('When Investigator went to wash her hands', shipped)
        # the recycling ordinance's notes are not about the kitchen
        self.assertNotIn('ecycl', shipped)

    def test_note_sentences(self):
        self.assertEqual(dp._dnv_note_text('Report emailed to pat@example.com. Walk-in cooler measured 38F.'),
                         'Walk-in cooler measured 38F.')
        self.assertEqual(dp._dnv_note_text('Joint inspection with K. Sample and J. Sample. Discussed date '
                                           'marking with the operator.'), 'Discussed date marking with the operator.')
        # a licence application pasted into the comments: only its COMMENTS ship
        self.assertEqual(dp._dnv_note_text('ACTIVITY TYPE: New FACILITY TYPE: Restaurant COMMENTS: Hand sink '
                                           'installed in the bar.'), 'Hand sink installed in the bar.')
        self.assertEqual(dp._dnv_note_text('ACTIVITY TYPE: New FACILITY TYPE: Restaurant'), '')
        self.assertEqual(dp._dnv_words('When Investigator Sample went to wash her hands, the sink backed up. '
                                       '**RE-INSPECTION REQUIRED**'),
                         'When Investigator went to wash her hands, the sink backed up.')
        # a verb after the title is not a surname
        self.assertEqual(dp._dnv_words('Inspector Observed mold in the ice machine.'),
                         'Inspector Observed mold in the ice machine.')


class DenverClosureTest(unittest.TestCase):

    def _rep(self, comments, flags=None, status='Reinspection Required'):
        return {'flags': flags or {}, 'comments': comments, 'notes': [], 'violations': [], 'status': status}

    def test_a_closure_marked_on_the_report_is_an_f(self):
        rep = _report('closure')
        self.assertTrue(rep['flags']['closure for imminent hazard'])
        self.assertEqual(dp._dnv_closure(rep), 'health')
        rec = dp._dnv_record(rep, PLACE, 'q', 'health')
        self.assertEqual((rec['risk_score'], rec['results'], rec['inspection_type']), (65, 'Closed', 'Limited'))

    def test_a_closure_written_in_the_words_is_an_f(self):
        rep = _report('violations')
        self.assertFalse(rep['flags']['closure for imminent hazard'])
        self.assertEqual(dp._dnv_closure(rep), 'health')
        open_score = dp._dnv_record(rep, PLACE, 'q')['risk_score']
        self.assertEqual(open_score, 100 - 5 * 1 - 2 * 4 - 3)
        self.assertEqual(dp._dnv_record(rep, PLACE, 'q', 'health')['risk_score'], 65)

    def test_closure_rules(self):
        self.assertEqual(dp._dnv_closure(self._rep(['The facility is hereby ordered to close until the rodent '
                                                    'infestation is eliminated.'])), 'health')
        self.assertEqual(dp._dnv_closure(self._rep(['Grease and food debris throughout the kitchen.'],
                                                   {'closure for cleaning': True})), 'health')
        # an order to stop one process is not a closure
        self.assertEqual(dp._dnv_closure(self._rep(['The operator is ordered to cease and desist the use of the '
                                                    'walk-in cooler until it holds 41F.'])), '')
        # a fire or building work with no hazard changes no grade (owner, 2026-12-10)
        fire = ['The facility is closed after a kitchen fire damaged the hood; the building department must '
                'approve repairs before reopening.']
        self.assertEqual(dp._dnv_closure(self._rep(fire, {'closure for imminent hazard': True})), 'other')
        self.assertEqual(dp._dnv_closure(self._rep(['A kitchen fire damaged the hood. Rodent droppings were '
                                                    'observed in dry storage.'],
                                                   {'closure for imminent hazard': True})), 'health')

    def test_reopening_words(self):
        self.assertFalse(dp._dnv_reopens(self._rep(['The facility remains closed until hot water is restored.'])))
        self.assertTrue(dp._dnv_reopens(self._rep(['The facility is approved to reopen.'])))
        self.assertTrue(dp._dnv_reopens(self._rep(['Hot water restored. Facility may resume operations.'])))
        self.assertTrue(dp._dnv_reopens(self._rep(['Hot water was measured at 110F.'],
                                                  status='Reinspection Not Required')))
        self.assertFalse(dp._dnv_reopens(self._rep(['Hot water was measured at 110F.'])))

    def test_a_places_visits(self):
        skipped = collections.Counter()
        reports = [_report(label) for label in ('reopening', 'clean', 'closure')]
        recs = dp._dnv_place_records(reports, PLACE, 'q', skipped)
        self.assertEqual([(r['inspection_date'], r['inspection_type'], r['results'], r['risk_score'])
                          for r in recs],
                         [('2026-04-08', 'Routine', 'Reinspection Not Required', 100),
                          ('2026-07-08', 'Limited', 'Closed', 65),
                          ('2026-07-09', 'Re-inspection', 'Cleared to reopen', None)])
        self.assertEqual(recs[2]['followup_status'], 'cleared_to_reopen')
        self.assertEqual((recs[2]['violations'], recs[2]['source_id']), ([], 'denver_9000003'))
        self.assertEqual(skipped, {})

    def test_a_limited_visit_that_closed_nothing_ships_nothing(self):
        skipped = collections.Counter()
        recs = dp._dnv_place_records([_report('violations'), _report('ordinance')], PLACE, 'q', skipped)
        self.assertEqual([(r['inspection_date'], r['results'], r['risk_score']) for r in recs],
                         [('2026-09-30', 'Closed', 65)])
        self.assertEqual(skipped, {'limited visit (follow-up, complaint, remote check)': 1})
        # nor does a 'not required' follow-up with no closure before it
        skipped = collections.Counter()
        self.assertEqual(dp._dnv_place_records([_report('reopening')], PLACE, 'q', skipped), [])
        self.assertEqual(sum(skipped.values()), 1)

    def test_a_reopening_long_after_the_closure_is_not_one(self):
        late = _report('reopening')
        late['date'] = '2026-09-15'
        skipped = collections.Counter()
        recs = dp._dnv_place_records([_report('closure'), late], PLACE, 'q', skipped)
        self.assertEqual([r['results'] for r in recs], ['Closed'])
        self.assertEqual(sum(skipped.values()), 1)

    def test_a_fire_closure_ships_the_visit_ungraded_by_it(self):
        rep = _report('clean')
        rep['flags']['closure for imminent hazard'] = True
        rep['comments'] = ['The facility is closed after a kitchen fire damaged the hood; the building '
                           'department must approve repairs before reopening.']
        recs = dp._dnv_place_records([rep], PLACE, 'q', collections.Counter())
        self.assertEqual([(r['risk_score'], r['results']) for r in recs], [(100, 'Reinspection Not Required')])

    def test_an_unread_report_is_counted_not_shipped(self):
        rep = _report('mixed')
        rep['violations'].pop()
        skipped = collections.Counter()
        self.assertEqual(dp._dnv_place_records([rep], PLACE, 'q', skipped), [])
        self.assertEqual(skipped, {"unread (routine): the violations listed are not the grid's": 1})


class DenverNamesTest(unittest.TestCase):
    ADDRESS = '100 MAIN ST, Denver CO 80202'

    def test_names(self):
        for record, name in (
                ('Food - SAMPLE GRILL (C) (4250 N MADEUP ST)', 'Sample Grill'),
                ('Food - SAMPLE HOLDINGS LLC dba SAMPLE TACOS (100 MAIN ST)', 'Sample Tacos'),
                ('Food - SAMPLE CAFE, THE (100 MAIN ST)', 'The Sample Cafe'),
                ('Food - SAMPLE COFFEE, LLC K6 (100 MAIN ST)', 'Sample Coffee'),
                ('Food - SAMPLE DINER RFE (100 MAIN ST)', 'Sample Diner'),
                ('Food - SAMPLE PHO - 1102 S Federal Blvd, Denver CO 80219', 'Sample Pho'),
                ('Food - 3131 S Federal Blvd - Sample Post Acute', 'Sample Post Acute'),
                ('Food - SAMPLE BISTRO - 3000 E 1st Ave, Ste 261', 'Sample Bistro'),
                ('Food - SAMPLE LOUNGE - QUALITY INN (100 MAIN ST)', 'Sample Lounge - Quality Inn'),
                ('Food - COSTCO WHOLESALE #123 (100 MAIN ST)', 'Costco Wholesale #123')):
            self.assertEqual(dp._dnv_name(record), name, record)
            self.assertTrue(dp._dnv_ships(record, self.ADDRESS), record)

    def test_a_record_under_a_persons_name_never_ships(self):
        self.assertFalse(dp._dnv_ships('Food - Sampleton, Pat (100 MAIN ST)', self.ADDRESS))
        self.assertFalse(dp._dnv_ships('Food - Sampleton, Pat A. (100 MAIN ST)', self.ADDRESS))
        # the trade name after 'aka' is the place
        record = 'Food - Sampleton, Pat aka Sample Tamales (100 MAIN ST)'
        self.assertEqual(dp._dnv_name(record), 'Sample Tamales')
        self.assertTrue(dp._dnv_ships(record, self.ADDRESS))
        # a school named for a person is filed the same way and ships in reading order
        record = 'Food - Sampleton, Pat Elementary School (100 MAIN ST)'
        self.assertEqual(dp._dnv_name(record), 'Pat Sampleton Elementary School')
        self.assertTrue(dp._dnv_ships(record, self.ADDRESS))

    def test_left_out_by_name(self):
        for record in ('Food - TEMP - SAMPLE FEST (100 MAIN ST)', 'Food - MH - SAMPLE STAND 12 (100 MAIN ST)',
                       'Food - SAMPLE MOBILE (100 MAIN ST)', 'Food - SAMPLE WHOLESALE FOODS (100 MAIN ST)',
                       'Food - UNLICENSED VENDOR (100 MAIN ST)', 'Food - SAMPLE FARMERS MARKET (100 MAIN ST)',
                       'Food - SAMPLE INN & SUITES (100 MAIN ST)', 'Food - SAMPLE COMMUNITY CHURCH (100 MAIN ST)'):
            self.assertFalse(dp._dnv_ships(record, self.ADDRESS), record)
        self.assertTrue(dp._dnv_ships('Food - SPROUTS FARMERS MARKET #301 (100 MAIN ST)', self.ADDRESS))

    def test_left_out_by_address(self):
        record = 'Food - SAMPLE GRILL (100 MAIN ST)'
        self.assertTrue(dp._dnv_ships(record, '1500 SAMPLE ST, CO'))
        for address in ('4986 MORRISON RD, DENVER, CO 80219',      # a shared production kitchen
                        'PO BOX 12, DENVER, CO 80201', 'DENVER, CO 80202', '', None):
            self.assertFalse(dp._dnv_ships(record, address), address)

    def test_addresses_are_read_by_pattern_only(self):
        self.assertEqual(dp._dnv_address('100 MAIN ST, DENVER, CO 80202'), ('100 Main St', 'Denver', '80202'))
        # the report's header can run a person's name in after the ZIP
        self.assertEqual(dp._dnv_address('200 E 2ND AVE, DENVER, CO 80203 PAT SAMPLETON'),
                         ('200 E 2nd Ave', 'Denver', '80203'))
        self.assertEqual(dp._dnv_address('3000 E 1ST AVE, STE 261, DENVER, CO 80206'),
                         ('3000 E 1st Ave, Ste 261', 'Denver', '80206'))
        self.assertEqual(dp._dnv_address('100 W 14TH AVE PKWY, DENVER, CO 80204'),
                         ('100 W 14th Ave Pkwy', 'Denver', '80204'))
        self.assertEqual(dp._dnv_address('7800 E SAMPLE AVE AVE, DENVER CO 80231'),
                         ('7800 E Sample Ave', 'Denver', '80231'))
        # a Denver place filed with no town ships with no ZIP (geocoded)
        self.assertEqual(dp._dnv_address('1500 SAMPLE ST, CO'), ('1500 Sample St', 'Denver', ''))
        self.assertEqual(dp._dnv_address('DENVER, CO 80202'), ('', '', ''))

    def test_a_place_is_the_records_name_at_the_newest_reports_address(self):
        old, new = _report('clean'), _report('closure')
        old['address'] = '50 OLD ST, DENVER, CO 80205'
        place = dp._dnv_place('Food - SAMPLE GRILL, THE (C) (50 OLD ST)', '50 OLD ST, Denver CO 80205', [old, new])
        self.assertEqual(place, {'name': 'The Sample Grill', 'address': '100 Main St', 'city': 'Denver',
                                 'zip': '80202', 'kind': ''})
        # a tenant of a shared kitchen ships nothing
        new['address'] = '4986 MORRISON RD, DENVER, CO 80219'
        self.assertIsNone(dp._dnv_place('Food - SAMPLE GRILL', '50 OLD ST, Denver CO 80205', [old, new]))
        # a school's kitchen ships tagged
        kind = dp._dnv_place('Food - SAMPLE GENERAL HOSPITAL (100 MAIN ST)', self.ADDRESS, [_report('clean')])
        self.assertEqual(kind['kind'], 'hospital')
        self.assertEqual(dp._dnv_record(_report('clean'), kind, 'q')['facility_kind'], 'hospital')


class _Response:
    def __init__(self, status=200, text='', headers=None):
        self.status_code, self.text, self.headers = status, text, headers or {}


class _FakeSession:
    """Three facility records; `files` maps a record to its attachments,
    each (file name, fixture label)."""
    rows = [
        {'License Number': '2026-DDPHEFAC-0000001', 'Record Name': 'Food - SAMPLE KITCHEN ONE (100 MAIN ST)',
         'Address': '100 MAIN ST, Denver CO 80202', 'Status': 'Active'},
        {'License Number': '2026-DDPHEFAC-0000002', 'Record Name': 'Food - SAMPLE KITCHEN TWO (200 E 2ND AVE)',
         'Address': '200 E 2ND AVE, Denver CO 80203', 'Status': 'Active'},
        {'License Number': '2026-DDPHEFAC-0000009', 'Record Name': 'Food - SAMPLE GONE (9 MAIN ST)',
         'Address': '9 MAIN ST, Denver CO 80202', 'Status': 'Closed'},
        {'License Number': '2026-DDPHEFAC-0000008', 'Record Name': 'Food - TEMP - SAMPLE FEST (8 MAIN ST)',
         'Address': '8 MAIN ST, Denver CO 80202', 'Status': 'Active'},
    ]
    files = {
        '2026-DDPHEFAC-0000001': [
            ('DDPHE_FOOD_INSPECTION_20260410_101500_ID_9000001.pdf', 'clean'),
            ('DDPHE_FOOD_INSPECTION_20260709_090000_ID_9000002.pdf', 'closure'),
            ('DDPHE_FOOD_INSPECTION_20260710_090000_ID_9000003.pdf', 'reopening'),
            ('Plan Review Approval.pdf', 'x')],
        '2026-DDPHEFAC-0000002': [
            ('DDPHE_FOOD_INSPECTION_20261002_120000_ID_9000004.pdf', 'violations'),
            # the same inspection filed again: the later copy is the one read
            ('DDPHE_FOOD_INSPECTION_20261005_120000_ID_9000004.pdf', 'violations'),
            ('DDPHE_FOOD_INSPECTION_20261123_120000_ID_9000005.pdf', 'ordinance')],
    }
    opened = []

    def export(self):
        return [dict(row) for row in self.rows]

    def record(self, number):
        type(self).opened.append(number)
        return 'capID1=' + number[-1], 'page', list(self.files[number])

    def download(self, page, target):
        return b'%PDF-' + target.encode()


def _fake_report(data=None, pages=None):
    return _REAL_REPORT(pages=_pages(data[5:].decode()))


_REAL_REPORT = dp._dnv_report


class DenverFetchTest(unittest.TestCase):

    def setUp(self):
        dp._FRESHNESS_HOLDS.pop(dp.DNV_SOURCE, None)
        dp._GROUP_STATUS.pop(dp.DNV_GROUP, None)
        _FakeSession.opened = []

    tearDown = setUp

    def _fetch(self, session=_FakeSession, since='2026-01-01', **env):
        with mock.patch.object(dp, '_DnvSession', session), \
                mock.patch.object(dp, '_dnv_report', _fake_report), \
                mock.patch.object(dp, 'DNV_MIN_RECORDS', 1), \
                mock.patch.object(dp, 'DNV_WORKERS', 1), \
                mock.patch.object(dp, '_past_deadline', lambda: False), \
                mock.patch.object(dp.time, 'sleep'), \
                mock.patch.dict(os.environ, env):
            return dp.fetch_denver(since_date=since)

    def test_fetch_ships_routine_visits_closures_and_the_reopening(self):
        recs = self._fetch()
        self.assertEqual([(r['name'], r['inspection_date'], r['results'], r['risk_score']) for r in recs],
                         [('Sample Kitchen One', '2026-04-08', 'Reinspection Not Required', 100),
                          ('Sample Kitchen One', '2026-07-08', 'Closed', 65),
                          ('Sample Kitchen One', '2026-07-09', 'Cleared to reopen', None),
                          ('Sample Kitchen Two', '2026-09-30', 'Closed', 65)])
        self.assertEqual({(r['address'], r['city'], r['zip']) for r in recs},
                         {('100 Main St', 'Denver', '80202'), ('200 E 2nd Ave', 'Denver', '80203')})
        self.assertTrue(recs[0]['source_url'].endswith('Cap/CapDetail.aspx?capID1=1'))
        # only the active records that ship are opened
        self.assertEqual(_FakeSession.opened, ['2026-DDPHEFAC-0000001', '2026-DDPHEFAC-0000002'])
        self.assertNotIn(dp.DNV_SOURCE, dp._FRESHNESS_HOLDS)
        self.assertNotIn(dp.DNV_GROUP, dp._GROUP_STATUS)

    def test_the_window_is_the_day_a_report_was_filed(self):
        recs = self._fetch(since='2026-09-01')
        self.assertEqual([r['inspection_date'] for r in recs], ['2026-09-30'])

    def test_a_backfill_chunk_ends_at_its_until_date(self):
        recs = self._fetch(BACKFILL_UNTIL_DATE='2026-07-08')
        self.assertEqual([r['inspection_date'] for r in recs], ['2026-04-08', '2026-07-08'])

    def test_a_challenge_on_the_list_stops_the_run(self):
        class Blocked(_FakeSession):
            def export(self):
                raise dp._DnvBlocked('HTTP 403 challenge')
        self.assertEqual(self._fetch(Blocked), [])
        self.assertEqual(dp._GROUP_STATUS[dp.DNV_GROUP][0], 'blocked')
        self.assertIn(dp.DNV_SOURCE, dp._FRESHNESS_HOLDS)
        self.assertEqual(Blocked.opened, [])

    def test_a_challenge_mid_run_stops_reading(self):
        class Blocked(_FakeSession):
            def record(self, number):
                if number.endswith('2'):
                    raise dp._DnvBlocked('HTTP 403')
                return super().record(number)
        recs = self._fetch(Blocked)
        self.assertEqual({r['name'] for r in recs}, {'Sample Kitchen One'})
        self.assertEqual(dp._GROUP_STATUS[dp.DNV_GROUP][0], 'blocked')
        self.assertIn(dp.DNV_SOURCE, dp._FRESHNESS_HOLDS)

    def test_a_report_that_does_not_download_is_held(self):
        class Lost(_FakeSession):
            def download(self, page, target):
                return b'' if target == 'closure' else super().download(page, target)
        recs = self._fetch(Lost)
        self.assertEqual([(r['inspection_date'], r['results']) for r in recs if r['name'].endswith('One')],
                         [('2026-04-08', 'Reinspection Not Required')])
        self.assertEqual(dp._GROUP_STATUS[dp.DNV_GROUP][0], 'error')
        self.assertIn(dp.DNV_SOURCE, dp._FRESHNESS_HOLDS)

    def test_a_record_that_does_not_open_is_held(self):
        class Broken(_FakeSession):
            def record(self, number):
                if number.endswith('2'):
                    raise RuntimeError('record page HTTP 500')
                return super().record(number)
        recs = self._fetch(Broken)
        self.assertEqual({r['name'] for r in recs}, {'Sample Kitchen One'})
        self.assertEqual(dp._GROUP_STATUS[dp.DNV_GROUP][0], 'error')
        self.assertIn(dp.DNV_SOURCE, dp._FRESHNESS_HOLDS)

    def test_a_record_that_opens_on_the_second_pass_ships_with_no_hold(self):
        """aca-prod.accela.com is one host for every agency: a record that
        did not open while it was busy is asked again at the end."""
        class Busy(_FakeSession):
            tries = {}

            def record(self, number):
                n = type(self).tries[number] = type(self).tries.get(number, 0) + 1
                if number.endswith('2') and n <= 2:            # both first-pass tries fail
                    raise RuntimeError('record page HTTP 503')
                return super().record(number)
        recs = self._fetch(Busy)
        self.assertEqual({r['name'] for r in recs}, {'Sample Kitchen One', 'Sample Kitchen Two'})
        self.assertNotIn(dp.DNV_GROUP, dp._GROUP_STATUS)
        self.assertNotIn(dp.DNV_SOURCE, dp._FRESHNESS_HOLDS)

    def test_a_record_that_never_opens_names_the_reason(self):
        class Broken(_FakeSession):
            def record(self, number):
                if number.endswith('2'):
                    raise TimeoutError('slow')
                return super().record(number)
        self._fetch(Broken)
        status, detail = dp._GROUP_STATUS[dp.DNV_GROUP]
        self.assertEqual(status, 'error')
        self.assertIn('1 records not opened (TimeoutError 1)', detail)

    def test_a_report_filed_under_another_inspections_name_is_not_shipped(self):
        class Mixed(_FakeSession):
            files = dict(_FakeSession.files)
            files['2026-DDPHEFAC-0000002'] = [('DDPHE_FOOD_INSPECTION_20261002_120000_ID_9000099.pdf', 'violations')]
        recs = self._fetch(Mixed)
        self.assertEqual({r['name'] for r in recs}, {'Sample Kitchen One'})
        # read the same next week: logged, never held
        self.assertNotIn(dp.DNV_SOURCE, dp._FRESHNESS_HOLDS)

    def test_a_short_record_list_raises(self):
        with mock.patch.object(dp, '_DnvSession', _FakeSession), mock.patch.object(dp.time, 'sleep'):
            with self.assertRaises(RuntimeError):
                dp.fetch_denver(since_date='2026-01-01')


class DenverSiteTest(unittest.TestCase):

    def test_a_challenge_or_a_refusal_is_blocked_never_retried(self):
        for r in (_Response(403), _Response(401),
                  _Response(503, '<title>Just a moment...</title>'),
                  _Response(429, '', {'Cf-Mitigated': 'challenge'})):
            with self.assertRaises(dp._DnvBlocked):
                dp._dnv_check(r)
        ok = _Response(200, '<html>Just a moment... is only a title here</html>')
        self.assertIs(dp._dnv_check(ok), ok)
        busy = _Response(503, 'Service Unavailable')
        self.assertIs(dp._dnv_check(busy), busy)

    def test_the_hosts_own_503_page_is_an_outage_not_a_challenge(self):
        """2026-12-14: the vendor's host answered its own 'HTTP Error 503.
        The service is unavailable.' page for every agency. Cloudflare adds
        its passive script to any HTML page it passes on, that one included."""
        down = _Response(503, '<html><head><title>Service Unavailable</title></head><body>'
                              '<h2>Service Unavailable</h2><p>HTTP Error 503. The service is unavailable.</p>'
                              '<script>(function(){var a=document.createElement("script");a.src='
                              '"/cdn-cgi/challenge-platform/scripts/jsd/main.js";'
                              'document.body.appendChild(a);})();</script></body></html>')
        self.assertIs(dp._dnv_check(down), down)
        for body in ('<script src="/cdn-cgi/challenge-platform/h/b/orchestrate/chl_page/v1?ray=0"></script>',
                     '<form id="challenge-form" action="/?__cf_chl_f_tk=0">',
                     '<script>window._cf_chl_opt={cvId:"3"};</script>'):
            with self.assertRaises(dp._DnvBlocked):
                dp._dnv_check(_Response(503, body))

    def test_every_session_starts_at_the_search_page(self):
        calls = []

        class Http:
            headers = {}

            def get(self, url, headers=None, timeout=None):
                calls.append(('GET', url))
                return _Response(403)

            def post(self, url, data=None, headers=None, timeout=None):
                calls.append(('POST', url))
                return _Response(200)
        with mock.patch.object(dp.requests, 'Session', Http), mock.patch.object(dp.time, 'sleep'):
            session = dp._DnvSession()
            with self.assertRaises(dp._DnvBlocked):
                session.record('2026-DDPHEFAC-0000001')
        # the search page first, and nothing after the refusal
        self.assertEqual(calls, [('GET', dp.DNV_SEARCH)])

    def test_report_file_names(self):
        m = dp.DNV_REPORT_NAME_RE.match('DDPHE_FOOD_INSPECTION_20260410_101500_ID_9000001.pdf')
        self.assertEqual(m.groups(), ('20260410', '101500', '9000001'))
        self.assertIsNone(dp.DNV_REPORT_NAME_RE.match('Plan Review Approval.pdf'))


class DenverWiringTest(unittest.TestCase):

    def test_tiers_are_the_reports_and_never_re_tiered(self):
        self.assertIn(dp.DNV_SOURCE, jev_reader.SOURCE_TIER_SOURCES)

    def test_on_the_wednesday_list(self):
        path = os.path.join(os.path.dirname(__file__), '..', '.github', 'workflows', 'refresh-data.yml')
        with open(path) as f:
            wf = f.read()
        self.assertIn('denver', re.search(r'MIDWEEK="([^"]*)"', wf).group(1).split())
        for other in ('SUNDAY', 'THURSDAY'):
            self.assertNotIn('denver', re.search(other + r'="([^"]*)"', wf).group(1).split())

    def test_in_the_job_table(self):
        with open(dp.__file__, encoding='utf-8') as f:
            self.assertIn("(('denver',), DNV_GROUP, fetch_denver)", f.read())

    def test_fixtures_name_nobody(self):
        # every fixture's facility is one of the three made-up kitchens
        for label in ('clean', 'closure', 'reopening', 'violations', 'ordinance', 'mixed'):
            rep = copy.deepcopy(_report(label))
            self.assertRegex(rep['name'], r'^Food - SAMPLE KITCHEN (ONE|TWO|THREE) \(', label)
            self.assertRegex(rep['number'], r'^90000\d\d$', label)


if __name__ == '__main__':
    unittest.main()
