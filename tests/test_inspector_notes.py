"""Inspectors' notes (2026-12-09): an inspector's general notes ship in full
as lines of their own (tier 'note'), the text rules and Jev read them, the
keyword rules do not, and a note Jev reads as a problem no cited line names
counts like a finding. No network: the PDFs are the fixtures the source
tests use."""
import os
import sys
import unittest
from unittest import mock

sys.path.insert(0, os.path.join(os.path.dirname(__file__), '..'))
import dinescores_pipeline as dp  # noqa: E402
import jev_reader as jr  # noqa: E402

FIX = os.path.join(os.path.dirname(__file__), 'fixtures')


def _fixture(*parts):
    with open(os.path.join(FIX, *parts), 'rb') as f:
        return f.read()


class NoteLinesTest(unittest.TestCase):
    def test_a_note_ships_whole_and_once(self):
        long_note = 'Walk-in cooler at 48F. ' * 150          # 3,450 characters
        out = dp.note_lines(['  Coolers   <45F:  OK ', 'coolers <45F: ok', long_note, 'OK', '', None])
        self.assertEqual([v[:2] for v in out], [['note', 'note']] * 2)
        self.assertEqual(out[0][2], 'Coolers <45F: OK')
        self.assertEqual(out[1][2], long_note.strip())          # nothing cut below LINE_TEXT_MAX
        self.assertTrue(dp.is_note_line(out[0]))
        self.assertFalse(dp.is_note_line(['temp', 'priority', 'Cooler at 48F']))

    def test_links_contacts_and_boilerplate_go(self):
        out = dp.note_lines(
            ['Fact Sheets and Food Safety Signage are located at https://agriculture.sc.gov/x/ .',
             'Feel free to contact me with any questions via text/call at 803-555-0100. Sink repaired.'],
            boiler=dp.SC_NOTE_BOILER_RE)
        self.assertEqual([v[2] for v in out], ['Sink repaired.'])

    def test_wrapped_rows_become_paragraphs(self):
        rows = ['Dishwasher sanitize cycle not functioning correctly', 'please repair by November 20.',
                'Obtain test strips.', '11/30/26 with no use by date.']
        self.assertEqual(dp.note_paragraphs(rows), [
            'Dishwasher sanitize cycle not functioning correctly please repair by November 20.',
            'Obtain test strips. 11/30/26 with no use by date.'])


class ScoringTest(unittest.TestCase):
    LINES = [('temp', 'priority', 'Chicken at 50F'),
             ('note', 'note', 'Coolers <45F: OK'),
             ('note', 'note-on-cited', 'Photo of the chicken'),
             ('note', 'note-priority_foundation', 'Sanitizer bucket at 0 ppm')]

    def test_an_uncounted_note_costs_nothing(self):
        self.assertEqual(dp.calc_risk_score(self.LINES[:3]), (95, 1, 0, 0))

    def test_a_counted_note_scores_at_its_tier(self):
        self.assertEqual(dp.calc_risk_score(self.LINES), (93, 1, 1, 0))
        self.assertEqual(dp.note_tier_points('note-core'), 'core')
        self.assertIsNone(dp.note_tier_points('note-on-cited'))
        self.assertIsNone(dp.note_tier_points('priority'))

    def test_keyword_rules_read_cited_lines_only(self):
        v = [('general', 'core', 'Wiping cloth on counter'), ('note', 'note', 'Discussed cooling of rice')]
        self.assertIn('cooling', dp.build_violation_text(v))
        self.assertNotIn('cooling', dp.build_violation_text(v, notes=False))

    def test_the_text_rules_read_notes(self):
        rec = {'v': [['general', 'core', 'Floors dirty under fryer'],
                     ['note', 'note', 'Fresh mouse droppings observed in dry storage.']],
               'rs': 99, 'h': [], 'd': '2026-11-23'}
        dp._apply_grades(rec)
        self.assertEqual(rec['vg'], 'F')
        self.assertNotIn('pests', rec['inf'])        # chips come from the cited lines


class NewYorkStateTest(unittest.TestCase):
    def test_the_offices_standard_notices_go(self):
        comments = ('Reminders: If any of the following occur, stop operations immediately and notify the '
                    'health department: sewage backup, lack of hot water, fire. | Coolers <45F: OK | '
                    'All violations must be corrected by the next inspection or be subject to enforcement action. | '
                    'Raw shell eggs stored over lettuce in walk-in, corrected. | '
                    'DO NOT OPERATE and immediately notify this office if you have a sewage backup.')
        out = dp.note_lines(comments.split('|'), boiler=dp.NYS_NOTE_BOILER_RE)
        self.assertEqual([v[2] for v in out],
                         ['Coolers <45F: OK', 'Raw shell eggs stored over lettuce in walk-in, corrected.'])
        self.assertIsNone(dp._text_cap(dp.build_violation_text(out), {}))


class VermontTest(unittest.TestCase):
    def test_the_published_comment_box_ships_without_the_instructions(self):
        pdf = _fixture('vermont', 'report_routine.pdf')
        pages = dp._oc_pdf_text_rows(pdf)
        at = next(i for i, row in enumerate(pages[0]) if row[0][3].startswith('Inspection Published Comment'))
        added = ['Dishwasher sanitize cycle not functioning correctly',
                 'please repair by November 20. Until then use three-bay for sanitizing.',
                 'UNCORRECTED CRITICAL VIOLATIONS: A critical violation was observed and was not immediately '
                 'corrected during this inspection. This violation must be',
                 'corrected by the date listed above. Send documentation of the correction to foodlodging@vermont.gov. '
                 'This could include photographs, receipts or a written',
                 'explanation of the correction.',
                 'Page 1 of 2']
        y = pages[0][at][0][0]
        fake = [list(pg) for pg in pages]
        fake[0][at + 1:at + 1] = [[(y - 1 - k, 30.96, False, t)] for k, t in enumerate(added)]
        with mock.patch.object(dp, '_oc_pdf_text_rows', return_value=fake):
            rep = dp._vt_report(pdf)
        out = dp.note_lines(rep['notes'], boiler=dp.VT_NOTE_BOILER_RE)
        self.assertEqual([v[2] for v in out], [
            'Dishwasher sanitize cycle not functioning correctly please repair by November 20. '
            'Until then use three-bay for sanitizing.',
            'A critical violation was observed and was not immediately corrected during this inspection.'])
        self.assertEqual(rep['lines'], dp._vt_report(pdf)['lines'])     # the cited lines are untouched


class SouthCarolinaTest(unittest.TestCase):
    def test_footnotes_and_comments_ship_as_notes(self):
        rec = {'results': 'B', 'inspection_date': '2026-01-01'}
        dp._sc_fill(rec, dp._sc_report(_fixture('south_carolina', 'followup_b_consecutive.pdf')))
        notes = [v for v in rec['violations'] if dp.is_note_line(v)]
        self.assertEqual([v[2] for v in notes], [
            'B grade posted due to failure to correct consecutive core violations prior to follow-up inspection.',
            'All observed cold holding temperatures are 41 ºF or lower.'])
        self.assertEqual(rec['total_violations'], len(rec['violations']) - len(notes))

    def test_a_footnote_under_a_cited_item_never_counts(self):
        rep = dp._sc_report(_fixture('south_carolina', 'routine_b.pdf'))
        item = next(i for i, _, codes in rep['items'] if codes)
        rep = dict(rep, notes=[('Photo: raw chicken over lettuce', item), ('Ice machine leaking', None)])
        rec = {'results': 'B', 'inspection_date': '2026-01-01'}
        dp._sc_fill(rec, rep)
        tiers = {v[2]: v[1] for v in rec['violations'] if dp.is_note_line(v)}
        self.assertEqual(tiers, {'Photo: raw chicken over lettuce': 'note-on-cited', 'Ice machine leaking': 'note'})


class SiouxFallsTest(unittest.TestCase):
    def test_remarks_ship_as_notes_and_licence_numbers_do_not(self):
        rows = [{'TXT_VCODE': '22', 'VIOLATION': 'x', 'DESCRIPTION': 'Slicer dirty', 'CRITICAL': 'N'},
                {'TXT_VCODE': 'C3', 'VIOLATION': 'Comment 3 - Overall good', 'DESCRIPTION': ''},
                {'TXT_VCODE': 'C5', 'VIOLATION': 'Comment 5 - Inspector General Comment',
                 'DESCRIPTION': 'Owner is signed up to take the test this month.'},
                {'TXT_VCODE': 'C1', 'VIOLATION': 'Comment- State Permit Number', 'DESCRIPTION': 'State License # 28823'},
                {'TXT_VCODE': 'C5', 'VIOLATION': 'Comment 5 - Inspector General Comment', 'DESCRIPTION': ''}]
        out = dp._sxf_lines(rows)
        self.assertEqual([v[1:] for v in out], [
            ['core', 'Food-contact surfaces: clean: Slicer dirty'],
            ['note', 'Overall good'],
            ['note', 'Owner is signed up to take the test this month.']])

    def test_a_score_with_only_remarks_is_unread(self):
        site = {'INSP_DATE1': 1764547200000, 'SITE_NAME': 'Cafe', 'FULL_ADDRESS': '1 Main St', 'SCORE1': 92,
                'CONTROL1': 7, 'SITE_TYPE': 'REST'}
        rows = {'7': [{'TXT_VCODE': 'C3', 'VIOLATION': 'Comment 3 - Overall good', 'DESCRIPTION': ''}]}
        self.assertEqual(dp._sxf_build(site, 1, rows), (None, 'a score without its lines'))


def _reading(phrase, used='jev'):
    return {'summary': phrase, 'used': {'summary': used}}


class CountProblemNotesTest(unittest.TestCase):
    def setUp(self):
        self.phrases = list(jr.SUMMARY_LEVEL_BY_PHRASE)
        by_level = {}
        for p in self.phrases:
            by_level.setdefault(jr.SUMMARY_LEVEL_BY_PHRASE[p][0], p)
        self.critical, self.warning = by_level['CRITICAL'], by_level['WARNING']

    def _rec(self, lines, rs=90):
        return {'violations': [list(v) for v in lines], 'risk_score': rs}

    def test_a_problem_note_counts_once_at_its_level(self):
        lines = [('temp', 'priority', 'Chicken at 50F'),
                 ('note', 'note', 'Roaches seen behind the line'),
                 ('note', 'note', 'Roaches again near the mop sink'),
                 ('note', 'note', 'Coolers <45F: OK')]
        rec = self._rec(lines)
        readings = [_reading(self.warning), _reading(self.critical), _reading(self.critical),
                    _reading('none_of_these')]
        self.assertEqual(jr.count_problem_notes(rec, lines, readings, dp), 1)
        self.assertEqual(rec['violations'][1][1], 'note-priority')
        self.assertEqual(rec['violations'][2][1], 'note')          # the same problem, counted once
        self.assertEqual(rec['violations'][3][1], 'note')
        self.assertEqual(rec['risk_score'], 85)
        # a second read of the same record counts nothing more
        again = [tuple(v) for v in rec['violations']]
        self.assertEqual(jr.count_problem_notes(rec, again, readings, dp), 0)
        self.assertEqual(rec['risk_score'], 85)

    def test_what_does_not_count(self):
        lines = [('temp', 'priority', 'Chicken at 50F'),
                 ('note', 'note', 'Chicken at 50F was discarded'),             # restates the citation
                 ('note', 'note', 'Walk-in cooler has been repaired'),         # a fix since the last visit
                 ('note', 'note-on-cited', 'Photo of the walk-in'),            # caption of a cited item
                 ('note', 'note', 'Ice machine moldy')]                        # not a firm answer
        rec = self._rec(lines)
        readings = [_reading(self.warning), _reading(self.warning), _reading(self.critical),
                    _reading(self.critical), _reading(self.critical, used='regex')]
        self.assertEqual(jr.count_problem_notes(rec, lines, readings, dp), 0)
        self.assertEqual(rec['risk_score'], 90)
        self.assertEqual([v[1] for v in rec['violations']], [v[1] for v in lines])

    def test_pointers_advice_and_fixes_never_count(self):
        lines = [('note', 'note', 'Sanitizer bucket 100 PPM Cl 200 PPM Quat OK- see violation'),
                 ('note', 'note', 'Facility only cools chicken. Proper cooling methods were reviewed.'),
                 ('note', 'note', 'Discussion about walk in freezer door seal.'),
                 ('note', 'note', 'Previous mouse activity has been cleaned up.')]
        rec = self._rec(lines)
        readings = [_reading(self.warning)] * 4
        self.assertEqual(jr.count_problem_notes(rec, lines, readings, dp), 0)
        # a note that only records what was in order names nothing wrong
        for t in ('Three bay sink QUAT residual noted at 250PPM. Gloves and hair restraints seen in use.',
                  'Gravy temped at 159 degrees in the hot holding tray.',
                  'No evidence of rodent activity observed.',
                  'Holes have been patched, walls have been painted.'):
            self.assertFalse(dp.note_may_count(t), t)
        for t in ('Test strips not available for checking quaternary sanitizer.',
                  'Facility without hot water.', 'Walk-in at 48 F.', 'Roaches seen behind the line.'):
            self.assertTrue(dp.note_may_count(t), t)
        # advice that carries a reading still counts
        lines = [('note', 'note', 'Discussed cold holding with PIC; walk-in at 48 F.')]
        rec = self._rec(lines)
        self.assertEqual(jr.count_problem_notes(rec, lines, [_reading(self.warning)], dp), 1)


class AlreadyCitedTest(unittest.TestCase):
    """A note never counts for a problem a cited line names, however either
    line was read (Austin's first load of comments, 2026-12-26: 6 of the 7
    notes counted repeated a citation)."""

    PERMIT = ('docs', 'priority_foundation',
              '1a: 8-301.11 Observed establishment operating without a valid permit. Corrective Actions: Obtain '
              'a valid operating permit within 10 business days, in order to avoid legal action.')
    PESTS = ('pests', 'core', '38: 6-501.111 Establishment failed to eliminate the presence of pests. '
                              'Corrective Actions: Eliminate pests; remove evidence of pests.')
    COLD = ('temp', 'priority', '22: 3-501.16(A)(2) Observed improper cold hold of TCS foods. Observed sliced '
                                'watermelon at 55 degrees. Corrective Actions: Immediately chill.')

    def _count(self, lines, readings, rs=90):
        rec = {'violations': [list(v) for v in lines], 'risk_score': rs}
        return jr.count_problem_notes(rec, lines, readings, dp), rec

    def test_a_cited_line_jev_gave_no_phrase_still_names_its_problem(self):
        # Jev answers "none of these" for the department's stock sentence; the regex names it
        lines = [self.COLD, ('note', 'note', 'Walk-in cooler at 48 F.')]
        n, rec = self._count(lines, [_reading('22: 3-501.16(A)(2) Observed improper cold hold...'),
                                     _reading('Food not kept cold enough')], rs=83)
        self.assertEqual((n, rec['risk_score'], rec['violations'][1][1]), (0, 83, 'note'))
        # with no cold holding cited the same note counts, at its level
        lines = [self.PERMIT, lines[1]]
        n, rec = self._count(lines, [_reading('1a: 8-301.11 Observed establishment operating...'),
                                     _reading('Food not kept cold enough')], rs=83)
        self.assertEqual((n, rec['risk_score'], rec['violations'][1][1]), (1, 81, 'note-priority_foundation'))

    def test_a_permit_note_never_counts(self):
        # paperwork, not food safety: cited or not, the note ships and costs nothing
        note = ('note', 'note', 'Permit is expired. EHSD not accepting permit renewals until 1/6/26.')
        for cited, reading in ((self.PERMIT, '1a: 8-301.11 Observed establishment operating...'),
                               (self.COLD, 'Food not kept cold enough')):
            n, rec = self._count([cited, note], [_reading(reading), _reading('Permit not posted')], rs=70)
            self.assertEqual((n, rec['risk_score'], rec['violations'][1][1]), (0, 70, 'note'))
        n, rec = self._count([note], [_reading('Permit not posted')], rs=100)       # a clean visit stays 100
        self.assertEqual((n, rec['risk_score']), (0, 100))
        # a second note of the visit that names a real problem still counts
        lines = [note, ('note', 'note', 'No paper towels at the kitchen hand sink.')]
        n, rec = self._count(lines, [_reading('Permit not posted'), _reading('Hand sink blocked/dirty')], rs=100)
        self.assertEqual((n, rec['risk_score'], [v[1] for v in rec['violations']]),
                         (1, 98, ['note', 'note-priority_foundation']))

    def test_a_pest_note_under_a_cited_pest_item_is_its_detail(self):
        note = ('note', 'note', 'Inspector observed one live German roach and rodent droppings near glassware.')
        lines = [self.PESTS, note]
        n, rec = self._count(lines, [_reading('38: 6-501.111 Establishment failed to elimina...'),
                                     _reading('Live roaches found')], rs=85)
        self.assertEqual((n, rec['risk_score']), (0, 85))
        # the text rule still reads the note: a live roach is an F whether or not it costs points
        self.assertTrue(dp.has_active_pest_or_sewage(dp.build_violation_text(lines)))
        # an entry gap cited, flies in the notes: the same topic, not counted
        gap = ('pests', 'core', '38: 6-202.15 Observed outer openings not protected against the entry of pests.')
        self.assertEqual(self._count([gap, ('note', 'note', 'Small flies observed in the mop room.')],
                                     [_reading('Gaps/Openings (Risk of entry)'), _reading('Flies/Gnats present')])[0], 0)
        # nothing about pests cited: the note counts
        n, rec = self._count([self.COLD, note], [_reading('Food not kept cold enough'), _reading('Live roaches found')],
                             rs=85)
        self.assertEqual((n, rec['risk_score']), (1, 80))

    def test_a_managers_certificate_and_a_hand_sink(self):
        manager = ('docs', 'core', '2: 228.31(b) Observed food protection manager not present during hours or '
                                   'operation. Corrective Actions: Certified food protection manager must be present.')
        self.assertEqual(self._count([manager, ('note', 'note', 'No CFM on site.')],
                                     [_reading('2: 228.31(b) Observed food protection manager...'),
                                      _reading('No certified food manager', used='phrase_guard')])[0], 0)
        sink = ('hygiene', 'priority_foundation', '10: 6-301.12 Observed handwashing sink within the establishment '
                                                  'lacking readily available paper towels.')
        hot = ('note', 'note', 'Both restroom hand sinks were not reaching hot water temperature.')
        self.assertEqual(self._count([sink, hot], [_reading('10: 6-301.12 Observed handwashing sink w...'),
                                                   _reading('Hand sink blocked/dirty')])[0], 0)
        self.assertEqual(self._count([self.PERMIT, hot], [_reading('Permit not posted'),
                                                          _reading('Hand sink blocked/dirty')])[0], 1)

    def test_hot_water_at_a_sink_is_the_cited_hot_water_items_detail(self):
        # Austin 2025-10-01: item 50 cited for hot water, the note repeats its reading
        water = ('water', 'priority_foundation',
                 '50: 5-103.11 Observed the water system and hot water generation insufficient to meet peak demands '
                 'throughout the establishment - sinks do not reach 100 degrees F and 3 compartment sink does not '
                 'reach 110 degrees F,. Corrective Actions: Provide hot water generation and distribution system.')
        note = ('note', 'note', '3 compartment sink needs to reach 110 degrees F - max 98 degrees F today at '
                                'inspection.')
        cited = _reading('50: 5-103.11 Observed the water system and hot...')
        n, rec = self._count([water, note], [cited, _reading('Dishwasher not sanitizing')], rs=77)
        self.assertEqual((n, rec['risk_score'], rec['violations'][1][1]), (0, 77, 'note'))
        # with no hot water cited the same note counts
        n, rec = self._count([self.COLD, note], [_reading('Food not kept cold enough'),
                                                 _reading('Dishwasher not sanitizing')], rs=77)
        self.assertEqual((n, rec['risk_score']), (1, 75))
        # a dish machine that does not sanitize is another problem, hot water cited or not
        machine = ('note', 'note', 'Dish machine at 0 ppm chlorine, not sanitizing.')
        self.assertEqual(self._count([water, machine], [cited, _reading('Dishwasher not sanitizing')])[0], 1)

    def test_a_note_that_is_only_a_quotation_never_counts(self):
        # Austin 2025-07-07: the complaint's words, which the inspector did not see
        quoted = ('note', 'note', '"touching face without gloves and then handling food"')
        n, rec = self._count([self.COLD, quoted], [_reading('Food not kept cold enough'),
                                                   _reading('Improper hand washing')], rs=88)
        self.assertEqual((n, rec['risk_score'], rec['violations'][1][1]), (0, 88, 'note'))
        for t in ('"touching face without gloves and then handling food"',
                  '\u201cemployees not washing hands\u201d.', ' "No soap in the restroom" '):
            self.assertFalse(dp.note_may_count(t), t)
        # the inspector's own words around a quotation still count
        for t in ('Observed the cook touching his face without gloves, then handling food.',
                  'Sign reads "Employees must wash hands" but no soap at the hand sink.',
                  '"No soap" per complainant; no soap at the hand sink today.'):
            self.assertTrue(dp.note_may_count(t), t)

    def test_hot_and_cold_holding_are_two_problems(self):
        lines = [self.COLD, ('note', 'note', 'Soup on the steam table at 120 F.')]
        self.assertEqual(self._count(lines, [_reading('Food not kept cold enough'),
                                             _reading('Food not kept hot enough')])[0], 1)

    def test_a_citation_that_points_at_the_notes_makes_them_its_detail(self):
        cited = ('pests', 'core', self.PESTS[2] + ' See inspector notes on second page.')
        lines = [cited, ('note', 'note', 'Walk-in cooler at 48 F.'), ('note', 'note', 'Soup on the steam table at 120 F.')]
        n, rec = self._count(lines, [_reading('none'), _reading('Food not kept cold enough'),
                                     _reading('Food not kept hot enough')])
        self.assertEqual((n, rec['risk_score']), (0, 90))
        for said in ('See inspector notes on second page.', 'see comments', "See inspector's comments below",
                     'See additional comments.'):
            self.assertTrue(jr.NOTE_CITED_REFERS_RE.search(said), said)
        for said in ('See attached notice of violation.', 'Seen in use.', 'See violation 22.'):
            self.assertFalse(jr.NOTE_CITED_REFERS_RE.search(said), said)


class FixedSinceTest(unittest.TestCase):
    """A note sentence reporting an earlier problem fixed is not a finding;
    one fixed during the inspection, or still open, is."""

    def test_sentences(self):
        fixed = ['Previous spots with mouse activity have been cleaned up and no longer show evidence of mice.',
                 'I checked underneath the shelves where the droppings were sighted and everything was cleaned.',
                 'Walk-in cooler has been repaired.',
                 'Majority of violations have been corrected/improved upon.']
        still = ['Mouse droppings observed under prep table, cleaned during inspection.',
                 'Previously noted droppings are still present in basement.',
                 "The rodent issue hasn't been corrected.",
                 'Uncorrected rodent droppings in dry storage.',
                 'Chicken at 50F, corrected on site.',
                 'Roaches seen behind the line.']
        for t in fixed:
            self.assertTrue(dp.note_sentence_fixed(t), t)
        for t in still:
            self.assertFalse(dp.note_sentence_fixed(t), t)

    def test_the_text_rule_skips_fixed_sentences_of_a_note(self):
        cleared = ('note', 'note', 'Reinspection on this date finds previous spots with mouse activity have '
                   'been cleaned up and no longer show evidence of mice. There are around two dozen traps set.')
        self.assertTrue(dp.has_active_pest_or_sewage(cleared[2]))
        self.assertFalse(dp.has_active_pest_or_sewage(dp.build_violation_text([cleared])))
        still = ('note', 'note', 'Majority of violations have been corrected. Pest control efforts have '
                 'decreased the number of live roaches.')
        self.assertTrue(dp.has_active_pest_or_sewage(dp.build_violation_text([still])))
        # a cited line is read as written
        cited = ('pest', 'priority', cleared[2])
        self.assertTrue(dp.has_active_pest_or_sewage(dp.build_violation_text([cited])))

    def test_jev_cannot_make_an_f_from_a_fixed_note(self):
        text = ('I checked underneath the shelves where the droppings were sighted and everything was '
                'cleaned. I also spoke to the head of the kitchen staff.')
        rec = {'source': 'NYS Department of Health', 'risk_score': 100,
               'violations': [['note', 'note', text]]}
        vermin = {'hazard': 'vermin_observed', 'conf': {'hazard': 0.95}}

        def fake_decide(t, j, source_severity=None, floors=None, use=None):
            return {'forces_f': True, 'summary': None, 'used': {'summary': 'regex', 'hazard': 'jev'},
                    'category': 'note', 'severity': 'note'}
        stats = {'decisions': {q: {'jev': 0, 'regex': 0} for q in jr.QUESTIONS},
                 'f_vs_regex': {'agree': 0, 'regex_only': 0, 'jev_only': 0},
                 'rescored_records': 0, 'retiered_lines': 0}
        orig = jr.decide
        jr.decide = fake_decide
        try:
            jr._apply_to_record(rec, rec['violations'], {jr.normalize_text(text): vermin},
                                {'hazard'}, stats, dp)
        finally:
            jr.decide = orig
        self.assertFalse(rec['_jev']['forces_f'])


if __name__ == '__main__':
    unittest.main()
