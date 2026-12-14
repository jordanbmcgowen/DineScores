"""Davis County UT (the Davis County Health Department's report PDFs on the
county's Accela site): the report reader, the scoring, the names and the
crawl.

No network. Every report is a PDF built here in the layout the reader
expects, and every page is markup built here with the site's element ids.
Every place, address, licence number and inspector's sentence below is made
up; the form's item titles and the department's standard sentences are the
department's own text.
"""
import html
import os
import re
import sys
import unittest
import zlib
from unittest import mock

sys.path.insert(0, os.path.join(os.path.dirname(__file__), '..'))

import dinescores_pipeline as dp  # noqa: E402
import jev_reader  # noqa: E402

ROOT = os.path.join(os.path.dirname(__file__), '..')


# --- a report PDF in the department's layout ------------------------------

def _esc(text):
    return text.replace('\\', '\\\\').replace('(', '\\(').replace(')', '\\)')


def _pdf(pages):
    """A PDF whose pages are lists of (y, x, bold, text), one Tj per run."""
    objs = [b'<< /Type /Catalog /Pages 2 0 R >>', None,
            b'<< /Type /Font /Subtype /Type1 /BaseFont /Helvetica /Encoding /WinAnsiEncoding >>',
            b'<< /Type /Font /Subtype /Type1 /BaseFont /Helvetica-Bold /Encoding /WinAnsiEncoding >>']
    kids = []
    for runs in pages:
        body = '\n'.join(f"BT /{'F2' if bold else 'F1'} 9 Tf 1 0 0 1 {x} {800 + y} Tm ({_esc(text)}) Tj ET"
                         for (y, x, bold, text) in runs).encode('latin-1')
        data = zlib.compress(body)
        objs.append(b'<< /Length %d /Filter /FlateDecode >>\nstream\n' % len(data) + data + b'\nendstream')
        content = len(objs)
        objs.append(b'<< /Type /Page /Parent 2 0 R /MediaBox [0 0 612 792] /Contents %d 0 R '
                    b'/Resources << /Font << /F1 3 0 R /F2 4 0 R >> >> >>' % content)
        kids.append(len(objs))
    objs[1] = b'<< /Type /Pages /Count %d /Kids [%s] >>' % (len(kids), b' '.join(b'%d 0 R' % k for k in kids))
    out, offsets = bytearray(b'%PDF-1.4\n'), []
    for n, obj in enumerate(objs, 1):
        offsets.append(len(out))
        out += b'%d 0 obj\n' % n + obj + b'\nendobj\n'
    xref = len(out)
    out += b'xref\n0 %d\n0000000000 65535 f \n' % (len(objs) + 1)
    for off in offsets:
        out += b'%010d 00000 n \n' % off
    out += b'trailer\n<< /Size %d /Root 1 0 R >>\nstartxref\n%d\n%%%%EOF\n' % (len(objs) + 1, xref)
    return bytes(out)


STATUS = {'in': 'IN COMPLIANCE', 'out': 'OUT OF COMPLIANCE', 'no': 'NOT OBSERVED', 'na': 'NOT APPLICABLE'}
TITLES = {1: 'Person in charge present, demonstrates knowledge, and performs duties',
          6: 'Hands clean and properly washed',
          22: 'Proper cold holding temperatures',
          38: 'Insects, rodents, and animals not present',
          47: 'Food and non-food contact surfaces cleanable',
          52: 'Sewage and waste water properly disposed',
          55: 'Physical facilities installed, maintained, and clean'}


def _wrap(text, width=80):
    lines, line = [], ''
    for word in text.split():
        if line and len(line) + 1 + len(word) > width:
            lines.append(line)
            line = word
        else:
            line = (line + ' ' + word).strip()
    return lines + [line] if line else lines or ['']


def report(kind='ROUTINE', type_='FOOD ESTABLISHMENT - RISK 2', name='SAMPLE DINER', permit='FEP-25-00001',
           address='100 N Main St, Layton, UT 84041', date='November 10, 2026',
           result='Meets Minimum Standards', items=(), comments=(), counts='auto'):
    """items: [(number, status, [entry text], [comment text])]. `counts` is
    the Violation Counts box (Total, Major, Repeat, Corrected), worked out
    from the entries unless given; None leaves a cell blank."""
    if counts == 'auto':
        total = sum(len(e) or 1 for (_n, st, e, _c) in items if st == 'out')
        marks = [t for (_n, st, e, _c) in items if st == 'out' for t in e]
        counts = (total, sum('MAJOR.' in t for t in marks), sum('REPEAT.' in t for t in marks),
                  sum('CORRECTED ON SITE.' in t for t in marks))

    def cell(n, blank_zero=True):
        return [] if n is None or n == '' or (blank_zero and n == 0) else [str(n)]
    rows = [[(150, True, f'FOOD SANITATION PROGRAM - {kind} INSPECTION REPORT')],
            [(30, True, 'PERMITTED ENTITY'), (200, True, type_), (450, True, 'VIOLATION COUNTS')],
            [(30, True, 'ESTABLISHMENT NAME'), (320, True, 'PERMIT NUMBER')],
            [(30, False, name), (320, False, permit)],
            [(30, True, 'ADDRESS'), (440, True, 'Total'), (510, True, 'Major')],
            [(30, False, address)] + [(450, False, t) for t in cell(counts[0], blank_zero=False)]
            + [(520, False, t) for t in cell(counts[1])],
            [(30, True, 'DATE OF INSPECTION'), (260, True, 'RESULT'), (440, True, 'Repeat'),
             (510, True, 'Corrected On Site')],
            [(30, False, date), (260, False, result)] + [(450, False, t) for t in cell(counts[2])]
            + [(520, False, t) for t in cell(counts[3])]]
    if items:
        rows.append([(30, True, 'FOODBORNE ILLNESS RISK FACTORS AND PUBLIC HEALTH INTERVENTIONS')])
    for number, status, entries, remarks in items:
        rows.append([(30, False, f'{number:02d}) {TITLES.get(number, "Item %d of the form" % number)}'),
                     (450, False, STATUS[status])])
        for text in entries:
            first, *more = _wrap(text)
            rows.append([(45, True, 'Violation:'), (100, False, first)])
            rows += [[(100, False, line)] for line in more]
        for text in remarks:
            first, *more = _wrap(text)
            rows.append([(45, True, 'Comment:'), (100, False, first)])
            rows += [[(100, False, line)] for line in more]
    rows.append([(30, True, 'Overall Inspection Comments')])
    rows += [[(30, False, line)] for text in (comments or ['No Overall Inspection Comments']) for line in _wrap(text)]
    pages, per = [], 50
    chunks = [rows[i:i + per] for i in range(0, len(rows), per)]
    for n, chunk in enumerate(chunks, 1):
        page = [(-40 - 12 * i, x, bold, text) for i, row in enumerate(chunk) for (x, bold, text) in row]
        page.append((-760, 30, False, 'Healthy Choices. Healthy People. Healthy Communities.'))
        page.append((-772, 500, False, f'Page {n} of {len(chunks)}'))
        pages.append(page)
    return _pdf(pages)


def _rep(**kw):
    rep, why = dp._dvs_report(report(**kw))
    assert why == '', why
    return rep


# the department's standard sentences (its text), and made-up inspector words
COLD = 'Time/temperature control for safety food is not being held at 41 F or below.'
HANDS = 'Food employees are not washing their hands as required.'
SURFACES = 'Nonfood-contact surfaces are not smooth, durable or easily cleanable.'
PESTS = 'The presence of insects, rodents and other pests is not controlled.'
PLACE = {'licence': 'FEP-25-00001', 'name': 'Sample Diner', 'street': '100 N Main St', 'city': 'Layton',
         'zip': '84041'}


def _record(place=None, **kw):
    return dp._dvs_record(dict(place or PLACE), _rep(**kw))


class ReportReader(unittest.TestCase):

    def test_a_home_kitchen_report_is_another_permit_type(self):
        # a kitchen in a private home, on a form of its own: named, never read
        rep, why = dp._dvs_report(report(type_='MICROENTERPRISE HOME KITCHEN'))
        self.assertIsNone(rep)
        self.assertEqual(why, 'permit type microenterprise home kitchen')
        self.assertTrue(why.startswith(dp.DVS_TYPE_OUT))

    def test_a_report_with_no_permit_type_is_unread(self):
        rep, why = dp._dvs_report(report(type_=' '))
        self.assertIsNone(rep)
        self.assertEqual(why, 'no permit type')

    def test_header(self):
        rep = _rep()
        self.assertEqual(rep['kind'], 'ROUTINE')
        self.assertEqual(rep['type'], 'FOOD ESTABLISHMENT - RISK 2')
        self.assertEqual(rep['name'], 'SAMPLE DINER')
        self.assertEqual(rep['permit'], 'FEP-25-00001')
        self.assertEqual(rep['address'], '100 N Main St, Layton, UT 84041')
        self.assertEqual(rep['date'], '2026-11-10')
        self.assertEqual(rep['result'], 'Meets Minimum Standards')
        self.assertEqual((rep['total'], rep['major'], rep['repeat'], rep['corrected']), (0, 0, 0, 0))
        self.assertTrue(rep['counted'])
        self.assertEqual(rep['items'], [])

    def test_a_clean_report_with_no_item_rows_reads(self):
        rep = _rep()
        self.assertEqual(dp._dvs_unread(rep, '2026-11-12'), '')
        self.assertEqual(dp._dvs_lines(rep), ([], 0, 0, 0))

    def test_month_names_are_read_short_or_long(self):
        for typed, day in (('November 10, 2026', '2026-11-10'), ('Nov 10, 2026', '2026-11-10'),
                           ('Sept. 3, 2026', '2026-09-03'), ('May 1, 2026', '2026-05-01')):
            self.assertEqual(_rep(date=typed)['date'], day, typed)

    def test_items_entries_and_comments(self):
        rep = _rep(result='Critical Item Inspection Needed', items=[
            (1, 'in', [], []),
            (6, 'out', ['*' + HANDS + ' (Cook handled buns after touching raw patties.) CORRECTED ON SITE. MAJOR.'], []),
            (22, 'out', [COLD + ' (Sliced tomatoes at 47 F on the prep line.) REPEAT.',
                         COLD + ' (Milk at 45 F in the reach-in cooler.)'], ['Cooler to be serviced this week.']),
            (47, 'no', [], []),
            (55, 'na', [], [])])
        self.assertEqual([(it['item'], it['status'], len(it['entries']), len(it['notes'])) for it in rep['items']],
                         [(1, 'in', 0, 0), (6, 'out', 1, 0), (22, 'out', 2, 1), (47, 'no', 0, 0), (55, 'na', 0, 0)])
        first = rep['items'][1]['entries'][0]
        self.assertTrue(first['star'] and first['major'] and first['corrected'] and not first['repeat'])
        self.assertEqual(first['sentence'], HANDS)
        self.assertEqual(first['words'], 'Cook handled buns after touching raw patties.')
        self.assertTrue(rep['items'][2]['entries'][0]['repeat'])
        self.assertEqual((rep['total'], rep['major'], rep['repeat'], rep['corrected']), (3, 1, 1, 1))
        self.assertEqual(dp._dvs_unread(rep, '2026-11-12'), '')

    def test_the_count_rule(self):
        """Total is the entries of the items marked out, an item with no
        entry counting once; each other box is the entries with its mark."""
        items = [(6, 'out', [HANDS + ' (Made up.) MAJOR.', HANDS + ' (Made up again.)'], []),
                 (47, 'out', [], ['Shelf liner is torn.'])]
        rep = _rep(items=items)
        self.assertEqual(dp._dvs_counts(rep), (3, 1, 0, 0))
        self.assertEqual(dp._dvs_unread(rep, '2026-11-12'), '')
        for wrong in ((2, 1, 0, 0), (3, 0, 0, 0), (3, 1, 1, 0), (3, 1, 0, 1)):
            self.assertEqual(dp._dvs_unread(_rep(items=items, counts=wrong), '2026-11-12'),
                             'its counts are not its entries', wrong)

    def test_a_report_with_no_printed_total_is_unread(self):
        rep = _rep(counts=(None, 0, 0, 0))
        self.assertFalse(rep['counted'])
        self.assertEqual(dp._dvs_unread(rep, '2026-11-12'), 'no violation count')

    def test_a_report_is_dated_near_the_day_it_was_filed(self):
        rep = _rep(date='November 10, 2026')
        self.assertEqual(dp._dvs_unread(rep, '2026-11-10'), '')
        self.assertEqual(dp._dvs_unread(rep, '2026-11-09'), 'dated after it was filed')
        self.assertEqual(dp._dvs_unread(rep, '2027-01-05'), '')
        self.assertEqual(dp._dvs_unread(rep, '2027-02-20'), 'dated long before it was filed')

    def test_a_long_report_reads_across_pages(self):
        items = [(n, 'in', [], []) for n in range(1, 58) if n not in (22, 47)]
        items += [(22, 'out', [COLD + ' (Made-up reading of 50 F in the salad cooler.)'], []),
                  (47, 'out', [SURFACES + ' (Made-up worn cutting board at the grill.)'], [])]
        rep = _rep(items=sorted(items), comments=['Made-up closing remark about the visit.'])
        self.assertEqual(len(rep['items']), 57)
        self.assertEqual(dp._dvs_unread(rep, '2026-11-12'), '')
        said = ' '.join(e['sentence'] + ' ' + e['words'] for it in rep['items'] for e in it['entries'])
        self.assertNotIn('Healthy Choices', said + ' '.join(rep['comments']))
        self.assertNotIn('Page 1 of', said + ' '.join(rep['comments']))
        self.assertEqual(rep['comments'], ['Made-up closing remark about the visit.'])

    def test_what_is_not_a_report(self):
        self.assertTrue(dp._dvs_report(b'<html>not a pdf</html>')[1])
        rep, why = dp._dvs_report(_pdf([[(-40, 30, True, 'SOME OTHER FORM')]]))
        self.assertIsNone(rep)
        self.assertEqual(why, 'no report title')


class Lines(unittest.TestCase):

    def test_tiers_marks_and_score(self):
        rep = _rep(result='Critical Item Inspection Needed', items=[
            (6, 'out', ['*' + HANDS + ' (Cook handled buns after touching raw patties.) CORRECTED ON SITE. MAJOR.'], []),
            (22, 'out', [COLD + ' (Sliced tomatoes at 47 F on the prep line.) REPEAT.',
                         COLD + ' (Milk at 45 F in the reach-in cooler.)'], []),
            (47, 'out', [SURFACES + ' (Cutting board at the grill is deeply scored.)'], [])])
        lines, pv, pfv, cv = dp._dvs_lines(rep)
        self.assertEqual((pv, pfv, cv), (1, 1, 1))
        self.assertEqual([line[1] for line in lines],
                         ['priority', 'priority_foundation', 'priority_foundation', 'core'])
        self.assertEqual(lines[0][2], '6: ' + HANDS + ' Cook handled buns after touching raw patties. '
                                      'Corrected on site.')
        self.assertTrue(lines[1][2].endswith('Sliced tomatoes at 47 F on the prep line. Repeat violation.'))
        self.assertTrue(lines[2][2].endswith('Milk at 45 F in the reach-in cooler.'))
        rec, why = dp._dvs_record(dict(PLACE), rep)
        self.assertEqual(why, '')
        self.assertEqual(rec['risk_score'], 100 - 5 - 2 - 1)
        self.assertEqual((rec['priority_violations'], rec['priority_foundation_violations'],
                          rec['core_violations'], rec['total_violations']), (1, 1, 1, 4))
        self.assertEqual(rec['results'], 'Critical Item Inspection Needed')

    def test_an_item_counts_once_at_its_most_severe_entry(self):
        rep = _rep(items=[(22, 'out', [COLD + ' (Made-up reading one.)',
                                       '*' + COLD + ' (Made-up reading two.) MAJOR.',
                                       COLD + ' (Made-up reading three.)'], [])])
        lines, pv, pfv, cv = dp._dvs_lines(rep)
        self.assertEqual(len(lines), 3)
        self.assertEqual((pv, pfv, cv), (1, 0, 0))

    def test_a_starred_entry_on_a_good_retail_item_is_priority_foundation(self):
        rep = _rep(items=[(47, 'out', ['*' + SURFACES + ' (Made-up cracked shelf.)'], [])])
        lines, pv, pfv, cv = dp._dvs_lines(rep)
        self.assertEqual((lines[0][1], pv, pfv, cv), ('priority_foundation', 0, 1, 0))

    def test_an_item_marked_out_with_no_entry_takes_its_comment(self):
        rep = _rep(items=[(47, 'out', [], ['Shelf liner in the dry store is torn.'])])
        lines, pv, pfv, cv = dp._dvs_lines(rep)
        self.assertEqual([(line[1], line[2]) for line in lines],
                         [('core', '47: Shelf liner in the dry store is torn.')])
        self.assertEqual((pv, pfv, cv), (0, 0, 1))
        self.assertEqual(dp._dvs_notes(rep), [])

    def test_an_item_marked_out_with_nothing_written_ships_its_title(self):
        rep = _rep(items=[(55, 'out', [], []), (38, 'out', [], []), (52, 'out', [], [])])
        self.assertEqual([line[2] for line in dp._dvs_lines(rep)[0]],
                         ['55: Physical facilities installed, maintained, and clean',
                          '38: ' + dp.MHD_PEST_ITEM_TITLE, '52: Wastewater properly disposed'])

    def test_the_standard_pest_sentence_alone_is_no_sighting(self):
        """The department's sentence names every pest; with no words of the
        inspector's it ships as the registered item title: pest chip, no F."""
        rep = _rep(items=[(38, 'out', [PESTS + ' CORRECTED ON SITE.'], [])])
        lines = dp._dvs_lines(rep)[0]
        self.assertEqual([line[2] for line in lines], ['38: ' + dp.MHD_PEST_ITEM_TITLE])
        text = dp.build_violation_text(lines)
        self.assertFalse(dp.has_active_pest_or_sewage(text))
        self.assertEqual(jev_reader.cited_pest_item(lines[0][2].split(': ', 1)[1]), 'pests_unspecified')

    def test_the_inspectors_own_pest_words_reach_the_text_rule(self):
        rep = _rep(items=[(38, 'out', [PESTS + ' (Fresh mouse droppings on the dry storage shelves.)'], [])])
        lines = dp._dvs_lines(rep)[0]
        self.assertEqual(lines[0][2], '38: Fresh mouse droppings on the dry storage shelves.')
        self.assertTrue(dp.has_active_pest_or_sewage(dp.build_violation_text(lines)))

    def test_standard_sentences_that_name_a_route_are_reworded(self):
        for sentence, shipped in (
                ('Outer openings of the food establishment are not protected against the entry of insects and '
                 'rodents.', 'Outer openings of the food establishment are not sealed or screened.'),
                ('Dead or trapped pests are not removed from traps at a frequency that prevents accumulation.',
                 'Dead or trapped pests are not being removed often enough.'),
                ('Rodent bait is not contained in a covered, tamper-resistant bait station.',
                 'Bait is not contained in a covered, tamper-resistant bait station.')):
            self.assertEqual(dp._dvs_sentence(sentence), shipped)
            self.assertFalse(dp.has_active_pest_or_sewage(shipped), shipped)

    def test_a_blank_the_inspector_left_unfilled_is_not_shipped(self):
        self.assertEqual(dp._dvs_sentence('Food is stored uncovered in the (SPECIFY AREA).'),
                         'Food is stored uncovered.')
        self.assertEqual(dp._dvs_sentence('The [EQUIPMENT] is not clean to sight and touch.'),
                         'The equipment is not clean to sight and touch.')
        self.assertNotIn('SPECIFY', dp._dvs_sentence('The (SPECIFY EQUIPMENT) is in poor repair.'))

    def test_a_mark_is_said_once(self):
        rep = _rep(items=[(22, 'out', [COLD + ' (Made-up reading; corrected on site by moving it to the '
                                              'walk-in.) CORRECTED ON SITE.'], [])])
        line = dp._dvs_lines(rep)[0][0][2]
        self.assertEqual(line.lower().count('corrected on site'), 1)

    def test_a_phone_number_in_the_words_is_cut(self):
        rep = _rep(items=[(55, 'out', ['Floors are not clean. (Call ( 801 ) 555-0100 when the drain is fixed, '
                                       'floor by the mop sink is flooded.)'], [])])
        line = dp._dvs_lines(rep)[0][0][2]
        self.assertNotIn('555', line)
        self.assertIn('mop sink', line)


class Notes(unittest.TestCase):

    def test_comments_ship_as_notes(self):
        rep = _rep(items=[
            (1, 'in', [], ['Floors were clean under the fryers today.']),
            (22, 'out', [COLD + ' (Made-up reading of 46 F.)'], ['Cooler to be serviced this week.'])],
            comments=['Thank you for your time. A critical item inspection will be conducted within 10 days.',
                      'The walk-in cooler was repaired during the inspection.'])
        notes = dp._dvs_notes(rep)
        self.assertTrue(all(n[0] == dp.NOTE_CATEGORY for n in notes))
        by_text = {n[2]: n[1] for n in notes}
        self.assertEqual(by_text['Cooler to be serviced this week.'], dp.NOTE_TIER_ON_CITED)
        self.assertEqual(by_text['Floors were clean under the fryers today.'], dp.NOTE_TIER)
        self.assertEqual(by_text['The walk-in cooler was repaired during the inspection.'], dp.NOTE_TIER)
        self.assertFalse(any('critical item inspection' in t.lower() for t in by_text))

    def test_contacts_and_standard_closing_sentences_never_ship(self):
        rep = _rep(comments=['Please contact our office with any questions.',
                             'Questions can go to food.program@example.org or ( 801 ) 555-0100.',
                             'You must schedule a follow-up within 14 days.',
                             'Failure to comply may result in further enforcement.',
                             'The dish machine was reaching 180 F at the final rinse.'])
        self.assertEqual([n[2] for n in dp._dvs_notes(rep)],
                         ['The dish machine was reaching 180 F at the final rinse.'])

    def test_no_overall_comments_is_no_note(self):
        self.assertEqual(dp._dvs_notes(_rep()), [])
        rec, _why = _record()
        self.assertEqual(rec['violations'], [])
        self.assertEqual(rec['risk_score'], 100)


class Records(unittest.TestCase):

    def test_a_routine_report(self):
        rec, why = _record(items=[(22, 'out', [COLD + ' (Made-up reading of 46 F.)'], [])])
        self.assertEqual(why, '')
        self.assertEqual((rec['name'], rec['address'], rec['city'], rec['state'], rec['zip']),
                         ('Sample Diner', '100 N Main St', 'Layton', 'UT', '84041'))
        self.assertEqual(rec['inspection_date'], '2026-11-10')
        self.assertEqual(rec['inspection_type'], 'Routine')
        self.assertEqual(rec['results'], 'Meets Minimum Standards')
        self.assertEqual(rec['risk_score'], 98)
        self.assertIsNone(rec['original_score'])
        self.assertEqual(rec['source'], dp.DVS_SOURCE)
        self.assertEqual(rec['source_id'], 'dvs_FEP-25-00001_20261110')
        self.assertEqual(rec['source_url'], dp.DVS_BASE + 'GeneralProperty/LicenseeDetail.aspx?'
                                            'LicenseeNumber=FEP-25-00001&LicenseeType=Inspection')
        self.assertEqual(rec['facility_type'], 'Food Establishment - Risk 2')
        self.assertEqual(rec['facility_kind'], '')
        self.assertEqual(rec['metro'], '')
        self.assertNotIn('followup_status', rec)

    def test_follow_up_needed_is_shown_and_caps_nothing(self):
        for result in ('Critical Item Inspection Needed', 'Follow-Up Inspection Needed'):
            rec, _why = _record(result=result, items=[(47, 'out', [SURFACES + ' (Made-up worn board.)'], [])])
            self.assertEqual((rec['risk_score'], rec['results']), (99, result))

    def test_a_suspended_permit_is_an_f(self):
        rec, why = _record(result='Permit Suspended', items=[
            (52, 'out', ['*Sewage is not disposed of through an approved system. (Sewage is backing up through '
                         'the kitchen floor drain.) MAJOR.'], [])])
        self.assertEqual(why, '')
        self.assertEqual(rec['results'], 'Closed')
        self.assertEqual(rec['risk_score'], dp.VERDICT_FAIL_RISK_CAP)
        self.assertEqual(rec['priority_violations'], 1)
        low, _why = _record(result='Permit Suspended', items=[
            (n, 'out', ['*' + COLD + ' (Made-up reading number %d.) MAJOR.' % n], []) for n in range(15, 24)])
        self.assertEqual(low['risk_score'], 55)
        self.assertEqual(low['results'], 'Closed')

    def test_a_suspension_on_a_follow_up_visit_ships_as_the_closure(self):
        rec, why = _record(kind='FOLLOW-UP', result='Permit Suspended', items=[
            (22, 'out', ['*' + COLD + ' (No working refrigeration; all food above 50 F.) MAJOR.'], [])])
        self.assertEqual(why, '')
        self.assertEqual((rec['inspection_type'], rec['results'], rec['risk_score']), ('Follow-Up', 'Closed', 65))

    def test_a_suspension_for_a_fire_changes_no_grade(self):
        fire = dict(result='Permit Suspended',
                    comments=['Permit suspended due to a kitchen fire last night; the building is being repaired.'])
        rec, why = _record(**fire)
        self.assertEqual(why, '')
        self.assertEqual((rec['risk_score'], rec['results']), (100, 'Permit Suspended'))
        rec, why = _record(kind='FOLLOW-UP', **fire)
        self.assertIsNone(rec)
        self.assertEqual(why, 'a suspension for a fire or building work')

    def test_a_suspension_that_names_no_reason_ships_nothing(self):
        rec, why = _record(result='Permit Suspended')
        self.assertIsNone(rec)
        self.assertEqual(why, 'a suspension that names no reason')

    def test_a_reinstated_permit_is_the_reopening(self):
        rec, why = _record(kind='FOLLOW-UP', result='Permit Reinstated')
        self.assertEqual(why, '')
        self.assertEqual(rec['followup_status'], dp.REOPENING_STATUS)
        self.assertEqual(rec['results'], 'Cleared to reopen')
        self.assertIsNone(rec['risk_score'])
        self.assertEqual(rec['source_url'], dp.DVS_SEARCH_PAGE)
        self.assertIsNotNone(dp._d1_followup_row('abc123', rec))

    def test_a_follow_up_that_finds_everything_corrected(self):
        for kind, shown in (('CRITICAL ITEM', 'Critical Item'), ('FOLLOW-UP', 'Follow-Up')):
            rec, why = _record(kind=kind, items=[(22, 'in', [], [])])
            self.assertEqual(why, '')
            self.assertEqual((rec['followup_status'], rec['results'], rec['inspection_type']),
                             ('violations_corrected', 'Violations corrected', shown))
            self.assertIsNotNone(dp._d1_followup_row('abc123', rec))

    def test_any_other_follow_up_report_ships_nothing(self):
        for kw in (dict(kind='CRITICAL ITEM', items=[(22, 'out', [COLD + ' (Made-up reading.)'], [])]),
                   dict(kind='CRITICAL ITEM', result='Critical Item Inspection Needed'),
                   dict(kind='FOLLOW-UP', result='Follow-Up Inspection Needed')):
            rec, why = _record(**kw)
            self.assertIsNone(rec)
            self.assertEqual(why, 'a follow-up report that is not graded')

    def test_a_pre_opening_report_ships_nothing(self):
        for kw in (dict(kind='PRE-OPENING', result='Permit Approved'),
                   dict(kind='PRE-OPENING', result='Permit Not-Approved'),
                   dict(kind='ROUTINE', result='Permit Approved')):
            self.assertEqual(_record(**kw), (None, 'a pre-opening report'))

    def test_a_kind_or_result_the_reader_does_not_know(self):
        self.assertEqual(_record(kind='COMPLAINT'), (None, 'unknown kind: COMPLAINT'))
        self.assertEqual(_record(result='Conditionally Approved'), (None, 'unknown result: Conditionally Approved'))

    def test_kitchens_are_tagged(self):
        rec, _why = _record(type_='SCHOOL FOOD ESTABLISHMENT')
        self.assertEqual((rec['facility_kind'], rec['facility_type']), ('school', 'School Food Establishment'))
        rec, _why = _record(place=dict(PLACE, name='Maple Grove Elementary School'))
        self.assertEqual(rec['facility_kind'], 'school')
        rec, _why = _record(place=dict(PLACE, name='Juniper Ridge Care Center'))
        self.assertEqual(rec['facility_kind'], 'care')

    def test_a_kitchens_only_read_ships_only_kitchens(self):
        with mock.patch.dict(os.environ, {'BACKFILL_KINDS_ONLY': '1', 'BACKFILL_UNTIL_DATE': '2026-12-31'}):
            self.assertEqual(_record(), (None, 'no kind (a kitchens-only read)'))
            rec, _why = _record(type_='SCHOOL FOOD ESTABLISHMENT')
            self.assertEqual(rec['facility_kind'], 'school')

    def test_a_report_filed_twice_ships_once(self):
        first = _rep(items=[(47, 'out', [SURFACES + ' (Made-up first filing.)'], [])])
        first['stamp'] = '20261110101500'
        second = _rep()
        second['stamp'] = '20261112090000'
        records, skipped = dp._dvs_records(dict(PLACE), [first, second])
        self.assertEqual([r['risk_score'] for r in records], [100])
        self.assertFalse(skipped)

    def test_a_routine_visit_and_its_same_day_follow_up_are_two_reports(self):
        routine = _rep(items=[(22, 'out', [COLD + ' (Made-up reading.)'], [])])
        followup = _rep(kind='CRITICAL ITEM', items=[(22, 'in', [], [])])
        records, skipped = dp._dvs_records(dict(PLACE), [followup, routine])
        self.assertEqual([r['inspection_type'] for r in records], ['Routine', 'Critical Item'])
        self.assertEqual(records[0]['source_id'], records[1]['source_id'])
        ids = {dp._d1_report_identity('abc123', r)[0] for r in records}
        self.assertEqual(len(ids), 2)


class Names(unittest.TestCase):

    def test_names(self):
        for typed, shipped in (('SAMPLE DINER', 'Sample Diner'),
                               ('SAMPLE DINER LLC', 'Sample Diner'),
                               ('SAMPLE FOODS INC. #12', 'Sample Foods #12'),
                               ('ALDER HOLDINGS LLC DBA ALDER STREET GRILL', 'Alder Street Grill'),
                               ('MCALDER BURGERS', 'McAlder Burgers'),
                               ('IHOP #404', 'IHOP #404'),
                               ('ALDER BBQ', 'Alder BBQ'),
                               ('Alder & Birch Cafe', 'Alder & Birch Cafe'),
                               ('SAMPLE CAFE (EAST))', 'Sample Cafe (East)'),
                               ('null', '')):
            self.assertEqual(dp._dvs_name(typed), shipped, typed)

    def test_towns(self):
        for typed, town in (('LAYTON', 'Layton'), ('N SALT LAKE', 'North Salt Lake'), ('NSL', 'North Salt Lake'),
                            ('W BOUNTIFUL', 'West Bountiful'), ('Kaysvile', 'Kaysville'),
                            ('HILL AIR FORCE BASE', 'Hill AFB'), ('WOODS CROSS', 'Woods Cross'),
                            ('OGDEN', 'Ogden'), ('null', ''), ('', '')):
            self.assertEqual(dp._dvs_town(typed), town, typed)

    def test_the_lists_address_cell(self):
        self.assertEqual(dp._dvs_listed_address('100 N MAIN ST<br/> LAYTON UT 84041'),
                         ('100 N Main St', 'Layton', '84041'))
        self.assertEqual(dp._dvs_listed_address('250 W 200 S STE 4      BOUNTIFUL UT 84010-1234'),
                         ('250 W 200 S Ste 4', 'Bountiful', '84010'))
        self.assertEqual(dp._dvs_listed_address('75 E CENTER ST<br/> null UT null'), ('75 E Center St', '', ''))
        self.assertEqual(dp._dvs_listed_address('null<br/> null null null'), ('', '', ''))
        self.assertEqual(dp._dvs_listed_address(''), ('', '', ''))

    def test_a_reports_address_line(self):
        self.assertEqual(dp._dvs_report_address('100 N Main St, Layton, UT 84041'),
                         ('100 N Main St', 'Layton', '84041'))
        self.assertEqual(dp._dvs_report_address('300 S STATE ST STE B, CLEARFIELD UT'),
                         ('300 S State St Ste B', 'Clearfield', ''))
        self.assertEqual(dp._dvs_report_address('somewhere'), ('', '', ''))

    def test_a_part_the_list_leaves_out_comes_from_the_newest_report(self):
        old = _rep(address='1 Old Rd, Sunset, UT 84015', date='March 2, 2026')
        new = _rep(address='75 E Center St, Kaysville, UT 84037', date='November 10, 2026')
        place, why = dp._dvs_place('PR0001234', 'SAMPLE DINER', '75 E CENTER ST<br/> null UT null', [old, new])
        self.assertEqual(why, '')
        self.assertEqual(place, {'licence': 'PR0001234', 'name': 'Sample Diner', 'street': '75 E Center St',
                                 'city': 'Kaysville', 'zip': '84037'})
        place, _why = dp._dvs_place('PR0001234', 'SAMPLE DINER', '75 E CENTER ST<br/> KAYSVILLE UT null', [new])
        self.assertEqual(place['zip'], '84037')
        place, _why = dp._dvs_place('PR0001234', 'SAMPLE DINER', '75 E CENTER ST<br/> LAYTON UT null', [new])
        self.assertEqual((place['city'], place['zip']), ('Layton', ''))
        self.assertEqual(dp._dvs_place('PR0001234', 'null', '75 E CENTER ST<br/> LAYTON UT 84041',
                                       [_rep(name='BIRCH BAKERY')])[0]['name'], 'Birch Bakery')
        self.assertEqual(dp._dvs_place('PR0001234', 'SAMPLE DINER', 'null<br/> null null null',
                                       [_rep(address='no address on file')]), (None, 'no address'))

    def test_names_that_ship(self):
        for name in ('SAMPLE DINER', 'ALDER STREET GRILL', 'BIRCH BAKERY & CAFE', 'MAPLE GROVE ELEMENTARY SCHOOL',
                     'JUNIPER RIDGE CARE CENTER', 'CEDAR HOLLOW CHILD CARE', 'ASPEN CATERING & DELI',
                     'SPRUCE HOTEL BAR & GRILL', 'LARCH GOLF COURSE GRILL'):
            self.assertEqual(dp._dvs_name_out(name), '', name)

    def test_names_left_out(self):
        for name, why in (('CEDAR COMMUNITY POOL', 'a pool, hall or hotel by name'),
                          ('ALDER RECREATION CENTER', 'a pool, hall or hotel by name'),
                          ('BIRCH EVENT CENTER', 'a pool, hall or hotel by name'),
                          ('null', 'no name'),
                          ('Alderson, Pat', "filed under a person's name")):
            self.assertEqual(dp._dvs_name_out(name), why, name)
        for name in ('SPRUCE COUNTY JAIL', 'MAPLE FOOD PANTRY', 'ASPEN CATERING', 'JUNIPER INN & SUITES',
                     'LARCH LITTLE LEAGUE CONCESSIONS', 'CEDAR SMOKE SHOP'):
            self.assertTrue(dp._dvs_name_out(name), name)


# --- the site's pages -----------------------------------------------------

GRID_ID = 'ctl00_PlaceHolderMain_refLicenseeList_gdvRefLicenseeList'
GRID_NAME = 'ctl00$PlaceHolderMain$refLicenseeList$gdvRefLicenseeList'


def _post_back(target):
    return "javascript:__doPostBack(&#39;%s&#39;,&#39;&#39;)" % target


def grid_page(rows, more=False):
    """A result page: rows [(typed name, address cell)], ten at most."""
    out = ['<html><body><form>', '<input type="hidden" name="__VIEWSTATE" id="__VIEWSTATE" value="vs1" />',
           f'<table id="{GRID_ID}">',
           f'<tr><th><a href="{_post_back(GRID_NAME + "$ctl01$lnkBusinessNameHeader")}">Establishment Name</a></th></tr>']
    for i, (name, cell) in enumerate(rows, 2):
        ctl = 'ctl%02d' % i
        out.append(f'<tr><td><a id="{GRID_ID}_{ctl}_lnkBusinessName" '
                   f'href="{_post_back(GRID_NAME + "$" + ctl + "$lnkBusinessName")}">{html.escape(name)}</a></td>'
                   f'<td><span id="{GRID_ID}_{ctl}_lblAddress">{cell}</span></td></tr>')
    out.append('<tr><td>')
    out.append(f'<a href="{_post_back(GRID_NAME + "$ctl13$ctl01")}">&lt; Prev</a> <span>1</span> '
               f'<a href="{_post_back(GRID_NAME + "$ctl13$ctl03")}">2</a>')
    if more:
        out.append(f'<a href="{_post_back(GRID_NAME + "$ctl13$ctl05")}">Next &gt;</a>')
    out.append(f'</td></tr></table><a href="{_post_back(GRID_NAME + "$ctl13$btnExport")}">Download results</a>')
    out.append('</form></body></html>')
    return '\n'.join(out)


def licensee_page(licence):
    """A licensee's own page: the header the site prints above its details."""
    return ('<html><body><span id="ctl00_PlaceHolderMain_lblResult"><table role=\'presentation\'><tr>'
            f'<td>Inspection,</td><td>License Number:</td><td>{html.escape(licence)}</td></tr></table></span>'
            '<span>Establishment Name:</span></body></html>')


def files_page(licence, names):
    """A licensee's attachments page listing `names`."""
    out = ['<html><body><form>', '<input type="hidden" name="__VIEWSTATE" id="__VIEWSTATE" value="vs2" />',
           f'<input type="hidden" name="licence" value="{html.escape(licence)}" />',
           '<table id="attachmentList_gdvAttachmentList">']
    for i, name in enumerate(names, 2):
        ctl = 'ctl%02d' % i
        out.append(f'<tr><td><a id="attachmentList_gdvAttachmentList_{ctl}_lnkFileName" '
                   f'href="{_post_back("attachmentList$gdvAttachmentList$" + ctl + "$lnkFileName")}">'
                   f'<span id="attachmentList_gdvAttachmentList_{ctl}_lblName">{name}</span></a></td></tr>')
    out.append('</table></form></body></html>')
    return '\n'.join(out)


class Pages(unittest.TestCase):

    def test_a_result_page(self):
        page = grid_page([('SAMPLE DINER', '100 N MAIN ST<br/> LAYTON UT 84041'),
                          ('ALDER &amp; BIRCH CAFE'.replace('&amp;', '&'), '5 S 100 W<br/> SUNSET UT 84015')], more=True)
        self.assertEqual(dp._dvs_grid_rows(page),
                         [('ctl02', 'SAMPLE DINER', '100 N MAIN ST<br/> LAYTON UT 84041'),
                          ('ctl03', 'ALDER & BIRCH CAFE', '5 S 100 W<br/> SUNSET UT 84015')])
        labels = [' '.join(html.unescape(re.sub(r'<[^>]+>', '', m.group(2))).split())
                  for m in dp.DVS_PAGER_RE.finditer(page)]
        self.assertEqual(labels, ['< Prev', '2', 'Next >'])
        self.assertTrue(dp.DVS_EXPORT_TARGET_RE.search(page).group(1).endswith('btnExport'))

    def test_the_files_of_a_licensee(self):
        page = files_page('FEP-25-00001', ['public_inspection_report_20261110_101500.pdf', 'floor_plan.pdf',
                                           'Public_Inspection_Report_20250402_143000.PDF',
                                           'public_inspection_report_20269999_000000.pdf'])
        self.assertEqual(dp._dvs_files(page),
                         [('2026-11-10', '20261110101500', 'attachmentList$gdvAttachmentList$ctl02$lnkFileName'),
                          ('2025-04-02', '20250402143000', 'attachmentList$gdvAttachmentList$ctl04$lnkFileName')])
        self.assertEqual(dp._dvs_files(files_page('FEP-25-00001', [])), [])


# --- the crawl --------------------------------------------------------------

class _Response:
    def __init__(self, status=200, text='', headers=None, content=None):
        self.status_code = status
        self.text = text
        self.headers = headers or {}
        self.content = content if content is not None else text.encode('latin-1', 'replace')


class _Site:
    """The county's site as the crawl sees it: licensees
    [(licence, typed name, address cell, [(file name, PDF bytes)])]."""

    def __init__(self, licensees):
        self.licensees = licensees
        self.sessions = 0
        self.searches = []
        self.opened = []
        self.downloads = []
        self.block_list = False        # the licensee list is refused
        self.block_after = None        # sessions served before the site refuses one
        self.fail_search = set()       # first characters whose search does not answer
        self.fail_home_after = None    # sessions served before the home page stops answering
        self.lost = set()              # file names that never download
        self.hide = set()              # licences the searches no longer list
        self.no_page = set()           # licences the site opens no page of their own for

    def by_licence(self, licence):
        return next(x for x in self.licensees if x[0] == licence)

    def session_class(site):
        class _FakeSession:
            def __init__(self):
                if site.block_after is not None and site.sessions >= site.block_after:
                    raise dp._DnvBlocked('HTTP 403 challenge')
                if site.fail_home_after is not None and site.sessions >= site.fail_home_after:
                    raise RuntimeError('home page HTTP 502')
                site.sessions += 1
                self.rows, self.at = [], 0

            def export(self):
                if site.block_list:
                    raise dp._DnvBlocked('HTTP 403 challenge')
                return [{'Establishment Name': name, 'Address': cell.replace('<br/>', '     ')}
                        for (_lic, name, cell, _files) in site.licensees]

            def search(self, query):
                site.searches.append(query)
                first = query.rstrip('%').upper()
                if first in site.fail_search:
                    raise RuntimeError('search page HTTP 200')
                self.rows = [x for x in site.licensees if x[1].upper().startswith(first) and x[0] not in site.hide]
                self.at = 0
                if len(self.rows) == 1:
                    return None, _Response(302, headers={
                        'Location': f'LicenseeDetail.aspx?LicenseeNumber={self.rows[0][0]}&LicenseeType=Inspection'})
                return self._page(), None

            def _page(self):
                rows = self.rows[self.at:self.at + 10]
                return grid_page([(x[1], x[2]) for x in rows], more=self.at + 10 < len(self.rows))

            def _files(self, licence):
                site.opened.append(licence)
                if licence in site.no_page:
                    return licence, None
                return licence, files_page(licence, [name for name, _data in site.by_licence(licence)[3]])

            def open_row(self, page, ctl):
                return self._files(self.rows[self.at + int(ctl[3:]) - 2][0])

            def open_detail(self, r):
                return self._files(re.search(r'LicenseeNumber=([^&]*)', r.headers['Location']).group(1))

            def download(self, page, target):
                licence = html.unescape(re.search(r'name="licence" value="([^"]*)"', page).group(1))
                name, data = site.by_licence(licence)[3][int(re.search(r'ctl(\d+)\$lnkFileName', target).group(1)) - 2]
                site.downloads.append(name)
                return b'' if name in site.lost else data

            def next_page(self, page):
                if self.at + 10 >= len(self.rows):
                    return None
                self.at += 10
                return self._page()
        return _FakeSession


def _file(day, **kw):
    """(file name, report PDF) of a report filed two days after `day`."""
    d = dp.datetime.strptime(day, '%Y-%m-%d')
    filed = d + dp.timedelta(days=2)
    kw.setdefault('date', d.strftime('%B ') + str(d.day) + d.strftime(', %Y'))
    return f"public_inspection_report_{filed.strftime('%Y%m%d')}_101500.pdf", report(**kw)


def _county():
    """Fourteen made-up licensees: twelve under A (two result pages), one
    under B (the site opens a single result itself) and two under C."""
    cell = '{} N MAIN ST<br/> LAYTON UT 84041'
    a = [(f'FEP-25-{n:05d}', f'ALDER CAFE #{n}', cell.format(100 + n), []) for n in range(1, 13)]
    a[0] = (a[0][0], a[0][1], a[0][2], [
        _file('2026-11-10', name='ALDER CAFE #1', items=[(22, 'out', [COLD + ' (Made-up reading of 46 F.)'], [])]),
        _file('2026-08-03', name='ALDER CAFE #1')])
    a[10] = (a[10][0], a[10][1], a[10][2], [_file('2026-11-20', name='ALDER CAFE #11', permit=a[10][0])])
    a[5] = (a[5][0], 'ALDER COMMUNITY POOL', a[5][2],
            [_file('2026-11-18', name='ALDER COMMUNITY POOL', permit=a[5][0])])
    b = [('PR0000101', 'BIRCH ELEMENTARY SCHOOL', '20 W 300 S<br/> KAYSVILLE UT 84037',
          [_file('2026-11-12', name='BIRCH ELEMENTARY SCHOOL', type_='SCHOOL FOOD ESTABLISHMENT',
                 permit='PR0000101')])]
    c = [('PR0000201', 'CEDAR GRILL', '7 E CENTER ST<br/> BOUNTIFUL UT 84010',
          [_file('2026-11-05', name='CEDAR GRILL', kind='CRITICAL ITEM', items=[(22, 'in', [], [])],
                 permit='PR0000201')]),
         ('PR0000202', 'CEDAR STREET TACOS', '9 E CENTER ST<br/> BOUNTIFUL UT 84010', [])]
    return _Site(a + b + c)


class Fetch(unittest.TestCase):

    def setUp(self):
        dp._FRESHNESS_HOLDS.pop(dp.DVS_SOURCE, None)
        dp._GROUP_STATUS.pop(dp.DVS_GROUP, None)

    tearDown = setUp

    def _fetch(self, site, since='2026-10-25', limit=None, env=None):
        with mock.patch.object(dp, '_DvsSession', site.session_class()), \
                mock.patch.object(dp, 'DVS_MIN_ROSTER', 1), \
                mock.patch.object(dp, 'DVS_WORKERS', 1), \
                mock.patch.object(dp, '_past_deadline', lambda: False), \
                mock.patch.object(dp.time, 'sleep'), \
                mock.patch.dict(os.environ, env or {}):
            os.environ.pop('BACKFILL_UNTIL_DATE', None) if not env else None
            return dp.fetch_davis(since_date=since, limit=limit)

    def test_ships_the_reports_filed_in_the_window(self):
        site = _county()
        with mock.patch.object(dp, 'datetime', _Clock):
            out = self._fetch(site)
        self.assertEqual([(r['name'], r['inspection_date'], r['inspection_type']) for r in out],
                         [('Cedar Grill', '2026-11-05', 'Critical Item'),
                          ('Alder Cafe #1', '2026-11-10', 'Routine'),
                          ('Birch Elementary School', '2026-11-12', 'Routine'),
                          ('Alder Cafe #11', '2026-11-20', 'Routine')])
        self.assertEqual(out[0]['followup_status'], 'violations_corrected')
        self.assertEqual(out[1]['risk_score'], 98)
        self.assertEqual(out[2]['facility_kind'], 'school')
        # largest slice first; every licensee opened once, the pool never
        self.assertEqual(site.searches, ['A%', 'C%', 'B%'])
        self.assertEqual(len(site.opened), len(set(site.opened)))
        self.assertEqual(len(site.opened), 14)
        self.assertNotIn('FEP-25-00006', site.opened)
        # the August report is before the window and is not downloaded
        self.assertEqual(len(site.downloads), 4)
        self.assertNotIn(dp.DVS_GROUP, dp._GROUP_STATUS)
        self.assertNotIn(dp.DVS_SOURCE, dp._FRESHNESS_HOLDS)

    def test_a_home_kitchen_ships_nothing_and_is_not_an_unread_report(self):
        cell = '{} N MAIN ST<br/> LAYTON UT 84041'
        site = _Site([('MICP-25-00001', 'DOGWOOD SCONES', cell.format(5),
                       [_file('2026-11-10', name='DOGWOOD SCONES', type_='MICROENTERPRISE HOME KITCHEN',
                              permit='MICP-25-00001')]),
                      ('PR0000301', 'DOGWOOD GRILL', cell.format(7),
                       [_file('2026-11-11', name='DOGWOOD GRILL', permit='PR0000301')])])
        with mock.patch.object(dp, 'datetime', _Clock), self.assertLogs(dp.log, 'INFO') as logs:
            out = self._fetch(site)
        self.assertEqual([r['name'] for r in out], ['Dogwood Grill'])
        self.assertTrue(any('1 permit type microenterprise home kitchen' in line for line in logs.output))
        self.assertFalse(any('unread reports' in line for line in logs.output))
        self.assertNotIn(dp.DVS_GROUP, dp._GROUP_STATUS)
        self.assertNotIn(dp.DVS_SOURCE, dp._FRESHNESS_HOLDS)

    def test_a_licensee_the_site_opens_no_page_for_is_never_read(self):
        """The site showed the licensee opened before, and its files: the
        live read of 2026-12-14 shipped three reports under another
        business's name that way."""
        site = _county()
        site.no_page = {'FEP-25-00011', 'PR0000101'}      # a row of a list, and a single result
        with mock.patch.object(dp, 'datetime', _Clock), self.assertLogs(dp.log, 'INFO') as logs:
            out = self._fetch(site)
        self.assertEqual([r['name'] for r in out], ['Cedar Grill', 'Alder Cafe #1'])
        self.assertEqual(len(site.downloads), 2)
        self.assertTrue(any('2 with no page of its own on the site' in line for line in logs.output))
        # the site's doing, the same next week: no hold, no red run
        self.assertNotIn(dp.DVS_GROUP, dp._GROUP_STATUS)
        self.assertNotIn(dp.DVS_SOURCE, dp._FRESHNESS_HOLDS)

    def test_a_report_printing_another_licence_is_unread(self):
        cell = '{} N MAIN ST<br/> LAYTON UT 84041'
        site = _Site([('PR0000301', 'DOGWOOD GRILL', cell.format(7),
                       [_file('2026-11-11', name='DOGWOOD GRILL', permit='PR0000999'),
                        _file('2026-11-12', name='DOGWOOD GRILL', permit=''),
                        _file('2026-11-13', name='DOGWOOD GRILL', permit='pr-0000301')]),
                      ('PR0000302', 'DOGWOOD TACOS', cell.format(9), [])])
        with mock.patch.object(dp, 'datetime', _Clock), self.assertLogs(dp.log, 'INFO') as logs:
            out = self._fetch(site)
        # the licence is compared by its letters and digits
        self.assertEqual([(r['name'], r['inspection_date']) for r in out], [('Dogwood Grill', '2026-11-13')])
        text = '\n'.join(logs.output)
        self.assertIn("another licensee's report", text)
        self.assertIn('no permit number', text)

    def test_the_window_is_by_the_day_a_report_was_filed(self):
        site = _county()
        with mock.patch.object(dp, 'datetime', _Clock):
            out = self._fetch(site, since='2026-08-01')
        self.assertIn(('Alder Cafe #1', '2026-08-03'), [(r['name'], r['inspection_date']) for r in out])
        self.assertEqual(len(site.downloads), 5)

    def test_a_weekly_window_reaches_back_thirty_days(self):
        site = _county()
        with mock.patch.object(dp, 'datetime', _Clock):
            out = self._fetch(site, since='2026-12-10')
        # today is 2026-12-14: the window starts 2026-11-14, the day Birch's
        # report was filed, and a window's first day is inside it
        self.assertEqual([r['name'] for r in out], ['Birch Elementary School', 'Alder Cafe #11'])
        self.assertEqual(len(site.downloads), 2)

    def test_a_backfill_chunk_ends_at_its_until_date(self):
        site = _county()
        with mock.patch.object(dp, 'datetime', _Clock):
            out = self._fetch(site, since='2026-08-01', env={'BACKFILL_UNTIL_DATE': '2026-11-11'})
        self.assertEqual([(r['name'], r['inspection_date']) for r in out],
                         [('Alder Cafe #1', '2026-08-03'), ('Cedar Grill', '2026-11-05'),
                          ('Alder Cafe #1', '2026-11-10')])
        self.assertNotIn(dp.DVS_SOURCE, dp._FRESHNESS_HOLDS)

    def test_a_test_run_reads_the_smallest_searches(self):
        site = _county()
        with mock.patch.object(dp, 'datetime', _Clock):
            out = self._fetch(site, since=None, limit=2)
        self.assertEqual(site.searches, ['B%', 'C%', 'A%'][:len(site.searches)])
        self.assertLessEqual(len(out), 2)

    def test_a_refused_list_ships_nothing_and_holds(self):
        site = _county()
        site.block_list = True
        with mock.patch.object(dp, 'datetime', _Clock):
            out = self._fetch(site)
        self.assertEqual(out, [])
        self.assertEqual(dp._GROUP_STATUS[dp.DVS_GROUP][0], 'blocked')
        self.assertEqual(site.searches, [])
        self.assertEqual(list(dp._FRESHNESS_HOLDS[dp.DVS_SOURCE].values()), [(False, False)])

    def test_a_refusal_mid_run_stops_the_run(self):
        site = _county()
        site.block_after = 2            # the list's session and the first search's
        with mock.patch.object(dp, 'datetime', _Clock):
            out = self._fetch(site)
        self.assertEqual([r['name'] for r in out], ['Alder Cafe #1', 'Alder Cafe #11'])
        self.assertEqual(dp._GROUP_STATUS[dp.DVS_GROUP][0], 'blocked')
        self.assertEqual(site.searches, ['A%'])
        self.assertTrue(all(not counted for counted, _adv in dp._FRESHNESS_HOLDS[dp.DVS_SOURCE].values()))

    def test_a_report_that_does_not_download_is_held(self):
        site = _county()
        site.lost.add(site.by_licence('FEP-25-00011')[3][0][0])
        with mock.patch.object(dp, 'datetime', _Clock):
            out = self._fetch(site)
        self.assertNotIn('Alder Cafe #11', [r['name'] for r in out])
        self.assertEqual(len(out), 3)
        self.assertEqual(dp._GROUP_STATUS[dp.DVS_GROUP][0], 'error')
        holds = dp._FRESHNESS_HOLDS[dp.DVS_SOURCE]
        self.assertEqual(list(holds), ['2026-11-22|report:FEP-25-00011:20261122101500'])
        self.assertEqual(list(holds.values()), [(True, False)])
        self.assertEqual(site.downloads.count(site.by_licence('FEP-25-00011')[3][0][0]), dp.DVS_PDF_TRIES)

    def test_a_search_that_fails_is_held_and_the_rest_ship(self):
        site = _county()
        site.fail_search.add('C')
        with mock.patch.object(dp, 'datetime', _Clock):
            out = self._fetch(site)
        self.assertEqual([r['name'] for r in out], ['Alder Cafe #1', 'Birch Elementary School', 'Alder Cafe #11'])
        self.assertEqual(site.searches.count('C%'), dp.DVS_SLICE_TRIES)
        self.assertEqual(dp._GROUP_STATUS[dp.DVS_GROUP][0], 'error')
        holds = dp._FRESHNESS_HOLDS[dp.DVS_SOURCE]
        self.assertEqual([k.split('|')[1] for k in holds], ['slice:C'])
        self.assertEqual(list(holds.values()), [(True, False)])

    def test_a_site_that_stops_answering_is_an_outage_not_three_failures(self):
        """2026-12-14: the vendor's host answered 502 for every agency
        halfway through a read. Searches failing one after another stop the
        run, and nothing the outage cost is counted toward giving it up."""
        site = _Site(_county().licensees
                     + [('PR0000301', 'DOGWOOD DELI', '1 A ST<br/> SUNSET UT 84015', []),
                        ('PR0000302', 'DOGWOOD DINER', '2 A ST<br/> SUNSET UT 84015', []),
                        ('PR0000401', 'ELM STREET PIZZA', '3 A ST<br/> SUNSET UT 84015', []),
                        ('PR0000402', 'ELM TREE BAKERY', '4 A ST<br/> SUNSET UT 84015', [])])
        site.fail_home_after = 2        # the list's session and the first search's
        with mock.patch.object(dp, 'datetime', _Clock), mock.patch.object(dp, 'DVS_OUTAGE_MIN', 2):
            out = self._fetch(site)
        self.assertEqual([r['name'] for r in out], ['Alder Cafe #1', 'Alder Cafe #11'])
        self.assertEqual(site.searches, ['A%'])
        status, note = dp._GROUP_STATUS[dp.DVS_GROUP][:2]
        self.assertEqual(status, 'error')
        self.assertIn('stopped answering', note)
        holds = dp._FRESHNESS_HOLDS[dp.DVS_SOURCE]
        self.assertEqual(sorted(k.split('|')[1] for k in holds), ['cut', 'slice:C', 'slice:D'])
        self.assertTrue(all(not counted for counted, _adv in holds.values()))

    def test_a_licensee_gone_from_the_list_since_the_export_is_no_failure(self):
        site = _county()
        site.hide.add('FEP-25-00012')
        with mock.patch.object(dp, 'datetime', _Clock):
            out = self._fetch(site)
        self.assertEqual(len(out), 4)
        self.assertEqual(site.searches.count('A%'), 2)       # listed short, so read again: the same count
        self.assertEqual(len(site.opened), len(set(site.opened)))
        self.assertNotIn(dp.DVS_GROUP, dp._GROUP_STATUS)

    def test_a_short_list_raises(self):
        site = _county()
        with mock.patch.object(dp, '_DvsSession', site.session_class()), mock.patch.object(dp.time, 'sleep'):
            with self.assertRaises(RuntimeError):
                dp.fetch_davis(since_date='2026-11-01')
        self.assertEqual(site.searches, [])

    def test_a_list_that_does_not_read_is_tried_once_more(self):
        site = _county()
        calls = []
        real = site.session_class()

        class Flaky(real):
            def export(self):
                calls.append(1)
                if len(calls) == 1:
                    raise RuntimeError('export HTTP 502')
                return real.export(self)
        site.session_class = lambda: Flaky
        with mock.patch.object(dp, 'datetime', _Clock):
            out = self._fetch(site)
        self.assertEqual(len(calls), 2)
        self.assertEqual(len(out), 4)

    def test_reports_that_do_not_read_are_counted_and_raise_when_most(self):
        site = _county()
        bad = _pdf([[(-40, 30, True, 'SOME OTHER FORM')]])
        site.licensees[1] = site.licensees[1][:3] + ([('public_inspection_report_20261120_090000.pdf', bad)],)
        with mock.patch.object(dp, 'datetime', _Clock):
            out = self._fetch(site)
        self.assertEqual(len(out), 4)                         # logged, not held: it reads the same next week
        self.assertNotIn(dp.DVS_SOURCE, dp._FRESHNESS_HOLDS)
        for i in range(12):
            site.licensees[i] = site.licensees[i][:3] + (
                [('public_inspection_report_20261120_090000.pdf', bad)],)
        with mock.patch.object(dp, 'datetime', _Clock), mock.patch.object(dp, 'DVS_UNREAD_ERROR_MIN', 5):
            with self.assertRaises(RuntimeError):
                self._fetch(site)


class _Clock(dp.datetime):
    """2026-12-14, the day these fixtures are dated around."""

    @classmethod
    def now(cls, tz=None):
        return cls(2026, 12, 14, 9, 0, 0)


class SiteSession(unittest.TestCase):
    """_DvsSession against a fake requests.Session."""

    def _http(self, answers):
        calls = []

        class Http:
            def __init__(self):
                self.headers = {}

            def get(self, url, headers=None, timeout=None):
                calls.append(('GET', url, headers or {}, None))
                return answers(len(calls), 'GET', url, None)

            def post(self, url, data=None, headers=None, timeout=None, allow_redirects=True):
                calls.append(('POST', url, headers or {}, dict(data or {})))
                self.allow_redirects = allow_redirects
                return answers(len(calls), 'POST', url, data)
        return Http, calls

    def _open(self, answers):
        http, calls = self._http(answers)
        with mock.patch.object(dp.requests, 'Session', http), mock.patch.object(dp.time, 'sleep'):
            try:
                return dp._DvsSession(), calls, None
            except Exception as e:      # noqa: BLE001
                return None, calls, e

    def test_the_home_page_is_opened_first_and_a_refusal_ends_it(self):
        sess, calls, err = self._open(lambda n, m, url, data: _Response(200, '<html>home</html>'))
        self.assertIsNone(err)
        self.assertEqual([(c[0], c[1]) for c in calls], [('GET', dp.DVS_HOME)])
        self.assertIn('dinescores.com', sess.s.headers['User-Agent'])
        sess, calls, err = self._open(lambda n, m, url, data: _Response(403, 'Just a moment...'))
        self.assertIsInstance(err, dp._DnvBlocked)
        self.assertEqual(len(calls), 1)
        sess, calls, err = self._open(lambda n, m, url, data: _Response(502, 'Bad gateway'))
        self.assertIsInstance(err, RuntimeError)
        self.assertNotIsInstance(err, dp._DnvBlocked)
        self.assertEqual(len(calls), 1)

    def test_a_search_posts_the_licence_type_then_the_name(self):
        form = ('<html><form><input type="hidden" name="__VIEWSTATE" value="vs0" />'
                '<a id="ctl00_PlaceHolderMain_btnNewSearch">Search</a></form></html>')
        grid = grid_page([('ALDER CAFE #1', '101 N MAIN ST<br/> LAYTON UT 84041'),
                          ('ALDER CAFE #2', '102 N MAIN ST<br/> LAYTON UT 84041')])

        def answers(n, method, url, data):
            return {1: _Response(200, '<html>home</html>'), 2: _Response(200, form),
                    3: _Response(200, form.replace('vs0', 'vs00')), 4: _Response(200, grid)}[n]
        http, calls = self._http(answers)
        with mock.patch.object(dp.requests, 'Session', http), mock.patch.object(dp.time, 'sleep'):
            page, one = dp._DvsSession().search('A%')
        self.assertIsNone(one)
        self.assertEqual(len(dp._dvs_grid_rows(page)), 2)
        self.assertEqual([c[0] for c in calls], ['GET', 'GET', 'POST', 'POST'])
        self.assertEqual(calls[1][1], dp.DVS_SEARCH_PAGE)
        for call in calls[2:]:
            self.assertEqual(call[1], dp.DVS_SEARCH_PAGE)
            self.assertEqual(call[2], {'Referer': dp.DVS_SEARCH_PAGE, 'Origin': dp.DNV_ORIGIN})
            self.assertEqual(call[3][dp.DVS_FORM + 'ddlLicenseType'], 'Inspection')
            self.assertEqual(call[3][dp.DVS_FORM + 'txtBusiName'], 'A%')
        self.assertEqual(calls[2][3]['__EVENTTARGET'], dp.DVS_FORM + 'ddlLicenseType')
        self.assertEqual(calls[2][3]['__VIEWSTATE'], 'vs0')
        self.assertEqual(calls[3][3]['__EVENTTARGET'], dp.DVS_SEARCH_TARGET)
        self.assertEqual(calls[3][3]['__VIEWSTATE'], 'vs00')

    def test_a_search_page_without_its_form_is_a_failure_not_a_block(self):
        def answers(n, method, url, data):
            return _Response(200, '<html>home</html>') if n == 1 else _Response(200, '<html>maintenance</html>')
        http, calls = self._http(answers)
        with mock.patch.object(dp.requests, 'Session', http), mock.patch.object(dp.time, 'sleep'):
            with self.assertRaises(RuntimeError) as ctx:
                dp._DvsSession().search('A%')
        self.assertNotIsInstance(ctx.exception, dp._DnvBlocked)
        self.assertEqual(len(calls), 2)

    def test_a_challenge_mid_session_is_a_block_and_nothing_follows(self):
        def answers(n, method, url, data):
            if n == 1:
                return _Response(200, '<html>home</html>')
            return _Response(503, '<html>Just a moment...</html>', headers={'Cf-Mitigated': 'challenge'})
        http, calls = self._http(answers)
        with mock.patch.object(dp.requests, 'Session', http), mock.patch.object(dp.time, 'sleep'):
            with self.assertRaises(dp._DnvBlocked):
                dp._DvsSession().search('A%')
        self.assertEqual(len(calls), 2)

    def test_a_single_result_and_a_row_open_the_licensee_with_the_sites_own_referer(self):
        detail = dp.DVS_BASE + 'GeneralProperty/LicenseeDetail.aspx?LicenseeNumber=PR0000101&LicenseeType=Inspection'
        attachments = files_page('PR0000101', ['public_inspection_report_20261114_101500.pdf'])

        def answers(n, method, url, data):
            if n == 1:
                return _Response(200, '<html>home</html>')
            if method == 'GET' and 'LicenseeDetail.aspx' in url:
                return _Response(200, licensee_page('PR0000101'))
            if method == 'GET':
                return _Response(200, attachments)
            return _Response(200, '', content=report())
        http, calls = self._http(answers)
        with mock.patch.object(dp.requests, 'Session', http), mock.patch.object(dp.time, 'sleep'):
            sess = dp._DvsSession()
            redirect = _Response(302, headers={
                'Location': 'LicenseeDetail.aspx?LicenseeNumber=PR0000101&LicenseeType=Inspection'})
            licence, page = sess.open_detail(redirect)
            (day, stamp, target), = dp._dvs_files(page)
            data = sess.download(page, target)
        self.assertEqual(licence, 'PR0000101')
        self.assertEqual((calls[1][1], calls[1][2]), (detail, {'Referer': dp.DVS_SEARCH_PAGE}))
        self.assertEqual((calls[2][1], calls[2][2]), (dp.DVS_ATTACHMENTS, {'Referer': detail}))
        self.assertEqual(calls[3][0], 'POST')
        self.assertEqual(calls[3][1], dp.DVS_ATTACHMENTS)
        self.assertEqual(calls[3][3]['__EVENTTARGET'], target)
        self.assertEqual(calls[3][3]['__VIEWSTATE'], 'vs2')
        self.assertTrue(data.startswith(b'%PDF-'))
        self.assertEqual(dp._dvs_report(data)[1], '')

    def test_a_page_that_is_not_the_licensees_own_reads_no_files(self):
        """The page of the licensee the session opened before: no 'License
        Number:' line, or another licensee's. The files frame is not asked."""
        for body in ('<html><span>SAMPLE DINER</span> <a href="?LicenseeNumber=PR0000101">PR0000101</a></html>',
                     licensee_page('PR0000100') + '<!-- PR0000101 -->'):
            def answers(n, method, url, data, body=body):
                if n == 1:
                    return _Response(200, '<html>home</html>')
                return _Response(200, body)
            http, calls = self._http(answers)
            with mock.patch.object(dp.requests, 'Session', http), mock.patch.object(dp.time, 'sleep'):
                redirect = _Response(302, headers={
                    'Location': 'LicenseeDetail.aspx?LicenseeNumber=PR0000101&LicenseeType=Inspection'})
                self.assertEqual(dp._DvsSession().open_detail(redirect), ('PR0000101', None))
            self.assertEqual(len(calls), 2)

    def test_the_vendors_own_503_page_is_an_outage_not_a_challenge(self):
        """2026-12-14: the host answered 'HTTP Error 503. The service is
        unavailable.' for every agency, and Cloudflare adds its passive
        script to any HTML page it passes on."""
        down = ('<html><head><title>Service Unavailable</title></head><body><h2>Service Unavailable</h2>'
                '<p>HTTP Error 503. The service is unavailable.</p>'
                '<script>(function(){var a=document.createElement("script");'
                'a.src="/cdn-cgi/challenge-platform/scripts/jsd/main.js";})();</script></body></html>')

        def answers(n, method, url, data):
            return _Response(503, down)
        http, _calls = self._http(answers)
        with mock.patch.object(dp.requests, 'Session', http), mock.patch.object(dp.time, 'sleep'):
            with self.assertRaises(RuntimeError) as ctx:
                dp._DvsSession()
        self.assertNotIsInstance(ctx.exception, dp._DnvBlocked)

    def test_a_download_that_is_not_a_pdf_is_nothing(self):
        def answers(n, method, url, data):
            return _Response(200, '<html>An error has occurred.</html>')
        http, _calls = self._http(answers)
        with mock.patch.object(dp.requests, 'Session', http), mock.patch.object(dp.time, 'sleep'):
            sess = dp._DvsSession()
            self.assertEqual(sess.download(files_page('PR0000101', ['x.pdf']), 'attachmentList$gdvAttachmentList'
                                           '$ctl02$lnkFileName'), b'')

    def test_a_row_that_does_not_redirect_is_a_failure(self):
        http, _calls = self._http(lambda n, m, url, data: _Response(200, '<html>home</html>'))
        with mock.patch.object(dp.requests, 'Session', http), mock.patch.object(dp.time, 'sleep'):
            sess = dp._DvsSession()
            with self.assertRaises(RuntimeError):
                sess.open_detail(_Response(200, '<html>the list again</html>'))

    def test_the_last_page_has_no_next_link(self):
        http, calls = self._http(lambda n, m, url, data: _Response(200, grid_page([('ALDER CAFE #11', 'x')])))
        with mock.patch.object(dp.requests, 'Session', http), mock.patch.object(dp.time, 'sleep'):
            sess = dp._DvsSession()
            self.assertIsNone(sess.next_page(grid_page([('ALDER CAFE #1', 'x')], more=False)))
            self.assertEqual(len(calls), 1)
            nxt = sess.next_page(grid_page([('ALDER CAFE #1', 'x')], more=True))
        self.assertEqual(dp._dvs_grid_rows(nxt)[0][1], 'ALDER CAFE #11')
        self.assertEqual(calls[1][3]['__EVENTTARGET'], GRID_NAME + '$ctl13$ctl05')


def _text(*path):
    with open(os.path.join(*path), encoding='utf-8') as f:
        return f.read()


class Wiring(unittest.TestCase):

    def test_the_source_is_scored_on_the_departments_own_tiers(self):
        self.assertIn(dp.DVS_SOURCE, jev_reader.SOURCE_TIER_SOURCES)
        self.assertIn(dp.DVS_SOURCE, jev_reader.SOURCE_TIER_SCORE_SOURCES)

    def test_the_slug_runs_on_sundays(self):
        wf = _text(ROOT, '.github', 'workflows', 'refresh-data.yml')
        self.assertIn('daviscounty', re.search(r'SUNDAY="([^"]*)"', wf).group(1).split())
        for other in ('MIDWEEK', 'THURSDAY'):
            self.assertNotIn('daviscounty', re.search(other + r'="([^"]*)"', wf).group(1).split())
        src = _text(dp.__file__)
        self.assertIn("(('daviscounty', 'davisut'), DVS_GROUP, fetch_davis)", src)

    def test_a_follow_up_links_the_search_page_everywhere(self):
        self.assertIn(dp.DVS_SEARCH_PAGE, dp.FOLLOWUP_DATASET_URLS)
        for path in (('functions', '_lib', 'followups.js'), ('src', 'officialLink.js')):
            self.assertIn(dp.DVS_SEARCH_PAGE, _text(ROOT, *path), path)

    def test_no_name_is_defined_twice(self):
        src = _text(dp.__file__)
        self.assertEqual(len(re.findall(r'^def fetch_davis\(', src, re.M)), 1)
        self.assertEqual(len(re.findall(r'^DVS_SOURCE = ', src, re.M)), 1)

    def test_these_fixtures_name_nobody(self):
        text = _text(__file__)
        self.assertEqual(re.findall(r'[\w.+-]+@(?!example\.org)[\w-]+\.[a-z]{2,}', text), [])
        self.assertEqual([p for p in re.findall(r'\(\s*\d{3}\s*\)\s*\d{3}-\d{4}', text) if '555-01' not in p], [])


if __name__ == '__main__':
    unittest.main()
