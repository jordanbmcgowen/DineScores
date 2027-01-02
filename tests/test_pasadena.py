"""Pasadena CA: the city's inspection site into records (the site's JSON and
the report PDF's text runs in their own shapes, made-up places and people)."""
import logging
import unittest
from unittest import mock

import dinescores_pipeline as P
import jev_reader

RULE_HANDS = ('Handwashing soap and towels or drying device shall be provided in dispensers; dispensers shall be '
              'maintained in good repair. (CHSC 113953.2)')
RULE_COLD = 'Potentially hazardous foods shall be held at or below 41F or at or above 135F. (CHSC 113996, 113998)'
RULE_PESTS = ('Each food facility shall be kept free of vermin: rodents (rats, mice), cockroaches, flies. '
              '(CHSC 114259, 114259.1)')
RULE_FLOOR = 'The premises of each food facility shall be kept clean and in good repair. (CHSC 114268)'


def run(y, x, text, bold=False):
    return (y, x, bold, text)


def header(number, score=None, count=None):
    """The header every page repeats: names the reader must never keep."""
    rows = [[run(760, 40, 'Facility: EXAMPLE KITCHEN', True)],
            [run(745, 40, 'Owner: Pat Placeholder'), run(745, 300, 'Inspector: Robin Placeholder, REHS')],
            [run(730, 40, 'Certified Food Manager: Sam Placeholder')],
            [run(715, 250, number, True)]]
    if score is not None:
        rows += [[run(700, 520, 'Score')], [run(684, 522, str(score), True)]]
    if count is not None:
        rows += [[run(700, 510, 'Number of ')], [run(690, 510, 'Violations')], [run(670, 522, str(count), True)]]
    return rows


def summary(marks):
    """Page 1's grid of the 49 items in two columns, each with its mark."""
    rows = []
    for n in range(1, 26):
        y = 560 - 18 * n
        row = [run(y, 40, f'{n}. {P.PSD_ITEMS[n - 1]}'), run(y, 262, marks.get(n, 'IN'))]
        if n + 25 <= 49:
            row += [run(y, 310, f'{n + 25}. {P.PSD_ITEMS[n + 24]}'), run(y, 560, marks.get(n + 25, 'IN'))]
        rows.append(row)
    return rows


def block(y, item, rule, words, repeat=False, title=None):
    """One cited item of the routine form: a bold number and title, the
    standard text, then the inspector's words a paragraph gap below."""
    head = [run(y, 42, str(item), True), run(y, 70, title if title is not None else P.PSD_ITEMS[item - 1], True)]
    if repeat:
        head.append(run(y, 420, 'Repeat Violation', True))
    rows = [head, [run(y - 14, 84, rule)]]
    y -= 14
    for paragraph in ([words] if isinstance(words, str) else words):
        y -= 30
        rows.append([run(y, 84, paragraph)])
    return rows, y - 30


def routine(number='ROUT-26000001', score=94, cited=(), temps=(), comments=()):
    """The text rows of a routine report: cited is [(item, mark, rule, words, repeat)]."""
    marks = {c[0]: c[1] for c in cited}
    page1 = header(number, score=score) + summary(marks)
    body = header(number, score=score) + [[run(560, 250, 'Violation Details', True)]]
    y = 540
    for c in cited:
        rows, y = block(y, c[0], c[2], c[3], repeat=len(c) > 4 and c[4])
        body += rows
    body.append([run(y, 250, 'Measured Observations', True)])
    y -= 15
    body.append([run(y, 82, 'Item'), run(y, 183, 'Location'), run(y, 282, 'Measurement'), run(y, 405, 'Type'),
                 run(y, 503, 'Comments')])
    for cells in temps:
        y -= 15
        body.append([run(y, x, t) for x, t in zip((70, 160, 298, 409, 505), cells) if t])
    y -= 20
    body.append([run(y, 250, 'Overall Comments', True)])
    for paragraph in comments:
        y -= 30
        body.append([run(y, 40, paragraph)])
    body += [[run(y - 40, 250, 'Signatures', True)], [run(y - 60, 40, 'Received by: Pat Placeholder')]]
    return [page1, body]


def other(number='INCD-26000002', items=(), comments=()):
    """The text rows of a report that is not a routine inspection's: no
    summary grid, each item a paragraph 'TITLE: standard text (CHSC ...)'."""
    page = header(number, count=len(items)) + [[run(560, 250, 'Violation Details', True)],
                                               [run(545, 40, 'Retail Food Violations', True)]]
    y = 545
    for title, rule, words in items:
        y -= 30
        page.append([run(y, 84, f'{title.upper()}: {rule}')])
        for paragraph in ([words] if isinstance(words, str) else words):
            y -= 30
            page.append([run(y, 84, paragraph)])
    y -= 30
    page.append([run(y, 250, 'Overall Comments', True)])
    for paragraph in comments:
        y -= 30
        page.append([run(y, 40, paragraph)])
    return [page]


def read(pages):
    with mock.patch.object(P, '_oc_pdf_text_rows', lambda data: pages):
        return P._psd_report(b'%PDF-')


def permit(dba='EXAMPLE KITCHEN', street='100 E EXAMPLE BLVD', town='PASADENA CA 91101', pid='p-1'):
    return {'PermitCategory': 'Restaurant/Market', 'DBA': dba, 'CompanyName': 'PLACEHOLDER, PAT',
            'FullAddressLine1': street, 'FullAddressLine2': town, 'BlLicenseId': pid}


def visit(number='ROUT-26000001', day='2026-12-01', kind='Routine Inspection', rating='Pass', status='Complete',
          score=94.0, attachments=('a1',), iid=None):
    rows = [{'ImInspectionId': iid or 'i-' + number, 'InspectionNumber': number,
             'InspectionActualStartDateTime': f'{day}T10:00:00', 'ViolationScore': score, 'ViolationRating': rating,
             'InspectionType': kind, 'InspectionStatus': status, 'LicenseNumber': 'PF-25000001',
             'CompanyName': 'PLACEHOLDER, PAT', 'DBA': 'EXAMPLE KITCHEN', 'AttachmentId': a,
             'FileName': 'OIR COMPLIANCE.pdf' if a else None} for a in (attachments or (None,))]
    return rows


PLACE = {'name': 'Example Kitchen', 'address': '100 E Example Blvd', 'city': 'Pasadena', 'zip': '91101', 'kind': ''}
COLD = (8, 'MAJ', RULE_COLD, 'Observed cut melon holding at 52F in the prep cooler. Discard and keep at 41F or below.')
HANDS = (7, 'MIN', RULE_HANDS, 'Observed no paper towels at the kitchen hand sink. Restock the dispenser.', True)
FLOOR = (45, 'OUT', RULE_FLOOR, 'Observed broken floor tiles at the cook line. Repair the floor.')


def record(rows, pages=None, place=PLACE):
    report = read(pages)[0] if pages is not None else None
    return P._psd_record(place, P._psd_visit(rows), report, 'p-1')


class PlaceTest(unittest.TestCase):
    def test_name_address_and_town(self):
        place, why = P._psd_place(permit(dba='EXAMPLE KITCHEN - WITH REMOTE STORAGE'))
        self.assertEqual(why, '')
        self.assertEqual(place, PLACE)

    def test_the_owner_is_never_read(self):
        place, _ = P._psd_place(permit())
        self.assertNotIn('placeholder', ' '.join(str(v) for v in place.values()).lower())

    def test_left_out_by_name_or_address(self):
        for dba in ('EXAMPLE STADIUM - CONCESSION STAND A', 'EXAMPLE OFFICES - MICRO MARKET', 'EXAMPLE CATERING',
                    'EXAMPLE CINEMAS - BAR', 'EXAMPLE HOTEL - GIFT SHOP'):
            self.assertEqual(P._psd_place(permit(dba=dba)), (None, 'a stand, theater, shop or station by name'), dba)
        self.assertEqual(P._psd_place(permit(dba='Placeholder, Pat'))[1], "a permit filed under a person's name")
        self.assertEqual(P._psd_place(permit(street='PO BOX 1'))[1], 'no street address')
        self.assertEqual(P._psd_place(permit(town='GLENDALE CA 91201'))[1], 'an address outside the city')
        self.assertEqual(P._psd_place(permit(dba='EXAMPLE LIQUOR'))[1], 'not a restaurant by name')

    def test_kinds_and_a_tea_shop(self):
        self.assertEqual(P._psd_place(permit(dba='EXAMPLE ELEMENTARY SCHOOL'))[0]['kind'], 'school')
        self.assertEqual(P._psd_place(permit(dba='EXAMPLE PUFF & TEA'))[0]['name'], 'Example Puff & Tea')


class ReportTest(unittest.TestCase):
    def test_a_routine_report(self):
        report, why = read(routine(cited=[COLD, HANDS, FLOOR]))
        self.assertEqual(why, '')
        self.assertEqual((report['number'], report['score'], report['routine']), ('ROUT-26000001', 94.0, True))
        self.assertEqual({n: m for n, m in report['marks'].items() if m != 'IN'}, {7: 'MIN', 8: 'MAJ', 45: 'OUT'})
        self.assertEqual([(b['item'], b['repeat']) for b in report['blocks']], [(8, False), (7, True), (45, False)])
        self.assertEqual(report['blocks'][0]['words'], COLD[3])
        self.assertEqual(report['blocks'][0]['title'], 'Proper hot and cold holding temperatures')

    def test_the_standard_text_and_the_header_never_ship(self):
        report, _ = read(routine(cited=[(24, 'MIN', RULE_PESTS, 'Observed the back door propped open.')],
                                 comments=['Keep the back door closed.']))
        lines, notes = P._psd_lines(report)
        said = ' '.join(v[2] for v in lines + notes)
        self.assertEqual(lines[0][2], 'No rodents, insects, birds, or animals: Observed the back door propped open.')
        for word in ('cockroach', 'mice', 'CHSC', 'Placeholder', 'Received by'):
            self.assertNotIn(word, said)

    def test_a_two_paragraph_standard_text(self):
        first = 'Employees shall wash their hands before handling food.'
        report, why = read(routine(cited=[(6, 'MIN', first, [RULE_HANDS, 'Observed a cook skip the hand sink.'])]))
        self.assertEqual(why, '')
        self.assertEqual(report['blocks'][0]['words'], 'Observed a cook skip the hand sink.')

    def test_details_that_are_not_the_marked_items_are_unread(self):
        pages = routine(cited=[COLD, FLOOR])
        pages[0] = header('ROUT-26000001', score=94) + summary({8: 'MAJ', 45: 'OUT', 30: 'OUT'})
        self.assertEqual(read(pages), (None, 'the items detailed are not the items the summary marks'))

    def test_standard_text_with_no_sections_is_unread(self):
        pages = routine(cited=[(45, 'OUT', 'The premises shall be kept clean.', 'Observed broken tiles.')])
        self.assertEqual(read(pages), (None, 'an item whose standard text does not end in its sections'))

    def test_no_number_or_no_form(self):
        pages = routine()
        pages[0] = [r for r in pages[0] if not any(P.PSD_NUMBER_RE.match(t[3]) for t in r)]
        self.assertEqual(read(pages)[1], 'no inspection number')
        self.assertEqual(read([])[1], 'not a report the reader knows')
        self.assertEqual(read([header('POIN-26000009')])[1], 'not a report the reader knows')

    def test_a_clean_report(self):
        report, why = read(routine(score=100))
        self.assertEqual((why, report['blocks'], report['score']), ('', [], 100.0))

    def test_the_other_form(self):
        report, why = read(other(items=[('No rodents, insects, birds, or animals', RULE_PESTS,
                                         ['1. Observed fresh rodent droppings under the dish machine.',
                                          'PERMIT SUSPENDED (RODENT INFESTATION)']),
                                        ('Floors, walls, ceilings (built and maintained)', RULE_FLOOR,
                                         'Observed a hole in the wall behind the ice machine.')]))
        self.assertEqual(why, '')
        self.assertEqual((report['routine'], report['score'], report['marks']), (False, None, {}))
        self.assertEqual([b['item'] for b in report['blocks']], [24, 45])
        lines, _ = P._psd_lines(report)
        self.assertEqual([v[1] for v in lines], ['priority_foundation', 'core'])
        self.assertTrue(lines[0][2].startswith('No rodents, insects, birds, or animals: 1. Observed fresh rodent '
                                               'droppings under the dish machine. PERMIT SUSPENDED'))
        self.assertNotIn('CHSC', ' '.join(v[2] for v in lines))

    def test_the_other_form_must_count_what_its_header_counts(self):
        pages = other(items=[('Hot and cold water available', 'Hot water shall be supplied. (CHSC 113953)',
                              'Observed no hot water at the three compartment sink.')])
        pages[0] = [r for r in pages[0] if not (r[0][2] and r[0][3] == '1')] + [[run(670, 522, '3', True)]]
        self.assertEqual(read(pages)[1], 'the items detailed do not number the count in the header')


class LinesTest(unittest.TestCase):
    def test_tiers_are_the_marks(self):
        report, _ = read(routine(cited=[COLD, HANDS, FLOOR]))
        lines, notes = P._psd_lines(report)
        self.assertEqual([v[1] for v in lines], ['priority', 'priority_foundation', 'core'])
        self.assertEqual(lines[1][2], 'Handwashing facilities supplied and accessible: Observed no paper towels at '
                                      'the kitchen hand sink. Restock the dispenser. Repeat violation.')
        self.assertEqual(notes, [])

    def test_measurements_are_a_note_that_is_never_counted(self):
        report, _ = read(routine(cited=[COLD], temps=[('cut melon', 'prep cooler', '52', '°F', ''),
                                                      ('sanitizer', 'bucket', '100', 'ppm', 'Chlorine'),
                                                      ('', '', '', '°F', '')]))
        _, notes = P._psd_lines(report)
        self.assertEqual([(v[1], v[2]) for v in notes],
                         [(P.NOTE_TIER_ON_CITED, 'Measurements recorded: cut melon (prep cooler) 52 °F; sanitizer '
                                                 '(bucket) 100 ppm, Chlorine')])

    def test_comments_leave_out_names_contacts_and_fees(self):
        report, _ = read(routine(cited=[COLD], comments=[
            'The purpose of this visit was to conduct a routine inspection.',
            'Observed the walk-in cooler door gasket torn and taped over. The content of this report was reviewed '
            'with the person in charge, Pat Placeholder. A copy of this report has been emailed to '
            'pat@example.com.',
            'A joint inspection was conducted with Robin Placeholder, REHS.',
            'Contact this department at 6265550100 to request a reopening inspection. A billable reinspection is '
            '$448 per hour. The walk-in cooler shall not be used until it holds 41F.']))
        _, notes = P._psd_lines(report)
        said = ' '.join(v[2] for v in notes)
        self.assertIn('Observed the walk-in cooler door gasket torn and taped over.', said)
        self.assertIn('The walk-in cooler shall not be used until it holds 41F.', said)
        for word in ('Placeholder', '@', '555', '448', 'billable', 'purpose of this visit', 'joint inspection'):
            self.assertNotIn(word, said)


    def test_who_the_report_was_gone_through_with_never_ships(self):
        report, _ = read(routine(cited=[COLD], comments=[
            'The purpose of this visit was to conduct a routine inspection at the Example Kitchen following a change '
            'of ownership.',
            'Observed the mop sink blocked by boxes. The content of this report was discussed with Zzyzx Qwertov '
            '(assistant manager) and Plughia (chef).',
            'The results of the inspection were discussed with Mr. Qwertov. Keep the mop sink clear.']))
        _, notes = P._psd_lines(report)
        said = ' '.join(v[2] for v in notes)
        self.assertIn('Observed the mop sink blocked by boxes.', said)
        self.assertIn('Keep the mop sink clear.', said)
        for word in ('Zzyzx', 'Qwertov', 'Plughia', '[name]', 'discussed', 'purpose of this visit'):
            self.assertNotIn(word, said)


class WordsTest(unittest.TestCase):
    """People's names never ship: a capitalised word the reader does not know
    is written '[name]' and the rest of the finding stays. (Made-up names.)"""

    def test_a_word_the_reader_does_not_know_is_marked(self):
        self.assertEqual(P._psd_words('Food handler cards were not available for Zzyzx, Qwertov, and Plughia.'),
                         'Food handler cards were not available for [name], [name], and [name].')
        self.assertEqual(P._psd_words('The manager (Zzyzx Qwertov) agreed to comply with the above.'),
                         'The manager ([name]) agreed to comply with the above.')
        # the shared scrub takes a name after a role; either way no name is left
        said = P._psd_words('Operator Zzyzx Qwertov discarded 12 portions of lasagna.')
        self.assertIn(said, ('Operator discarded 12 portions of lasagna.',
                             'Operator [name] discarded 12 portions of lasagna.'))
        self.assertEqual(P._psd_words('About 10 lbs of rice was discarded due to temperature abuse by Plughia.'),
                         'About 10 lbs of rice was discarded due to temperature abuse by [name].')

    def test_a_finding_keeps_every_other_word(self):
        said = P._psd_words('Observed 3 dead American cockroaches in the floor sink next to the Zzyzx water shelf.')
        self.assertEqual(said, 'Observed 3 dead American cockroaches in the floor sink next to the [name] water shelf.')
        for words in ('Observed 4 rodent droppings in the NW corner of the scullery room.',
                      'Mark the discard time on the food. Cherry tomatoes observed at 50 degrees F.',
                      "Don't store food on the floor. Observed the TurboAir refrigerator at 45F.",
                      'Observed no test strips for the QA sanitizer. Maintain PHF at 41F or below.'):
            self.assertEqual(P._psd_words(words), words)

    def test_a_first_name_that_is_also_a_word(self):
        said = P._psd_words('Observed employee Rose rinsing lettuce in the hand sink.')
        self.assertNotIn('Rose', said)
        self.assertIn('rinsing lettuce in the hand sink', said)

    def test_a_comment_typed_in_capitals(self):
        self.assertEqual(P._psd_words('OBSERVED ZZYZX WASHING HANDS IN THE PREP SINK. PROVIDE SOAP AT THE HAND SINK.'),
                         'Observed [name] washing hands in the prep sink. Provide soap at the hand sink.')

    def test_a_sentence_about_e_mail_goes_whole(self):
        self.assertEqual(P._psd_words('Email a picture of the relocated fly trap by 1/2/2024. Observed no soap at the '
                                      'hand sink. Operator states the certificate will be emailed to the inspector.'),
                         'Observed no soap at the hand sink.')

    def test_a_title_does_not_end_a_sentence(self):
        said = P._psd_words('The cooler was discussed with Mr. Qwertov. Observed grease on the floor.')
        self.assertNotIn('Qwertov', said)
        self.assertIn('Observed grease on the floor.', said)


class RecordTest(unittest.TestCase):
    def test_a_routine_visit(self):
        rec, why = record(visit(), routine(cited=[COLD, HANDS, FLOOR]))
        self.assertEqual(why, '')
        self.assertEqual((rec['original_score'], rec['risk_score'], rec['results'], rec['inspection_type']),
                         (94, 94, 'Pass', 'Routine'))
        self.assertEqual((rec['priority_violations'], rec['priority_foundation_violations'], rec['core_violations'],
                          rec['total_violations']), (1, 1, 1, 3))
        self.assertEqual((rec['source'], rec['source_id'], rec['source_url'], rec['metro'], rec['state']),
                         (P.PSD_SOURCE, 'psd_PF-25000001_ROUT-26000001', P.PSD_PAGE, 'Los Angeles', 'CA'))
        self.assertEqual((rec['name'], rec['address'], rec['city'], rec['zip'], rec['inspection_date']),
                         ('Example Kitchen', '100 E Example Blvd', 'Pasadena', '91101', '2026-12-01'))
        self.assertNotIn('placeholder', repr(rec).lower())

    def test_a_visit_whose_report_did_not_read_ships_on_the_score(self):
        rec, why = record(visit(score=97.0))
        self.assertEqual((why, rec['risk_score'], rec['original_score'], rec['violations'], rec['total_violations']),
                         ('', 97, 97, [], 0))

    def test_a_conditional_pass_is_no_better_than_a_c(self):
        rows = visit(rating='Conditional Pass', status='Reinspection Required', score=84.0)
        rec, _ = record(rows, routine(score=84, cited=[COLD]))
        self.assertEqual((rec['original_score'], rec['risk_score'], rec['results']), (84, 79, 'Conditional Pass'))
        rec, _ = record(visit(rating='Conditional Pass', score=72.0), routine(score=72, cited=[COLD]))
        self.assertEqual(rec['risk_score'], 72)                 # a cap only ever lowers a score

    def test_a_closure_is_an_f(self):
        pests = (24, 'MAJ', RULE_PESTS, 'Observed live cockroaches at the cook line.')
        gone = (48, 'OUT', 'The permit may be suspended for an imminent health hazard. (CHSC 114409)',
                'PERMIT SUSPENDED [COCKROACH INFESTATION]')
        for rating, status in (('Closed', 'Permit Suspended'), ('Conditional Pass', 'Permit Suspended'),
                               ('Closed', 'Complete')):
            rows = visit(rating=rating, status=status, score=70.0)
            rec, why = record(rows, routine(score=70, cited=[pests, gone]))
            self.assertEqual((why, rec['original_score'], rec['risk_score'], rec['results']), ('', 70, 65, 'Closed'))
        rec, _ = record(visit(rating='Closed', status='Permit Suspended', score=53.0),
                        routine(score=53, cited=[pests, gone]))
        self.assertEqual(rec['risk_score'], 53)

    def test_a_closure_over_the_permit_alone_ships_nothing(self):
        paper = (47, 'OUT', 'A valid permit shall be posted. (CHSC 114381)', 'Health permit expired 5/31/26.')
        gone = (48, 'OUT', 'The permit may be suspended. (CHSC 114409)',
                'Facility closed due to operating without a valid health permit.')
        rows = visit(rating='Closed', status='Permit Suspended', score=70.0)
        self.assertEqual(record(rows, routine(score=70, cited=[paper, gone])),
                         (None, 'a closure for a permit, a fire or building work'))
        # with a kitchen item cited beside it, the closure stands
        rec, _ = record(rows, routine(score=70, cited=[COLD, paper, gone]))
        self.assertEqual((rec['risk_score'], rec['results']), (65, 'Closed'))

    def test_a_closure_with_no_report_ships_nothing(self):
        rows = visit(rating='Closed', status='Permit Suspended', score=70.0)
        self.assertEqual(record(rows), (None, 'a closure whose report did not read'))

    def test_a_permit_suspended_on_a_complaint_visit(self):
        rows = visit(number='INCD-26000002', kind='Incidental', rating='', status='Permit Suspended', score=-5.0)
        pages = other(items=[('No rodents, insects, birds, or animals', RULE_PESTS,
                              'Observed fresh rodent droppings under the dish machine.')],
                      comments=['The purpose for todays visit is to address a complaint. Complainant states that '
                                'they observed rodents in the facility.'])
        rec, why = record(rows, pages)
        self.assertEqual(why, '')
        self.assertEqual((rec['original_score'], rec['risk_score'], rec['results'], rec['inspection_type']),
                         (None, 65, 'Closed', 'Incidental'))
        self.assertEqual(rec['total_violations'], 1)
        self.assertEqual(record(rows), (None, 'a closure whose report did not read'))

    def test_follow_ups(self):
        rec, _ = record(visit(number='PERM-26000003', kind='Permit Reinstatement', rating='No Violations Observed',
                              status='Permit Reinstated', score=0.0))
        self.assertEqual((rec['followup_status'], rec['results'], rec['risk_score'], rec['violations']),
                         ('cleared_to_reopen', 'Cleared to reopen', None, []))
        rec, _ = record(visit(number='INCD-26000004', kind='Incidental', rating='No Violations Observed',
                              status='Permit Reinstated', score=0.0))
        self.assertEqual(rec['followup_status'], 'cleared_to_reopen')
        rec, _ = record(visit(number='REIN-26000005', kind='Reinspection', rating='No Violations Observed',
                              score=0.0))
        self.assertEqual((rec['followup_status'], rec['results'], rec['risk_score'], rec['violations']),
                         ('violations_corrected', 'Violations corrected', None, []))
        self.assertIn(rec['source_url'], P.FOLLOWUP_DATASET_URLS)

    def test_visits_that_ship_nothing(self):
        self.assertEqual(record(visit(number='REIN-26000006', kind='Reinspection', rating='', score=-2.0))[1],
                         'not graded: reinspection')
        self.assertEqual(record(visit(number='REIN-26000007', kind='Reinspection', rating='',
                                      status='Permit Remains Suspended', score=0.0))[0], None)
        self.assertEqual(record(visit(number='INCD-26000008', kind='Incidental', rating='No Violations Observed',
                                      score=0.0))[0], None)
        self.assertEqual(record(visit(score=0.0))[1], 'a routine inspection with no score')
        self.assertEqual(record(visit(day='2031-01-01'))[1], 'no inspection number or date')

    def test_a_kind_is_tagged(self):
        rec, _ = record(visit(score=100.0), routine(score=100), place=dict(PLACE, kind='school'))
        self.assertEqual(rec['facility_kind'], 'school')

    def test_source_lists(self):
        self.assertIn(P.PSD_SOURCE, jev_reader.SOURCE_TIER_SOURCES)
        self.assertEqual(jev_reader.score_policy(P.PSD_SOURCE, 94), 'official')
        self.assertEqual(jev_reader.tier_policy(P.PSD_SOURCE), 'fixed')


def older_permit(name='EXAMPLE KITCHEN', street='100 E EXAMPLE BLVD', pid='PR0000001'):
    return {'PermitCategory': 'Restaurant', 'CompanyName': name, 'FullAddressLine1': street,
            'FullAddressLine2': 'PASADENA CA 91101', 'BlLicenseId': pid}


def cited(code, title, words='', status='OU', points=1.0):
    return {'ViolationCode': code, 'Score': points, 'ViolationItem': title,
            'ViolationText': 'STANDARD TEXT OF THE CODE THAT NEVER SHIPS.', 'InspectorComments': words,
            'ViolationStatus': status, 'IsOpenViolation': False}


def older_visit(day='2024-05-06', kind='ROUTINE INSPECTION', code='100', lines=(), pid='PR0000001', score=None):
    lines = list(lines)
    return {'RegistrationId': pid, 'BlLicenseId': pid, 'Service': kind, 'ServiceCode': code,
            'InspectionType': kind, 'InspectionDate': f'{day}T00:00:00',
            'TotalViolationScore': sum(v['Score'] for v in lines),
            'InspectionScore': 100.0 - sum(v['Score'] for v in lines) if score is None else score,
            'Violations': lines}


O_COLD = cited('K008', 'Proper cold holding temperatures', 'Observed cut melon at 52F in the prep cooler. Discard it.',
               'C', 4.0)
O_HANDS = cited('K006', 'Adequate handwashing facilities supplied & accessible',
                'OBSERVED NO PAPER TOWELS AT THE KITCHEN HAND SINK. RESTOCK THE DISPENSER.', 'NC', 2.0)
O_FLOOR = cited('K045', 'Floors, walls and ceilings: built and maintained', 'Observed broken floor tiles at the cook line')
O_CLOSED = cited('K053', 'Imminent Health Hazard - Closure',
                 'Your health permit is hereby suspended due to an imminent health hazard. The violations you are '
                 'charged with include: &#149; 114259.1: Vermin infestation. You must close and remain closed until '
                 'given written approval to reopen. Please call Environmental Health at (626)555-0100 when you are '
                 'ready. You may submit a written request for a hearing within 15 calendar days.', 'OU', 26.0)
O_ROACH = cited('K023', 'No rodents, insects, birds, or animals',
                'Observed live cockroaches under the dish machine and at the cook line.', 'C', 4.0)


class OlderMatchTest(unittest.TestCase):
    def match(self, current, older):
        return P._psd_env_match({r['BlLicenseId']: r for r in current}, {r['BlLicenseId']: r for r in older})

    def test_the_same_name_at_the_same_street(self):
        self.assertEqual(self.match([permit()], [older_permit(), older_permit('EXAMPLE NOODLES', pid='PR2')]),
                         {'p-1': 'PR0000001'})
        # the street typed another way, the name with its punctuation and store number off
        self.assertEqual(self.match([permit(dba="EXAMPLE'S KITCHEN #1234", street='100 EAST EXAMPLE BOULEVARD')],
                                    [older_permit('EXAMPLES KITCHEN')]), {'p-1': 'PR0000001'})

    def test_another_spelling_keeps_its_first_word(self):
        self.assertEqual(self.match([permit(dba='EXAMPLE KITCHEN - RESTAURANT')], [older_permit()]),
                         {'p-1': 'PR0000001'})
        self.assertEqual(self.match([permit(dba='SAMPLE KITCHEN HOUSE')], [older_permit('EXAMPLE KITCHEN HOUSE')]), {})

    def test_a_new_business_at_the_address_has_no_older_visits(self):
        self.assertEqual(self.match([permit(dba='ANOTHER DINER')], [older_permit()]), {})
        self.assertEqual(self.match([permit(street='102 E EXAMPLE BLVD')], [older_permit()]), {})
        self.assertEqual(self.match([permit(street='100 E SAMPLE BLVD')], [older_permit()]), {})

    def test_two_permits_with_one_name_answer_nothing(self):
        self.assertEqual(self.match([permit()], [older_permit(), older_permit(pid='PR2')]), {})
        self.assertEqual(self.match([permit(), permit(pid='p-2')], [older_permit()]), {})


class OlderRecordTest(unittest.TestCase):
    def test_a_routine_visit(self):
        rec, why = P._psd_env_record(PLACE, older_visit(lines=[O_COLD, O_HANDS, O_FLOOR]))
        self.assertEqual(why, '')
        self.assertEqual((rec['name'], rec['address'], rec['inspection_date'], rec['source_id']),
                         ('Example Kitchen', '100 E Example Blvd', '2024-05-06', 'psd_PR0000001_2024-05-06_100'))
        self.assertEqual((rec['original_score'], rec['risk_score'], rec['inspection_type'], rec['results']),
                         (93, 93, 'Routine', ''))
        self.assertEqual((rec['priority_violations'], rec['priority_foundation_violations'], rec['core_violations'],
                          rec['total_violations']), (1, 1, 1, 3))
        self.assertEqual([v[1:] for v in rec['violations']], [
            ['priority', 'Proper cold holding temperatures: Observed cut melon at 52F in the prep cooler. Discard it.'],
            ['priority_foundation', 'Adequate handwashing facilities supplied & accessible: Observed no paper towels '
                                    'at the kitchen hand sink. Restock the dispenser.'],
            ['core', 'Floors, walls and ceilings: built and maintained: Observed broken floor tiles at the cook line.'],
        ])
        self.assertNotIn('STANDARD TEXT', repr(rec))
        self.assertEqual(rec['source'], P.PSD_SOURCE)

    def test_a_violation_listed_twice_ships_once_and_a_title_alone_ships(self):
        rec, _ = P._psd_env_record(PLACE, older_visit(lines=[O_FLOOR, dict(O_FLOOR), cited('K044', 'Premises')],
                                                      score=98.0))
        self.assertEqual([v[2] for v in rec['violations']],
                         ['Floors, walls and ceilings: built and maintained: Observed broken floor tiles at the '
                          'cook line.', 'Premises'])

    def test_what_is_not_a_finding_never_ships_and_a_line_with_no_points_is_a_note(self):
        rec, _ = P._psd_env_record(PLACE, older_visit(lines=[
            O_FLOOR, cited('K048', 'Plan Review', 'Submit plans for the new hood before any work.', points=0.0),
            cited('K052', 'Permit Suspension Hearing', 'A hearing has been set.', points=0.0),
            cited('K006', 'Adequate handwashing facilities supplied & accessible',
                  'Discussed keeping the hand sink stocked at all times.', points=0.0)]))
        self.assertEqual(rec['total_violations'], 1)
        self.assertEqual([v[1] for v in rec['violations']], ['core', P.NOTE_TIER])
        self.assertIn('Discussed keeping the hand sink stocked', rec['violations'][1][2])
        self.assertNotIn('Plan Review', repr(rec))
        self.assertNotIn('hearing', repr(rec).lower())

    def test_names_and_contacts_never_ship(self):
        rec, _ = P._psd_env_record(PLACE, older_visit(lines=[cited(
            'K050', 'Impoundment', 'Six bags of tamales impounded for lack of an approved source. Send the invoice to '
            'Pat Placeholder (pat.placeholder@example.gov) for review. Contact Robin Placeholder at 626-555-0100 with '
            'questions. The tamales stay impounded until then.')]))
        text = rec['violations'][0][2]
        self.assertEqual(text, 'Impoundment: Six bags of tamales impounded for lack of an approved source. '
                               'The tamales stay impounded until then.')
        self.assertNotIn('placeholder', repr(rec).lower().replace("'name': 'example kitchen'", ''))

    def test_a_closure_is_an_f(self):
        rec, _ = P._psd_env_record(PLACE, older_visit(lines=[O_ROACH, O_CLOSED]))
        self.assertEqual((rec['original_score'], rec['risk_score'], rec['results']), (70, 65, 'Closed'))
        closure = rec['violations'][1]
        self.assertEqual(closure[1], 'priority')
        self.assertTrue(closure[2].startswith('Imminent Health Hazard - Closure: Your health permit is hereby suspended'))
        self.assertIn('114259.1: Vermin infestation.', closure[2])
        for gone in ('555', 'hearing', '&#', '\x95', 'call Environmental'):
            self.assertNotIn(gone, closure[2])
        low, _ = P._psd_env_record(PLACE, older_visit(lines=[O_ROACH, O_COLD, O_HANDS, O_CLOSED,
                                                             cited('K044', 'Premises', points=2.0)]))
        self.assertEqual((low['original_score'], low['risk_score']), (62, 62))           # the cap only lowers

    def test_a_permit_suspended_with_nothing_else_cited_ships_nothing(self):
        bare = cited('K051', 'Permit Suspension', '', 'OU', 26.0)
        self.assertEqual(P._psd_env_record(PLACE, older_visit(lines=[bare])),
                         (None, 'a closure for a permit, or with no reason given'))
        unpaid = cited('K051', 'Permit Suspension', 'Operating without a valid health permit. Pay the permit fees.',
                       'OU', 26.0)
        self.assertEqual(P._psd_env_record(PLACE, older_visit(lines=[unpaid, cited('K049', 'Permits Available')]))[0],
                         None)
        # with a hazard cited beside it, it is the closure
        rec, _ = P._psd_env_record(PLACE, older_visit(lines=[
            bare, cited('K021', 'Hot and cold water available', 'No hot water at any sink.', 'C', 4.0)]))
        self.assertEqual((rec['original_score'], rec['risk_score'], rec['results']), (70, 65, 'Closed'))

    def test_a_permit_suspended_on_a_complaint_visit(self):
        rec, _ = P._psd_env_record(PLACE, older_visit(kind='COMPLAINT INVESTIGATION', code='106',
                                                      lines=[O_ROACH, O_CLOSED]))
        self.assertEqual((rec['original_score'], rec['risk_score'], rec['results'], rec['inspection_type']),
                         (None, 65, 'Closed', 'Complaint Investigation'))
        self.assertEqual(rec['source_id'], 'psd_PR0000001_2024-05-06_106')

    def test_follow_ups(self):
        rec, _ = P._psd_env_record(PLACE, older_visit(kind='INSPECTION FOLLOW-UP', code='102', lines=[
            cited('K055', 'Permit reinstated', 'All major violations corrected. Permit reinstated.', points=0.0)]))
        self.assertEqual((rec['followup_status'], rec['results'], rec['risk_score'], rec['violations']),
                         (P.REOPENING_STATUS, P.REOPENING_RESULT, None, []))
        for kind, code in (('INSPECTION FOLLOW-UP', '102'), ('BILLABLE FOLLOW-UP', '104'),
                           ('COMPLAINT INVESTIGATION', '106')):
            rec, why = P._psd_env_record(PLACE, older_visit(kind=kind, code=code, lines=[O_FLOOR]))
            self.assertIsNone(rec)
            self.assertTrue(why.startswith('not graded: '), why)

    def test_visits_that_ship_nothing(self):
        self.assertEqual(P._psd_env_record(PLACE, older_visit(day=''))[0], None)
        self.assertEqual(P._psd_env_record(PLACE, older_visit(score=0.0)),
                         (None, 'a routine inspection with no score'))
        self.assertEqual(P._psd_env_record(PLACE, dict(older_visit(), InspectionScore=None))[0], None)


class _Answer:
    def __init__(self, body=None, status=200, content=b''):
        self._body, self.status_code, self.content, self.text = body, status, content, ''
        self.headers = {'content-type': 'application/pdf' if content else 'application/json'}

    def json(self):
        if self._body is None:
            raise ValueError('no JSON')
        return self._body


class _Site:
    """A stand-in for the city's site: permits by keyword, inspections by
    permit, report bytes by attachment."""

    def __init__(self, permits, visits, reports=(), refuse=False, fail=(), older=(), older_visits=None):
        self.permits, self.visits, self.reports = permits, visits, dict(reports)
        self.refuse, self.fail, self.asked, self.headers = refuse, set(fail), [], {}
        self.older, self.older_visits = list(older), dict(older_visits or {})

    def post(self, url, json=None, data=None, timeout=None):
        path = url.rsplit('/', 1)[-1]
        body = json if json is not None else data
        self.asked.append((path, dict(body)))
        if self.refuse:
            return _Answer({}, 403)
        if path == 'SearchPermits':
            if body['keyword'] in self.fail:
                return _Answer({'Success': False})
            rows = [p for p in self.permits if body['keyword'] in p['FullAddressLine2']]
            return _Answer({'Success': True, 'Total': len(rows), 'Rows': rows})
        if path == 'GetInspections':
            if body['entityId'] in self.fail:
                return _Answer({'Success': False})
            return _Answer({'Success': True, 'Inspections': self.visits.get(body['entityId'], [])})
        if path == 'SearchEnvisionPermits':
            if 'older:' + body['keyword'] in self.fail:
                return _Answer({'Success': False})
            rows = [p for p in self.older if body['keyword'] in p['FullAddressLine2']]
            return _Answer({'Success': True, 'Total': len(rows), 'Rows': rows})
        if path == 'GetEnvisionInspections':
            if body['entityId'] in self.fail:
                return _Answer({'Success': False})
            return _Answer({'Success': True, 'Inspections': self.older_visits.get(body['entityId'], [])})
        if body['AttachmentId'] in self.fail:
            return _Answer({}, 500)
        return _Answer(content=b'%PDF-' + body['AttachmentId'].encode())


class FetchTest(unittest.TestCase):
    def setUp(self):
        logging.disable(logging.CRITICAL)
        self.addCleanup(logging.disable, logging.NOTSET)
        for name, value in (('PSD_DELAY', 0), ('PSD_WORKERS', 1), ('PSD_LIST_MIN', 1), ('PSD_TRIES', 2),
                            ('PSD_ENV_LIST_MIN', 1)):
            patch = mock.patch.object(P, name, value)
            patch.start()
            self.addCleanup(patch.stop)
        self.holds, self.status = [], []
        for name, sink in (('_hold_freshness', lambda *a, **k: self.holds.append((a, k))),
                           ('_hold_window_start', lambda *a, **k: self.holds.append((a, k))),
                           ('_set_group_status', lambda *a, **k: self.status.append(a)),
                           ('_note_source_lag', lambda *a, **k: None), ('_past_deadline', lambda: False),
                           ('_backfill_until', lambda *a, **k: None)):
            patch = mock.patch.object(P, name, sink)
            patch.start()
            self.addCleanup(patch.stop)
        patch = mock.patch.object(P.time, 'sleep', lambda *_: None)
        patch.start()
        self.addCleanup(patch.stop)
        today = P.datetime.now()
        self.day = lambda n: (today - P.timedelta(days=n)).strftime('%Y-%m-%d')
        self.reports = {
            b'%PDF-a1': routine(number='ROUT-26000001', score=94, cited=[COLD, HANDS, FLOOR]),
            b'%PDF-draft': routine(number='ROUT-26000010', score=100),
            b'%PDF-final': routine(number='ROUT-26000010', score=96, cited=[COLD]),
            b'%PDF-other': routine(number='ROUT-26009999', score=98, cited=[FLOOR]),
        }

    def run_fetch(self, site, **kw):
        with mock.patch.object(P, '_psd_session', lambda: site), \
                mock.patch.object(P, '_oc_pdf_text_rows', lambda data: self.reports.get(bytes(data), [])):
            return P.fetch_pasadena(**kw)

    def site(self, **kw):
        permits = [permit(pid='p-1'), permit(dba='EXAMPLE NOODLES', street='200 N EXAMPLE AVE', pid='p-2'),
                   permit(dba='EXAMPLE STADIUM - CONCESSION STAND B', pid='p-3'),
                   permit(dba='EXAMPLE TACOS', street='300 S EXAMPLE ST', pid='p-4')]
        visits = {
            'p-1': visit(number='ROUT-26000001', day=self.day(9), score=94.0, attachments=('a1',))
            + visit(number='PERM-26000003', day=self.day(3), kind='Permit Reinstatement',
                    rating='No Violations Observed', status='Permit Reinstated', score=0.0, attachments=('z9',))
            + visit(number='ROUT-25000000', day='2025-12-02', score=99.0, attachments=('old',)),
            # the report was filed twice: the first filing is a draft with nothing marked
            'p-2': visit(number='ROUT-26000010', day=self.day(6), score=96.0, attachments=('draft', 'final')),
            'p-3': visit(number='ROUT-26000020', day=self.day(5), score=90.0, attachments=('stand',)),
            # another inspection's report hangs on this visit
            'p-4': visit(number='ROUT-26000030', day=self.day(4), score=98.0, attachments=('other',)),
        }
        return _Site(permits, visits, **kw)

    def test_a_window(self):
        site = self.site()
        recs = self.run_fetch(site, since_date=self.day(10))
        self.assertEqual([(r['source_id'], r.get('risk_score'), r.get('followup_status'), r.get('total_violations'))
                          for r in recs],
                         [('psd_PF-25000001_ROUT-26000001', 94, None, 3),
                          ('psd_PF-25000001_ROUT-26000010', 96, None, 1),
                          ('psd_PF-25000001_ROUT-26000030', 98, None, 0),
                          ('psd_PF-25000001_PERM-26000003', None, 'cleared_to_reopen', None)])
        self.assertEqual([r['name'] for r in recs],
                         ['Example Kitchen', 'Example Noodles', 'Example Tacos', 'Example Kitchen'])
        lists = [b['entityId'] for p, b in site.asked if p == 'GetInspections']
        self.assertEqual(sorted(lists), ['p-1', 'p-2', 'p-4'])                 # the stadium stand is never opened
        opened = [b['AttachmentId'] for p, b in site.asked if p == 'DownloadReport']
        self.assertEqual(sorted(opened), ['a1', 'draft', 'final', 'other'])    # no reinstatement, no old visit
        self.assertEqual((self.holds, self.status), ([], []))
        self.assertNotIn('placeholder', repr(recs).lower())

    def older_site(self, **kw):
        site = self.site(**kw)
        site.older = [older_permit(pid='PR1'), older_permit('EXAMPLE NOODLE HOUSE', '200 N EXAMPLE AVE', 'PR2'),
                      older_permit('CLOSED LONG AGO DINER', '900 E EXAMPLE BLVD', 'PR9')]
        site.older_visits = {
            'PR1': [older_visit('2024-05-06', lines=[O_COLD, O_FLOOR], pid='PR1'),
                    older_visit('2022-03-01', lines=[O_FLOOR], pid='PR1'),            # before PSD_ENV_START
                    older_visit('2025-12-02', lines=[O_HANDS], pid='PR1'),            # the current system lists it
                    older_visit('2025-11-20', lines=[O_HANDS], pid='PR1'),
                    older_visit('2023-08-09', 'INSPECTION FOLLOW-UP', '102', [O_FLOOR], pid='PR1')],
            'PR2': [older_visit('2023-02-03', lines=[O_ROACH], pid='PR2')],
            'PR9': [older_visit('2024-01-01', lines=[O_ROACH], pid='PR9')],
        }
        return site

    def test_a_backfill_also_reads_the_older_system(self):
        site = self.older_site()
        recs = self.run_fetch(site, since_date='2023-01-01')
        older = [(r['source_id'], r['name'], r['risk_score']) for r in recs if r['inspection_date'] < '2025-11-25']
        self.assertEqual(older, [('psd_PR1_2024-05-06_100', 'Example Kitchen', 95),
                                 ('psd_PR1_2025-11-20_100', 'Example Kitchen', 98)])
        # 'Example Noodles' is not 'Example Noodle House', and the closed diner has no current permit
        self.assertEqual([b['entityId'] for p, b in site.asked if p == 'GetEnvisionInspections'], ['PR1'])
        self.assertEqual(len([r for r in recs if r['inspection_date'] == '2025-12-02']), 1)
        self.assertEqual((self.holds, self.status), ([], []))
        self.assertNotIn('placeholder', repr(recs).lower())

    def test_a_backfill_chunk_before_the_change_ships_older_visits_alone(self):
        site = self.older_site()
        recs = self.run_fetch(site, since_date='2023-01-01', until_date='2024-12-31')
        self.assertEqual([r['source_id'] for r in recs], ['psd_PR1_2024-05-06_100'])
        self.assertEqual([p for p, b in site.asked if p == 'DownloadReport'], [])

    def test_a_weekly_run_or_a_test_run_never_asks_the_older_system(self):
        for kw in ({'since_date': self.day(10)}, {'limit': 5}, {}):
            site = self.older_site()
            self.run_fetch(site, **kw)
            self.assertEqual([p for p, b in site.asked if 'Envision' in p], [], kw)

    def test_an_older_list_that_fails_holds_the_window(self):
        recs = self.run_fetch(self.older_site(fail={'PR1'}), since_date='2023-01-01')
        self.assertTrue(all(not r['source_id'].startswith('psd_PR') for r in recs))
        self.assertEqual(self.holds[0][1]['key'], 'lists')
        self.assertEqual(self.status[0][:2], (P.PSD_GROUP, 'error'))

    def test_the_older_permit_list_must_read_whole(self):
        fail = {'older:' + k for k in ('PASADENA', '91104')}
        recs = self.run_fetch(self.older_site(fail=fail), since_date='2023-01-01')
        self.assertTrue(all(not r['source_id'].startswith('psd_PR') for r in recs))
        self.assertEqual(self.status[0][:2], (P.PSD_GROUP, 'error'))

    def test_the_list_reads_by_zip_when_the_town_keyword_fails(self):
        recs = self.run_fetch(self.site(fail={'PASADENA'}), since_date=self.day(10))
        self.assertEqual(len(recs), 4)
        self.assertEqual(self.status, [])

    def test_a_list_that_is_not_whole_ships_nothing(self):
        recs = self.run_fetch(self.site(fail={'PASADENA', '91104'}), since_date=self.day(10))
        self.assertEqual(recs, [])
        self.assertEqual(self.status[0][:2], (P.PSD_GROUP, 'error'))
        self.assertEqual(self.holds[0][1]['key'], 'list')

    def test_a_permit_that_does_not_list_holds_the_window(self):
        recs = self.run_fetch(self.site(fail={'p-2'}), since_date=self.day(10))
        self.assertEqual(len(recs), 3)
        self.assertEqual(self.holds[0][1]['key'], 'lists')
        self.assertEqual(self.status[0][:2], (P.PSD_GROUP, 'error'))

    def test_a_report_that_does_not_download_is_held_and_ships_on_the_score(self):
        recs = self.run_fetch(self.site(fail={'a1'}), since_date=self.day(10))
        first = [r for r in recs if r['source_id'].endswith('ROUT-26000001')][0]
        self.assertEqual((first['risk_score'], first['violations']), (94, []))
        self.assertEqual(self.holds[0][1]['key'], 'report:ROUT-26000001')

    def test_a_refusal_is_blocked(self):
        recs = self.run_fetch(self.site(refuse=True), since_date=self.day(10))
        self.assertEqual(recs, [])
        self.assertEqual(self.status[0][:2], (P.PSD_GROUP, 'blocked'))

    def test_dispatch(self):
        self.assertTrue(callable(P.fetch_pasadena))
        self.assertEqual(len(P.PSD_ITEMS), 49)
        self.assertEqual(P.PSD_ITEM_NUMBERS['PERMIT SUSPENSION'], 48)


if __name__ == '__main__':
    unittest.main()
