"""Nebraska Department of Agriculture (ecmp.nebraska.gov/agr-fspav): the
viewer's search answer, a report read as an image (the answer marks, the gray
finding boxes and the page-break foot, on pages drawn here), a box's findings,
the totals table every read is checked against, and the record. Made-up
places, no network; the image reader itself is replaced by canned text."""
import io
import os
import sys
import unittest
from unittest import mock

sys.path.insert(0, os.path.join(os.path.dirname(__file__), '..'))
import dinescores_pipeline as dp  # noqa: E402

try:
    from PIL import Image, ImageDraw
except ImportError:                        # the plain test job installs requests only
    Image = None

HEAD = ('RETAIL INSPECTION REPORT\nFirm #: 12345 Date: 11/12/2026\nEstablishment Name: PRAIRIE TABLE CAFE\n'
        'Address: 410 MAIN ST Purpose: Regular\nCity: KEARNEY Zip: 68847\n')
TAIL = ('The kitchen was being cleaned at the time of the visit. Call 402-555-0100 with questions.\n'
        'Person in Charge Sample Person\nInspector Info Sample Inspector\n'
        'Violations Corrected On Site Repeat Violations\n'
        'Priority Item 1 1 0\nPriority Foundation Item 1 0 0\nCore Item 2 0 1\nTotal Violations 4 1 1\n')
BOXES = [
    {'after': 10, 'text': '5-205.11 The handwashing sink was blocked by a mop bucket. - (COS) - (PF)\n'},
    {'after': 16, 'text': 'RISK FACTORS AND INTERVENTIONS (continued)\n'},
    {'after': 22, 'text': '3-501.16 Cut melons were holding at 47 degrees F in the\nprep cooler. - (P)\n'},
    {'after': 22, 'text': 'Comment: The cooler was adjusted during the visit.\n'},
    {'after': 49, 'text': ('4-601.11 The shelving under the grill has a build up of grease. - (R) - (Core)\n'
                           '81-2,272.01 The floor drain cover is missing. - (Core)\n')},
]


def _scan(boxes=BOXES, head=HEAD, tail=TAIL, gap='Off Sale? Two dented cans of soup\nFollow-up [ ]\n', marks=56):
    return {'marks': ['Y'] * marks, 'head': head, 'boxes': [dict(b) for b in boxes], 'gap': gap, 'tail': tail}


def _row(**kw):
    row = {'id': 'tok', 'day': '2026-11-12', 'name': 'PRAIRIE TABLE CAFE, THE', 'street': '410 MAIN ST',
           'town': 'KEARNEY'}
    row.update(kw)
    return row


class ParseTest(unittest.TestCase):
    def test_chunks(self):
        self.assertEqual(
            dp._nda_chunks('4-601.11 Grease on the shelf. - (R) - (Core)\n6-501.12 The floor is dirty. - (COS) - (Core)\n'),
            [('4-601.11 Grease on the shelf.', 'core', True, False),
             ('6-501.12 The floor is dirty.', 'core', False, True)])
        # the Food Code's own '(Pf)' is not a mark: a mark follows a dash
        self.assertEqual(dp._nda_chunks('3-302.11 Raw food is kept apart (Pf) from cooked food - (P)\n'),
                         [('3-302.11 Raw food is kept apart (Pf) from cooked food', 'priority', False, False)])
        # a box that goes on in the next band, and a mark the box's edge cut
        self.assertEqual(dp._nda_chunks('5-202.12 Hot water was not')[0][1], None)
        self.assertEqual(dp._nda_chunks('6-301.14 A sign is needed at the sink - (Core')[0][:2],
                         ('6-301.14 A sign is needed at the sink', 'core'))
        self.assertEqual(dp._nda_chunks('6-301.14 A sign is needed at the sink - (P')[0][:2],
                         ('6-301.14 A sign is needed at the sink', None))
        # two findings whose first has no mark: the second line opens on a code section
        got = dp._nda_chunks('3-304.14 Wiping cloths were left on the counter\n4-602.13 The fan guard is dusty - (Core)\n')
        self.assertEqual([(w[:8], t) for w, t, _, _ in got], [('3-304.14', None), ('4-602.13', 'core')])

    def test_totals(self):
        got = dp._nda_totals(TAIL)
        self.assertEqual(got['priority'], (1, 1, 0))
        self.assertEqual(got['total'], (4, 1, 1))
        # an empty zero reads as 'O', '6)' or 'e)'; 'Item' as 'ltem'
        got = dp._nda_totals('Priority ltem O 6) e)\nPriority Foundation Item 0 0 0\nCore Item 2 O 0\nTotal Violations 2 0 0\n')
        self.assertEqual(got['core'], (2, 0, 0))
        # one row the reader lost is the total less the others
        got = dp._nda_totals('Priority Item 1 0 0\nCore Item 2 0 1\nTotal Violations 5 0 1\n')
        self.assertEqual(got['priority_foundation'], (2, 0, 0))
        # what the table's borders and its zeros read as ('|', ')', '6)', '0:', 'Tota!')
        got = dp._nda_totals('Priority Item | 1 0 )\nPriority Foundation Item | 2 6) 0\nCore Item | 2 0: 1\n'
                             'Tota! Violations 5 \u00a2) 1\n')
        self.assertEqual((got['priority'], got['core'], got['total']), ((1, 0, 0), (2, 0, 1), (5, 0, 1)))
        # ... which is safe only because a column must add up: a 6 read as '6)' fails the table
        self.assertIsNone(dp._nda_totals('Priority Item 6) 0 0\nPriority Foundation Item 0 0 0\nCore Item 1 0 0\n'
                                         'Total Violations 7 0 0\n'))
        # a column that does not add up, or two rows lost: no table
        self.assertIsNone(dp._nda_totals('Priority Item 1 0 0\nPriority Foundation Item 1 0 0\nCore Item 2 0 0\n'
                                         'Total Violations 5 0 0\n'))
        self.assertIsNone(dp._nda_totals('Core Item 2 0 1\nTotal Violations 5 0 1\n'))
        self.assertIsNone(dp._nda_totals('Priority Item 3 0 0\nCore Item 2 0 1\nTotal Violations 4 0 1\n'))

    def test_parse(self):
        rep = dp._nda_parse(_scan())
        self.assertEqual((rep['day'], rep['purpose'], rep['zip'], rep['form']), ('2026-11-12', 'Regular', '68847', 56))
        self.assertEqual([(f['item'], f['code'], f['tier'], f['repeat'], f['cos']) for f in rep['findings']],
                         [(10, '5-205.11', 'priority_foundation', False, True),
                          (22, '3-501.16', 'priority', False, False),
                          (49, '4-601.11', 'core', True, False),
                          (49, '81-2,272.01', 'core', False, False)])
        self.assertEqual(rep['findings'][1]['words'], 'Cut melons were holding at 47 degrees F in the prep cooler.')
        self.assertEqual(rep['comments'], [(22, 'The cooler was adjusted during the visit.')])
        self.assertEqual(rep['off_sale'], 'Two dented cans of soup')
        self.assertTrue(rep['remarks'].startswith('The kitchen was being cleaned'))
        self.assertNotIn('Sample', rep['remarks'])            # nothing from the signature block on

    def test_a_box_split_in_bands_and_by_the_page(self):
        boxes = [{'after': 10, 'text': '5-205.11 The handwashing sink was blocked\n'},
                 {'after': 10, 'text': 'by a mop bucket. - (PF)\n'},
                 {'after': 30, 'foot': True, 'text': '6-301.14 Handwashing signs are needed in the\n'},
                 {'after': 30, 'text': 'toilet rooms. - (Core)\n'},
                 {'after': 40, 'foot': True, 'text': 'Page 2 of 3\n'},                 # a foot that opens no box
                 {'after': 40, 'text': '4-601.11 The can opener blade is dirty. - (Core)\n'}]
        tail = TAIL.replace('Priority Item 1 1 0', 'Priority Item 0 0 0').replace('Core Item 2 0 1', 'Core Item 2 0 0') \
                   .replace('Total Violations 4 1 1', 'Total Violations 3 0 0')
        rep = dp._nda_parse(_scan(boxes, tail=tail))
        self.assertEqual([(f['item'], f['words']) for f in rep['findings']],
                         [(10, 'The handwashing sink was blocked by a mop bucket.'),
                          (30, 'Handwashing signs are needed in the toilet rooms.'),
                          (40, 'The can opener blade is dirty.')])

    def test_a_cut_mark_takes_the_tier_the_table_misses(self):
        boxes = [dict(b) for b in BOXES]
        boxes[2] = {'after': 22, 'text': '3-501.16 Cut melons were holding at 47 degrees F. - (P\n'}
        rep = dp._nda_parse(_scan(boxes))
        self.assertEqual(rep['findings'][1]['tier'], 'priority')
        # two tiers open: not settled, so not read
        boxes[0] = {'after': 10, 'text': '5-205.11 The handwashing sink was blocked. - (P\n'}
        with self.assertRaisesRegex(dp._NdaUnread, 'no tier the totals table'):
            dp._nda_parse(_scan(boxes))

    def test_a_read_that_is_not_the_tables_is_not_read(self):
        with self.assertRaisesRegex(dp._NdaUnread, 'fewer findings'):
            dp._nda_parse(_scan(BOXES[:3]))
        more = BOXES + [{'after': 50, 'text': '6-501.12 The floor under the fryer is dirty. - (Core)\n'}]
        with self.assertRaisesRegex(dp._NdaUnread, 'more findings'):
            dp._nda_parse(_scan(more))
        with self.assertRaisesRegex(dp._NdaUnread, 'totals table that does not read'):
            dp._nda_parse(_scan(tail='Person in Charge\n'))
        with self.assertRaisesRegex(dp._NdaUnread, 'no date'):
            dp._nda_parse(_scan(head='RETAIL INSPECTION REPORT\n'))


class RecordTest(unittest.TestCase):
    def test_record(self):
        rec, why = dp._nda_record(_row(), dp._nda_parse(_scan()))
        self.assertEqual(why, '')
        self.assertEqual((rec['name'], rec['address'], rec['city'], rec['state'], rec['zip']),
                         ('The Prairie Table Cafe', '410 Main St', 'Kearney', 'NE', '68847'))
        self.assertEqual((rec['inspection_type'], rec['results'], rec['original_score']), ('Routine', '', None))
        # each item once at its worst tier: P, PF, and item 49's two core findings once
        self.assertEqual((rec['priority_violations'], rec['priority_foundation_violations'], rec['core_violations']),
                         (1, 1, 1))
        self.assertEqual(rec['risk_score'], 100 - 5 - 2 - 1)
        lines = [v[2] for v in rec['violations']]
        self.assertEqual(lines[0], '10: 5-205.11 The handwashing sink was blocked by a mop bucket. Corrected on site.')
        self.assertEqual(lines[2], '49: 4-601.11 The shelving under the grill has a build up of grease. Repeat violation.')
        self.assertEqual(lines[3], '49: 81-2,272.01 The floor drain cover is missing.')
        notes = [v[2] for v in rec['violations'] if v[1] == 'note']
        self.assertIn('22: The cooler was adjusted during the visit.', notes)
        self.assertIn('Placed off sale: Two dented cans of soup', notes)
        self.assertTrue(any(n.startswith('The kitchen was being cleaned') for n in notes))
        self.assertFalse(any('402-555' in v[2] for v in rec['violations']))       # no telephone number ships
        self.assertEqual(rec['source'], dp.NDA_SOURCE)
        self.assertEqual(rec['source_id'], f"nda_{dp.make_restaurant_id('The Prairie Table Cafe', '410 Main St', 'Kearney')}_20261112")
        self.assertEqual(rec['source_url'], dp.NDA_URL)

    def test_follow_up_and_other_purposes(self):
        rec, _ = dp._nda_record(_row(), dp._nda_parse(_scan(head=HEAD.replace('Regular', 'FOLLOW-UP'))))
        self.assertEqual(rec['inspection_type'], 'Follow-up')
        self.assertTrue(rec['source_id'].endswith('_20261112_f'))
        self.assertEqual(dp.followup_type_class(rec['inspection_type']), 'f')    # the sitewide rule keeps it from lifting
        rec, why = dp._nda_record(_row(), dp._nda_parse(_scan(head=HEAD.replace('Regular', 'Complaint'))))
        self.assertIsNone(rec)
        self.assertEqual(why, 'purpose complaint')
        with self.assertRaisesRegex(dp._NdaUnread, 'no purpose'):
            dp._nda_record(_row(), dp._nda_parse(_scan(head=HEAD.replace('Purpose: Regular', ''))))

    def test_the_report_must_be_the_listed_visit(self):
        with self.assertRaisesRegex(dp._NdaUnread, 'not the listed one'):
            dp._nda_record(_row(day='2026-11-13'), dp._nda_parse(_scan()))

    def test_closure_is_an_f(self):
        tail = TAIL.replace('The kitchen was being cleaned at the time of the visit.',
                            'The establishment was closed by the department until hot water is restored.')
        self.assertTrue(dp._nda_closed(['The establishment was closed by the department until hot water is restored.']))
        rec, _ = dp._nda_record(_row(), dp._nda_parse(_scan(tail=tail)))
        self.assertEqual((rec['results'], rec['risk_score']), ('Closed', dp.VERDICT_FAIL_RISK_CAP))

    def test_what_is_and_is_not_a_closure(self):
        for words in ('This establishment has agreed to stay closed until pest control has treated the kitchen.',
                      'Due to the firm not having hot water, they were asked to voluntarily close until the plumber comes.',
                      'This is the second voluntary closing this location has had.',
                      'The truck will remain closed until proper water temperatures are achieved.'):
            self.assertTrue(dp._nda_closed([words]), words)
        for words in ('Dumpster lids must remain closed at all times unless trash is being thrown out.',
                      'Firm was closed at the time of inspection.',
                      'The owner stated this location is closed for the season.',
                      'Kitchen is closed but the owner would like to keep the food permit.',
                      'If hot water is not restored the firm will be asked to close.',
                      'The back door must be self-closing. Employees must drink from a closed beverage container.'):
            self.assertFalse(dp._nda_closed([words]), words)
        tail = TAIL.replace('The kitchen was being cleaned at the time of the visit.',
                            'Dumpster lids must remain closed at all times.')
        rec, _ = dp._nda_record(_row(), dp._nda_parse(_scan(tail=tail)))
        self.assertEqual(rec['results'], '')

    def test_names_and_certificate_numbers_stay_out_of_the_words(self):
        # made-up people: a sentence that opens on a first name and goes on
        # with something a person does
        for said, ships in (
                ('Wilma has taken Manager ServSafe expires 11/01/2028.',
                 'Staff has taken Manager ServSafe expires 11/01/2028.'),
                ('Truck was winterized. Wilma Hartwell added a second unit permit.',
                 'Truck was winterized. Staff added a second unit permit.'),
                ('Zorvana Quibble has taken manager level ServSafe Cert: 25823420 expires 6/10/2029.',
                 'Staff has taken manager level ServSafe Cert expires 6/10/2029.'),
                ('Training (a made-up company) verification number 254i12-kdid5bd on file.',
                 'Training (a made-up company) verification number on file.')):
            self.assertEqual(dp._nda_words(said), ships)
        # towns that are also first names, and words that only look like one
        for said in ('A new one can be obtained by calling the Lincoln office.',
                     'There is a course being offered in Columbus on September 15th.',
                     'Mark the containers with the date.',
                     'Firm has rebuilt the clubhouse.',
                     'Certificate expires 2028.',
                     'License number 1234567 posted.',
                     '81-2,272.01 Maintain foods at 41 degrees F or below.'):
            self.assertEqual(dp._nda_words(said), said)

    def test_a_capitalised_word_the_reader_does_not_know_is_marked(self):
        # made-up names the Census lists do not hold
        for said, ships in (
                ('Store Manager Zorvana Quibblex has the food manager certificate.',
                 ('Store Manager has the food manager certificate.',
                  'Store Manager [name] has the food manager certificate.')),
                ('At the end of the inspection they got ahold of Zorvana.',
                 ('At the end of the inspection they got ahold of [name].',)),
                ('Phone conversation with Quibblex regarding the ice machine.',
                 ('Phone conversation with [name] regarding the ice machine.',))):
            self.assertIn(dp._nda_words(said), ships)
        # the image reader's slips, shouted words and a misspelt pest stay
        for said in ('Qbserved mold in the ice machine. Asink was blocked by boxes.',
                     'Eoods in the cooler need a date. Miake sure the Miop sink is clear.',
                     'Food shall be Bonstructed of safe materials. UNPACKAGED food was DISCADED.',
                     'Observed Cockaroaches behind the Kearney store cooler.',
                     'Per the Nebraska Pure Food Act the permit is posted.'):
            self.assertEqual(dp._nda_words(said), said)
        # the firm's own name and town are public already
        self.assertEqual(dp._nda_words('Initial inspection for Zorvana taco truck in Quibblex.',
                                       frozenset({'zorvana', 'quibblex'})),
                         'Initial inspection for Zorvana taco truck in Quibblex.')

    def test_a_bar_named_for_its_owner_does_not_let_the_owner_through(self):
        own = frozenset({'pat', 'placeholder', 'tavern'})
        # the firm's name as it is written stays
        for said in ("Initial inspection for Pat's Tavern.", 'The Pat Placeholder Tavern sign is posted.'):
            self.assertEqual(dp._nda_words(said, own), said)
        # the first name alone is a person
        self.assertNotIn('Pat', dp._nda_words('The cooler was fixed and Pat will call the office.', own))

    def test_a_town_that_is_a_first_name_stays_only_as_a_town(self):
        for said in ('The course is offered in Wayne on August 12.', 'Call the Wayne office to schedule.',
                     'Licensed in Thomas County.', 'A sister store in Gordon, NE holds the records.',
                     'The Lincoln office has the plans.', 'The Kearney store ships the meat.'):
            self.assertEqual(dp._nda_words(said), said)
        for said in ('The cooler was fixed and Wayne will call the office.',
                     'Left a copy with Gordon at the front counter.'):
            out = dp._nda_words(said)
            self.assertNotIn('Wayne', out)
            self.assertNotIn('Gordon', out)

    def test_a_name_typed_in_capitals_is_marked(self):
        out = dp._nda_words('THIS INSPECTION WAS DONE OVER THE PHONE TALKING TO PAT ZORVANA')
        self.assertNotIn('PAT', out.split())
        self.assertNotIn('ZORVANA', out)
        self.assertIn('[name]', out)
        said = 'THE PVB MUST BE INSTALLED. UNPACKAGED FOOD WAS DISCADED.'
        self.assertEqual(dp._nda_words(said), said)

    def test_the_food_codes_non_sewage_sentence_is_no_sewage_finding(self):
        boxes = [{'after': 50, 'text': ('5-403.12 Condensate drainage and other non-sewage liquids shall be drained from '
                                        'point of discharge to disposal according to law. (Mop water is dumped on the '
                                        'ground outside.) - (Core)\n')}]
        tail = ('Person in Charge Sample Person\nViolations Corrected On Site Repeat Violations\n'
                'Priority Item 0 0 0\nPriority Foundation Item 0 0 0\nCore Item 1 0 0\nTotal Violations 1 0 0\n')
        rec, why = dp._nda_record(_row(), dp._nda_parse(_scan(boxes=boxes, tail=tail, gap='')))
        self.assertEqual(why, '')
        self.assertEqual(rec['risk_score'], 99)
        self.assertIn('non-sewage liquids', rec['violations'][0][2])
        self.assertIsNone(dp.regex_text_cap(dp.build_violation_text([tuple(v) for v in rec['violations']])))

    def test_a_stray_mark_read_after_a_tier_is_no_finding(self):
        # the image reader sometimes reads the box's edge as a brace after the tag
        boxes = [{'after': 49, 'text': '5-202.11 The three compartment sink needs an indirect waste line. - (P)}\n'},
                 {'after': 51, 'text': '5-501.17 The toilet room trash can needs a lid. - (Core) |\n'}]
        tail = ('Person in Charge Sample Person\nViolations Corrected On Site Repeat Violations\n'
                'Priority Item 1 0 0\nPriority Foundation Item 0 0 0\nCore Item 1 0 0\nTotal Violations 2 0 0\n')
        rep = dp._nda_parse(_scan(boxes=boxes, tail=tail, gap=''))
        self.assertEqual([(f['item'], f['tier']) for f in rep['findings']], [(49, 'priority'), (51, 'core')])
        # words with no tier are still a finding the totals table has to settle
        boxes.append({'after': 53, 'text': 'The floor under the fryer is greasy\n'})
        with self.assertRaises(dp._NdaUnread):
            dp._nda_parse(_scan(boxes=boxes, tail=tail, gap=''))

    def test_a_clean_visit(self):
        tail = ('Person in Charge\nPriority Item 0 0 0\nPriority Foundation Item 0 0 0\nCore Item 0 0 0\n'
                'Total Violations 0 0 0\n')
        rec, _ = dp._nda_record(_row(), dp._nda_parse(_scan([], tail=tail, gap='', marks=55)))
        self.assertEqual((rec['risk_score'], rec['violations'], rec['total_violations']), (100, [], 0))

    def test_a_finding_with_no_words_takes_its_items_title(self):
        boxes = [{'after': 38, 'text': '6-501.111 - (Core)\n'}]
        tail = ('Person in Charge\nPriority Item 0 0 0\nPriority Foundation Item 0 0 0\nCore Item 1 0 0\n'
                'Total Violations 1 0 0\n')
        rec, _ = dp._nda_record(_row(), dp._nda_parse(_scan(boxes, tail=tail)))
        line = rec['violations'][0][2]
        self.assertTrue(line.startswith('38: 6-501.111 '))
        self.assertGreater(len(line), len('38: 6-501.111 ') + 8)
        self.assertNotEqual(rec['results'], 'Closed')

    def test_place(self):
        self.assertEqual(dp._nda_place(_row(name="CASEY'S GENERAL STORE #1234", street='100 W HWY 30', town='S SIOUX CITY'))[2],
                         'South Sioux City')
        self.assertEqual(dp._nda_place(_row(town='MC COOK'))[2], 'McCook')
        self.assertEqual(dp._nda_place(_row(town="O'NEILL"))[2], "O'Neill")
        self.assertEqual(dp._nda_place(_row(name='Corner Bakery'))[0], 'Corner Bakery')


class SearchTest(unittest.TestCase):
    ANSWER = {'Data': [
        {'ID': 'tok+1/2=', 'Name': 'x', 'DisplayColumnValues': [
            {'Value': '11/12/2026'}, {'Value': 'PRAIRIE TABLE CAFE &amp; BAR'}, {'Value': 'SAMPLE OWNER LLC'},
            {'Value': '410 MAIN ST'}, {'Value': 'KEARNEY'}]},
        {'ID': 'tok2', 'Name': 'y', 'DisplayColumnValues': [
            {'Value': '1/5/2026'}, {'Value': 'MILL ST. GROCERY'}, {'Value': 'SAMPLE OWNER'},
            {'Value': ''}, {'Value': 'O&#39;NEILL'}]}],
        'Truncated': False,
        'DisplayColumns': [{'Heading': 'Inspection Date'}, {'Heading': 'Firm Name'}, {'Heading': 'Owner Name'},
                           {'Heading': 'Street'}, {'Heading': 'City'}]}

    def test_rows_never_read_the_owner(self):
        rows = dp._nda_rows(self.ANSWER)
        self.assertEqual(rows[0], {'id': 'tok+1/2=', 'day': '2026-11-12', 'name': 'PRAIRIE TABLE CAFE & BAR',
                                   'street': '410 MAIN ST', 'town': 'KEARNEY'})
        self.assertEqual((rows[1]['day'], rows[1]['town']), ('2026-01-05', "O'NEILL"))
        self.assertNotIn('SAMPLE OWNER', repr(rows))
        self.assertNotIn('Owner Name', dp.NDA_COLUMNS)

    def test_a_changed_answer_is_not_read(self):
        moved = dict(self.ANSWER, DisplayColumns=[{'Heading': 'Inspection Date'}, {'Heading': 'Firm'}])
        with self.assertRaises(dp._NdaUnread):
            dp._nda_rows(moved)
        with self.assertRaises(dp._NdaUnread):
            dp._nda_rows({'Message': 'error'})

    def test_a_week_with_nothing_posted_is_empty_not_changed(self):
        # what the viewer answers for a week no report is dated in yet: no rows and no headings
        empty = {'Data': [], 'Truncated': False, 'DisplayColumns': None}
        self.assertEqual(dp._nda_rows(empty), [])
        with mock.patch.object(dp, '_nda_call', lambda session, url, body=None, binary=False: dict(empty)):
            self.assertEqual(dp._nda_search(None, '2026-12-24', '2026-12-30'), [])
        # headings that came and are not the ones read are still a changed search
        with self.assertRaises(dp._NdaUnread):
            dp._nda_rows({'Data': [], 'DisplayColumns': [{'Heading': 'Inspection Date'}, {'Heading': 'Firm'}]})
        # and rows without headings do not read
        with self.assertRaises(dp._NdaUnread):
            dp._nda_rows(dict(self.ANSWER, DisplayColumns=None))

    def test_search_asks_by_inspection_date(self):
        sent = {}

        def call(session, url, body=None, binary=False):
            sent.update(url=url, body=body)
            return dict(self.ANSWER, Truncated=True)
        with mock.patch.object(dp, '_nda_call', call):
            self.assertIsNone(dp._nda_search(None, '2026-11-09', '2026-11-15'))     # cut short: the caller splits
        self.assertTrue(sent['url'].endswith('/CustomQuery/KeywordSearch'))
        self.assertEqual([(k['Value'], k['KeywordOperator']) for k in sent['body']['Keywords']],
                         [('11/09/2026', '>='), ('11/15/2026', '<=')])

    def _session(self, status, text, asked):
        class Answer:
            status_code = status
            content = text.encode()

            def json(self):
                raise ValueError('not JSON')
        Answer.text = text

        class Session:
            def get(self, url, timeout=None):
                asked.append(url)
                return Answer()
        return Session()

    def test_a_full_disk_is_not_asked_again(self):
        asked = []
        session = self._session(500, '{"Message":"There is not enough space on the disk.\\r\\n"}', asked)
        with mock.patch.object(dp.time, 'sleep', side_effect=AssertionError('waited to try again')), \
                self.assertRaises(dp._NdaUnread) as e:
            dp._nda_call(session, dp.NDA_API + '/Document/x/', binary=True)
        self.assertEqual(len(asked), 1)
        self.assertIn(dp.NDA_DISK_FULL_WHY, str(e.exception))
        self.assertEqual(dp._nda_download_failure(e.exception), 'disk')

    def test_another_server_error_is_tried_again(self):
        asked = []
        session = self._session(500, 'An error has occurred.', asked)
        with mock.patch.object(dp.time, 'sleep'), mock.patch.object(dp, '_past_deadline', return_value=False), \
                self.assertRaises(dp._NdaUnread) as e:
            dp._nda_call(session, dp.NDA_API + '/Document/x/', binary=True)
        self.assertEqual(len(asked), dp.NDA_TRIES)
        self.assertEqual(str(e.exception), 'HTTP 500')

    def test_weeks_newest_first(self):
        self.assertEqual(dp._nda_chunks_of('2026-11-01', '2026-11-16'),
                         [('2026-11-10', '2026-11-16'), ('2026-11-03', '2026-11-09'), ('2026-11-01', '2026-11-02')])


class FetchTest(unittest.TestCase):
    def setUp(self):
        self._saved = (dict(dp._GROUP_STATUS), dict(dp._FRESHNESS_HOLDS), dp._FRESHNESS)
        dp._GROUP_STATUS.pop(dp.NDA_GROUP, None)
        dp._FRESHNESS = {'groups': {dp.NDA_GROUP: {}}, 'sources': {dp.NDA_SOURCE: {'group': dp.NDA_GROUP}}}
        dp._FRESHNESS_HOLDS.clear()

    def tearDown(self):
        dp._GROUP_STATUS.clear()
        dp._GROUP_STATUS.update(self._saved[0])
        dp._FRESHNESS_HOLDS.clear()
        dp._FRESHNESS_HOLDS.update(self._saved[1])
        dp._FRESHNESS = self._saved[2]

    def test_without_the_image_tools_nothing_is_read(self):
        with mock.patch.object(dp, '_nda_tools_missing', return_value='tesseract'), \
                mock.patch.object(dp, '_nda_search', side_effect=AssertionError('searched')):
            self.assertEqual(dp.fetch_nebraska_ag(), [])
        self.assertEqual(dp._GROUP_STATUS[dp.NDA_GROUP][0], 'skipped')

    def _run(self, visit, rows=None, **kw):
        rows = rows if rows is not None else [_row(id='a'), _row(id='b', name='MILL ST GROCERY'),
                                              _row(id='c', name='COUNTY JAIL KITCHEN'),
                                              _row(id='d', name='ROAD STAND', street='')]
        asked = []

        def search(session, a, b):
            asked.append((a, b))
            return [r for r in rows if a <= r['day'] <= b]
        with mock.patch.object(dp, '_nda_tools_missing', return_value=''), \
                mock.patch.object(dp, '_nda_search', search), mock.patch.object(dp, '_nda_visit', visit), \
                mock.patch.object(dp, '_past_deadline', return_value=False), \
                mock.patch.dict(os.environ, {'BACKFILL_UNTIL_DATE': '2026-11-30'}):
            return dp.fetch_nebraska_ag(since_date='2026-11-01', **kw), asked

    def test_fetch(self):
        rep = dp._nda_parse(_scan())
        opened = []

        def visit(session, row):
            opened.append(row['name'])
            if row['id'] == 'b':
                return 'unread', 'fewer findings than the totals table counts'
            return 'record', dp._nda_record(row, rep)[0]
        got, asked = self._run(visit)
        self.assertEqual([r['name'] for r in got], ['The Prairie Table Cafe'])
        self.assertEqual(sorted(opened), ['MILL ST GROCERY', 'PRAIRIE TABLE CAFE, THE'])     # the jail and the blank street never open
        self.assertEqual(asked[0], ('2026-11-24', '2026-11-30'))                              # the newest week first
        self.assertEqual(asked[-1][0], '2026-11-01')
        self.assertNotIn(dp.NDA_GROUP, dp._GROUP_STATUS)                                      # one unread report is no error

    def test_a_report_listed_twice_ships_once(self):
        rep = dp._nda_parse(_scan())
        got, _ = self._run(lambda s, row: ('record', dp._nda_record(row, rep)[0]), rows=[_row(id='a'), _row(id='b')])
        self.assertEqual(len(got), 1)

    def test_a_download_that_fails_holds_the_day(self):
        # a weekly run (a history chunk never holds: it would pull the recorded latest back)
        day = (dp.datetime.now() - dp.timedelta(days=3)).strftime('%Y-%m-%d')
        with mock.patch.object(dp, '_nda_tools_missing', return_value=''), \
                mock.patch.object(dp, '_nda_search', lambda s, a, b: [_row(id='a', day=day)] if a <= day <= b else []), \
                mock.patch.object(dp, '_nda_visit', lambda s, row: ('download', 'HTTP 500')), \
                mock.patch.object(dp, '_past_deadline', return_value=False), \
                mock.patch.dict(os.environ, {k: v for k, v in os.environ.items() if not k.endswith('_UNTIL_DATE')},
                                clear=True):
            self.assertEqual(dp.fetch_nebraska_ag(), [])
        self.assertIn(day, repr(dp._FRESHNESS_HOLDS.get(dp.NDA_SOURCE)))

    def test_a_search_that_fails_is_an_error(self):
        def search(session, a, b):
            raise dp._NdaUnread('HTTP 500')
        with mock.patch.object(dp, '_nda_tools_missing', return_value=''), mock.patch.object(dp, '_nda_search', search), \
                mock.patch.object(dp, '_past_deadline', return_value=False):
            self.assertEqual(dp.fetch_nebraska_ag(), [])
        self.assertEqual(dp._GROUP_STATUS[dp.NDA_GROUP][0], 'error')

    def test_a_window_that_lists_nothing_is_an_error(self):
        got, asked = self._run(lambda s, row: self.fail('opened a report'), rows=[])
        self.assertEqual(got, [])
        self.assertEqual(asked[-1][0], '2026-11-01')                         # every week was searched
        status, why = dp._GROUP_STATUS[dp.NDA_GROUP][:2]
        self.assertEqual(status, 'error')
        self.assertIn('no report listed in 30 days', why)

    def test_many_unread_reports_are_an_error(self):
        rows = [_row(id=str(i), name=f'PLACE {i}') for i in range(30)]
        self._run(lambda s, row: ('unread', 'another count of answer marks, not a form the reader knows'), rows=rows)
        self.assertEqual(dp._GROUP_STATUS[dp.NDA_GROUP][0], 'error')

    # ---- the stop rule: a document server that is failing is not asked all day ----
    def _many(self, n=90):
        return [_row(id=str(i), name=f'PLACE {i}') for i in range(n)]

    def _stopped_run(self, why, rows=None):
        opened = []

        def visit(session, row):
            opened.append(row['id'])
            return 'download', why(row) if callable(why) else why
        _, asked = self._run(visit, rows=rows if rows is not None else self._many())
        return opened, asked

    def test_a_server_that_says_its_disk_is_full_is_not_asked_all_day(self):
        opened, asked = self._stopped_run(f'HTTP 500 ({dp.NDA_DISK_FULL_WHY})')
        # three such answers, plus what the other workers had already begun
        self.assertLessEqual(len(opened), dp.NDA_DISK_FULL_MAX + dp.NDA_WORKERS)
        self.assertEqual(asked[-1], ('2026-11-10', '2026-11-16'))            # no older week is searched
        status, why = dp._GROUP_STATUS[dp.NDA_GROUP][:2]
        self.assertEqual(status, 'error')
        self.assertIn('disk is full', why)
        self.assertIn('stopped asking', why)

    def test_a_server_that_fails_report_after_report_stops_the_run(self):
        for why in ('HTTP 500', 'HTTP 502', 'ReadTimeout', 'ConnectionError'):
            with self.subTest(why=why):
                dp._GROUP_STATUS.pop(dp.NDA_GROUP, None)
                opened, _ = self._stopped_run(why)
                self.assertLessEqual(len(opened), dp.NDA_SERVER_FAIL_MAX + dp.NDA_WORKERS)
                self.assertEqual(dp._GROUP_STATUS[dp.NDA_GROUP][0], 'error')
                self.assertIn('document server failed', dp._GROUP_STATUS[dp.NDA_GROUP][1])

    def test_a_server_that_fails_one_report_in_three_stops_the_run(self):
        rep = dp._nda_parse(_scan())
        opened = []

        def visit(session, row):
            opened.append(row['id'])
            if int(row['id']) % 3 == 0:
                return 'download', 'HTTP 500'
            return 'record', dict(dp._nda_record(row, rep)[0], source_id=row['id'])
        got, _ = self._run(visit, rows=self._many())
        self.assertLess(len(opened), 50)                                     # of 90: the tenth failure of forty
        self.assertGreater(len(got), 10)                                     # what was read before the stop ships
        self.assertEqual(dp._GROUP_STATUS[dp.NDA_GROUP][0], 'error')

    def test_a_refused_report_stops_the_run_at_once(self):
        opened, _ = self._stopped_run('HTTP 403 (refused)')
        self.assertLessEqual(len(opened), dp.NDA_WORKERS)
        status, why = dp._GROUP_STATUS[dp.NDA_GROUP][:2]
        self.assertEqual(status, 'blocked')
        self.assertIn('refused', why)

    def test_scattered_failures_stop_nothing(self):
        rep = dp._nda_parse(_scan())
        opened = []

        def visit(session, row):
            opened.append(row['id'])
            if int(row['id']) % 9 == 0:                                      # ten of ninety, never ten in forty
                return 'download', 'HTTP 500'
            return 'record', dict(dp._nda_record(row, rep)[0], source_id=row['id'])
        got, asked = self._run(visit, rows=self._many())
        self.assertEqual(len(opened), 90)
        self.assertEqual(len(got), 80)
        self.assertEqual(asked[-1][0], '2026-11-01')                         # every week searched
        self.assertNotIn(dp.NDA_GROUP, dp._GROUP_STATUS)

    def test_a_document_that_is_missing_stops_nothing(self):
        for why in ('HTTP 404', 'not a PDF'):
            with self.subTest(why=why):
                opened, asked = self._stopped_run(why, rows=self._many(30))
                self.assertEqual(len(opened), 30)                            # each document's own problem
                self.assertEqual(asked[-1][0], '2026-11-01')

    def test_a_stopped_weekly_run_holds_without_counting(self):
        day = (dp.datetime.now() - dp.timedelta(days=3)).strftime('%Y-%m-%d')
        rows = [_row(id=str(i), name=f'PLACE {i}', day=day) for i in range(40)]
        with mock.patch.object(dp, '_nda_tools_missing', return_value=''), \
                mock.patch.object(dp, '_nda_search', lambda s, a, b: rows if a <= day <= b else []), \
                mock.patch.object(dp, '_nda_visit',
                                  lambda s, row: ('download', f'HTTP 500 ({dp.NDA_DISK_FULL_WHY})')), \
                mock.patch.object(dp, '_past_deadline', return_value=False), \
                mock.patch.dict(os.environ, {k: v for k, v in os.environ.items() if not k.endswith('_UNTIL_DATE')},
                                clear=True):
            self.assertEqual(dp.fetch_nebraska_ag(), [])
        holds = dp._FRESHNESS_HOLDS.get(dp.NDA_SOURCE) or {}
        self.assertIn(day, repr(holds))                                      # read again next run
        self.assertTrue(holds)
        self.assertFalse(any(counted for counted, _ in holds.values()))      # and no count against the reports
        self.assertEqual(dp._GROUP_STATUS[dp.NDA_GROUP][0], 'error')

    def test_what_the_stop_rule_counts(self):
        kind = dp._nda_download_failure
        self.assertEqual(kind('HTTP 403 (refused)'), 'refused')
        self.assertEqual(kind(f'HTTP 500 ({dp.NDA_DISK_FULL_WHY})'), 'disk')
        self.assertEqual(kind(dp._NdaUnread(f'HTTP 500 ({dp.NDA_DISK_FULL_WHY})')), 'disk')
        for why in ('HTTP 500', 'HTTP 503', 'ReadTimeout', 'ConnectionError', 'no answer'):
            self.assertEqual(kind(why), 'server', why)
        for why in ('HTTP 404', 'HTTP 400', 'not a PDF', 'not JSON'):
            self.assertEqual(kind(why), '', why)

    def test_registered(self):
        with open(os.path.join(os.path.dirname(__file__), '..', 'dinescores_pipeline.py'), encoding='utf-8') as f:
            src = f.read()
        self.assertIn("(('nebraskaag', 'nebraskastate'), NDA_GROUP, fetch_nebraska_ag)", src)
        with open(os.path.join(os.path.dirname(__file__), '..', '.github', 'workflows', 'refresh-data.yml'),
                  encoding='utf-8') as f:
            wf = f.read()
        # the run that reads Nebraska installs the image reader, keyed on the slug's first word
        self.assertIn('tesseract-ocr', wf)
        self.assertIn("contains(env.CITIES, 'nebraska')", wf)
        self.assertRegex(wf, r'MIDWEEK="[^"\n]*\bnebraskaag\b')


@unittest.skipUnless(Image, 'Pillow is not installed')
class ImageTest(unittest.TestCase):
    """A three-page report drawn here: 56 answer marks, a finding box under
    item 10, a box that starts at the foot of page 1 and goes on at the top
    of page 2, and the comments heading after the last item."""
    W, H = 1700, 2200
    COLS = (1400, 1456, 1521, 1584)        # Y, N, N/O, N/A

    def _pages(self, marks=56):
        pages = [Image.new('L', (self.W, self.H), 255) for _ in range(3)]
        draw = [ImageDraw.Draw(p) for p in pages]

        def band(pi, y0, y1):
            draw[pi].rectangle((0, y0, self.W, y1), fill=214)

        def ink(pi, y):
            for x in range(120, 900, 40):
                draw[pi].rectangle((x, y, x + 22, y + 14), fill=0)
        ink(0, 120)                                               # the header
        band(0, 500, 540)                                         # the information block, above the first item
        at = [(0, 600 + 50 * i) for i in range(25)] + [(1, 200 + 50 * i) for i in range(25)] \
            + [(2, 200 + 50 * i) for i in range(6)]
        answers = {10: 1, 25: 1, 30: 2, 31: 3}
        for item, (pi, y) in enumerate(at[:marks], 1):
            x = self.COLS[answers.get(item, 0)]
            draw[pi].ellipse((x - 5, y - 5, x + 5, y + 5), fill=0)
        band(0, 1062, 1090)                                       # under item 10
        ink(0, 1068)
        ink(0, 1900)                                              # item 25's box starts on white at the page's foot
        band(1, 100, 140)                                         # and goes on at the top of page 2
        ink(1, 110)
        band(2, 600, 640)                                         # ADDITIONAL COMMENTS
        ink(2, 700)
        return pages

    def _pdf(self, pages):
        buf = io.BytesIO()
        pages[0].save(buf, format='PDF', save_all=True, append_images=pages[1:], resolution=200.0)
        return buf.getvalue()

    def test_marks_and_bands(self):
        pages = self._pages()
        self.assertEqual(dp._nda_bands(pages[0])[0][0] in range(498, 503), True)
        self.assertEqual(len(dp._nda_bands(pages[0])), 2)
        dots = dp._nda_dots(pages[0])
        self.assertEqual(len(dots), 25)
        statuses = dp._nda_statuses([x for _, x in dots], self.W)
        self.assertEqual(statuses[9], 'N')
        self.assertEqual(statuses[0], 'Y')
        self.assertIsNone(dp._nda_statuses([1400, 1456, 1490], self.W))        # a mark between two columns

    def test_ruled_lines_go(self):
        im = Image.new('L', (400, 200), 255)
        d = ImageDraw.Draw(im)
        d.rectangle((20, 20, 380, 180), outline=0, width=3)        # a cell's border
        d.rectangle((100, 90, 112, 112), fill=0)                   # a stroke the size of a letter's
        out = dp._nda_unrule(im)
        self.assertEqual((out.getpixel((21, 100)), out.getpixel((200, 21)), out.getpixel((379, 60))), (255, 255, 255))
        self.assertEqual(out.getpixel((106, 100)), 0)

    def test_half_size_pages_are_enlarged(self):
        small = [p.resize((self.W // 2, self.H // 2), Image.LANCZOS) for p in self._pages()]
        texts = [HEAD, 'x\n', 'y\n', 'z\n', 'ADDITIONAL COMMENTS\n', '', '']
        scan, _ = self._scan(small, texts)
        self.assertEqual(len(scan['marks']), 56)
        self.assertEqual(scan['marks'][9], 'N')
        tiny = [p.resize((425, 550)) for p in self._pages()]
        with self.assertRaisesRegex(dp._NdaUnread, 'another size'):
            self._scan(tiny, [])

    def _scan(self, pages, texts):
        calls = []

        def ocr(crops):
            calls.append(len(crops))
            return [texts.pop(0) for _ in crops]
        with mock.patch.object(dp, '_nda_ocr', ocr):
            return dp._nda_scan(self._pdf(pages)), calls

    def test_scan(self):
        texts = [HEAD,
                 '5-205.11 The handwashing sink was blocked by a mop bucket. - (PF)\n',
                 '6-301.14 Handwashing signs are needed in the\n', 'toilet rooms. - (Core)\n',
                 'ADDITIONAL COMMENTS\n',
                 'Off Sale?\n',
                 'Thank you.\nPerson in Charge\nPriority Item 0 0 0\nPriority Foundation Item 1 0 0\nCore Item 1 0 0\n'
                 'Total Violations 2 0 0\n']
        scan, calls = self._scan(self._pages(), texts)
        self.assertEqual(calls, [5, 2])                 # the header and four boxes; the gap and the foot
        self.assertEqual(len(scan['marks']), 56)
        self.assertEqual((scan['marks'][9], scan['marks'][24], scan['marks'][29], scan['marks'][30]),
                         ('N', 'N', 'N/O', 'N/A'))
        self.assertEqual([(b['after'], bool(b.get('foot'))) for b in scan['boxes']],
                         [(10, False), (25, True), (25, False)])
        rep = dp._nda_parse(scan)
        self.assertEqual([(f['item'], f['tier'], f['words']) for f in rep['findings']],
                         [(10, 'priority_foundation', 'The handwashing sink was blocked by a mop bucket.'),
                          (25, 'core', 'Handwashing signs are needed in the toilet rooms.')])
        self.assertEqual(rep['remarks'], 'Thank you.')

    def test_another_form_is_not_read(self):
        with self.assertRaisesRegex(dp._NdaUnread, '54 answer marks'):
            self._scan(self._pages(marks=54), [])
        with self.assertRaisesRegex(dp._NdaUnread, 'not one image a page'):
            dp._nda_scan(b'%PDF-1.4\n%%EOF\n')


if __name__ == '__main__':
    unittest.main()
