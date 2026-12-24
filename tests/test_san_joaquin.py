"""San Joaquin County CA: the county archive's search results and report page
text into records (text in the shape the archive answers, made-up places and
people)."""
import logging
import unittest
from unittest import mock

import dinescores_pipeline as P
import jev_reader

PREAMBLE = (
    'Items listed on this report as violations do not meet the requirements set forth in the California Health and '
    'Safety Code commencing with section 7; \n'
    '113700. All violations must be corrected within specified timeframe. Violations that are classified as "MAJOR" '
    'pose an immediate threat to public health \n'
    'and have the potential to cause foodborne illness. All major violations must be corrected immediately. '
    'Non-compliance may warrant immediate \n'
    'closure of the food facility.\n')
TEMPS = ('Chlorine (Cl):\nName on Food Safety Certificate Expiration Date:\nppmQuaternary Ammonia (QA):\n'
         'Heat:ppm º FWarewash Water/Hot Water Ware Sink Temp:º F\nHand Sink Temp:º F\nOBSERVATIONS \n'
         'OVERALL INSPECTION NOTES AND COMMENTS\n100\n120\n08/08/2028Pat Example\n'
         'Walk in cooler -- 43º Fahrenheit Cooked beans -- Hot hold/ cook line -- 157º Fahrenheit\n'
         'FOOD ITEM -- LOCATION -- TEMP º F -- COMMENTS\nNOTES\n')
CLOSING = ('The person in charge is responsible for ensuring that the above mentioned facility is in compliance with '
           'all applicable sections of the California Health and \n'
           'Safety Code. If a reinspection is required, fees will be assessed at the current hourly rate.\n'
           'SAM INSPECTOR \n, \n(209) 555-0100Phone:EH Specialist:\nName and Title:Received by: Pat, Operator\n')
SOAP = (' #6  Handwashing Facilities Supplied and Accessible\n'
        'OBSERVATIONS: Hand sink is lacking soap. Provide soap today. Corrected on site.\n'
        'CALCODE DESCRIPTION: Handwashing soap and towels or drying device shall be provided in dispensers dispensers '
        'shall be \nmaintained in good repair. (113953.2)\n'
        'This is (Major) Violation.\nMAJOR\n')
COOLER = (' #7  Hot and Cold Holding Temperatures\n'
          'OBSERVATIONS: Walk in cooler has temp at 43F. Provide 41F or below today.\n'
          'CALCODE DESCRIPTION: Potentially hazardous foods shall be held at or below 41/ 45°F or at or above 135°F. '
          '(113996, 113998, \n114037, 114343(a))\n'
          'This is (Minor - Food) Violation.\n')
FLOOR = (' #45  Floors, Walls, Ceilings; Clean and Maintained\n'
         'OBSERVATIONS: Floor sink, under prep sink, has food debris. Clean floor sink. Correct today.\n'
         '#2 door of the reach in cooler has a torn gasket.\n'
         'CALCODE DESCRIPTION: The walls / ceilings shall have durable, smooth, nonabsorbent, light-colored, and '
         'washable surfaces.  (114143 \n(d), 114266)\n')


def foot(page, of, record='PR0100001', day='08/27/2026'):
    return (f'Page {page} of {of}EHD 16-23  Rev. 09/16/2020 Food Program OIR\n  {record}   {day}\n'
            '1868 E. Hazelton Avenue |  Stockton, California 95205 |  T  209 468-3420 |  F  209 464-0138  |  '
            'www.sjgov.org/EHD')


def first(items='', kind='Routine', day='08/27/2026', tail='', of=2, record='PR0100001', again=''):
    return ('Environmental Health Department\n'
            'Telephone:  (209) 555-0199 Owner/Operator:  EXAMPLE OWNER\n'
            f'Inspection Type:  {kind}\n'
            'Address:  25 E EXAMPLE RD, ESCALON  95320 \n'
            f'Date:  {day}Name of Facility:EXAMPLE DELI\n'
            f'Reinspection on or after:  {again}\n'
            'Food Program Official Inspection Report\n'
            'Program Element:  1624 -  RESTAURANT/BAR 21-50 SEATS\n'
            + PREAMBLE + 'VIOLATIONS AND CORRECTIVE ACTIONS\n' + items + tail + foot(1, of, record, day))


def later(body, page=2, of=2, record='PR0100001', day='08/27/2026'):
    return ('Environmental Health Department\n'
            'Facility Name and Address:  EXAMPLE DELI, 25 E EXAMPLE RD, ESCALON  95320\n'
            'Food Program Official Inspection Report\n' + body + foot(page, of, record, day))


def report(items=SOAP + COOLER, notes='Bleach and chlorine strips on site.\n', **kw):
    """The two pages of one report."""
    return [first(items, **kw), later(FLOOR + TEMPS + notes + CLOSING, **{k: v for k, v in kw.items()
                                                                           if k in ('record', 'day')})]


DOC = {'id': 972547, 'title': 'COMPLIANCE INFO_2026', 'pages': 2, 'ProgramCode': '1600 - Food Program',
       'File Section': 'COMPLIANCE INFO', 'FileName_PostFix': '2026', 'RECORD_ID': 'PR0100001',
       'PE': '1624 - RESTAURANT/BAR 21-50 SEATS', 'FACILITY_ID': 'FA0000001', 'FACILITY_NAME': 'EXAMPLE DELI',
       'STREET_NUMBER': '25', 'Direction': 'E', 'STREET_NAME': 'EXAMPLE', 'STREET_TYPE': 'RD', 'City': 'ESCALON',
       'Zip': '95320', 'CURRENT_STATUS': 'Active, billable', 'Scanner': 'SJGOV\\someone'}


def read(pages):
    runs, cut = P._sjq_runs(pages)
    return [P._sjq_report(run) for run in runs], cut


class PagesTest(unittest.TestCase):
    def test_a_report_is_its_pages_in_order(self):
        scan = 'S A N  JOAQU I N   Environmental Health Department\nFood Program Official Inspection Report\nPage 1 of 2'
        other = ('Food Program Service Request Inspection Report\nRequest #:  SR2600001\n'
                 'Page 1 of 1EHD 16-23  Rev. 09/16/2020 Food Program Service Request Inspection Report\n'
                 'FA0000001  SR2600001  SC521  04/06/2026')
        runs, cut = P._sjq_runs(['', scan, other] + report())
        self.assertEqual([(r['first'], r['record'], r['day'], len(r['pages'])) for r in runs],
                         [(4, 'PR0100001', '2026-08-27', 2)])
        self.assertEqual(cut, 0)

    def test_a_scanned_copy_never_reads_as_a_report(self):
        # recognised text prints the footer with a space the electronic page never has
        loose = first(SOAP, of=1).replace('Page 1 of 1EHD', 'Page 1 of 1 EHD')
        self.assertEqual(P._sjq_runs([loose]), ([], 0))

    def test_a_missing_page_cuts_the_report(self):
        pages = report()
        self.assertEqual(P._sjq_runs(pages[:1]), ([], 1))
        runs, cut = P._sjq_runs([pages[1]] + pages)
        self.assertEqual((len(runs), cut), (1, 1))


class ReportTest(unittest.TestCase):
    def test_items_words_and_severity(self):
        (rep, why), = read(report())[0]
        self.assertEqual(why, '')
        self.assertEqual((rep['record'], rep['date'], rep['type'], rep['element'], rep['reinspect']),
                         ('PR0100001', '2026-08-27', 'Routine', 1624, False))
        self.assertEqual([(i['item'], i['severity']) for i in rep['items']],
                         [(6, 'Major'), (7, 'Minor - Food'), (45, '')])
        self.assertEqual(rep['items'][0]['words'], ['Hand sink is lacking soap. Provide soap today. Corrected on site.'])
        # a line of the inspector's words that starts with '#2' is not a new item, and the rule never ships
        self.assertEqual(rep['items'][2]['words'][-1], '#2 door of the reach in cooler has a torn gasket.')
        self.assertNotIn('shall', ' '.join(' '.join(i['words']) for i in rep['items']))

    def test_temperatures_and_notes_and_never_the_people(self):
        (rep, _why), = read(report(notes='First routine inspection after a change of owner.\nBleach on site.\n'))[0]
        self.assertEqual(rep['temps'], ['Walk in cooler -- 43º Fahrenheit',
                                        'Cooked beans -- Hot hold/ cook line -- 157º Fahrenheit'])
        self.assertEqual(rep['notes'], ['First routine inspection after a change of owner.', 'Bleach on site.'])
        everything = repr(rep)
        for private in ('Pat', 'SAM INSPECTOR', '555-0100', '555-0199', 'EXAMPLE OWNER'):
            self.assertNotIn(private, everything)

    def test_a_wrapped_note_is_one_paragraph(self):
        long = 'An employee on site this date lacks the food handler card and shall obtain one within thirty days, then keep'
        (rep, _why), = read(report(notes=long + '\na copy on site.\nBleach on site.\n'))[0]
        self.assertEqual(rep['notes'], [long + ' a copy on site.', 'Bleach on site.'])

    def test_a_clean_report_of_one_page(self):
        page = first('', of=1, tail=TEMPS + 'Routine inspection. No violations observed.\n' + CLOSING)
        (rep, why), = read([page])[0]
        self.assertEqual((why, rep['items'], rep['notes']), ('', [], ['Routine inspection. No violations observed.']))

    def test_unread(self):
        cut_short = first(SOAP, of=1)                         # no closing paragraph
        self.assertEqual(read([cut_short])[0], [(None, 'the closing paragraph is missing')])
        wrong_day = first(SOAP, of=1, tail=TEMPS + CLOSING).replace('Date:  08/27/2026', 'Date:  08/28/2026')
        self.assertEqual(read([wrong_day])[0][0][1], "no date, or not the footer's")

    def test_a_follow_up_date_is_read(self):
        (rep, _why), = read(report(again='09/10/2026'))[0]
        self.assertTrue(rep['reinspect'])


class PlaceTest(unittest.TestCase):
    def place(self, **changes):
        return P._sjq_place({**DOC, **changes})

    def test_the_files_fields_make_the_place(self):
        place, why = self.place()
        self.assertEqual(why, '')
        self.assertEqual((place['record'], place['name'], place['address'], place['city'], place['zip'], place['kind']),
                         ('PR0100001', 'Example Deli', '25 E Example Rd', 'Escalon', '95320', ''))
        self.assertEqual(self.place(**{'Suite #': '9'})[0]['address'], '25 E Example Rd Ste 9')
        self.assertEqual(self.place(FACILITY_NAME="MCDONALD'S #8195 LLC")[0]['name'], "McDonald's #8195")

    def test_scope(self):
        for pe, why in (('1635 - MOBILE FOOD PREPARATION UNIT (MFPU)', 'not a restaurant (program element)'),
                        ('1608 - CLASS A COTTAGE FOOD-DIRECT SALES', 'not a restaurant (program element)'),
                        ('1615 - RETAIL MKT 301-2000 SQ FT (PREPKGD/LTD PREP)', 'not a restaurant (program element)'),
                        ('1632 - EXEMPT FOOD', 'a fee-exempt kitchen that names no kind')):
            self.assertEqual(self.place(PE=pe), (None, why))
        self.assertEqual(self.place(City='MODESTO'), (None, 'an address outside the county'))
        self.assertEqual(self.place(STREET_NUMBER=''), (None, 'no street address'))
        self.assertEqual(self.place(FACILITY_NAME='COUNTY JAIL KITCHEN')[1], 'not a restaurant by name')

    def test_kinds(self):
        self.assertEqual(self.place(PE='1632 - EXEMPT FOOD', FACILITY_NAME='EXAMPLE ELEMENTARY SCHOOL')[0]['kind'],
                         'school')
        self.assertEqual(self.place(PE='1628 - LICENSED HEALTH CARE FACILITY',
                                    FACILITY_NAME='THE TERRACES AT EXAMPLE')[0]['kind'], 'care')


class RecordTest(unittest.TestCase):
    def setUp(self):
        self.place = P._sjq_place(DOC)[0]

    def record(self, pages=None, **kw):
        (rep, _why), = read(pages or report(**kw))[0]
        return P._sjq_record(DOC, self.place, rep)

    def test_a_routine_visit(self):
        rec, why = self.record()
        self.assertEqual(why, '')
        self.assertEqual((rec['name'], rec['address'], rec['city'], rec['state'], rec['zip']),
                         ('Example Deli', '25 E Example Rd', 'Escalon', 'CA', '95320'))
        self.assertEqual((rec['inspection_date'], rec['inspection_type'], rec['source']),
                         ('2026-08-27', 'Routine', P.SJQ_SOURCE))
        # one major (5), one other risk factor item (2), one good retail practice (1)
        self.assertEqual((rec['risk_score'], rec['original_score']), (92, None))
        self.assertEqual((rec['priority_violations'], rec['priority_foundation_violations'], rec['core_violations'],
                          rec['total_violations']), (1, 1, 1, 3))
        self.assertEqual([(v[1], v[2][:28]) for v in rec['violations'][:3]],
                         [('priority', '6: Hand sink is lacking soap'), ('priority_foundation', '7: Walk in cooler has temp a'),
                          ('core', '45: Floor sink, under prep s')])
        self.assertEqual(rec['violations'][3][1], P.NOTE_TIER_ON_CITED)
        self.assertTrue(rec['violations'][3][2].startswith('Temperatures recorded: Walk in cooler -- 43'))
        self.assertEqual(rec['violations'][4][:2], [P.NOTE_CATEGORY, P.NOTE_TIER])
        self.assertEqual(rec['source_url'], 'https://lfweb.sjgov.org/EHD/DocView.aspx?id=972547&dbid=0&page=1')
        self.assertEqual(rec['source_id'], 'sjq_PR0100001_20260827')

    def test_an_item_cited_twice_counts_once_at_its_most_severe(self):
        rec, _why = self.record(items=COOLER + SOAP.replace('#6 ', '#7 ').replace('Handwashing Facilities Supplied and '
                                                                                'Accessible', 'Hot and Cold Holding'))
        self.assertEqual((rec['priority_violations'], rec['priority_foundation_violations'], rec['core_violations']),
                         (1, 0, 1))
        self.assertEqual(rec['risk_score'], 94)

    def test_contact_sentences_and_names_never_ship(self):
        cards = (' #1  Demonstration of Knowledge\n'
                 'OBSERVATIONS: 3 food handler cards are not available on site. Provide valid food handler cards '
                 'within 30 days to someone@sjgov.org\n'
                 'CALCODE DESCRIPTION: \nThis is (Minor - Food) Violation.\n')
        rec, _why = self.record(items=cards, notes='Re-inspection in two weeks if proof is not sent to '
                                                   'someone@sjgov.org or 209-555-0123.\nBleach on site.\n')
        text = ' '.join(v[2] for v in rec['violations'])
        self.assertIn('1: 3 food handler cards are not available on site.', text)
        for private in ('sjgov.org', '555-0123', 'Provide valid'):
            self.assertNotIn(private, text)

    def test_the_pest_item_with_no_words_ships_the_registered_title(self):
        pests = (' #23  Rodents, Insects or Animals Inside Facility\nOBSERVATIONS: \n'
                 'CALCODE DESCRIPTION: Each food facility shall be kept free of vermin: rodents (rats, mice), '
                 'cockroaches, flies.( 114259.1)\nThis is (Minor - Food) Violation.\n')
        rec, _why = self.record(items=pests)
        self.assertEqual(rec['violations'][0][2], P.SJQ_PEST_TITLE)
        self.assertEqual(jev_reader.cited_pest_item(rec['violations'][0][2]), 'pests_unspecified')

    def test_a_closure_caps_at_an_f(self):
        water = (' #21  Hot and Cold Potable Water Not Available\n'
                 'OBSERVATIONS: No hot water in the facility. The market shall remain closed until hot water of 120F '
                 'minimum is obtained.\nCALCODE DESCRIPTION: An adequate supply shall be provided. (113953(c))\n'
                 'This is (Major) Violation.\nMAJOR\n')
        rec, _why = self.record(items=water)
        self.assertEqual((rec['risk_score'], rec['results']), (65, 'Closed'))
        # a place found shut for the day is not a closure
        for words in ('The facility was closed at the time of inspection.', 'The restaurant is closed on Mondays.',
                      'The business has been closed since May.'):
            self.assertIsNone(P.SJQ_CLOSED_RE.search(words), words)
        for words in ('Facility was closed.', 'The facility is hereby closed.', 'Voluntary closure until repaired.'):
            self.assertIsNotNone(P.SJQ_CLOSED_RE.search(words), words)
        fire = water.replace('No hot water in the facility.', 'The kitchen has fire damage.')
        rec, _why = self.record(items=fire)
        self.assertEqual((rec['risk_score'], rec['results']), (94, ''))

    def test_what_a_re_inspection_ships(self):
        rec, why = self.record(kind='Re-Inspection')
        self.assertEqual((rec, why), (None, 'a re-inspection with items still open'))
        clean = first('', kind='Re-Inspection', of=1, tail=TEMPS + 'All violations corrected.\n' + CLOSING)
        rec, why = self.record(pages=[clean])
        self.assertEqual((rec['followup_status'], rec['source_url'], rec['source_id']),
                         ('violations_corrected', P.SJQ_PAGE, 'sjq_PR0100001_20260827_re'))
        self.assertEqual((rec['risk_score'], rec['violations']), (None, []))

    def test_other_visits_ship_nothing(self):
        rec, why = self.record(kind='2160 - Field Activity/Other Inspection')
        self.assertEqual((rec, why), (None, 'not graded: field activity/other inspec'))
        self.assertEqual(self.record(kind='001 - Routine')[1], '')
        self.assertEqual(self.record(kind='Routine Inspection')[1], '')

    def test_a_reinspection_date_is_the_result(self):
        self.assertEqual(self.record(again='09/10/2026')[0]['results'], 'Reinspection required')


RESULTS = '''
<div class="SearchResultHeader" id="SearchResultHeader" tabindex="0">Results <em>1 - 3</em> of 3</div>
<div role="list" class="SearchResultContainer" id="SearchResultContainer">
<div class="SearchResultItem" role="listitem">
 <div><img src="images/blank.gif" class="EntryIcon DocTemplate5"><a href="DocView.aspx?id=972547&amp;searchid=abc&amp;dbid=0" class="DocumentTitle">COMPLIANCE INFO_2026</a></div>
 <div class="SearchResultDetails"><div class="C972547 Section UserProperties "><label>Page count:</label> 2    <label>Template name:</label> EHD - Public</div>
 <div class="FieldSection"><div class="FieldsTitle">Fields</div><em>ProgramCode:</em> 1600 - Food Program    <em>File Section:</em> COMPLIANCE INFO    <em>FileName_PostFix:</em> 2026    <em>RECORD_ID:</em> PR0100001    <em>PE:</em> 1624 - RESTAURANT/BAR 21-50 SEATS    <em>FACILITY_NAME:</em> ED&#8217;S EXAMPLE &amp; GRILL    <em>STREET_NUMBER:</em> 25    <em>Direction:</em> E    <em>STREET_NAME:</em> EXAMPLE    <em>STREET_TYPE:</em> RD    <em>City:</em> ESCALON    <em>Zip:</em> 95320    <em>Scanner:</em> SJGOV\\someone</div></div>
</div>
<div class="SearchResultItem" role="listitem">
 <div><img src="images/blank.gif" class="EntryIcon EdocPDF"><a onclick="" href="ElectronicFile.aspx?docid=972435&amp;dbid=0" class="DocumentTitle" target="_blank">COMPLIANCE INFO_2026 (2)</a></div>
 <div class="SearchResultDetails"><div class="C972435 Section UserProperties "><label>Page count:</label> 0    <label>Template name:</label> EHD - Public</div>
 <div class="FieldSection"><em>RECORD_ID:</em> PR0100002    <em>PE:</em> 1623 - RESTAURANT/BAR 1-20 SEATS</div></div>
</div>
<div class="SearchResultItem" role="listitem">
 <div><img src="images/blank.gif" class="EntryIcon DocTemplate5"><a href="DocView.aspx?id=972547&amp;searchid=abc&amp;dbid=0" class="DocumentTitle">COMPLIANCE INFO_2026</a></div>
 <div class="SearchResultDetails"><div class="C972547 Section UserProperties "><label>Page count:</label> 2</div></div>
</div>
</div>
<div class="Pager"><a class="JumpToPageLink">Last</a></div>
'''


class SearchTest(unittest.TestCase):
    def test_a_result_page(self):
        rows, total = P._sjq_results(RESULTS)
        self.assertEqual(total, 3)
        self.assertEqual([(r['id'], r['title'], r['pages']) for r in rows],
                         [(972547, 'COMPLIANCE INFO_2026', 2), (972435, 'COMPLIANCE INFO_2026 (2)', 0),
                          (972547, 'COMPLIANCE INFO_2026', 2)])
        self.assertEqual((rows[0]['RECORD_ID'], rows[0]['FACILITY_NAME'], rows[0]['City'], rows[0]['Zip']),
                         ('PR0100001', 'ED\u2019S EXAMPLE & GRILL', 'ESCALON', '95320'))
        self.assertEqual(P._sjq_place(rows[0])[0]['name'], "Ed's Example & Grill")

    def test_the_search_command(self):
        self.assertEqual(
            P._sjq_command('16[1-2]*', '2026-12-10', '2026-12-24'),
            '{[EHD - Public]:[ProgramCode]="1600 - Food Program", [File Section]="COMPLIANCE INFO", [PE]="16[1-2]*"}'
            ' & {LF:Modified>="12/10/2026"} & {LF:Modified<="12/24/2026"}')

    def test_a_listing_names_each_file_once_and_a_short_one_raises(self):
        class Session:
            def __init__(self, answers):
                self.answers, self.asked = list(answers), 0

            def search(self, command):
                self.asked += 1
                return self.answers.pop(0)

        rows = P._sjq_results(RESULTS)[0]
        self.assertEqual([d['id'] for d in P._sjq_listing(Session([(rows, 3)]), '16[1-2]*', '2026-12-10')],
                         [972547, 972435])
        again = Session([(rows[:2], 3), (rows, 3)])
        self.assertEqual(len(P._sjq_listing(again, '16[1-2]*', '2026-12-10')), 2)
        self.assertEqual(again.asked, 2)
        with self.assertRaisesRegex(RuntimeError, 'listed 2 of 3'):
            P._sjq_listing(Session([(rows[:2], 3), (rows[:2], 3)]), '16[1-2]*', '2026-12-10')


class FetchTest(unittest.TestCase):
    def setUp(self):
        logging.disable(logging.CRITICAL)
        self.addCleanup(logging.disable, logging.NOTSET)
        test = self
        self.docs = [
            dict(DOC),
            {**DOC, 'id': 972600, 'RECORD_ID': 'PR0100009', 'FACILITY_NAME': 'EXAMPLE TACO TRUCK',
             'PE': '1635 - MOBILE FOOD PREPARATION UNIT (MFPU)'},
            {**DOC, 'id': 972435, 'title': 'COMPLIANCE INFO_2026 (2)', 'pages': 0},
            {**DOC, 'id': 900001, 'title': 'COMPLIANCE INFO_2019', 'FileName_PostFix': '2019'},
            {**DOC, 'id': 972700, 'pages': 3, 'RECORD_ID': 'PR0100003', 'FACILITY_NAME': 'EXAMPLE GRILL',
             'STREET_NUMBER': '40'},
        ]
        self.pages = {972547: report(),
                      972700: ['an application form'] + report(items='', record='PR0100003', day='03/02/2026',
                                                               notes='No violations observed.\n')}
        self.broken, self.blocked = set(), False
        self.searches, self.asked = [], []
        self.window_holds, self.status = [], []

        class Session:
            def search(self, command):
                test.searches.append(command)
                if test.blocked:
                    raise P._SjqBlocked('HTTP 403')
                return (list(test.docs), len(test.docs)) if '16[1-2]*' in command else ([], 0)

            def page_text(self, doc_id, page):
                test.asked.append((doc_id, page))
                if doc_id in test.broken:
                    raise RuntimeError('HTTP 500')
                return test.pages[doc_id][page - 1]

        for name, fake in (('_SjqSession', Session),
                           ('_hold_window_start', lambda src, start, counted=True, key='', advance=False:
                            self.window_holds.append((start, counted, key))),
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

    def test_the_files_modified_in_the_window(self):
        recs = P.fetch_san_joaquin(since_date='2026-12-20')
        # the window is widened to the re-read days, and both program element searches run
        self.assertEqual(len(self.searches), 2)
        self.assertRegex(self.searches[0], r'\[PE\]="16\[1-2\]\*"\} & \{LF:Modified>="12/\d\d/2026"\}$')
        self.assertIn('[PE]="1632*"', self.searches[1])
        # only the restaurants' current files are read, every page of them
        self.assertEqual(sorted(self.asked), [(972547, 1), (972547, 2), (972700, 1), (972700, 2), (972700, 3)])
        # a report dated months before the window still ships: the window is by the day the file changed
        self.assertEqual([(r['name'], r['inspection_date'], r['risk_score']) for r in recs],
                         [('Example Grill', '2026-03-02', 99), ('Example Deli', '2026-08-27', 92)])
        self.assertEqual(recs[0]['source_url'], 'https://lfweb.sjgov.org/EHD/DocView.aspx?id=972700&dbid=0&page=2')
        self.assertEqual((self.window_holds, self.status), ([], []))

    def test_a_file_that_does_not_read_holds_the_window(self):
        self.broken.add(972700)
        recs = P.fetch_san_joaquin(since_date='2026-12-20')
        self.assertEqual([r['name'] for r in recs], ['Example Deli'])
        self.assertEqual([(counted, key) for _start, counted, key in self.window_holds], [(True, 'files')])
        self.assertEqual(self.status, ['error'])

    def test_a_refusal_ships_nothing(self):
        self.blocked = True
        self.assertEqual(P.fetch_san_joaquin(since_date='2026-12-20'), [])
        self.assertEqual(self.status, ['blocked'])
        self.assertEqual(self.window_holds[0][1:], (False, 'blocked'))

    def test_another_permits_report_in_a_file_is_left_out(self):
        self.pages[972547] = report(record='PR0999999')
        recs = P.fetch_san_joaquin(since_date='2026-12-20')
        self.assertEqual([r['name'] for r in recs], ['Example Grill'])

    def test_a_backfill_chunk_ends_at_its_until_date(self):
        P.fetch_san_joaquin(since_date='2025-01-01', until_date='2025-06-30')
        self.assertTrue(self.searches[0].endswith('{LF:Modified>="01/01/2025"} & {LF:Modified<="06/30/2025"}'))


class RegistrationTest(unittest.TestCase):
    def test_dispatched_and_scored_on_its_tiers(self):
        with open(P.__file__, encoding='utf-8') as f:
            src = f.read()
        self.assertIn("(('sanjoaquin', 'stockton', 'sanjoaquincounty'), SJQ_GROUP, fetch_san_joaquin)", src)
        self.assertIn(P.SJQ_SOURCE, jev_reader.SOURCE_TIER_SCORE_SOURCES)
        self.assertIn(P.SJQ_SOURCE, jev_reader.SOURCE_TIER_SOURCES)

    def test_follow_ups_link_a_page_the_site_knows(self):
        self.assertIn(P.SJQ_PAGE, P.FOLLOWUP_DATASET_URLS)
        for path in ('functions/_lib/followups.js', 'src/officialLink.js'):
            with open(path, encoding='utf-8') as f:
                self.assertIn(P.SJQ_PAGE, f.read(), path)

    def test_on_the_sunday_list(self):
        with open('.github/workflows/refresh-data.yml', encoding='utf-8') as f:
            sunday = next(line for line in f.read().splitlines() if line.strip().startswith('SUNDAY='))
        self.assertIn(' sanjoaquin', sunday)


if __name__ == '__main__':
    unittest.main()
