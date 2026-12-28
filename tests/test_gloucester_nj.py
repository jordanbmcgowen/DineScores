"""Gloucester County NJ: the county's Tyler self-service portal and its
report PDFs into records (report text laid out as the portal prints it,
made-up places and people)."""
import unittest
from unittest import mock

import dinescores_pipeline as P

CHECK = P.GCNJ_CHECK
SIGNERS = ('Quillon Zorvath', 'Brisa Tamlorn', 'Odalys Venkrat')


def c(x, text, bold=False):
    return (0.0, x, bold, text)


def letterhead():
    return [
        [c(221.5, 'INSPECTION REPORT')],
        [c(127.6, 'Gloucester County Department of Health and Human Services ', True)],
        [c(243.6, '204'), c(263.6, ' East Holly Avenue ')],
        [c(235.3, 'Sewell New Jersey '), c(340.0, '08080')],
        [c(266.9, '856-218-4170')],
    ]


def sign_off(page, pages):
    return [
        [c(20.0, 'Received by:   ', True), c(390.5, 'Print:', True), c(427.2, SIGNERS[0])],
        [c(20.0, 'Inspected by:', True), c(84.5, SIGNERS[1]), c(154.5, ',  '), c(160.1, 'Senior REHS'),
         c(390.5, 'Print:', True), c(427.2, SIGNERS[1])],
        [c(20.0, 'Health Officer:', True), c(84.5, SIGNERS[2])],
        footer(page, pages),
    ]


def footer(page, pages):
    return [c(20.0, 'December 28, 2026', True), c(243.0, '204 E. Holly Ave, Sewell, NJ 08080'),
            c(549.7, f'Page {page} of {pages}', True)]


def report_pages(name='Maple Diner', street='1 High ST', town='Deptford, NJ 08096', day='12/09/2026',
                 status='Satisfactory', out=(), blocks=(), comments=(), form=True, marks=P.GCNJ_ITEMS,
                 temperatures=False, break_after=None, number='IEH-RF-000001-2026'):
    """The text rows of a report, [(y, x, bold, text)] rows per page as
    `_oc_pdf_text_rows` gives them. blocks: (item, section, law, words), law
    and words a string or a list of printed rows; comments: printed rows;
    break_after: the block after which a new page starts."""
    first = letterhead() + [
        [c(20.0, 'Establishment Name:'), c(114.5, name), c(356.6, 'Inspection Status:'), c(425.7, status)],
        [c(20.0, 'Physical Address:'), c(114.5, street), c(240.0, ',  '), c(245.6, town)],
        [c(20.0, 'Inspection Date:'), c(114.5, 'Time In:'), c(204.5, 'Time Out:'), c(294.5, 'Inspection Number:'),
         c(458.0, 'Inspection Type:')],
        [c(20.0, day), c(114.5, '02:00 PM'), c(204.5, '03:15 PM'), c(294.5, number),
         c(458.0, 'Operational Inspection (Retail ')],
        [c(458.0, 'Foods)')],
        [c(20.0, 'Operational Permit Number:'), c(204.5, 'Permit Expires:'), c(294.5, 'District:'),
         c(458.0, 'Follow-up Required:')],
        [c(20.0, '163'), c(204.5, '12/31/2030'), c(294.5, 'Deptford Twp (0802)')],
        [c(20.0, 'Compliance Status:', True), c(100.1, 'IN', True), c(108.1, ' = In Compliance'), c(172.8, 'OUT', True)],
        [c(22.6, 'I', True), c(31.9, 'O', True), c(42.8, 'N', True), c(53.6, 'N', True), c(314.2, 'I', True),
         c(323.5, 'O', True), c(334.4, 'N', True), c(345.2, 'N', True)],
        [c(100.4, 'Management and Personnel' if form else 'Pool Water Quality', True)],
    ]
    for n in range(1, marks + 1):
        left = n <= 25
        x = (31.1 if left else 322.7) if n in out else (20.3 if left else 344.3)
        first.append([c(x, CHECK), c(63.2 if left else 354.8, str(n)), c(66.5 if left else 361.5, '.  '),
                      c(69.8 if left else 364.8, f'Form item {n} is in order.')])
    pages = [first + sign_off(1, 2)]
    body = letterhead()
    if temperatures:
        body += [[c(226.0, 'TEMPERATURE OBSERVATIONS', True)],
                 [c(20.0, 'Item', True), c(77.0, 'Location', True), c(133.0, 'Temp', True), c(168.0, 'Notes', True)],
                 [c(20.0, 'Soup'), c(77.0, 'Steam table'), c(133.0, '150'), c(145.0, '\u00b0F')]]
    if blocks:
        body += [[c(20.0, 'Item ', True)], [c(29.6, '#', True), c(260.4, 'OBSERVATIONS', True)]]
    for i, (item, section, law, words) in enumerate(blocks):
        law = [law] if isinstance(law, str) else list(law)
        words = [words] if isinstance(words, str) else list(words)
        body.append([c(26.8, str(item)), c(48.8, 'Code:', True), c(79.9, section), c(128.8, ' -  '), c(137.6, law[0])])
        body += [[c(48.8, t)] for t in law[1:]]
        body.append([c(48.8, 'Observation:', True)] + ([c(113.3, words[0])] if words and words[0] else []))
        if break_after == i:
            pages.append(body + [footer(len(pages) + 1, 3)])
            body = letterhead() + [[c(20.0, 'Item ', True)], [c(29.6, '#', True), c(260.4, 'OBSERVATIONS', True)]]
        body += [[c(48.8, t)] for t in words[1:]]
        body.append([c(48.8, 'Correct By Date:', True)])
    if not blocks:
        body += [[c(48.8, 'Code:', True), c(79.9, ' - ')], [c(48.8, 'Observation:', True)],
                 [c(48.8, 'Correct By Date:', True)]]
    body.append([c(20.0, 'Inspection Comments:', True)] + ([c(123.1, comments[0])] if comments else []))
    body += [[c(123.1, t)] for t in comments[1:]]
    pages.append(body + sign_off(len(pages) + 1, len(pages) + 1)[:2] + [footer(len(pages) + 1, len(pages) + 1)])
    return pages


def read(pages):
    with mock.patch.object(P, '_oc_pdf_text_rows', return_value=pages):
        return P._gcnj_report(b'%PDF-made-up')


def listed(number='IEH-RF-000001-2026', itype='Operational Inspection (Retail Foods)', status='Satisfactory',
           day='2026-12-09'):
    return {'InspectionID': f'id-{number}', 'InspectionNumber': number, 'InspectionTypeName': itype,
            'InspectionTypeID': 'type-1', 'InspectionStatusName': status, '_day': day}


COLD = (17, '8:24-3.5(f)2', 'Potentially hazardous food shall be maintained at refrigeration temperatures.',
        'Cut melon on the counter at 68F.')
FLOOR = (49, '8:24-6.5(a)', 'The physical facilities shall be maintained in good repair.',
         'Floor tiles are cracked by the dish machine.')


class ReportTest(unittest.TestCase):
    def test_header_and_a_clean_report(self):
        report, why = read(report_pages(comments=['No violations noted at this time.']))
        self.assertEqual(why, '')
        self.assertEqual({k: report[k] for k in ('form', 'name', 'street', 'city', 'zip', 'date', 'status', 'number')},
                         {'form': True, 'name': 'Maple Diner', 'street': '1 High ST', 'city': 'Deptford',
                          'zip': '08096', 'date': '2026-12-09', 'status': 'Satisfactory',
                          'number': 'IEH-RF-000001-2026'})
        self.assertEqual((report['marks'], report['out'], report['lines']), (52, 0, []))
        self.assertEqual(report['notes'], ['No violations noted at this time.'])

    def test_cited_sections_take_the_inspectors_words(self):
        second = (49, '8:24-6.1(a)1(i)', 'Floor surfaces shall be smooth and easily cleanable.', 'Grime under the fryer.')
        report, why = read(report_pages(out=(17, 49), blocks=[COLD, FLOOR, second]))
        self.assertEqual(why, '')
        self.assertEqual(report['lines'], [(17, '8:24-3.5(f)2', 'Cut melon on the counter at 68F.'),
                                           (49, '8:24-6.5(a)', 'Floor tiles are cracked by the dish machine.'),
                                           (49, '8:24-6.1(a)1(i)', 'Grime under the fryer.')])

    def test_words_on_several_rows_and_across_a_page(self):
        long_law = ['Except during preparation, cooking, or cooling, potentially hazardous food',
                    'shall be maintained at refrigeration temperatures.']
        wrapped = (17, '8:24-3.5(f)2', long_law, ['Cut melon on the counter', 'at 68F for the lunch rush.'])
        report, why = read(report_pages(out=(17, 49), blocks=[wrapped, FLOOR], break_after=0))
        self.assertEqual(why, '')
        self.assertEqual([line[2] for line in report['lines']],
                         ['Cut melon on the counter at 68F for the lunch rush.',
                          'Floor tiles are cracked by the dish machine.'])

    def test_a_block_with_no_words_takes_the_sections_first_sentence(self):
        silent = (31, '8:24-7.1(b)', 'Working containers of toxic materials shall be labeled. More follows here.', '')
        report, _ = read(report_pages(out=(31,), blocks=[silent]))
        self.assertEqual(report['lines'], [(31, '8:24-7.1(b)', 'Working containers of toxic materials shall be labeled.')])

    def test_the_items_checked_out_must_number_the_items_cited(self):
        report, why = read(report_pages(out=(17,), blocks=[COLD, FLOOR]))
        self.assertIsNone(report)
        self.assertEqual(why, '1 items checked OUT, 2 cited')
        report, why = read(report_pages(out=(17, 49), blocks=[COLD]))
        self.assertIsNone(report)
        self.assertEqual(why, '2 items checked OUT, 1 cited')

    def test_a_section_under_no_form_item_is_unread(self):
        loose = (0, '8:24-6.5(a)', 'The physical facilities shall be maintained in good repair.', 'A cracked tile.')
        pages = report_pages(out=(49,), blocks=[loose])
        pages[1] = [[cell for cell in row if cell[3] != '0'] for row in pages[1]]
        report, why = read(pages)
        self.assertIsNone(report)
        self.assertEqual(why, 'a cited section under no form item')

    def test_no_name_on_the_report_is_read(self):
        report, _ = read(report_pages(out=(17,), blocks=[COLD], comments=['Re-inspection in one week.']))
        for person in SIGNERS:
            self.assertNotIn(person, repr(report))

    def test_comments_keep_their_paragraphs_and_bullets(self):
        report, _ = read(report_pages(comments=['Complaint investigated this date, with these',
                                                'results:', '-The hand sink has soap.', '-Towels are',
                                                'stocked.', 'Will return next week.']))
        self.assertEqual(report['notes'], ['Complaint investigated this date, with these results:',
                                           '-The hand sink has soap.', '-Towels are stocked.',
                                           'Will return next week.'])

    def test_the_temperature_table_is_not_a_finding(self):
        report, why = read(report_pages(out=(17,), blocks=[COLD], temperatures=True))
        self.assertEqual((why, len(report['lines'])), ('', 1))
        self.assertNotIn('Steam table', repr(report))

    def test_another_programs_form_comes_back_marked(self):
        report, why = read(report_pages(form=False))
        self.assertEqual((why, report['form']), ('', False))

    def test_a_grid_that_did_not_read_is_unread(self):
        report, why = read(report_pages(marks=10))
        self.assertIsNone(report)
        self.assertEqual(why, '10 checks on the item grid')

    def test_a_report_with_no_date_or_no_text_is_unread(self):
        self.assertEqual(read(report_pages(day='')), (None, 'no inspection date on the report'))
        self.assertEqual(read([]), (None, 'no text in the PDF'))
        with mock.patch.object(P, '_oc_pdf_text_rows', side_effect=ValueError('bad')):
            self.assertEqual(P._gcnj_report(b'junk'), (None, 'the PDF did not parse'))

    def test_a_street_with_a_comma_and_a_town_in_capitals(self):
        report, _ = read(report_pages(street='7 Mill RD, Suite 4', town='WILLIAMSTOWN, NJ 08094'))
        self.assertEqual((report['street'], report['city'], report['zip']), ('7 Mill RD, Suite 4', 'WILLIAMSTOWN', '08094'))


class RecordTest(unittest.TestCase):
    def record(self, row=None, **kw):
        report, _ = read(report_pages(**kw))
        return P._gcnj_record(row or listed(), report)

    def test_record_shape(self):
        rec = self.record(name='3R-Maple Diner', out=(17,), blocks=[COLD])
        self.assertEqual((rec['name'], rec['address'], rec['city'], rec['state'], rec['zip']),
                         ('Maple Diner', '1 High St', 'Deptford', 'NJ', '08096'))
        self.assertEqual((rec['source'], rec['source_id']),
                         ('Gloucester County NJ Department of Health', 'gcnj_IEH-RF-000001-2026'))
        self.assertEqual(rec['source_url'], 'https://gloucestercountyhealthnj-energovweb.tylerhost.net/apps/selfservice'
                                            '#/inspectionDetail/inspection/id-IEH-RF-000001-2026')
        self.assertEqual((rec['inspection_date'], rec['inspection_type'], rec['results'], rec['original_score']),
                         ('2026-12-09', 'Routine inspection', 'Satisfactory', None))
        self.assertEqual(rec['risk_score'], 95)        # item 17: cold holding, priority
        self.assertEqual(rec['violations'], [[rec['violations'][0][0], 'priority', 'Cut melon on the counter at 68F.']])

    def test_every_cited_section_counts(self):
        second = (49, '8:24-6.1(a)1(i)', 'Floor surfaces shall be smooth.', 'Grime under the fryer.')
        rec = self.record(out=(17, 49), blocks=[COLD, FLOOR, second])
        self.assertEqual((rec['priority_violations'], rec['core_violations'], rec['risk_score']), (1, 2, 93))

    def test_the_rating_caps_the_score(self):
        self.assertEqual(self.record(status='Conditionally Satisfactory', out=(49,), blocks=[FLOOR])['risk_score'], 79)
        self.assertEqual(self.record(status='Unsatisfactory', out=(49,), blocks=[FLOOR])['risk_score'], 65)
        many = [(17, '8:24-3.5(f)2', 'Cold holding.', f'Tray {n} at 60F.') for n in range(6)]
        self.assertEqual(self.record(status='Conditionally Satisfactory', out=(17,), blocks=many)['risk_score'], 70)

    def test_a_re_inspection_is_typed_as_one(self):
        rec = self.record(row=listed(itype='Re-Inspection (Retail Foods)'))
        self.assertEqual(rec['inspection_type'], 'Re-inspection')

    def test_comments_ship_as_notes_that_cost_nothing(self):
        rec = self.record(out=(49,), blocks=[FLOOR],
                          comments=['Owner will replace the tiles this month.', 'Satisfactory evaluation issued this date.'])
        self.assertEqual(rec['risk_score'], 99)
        self.assertEqual([v[2] for v in rec['violations']],
                         ['Floor tiles are cracked by the dish machine.', 'Owner will replace the tiles this month.'])
        self.assertEqual(rec['total_violations'], 1)

    def test_street_types_a_mistyped_town_and_a_zip_of_another_state(self):
        rec = self.record(street='143 Bridgeton PIKE', town='Willaimstown, NJ 06062')
        self.assertEqual((rec['address'], rec['city'], rec['zip']), ('143 Bridgeton Pike', 'Williamstown', ''))
        self.assertEqual(self.record(street='4870 RTE 42 N')['address'], '4870 Rte 42 N')

    def test_a_school_kitchen_is_tagged(self):
        self.assertEqual(self.record(name='Maple Elementary School').get('facility_kind'), 'school')

    def test_the_source_is_read_by_the_strict_names_net_and_the_findings_reader(self):
        import jev_reader as jr
        self.assertIn(P.GCNJ_SOURCE, P.STRICT_NAME_SOURCES)
        self.assertEqual((jr.score_policy(P.GCNJ_SOURCE), jr.tier_policy(P.GCNJ_SOURCE)),
                         (jr.score_policy(P.CAM_SOURCE), jr.tier_policy(P.CAM_SOURCE)))


class Answer:
    def __init__(self, body=None, content=b''):
        self._body, self.content = body, content

    def json(self):
        return self._body


class ListTest(unittest.TestCase):
    def test_a_day_keeps_the_fields_read_and_no_inspector(self):
        full = dict(listed(), AssignedInspectorName='Quillon Zorvath', PrimaryInspectorName='Quillon Zorvath',
                    AssignedInspectorEmail='q@example.org', Address='1 High ST Deptford NJ 08096')
        full.pop('_day')
        with mock.patch.object(P, '_gcnj_request', return_value=Answer({'Result': [full], 'TotalFound': 1,
                                                                        'Success': True})) as asked:
            rows = P._gcnj_day('2026-12-09')
        self.assertEqual([sorted(r) for r in rows], [sorted(P.GCNJ_ROW_FIELDS)])
        self.assertNotIn('Zorvath', repr(rows))
        self.assertEqual(asked.call_args[1]['json']['ScheduledDate'], '2026-12-09T00:00:00')

    def test_a_day_past_one_page_is_read_to_its_end(self):
        pages = [Answer({'Result': [listed(number=f'IEH-RF-{n:06d}-2026') for n in range(200)], 'TotalFound': 230}),
                 Answer({'Result': [listed(number=f'IEH-RF-{n:06d}-2026') for n in range(200, 230)], 'TotalFound': 230})]
        with mock.patch.object(P, '_gcnj_request', side_effect=pages) as asked:
            self.assertEqual(len(P._gcnj_day('2026-12-09')), 230)
        self.assertEqual([call[1]['json']['PageNumber'] for call in asked.call_args_list], [1, 2])

    def test_a_day_with_no_result_is_unread(self):
        with mock.patch.object(P, '_gcnj_request', return_value=Answer({'Result': None, 'Success': False})):
            with self.assertRaises(P._CuphdUnread):
                P._gcnj_day('2026-12-09')

    def test_requests_carry_the_portals_tenant_headers(self):
        with mock.patch.object(P.requests, 'request', return_value=mock.Mock(status_code=200)) as sent, \
                mock.patch.object(P.time, 'sleep'):
            P._gcnj_request('GET', '/report/inspectionReportName', params={'a': 1})
        self.assertEqual(sent.call_args[0], ('GET', P.GCNJ_API + '/report/inspectionReportName'))
        headers = sent.call_args[1]['headers']
        self.assertEqual((headers['tenantName'], headers['tenantId']), (P.GCNJ_TENANT, '1'))
        self.assertIn('DineScores', headers['User-Agent'])

    def test_a_refusal_is_blocked_and_not_asked_again(self):
        with mock.patch.object(P.requests, 'request', return_value=mock.Mock(status_code=403)) as sent, \
                mock.patch.object(P.time, 'sleep'):
            with self.assertRaises(P._CuphdBlocked):
                P._gcnj_request('GET', '/report/inspectionReportName')
        self.assertEqual(sent.call_count, 1)


class FetchTest(unittest.TestCase):
    def fetch(self, rows, reports, **kw):
        held = []

        def day_rows(day):
            return [dict(r) for r in rows if r['_day'] == day]

        def ask(method, path, **req):
            number = req['params']['value'][3:]
            if reports.get(number) is None:
                raise P._CuphdUnread('HTTP 500')
            return Answer(content=b'%PDF-' + number.encode())

        def text_rows(pdf, y_tolerance=None):
            return reports[pdf[5:].decode()]
        with mock.patch.object(P, '_gcnj_day', side_effect=day_rows), \
                mock.patch.object(P, '_gcnj_report_name', return_value='IM_Report'), \
                mock.patch.object(P, '_gcnj_request', side_effect=ask), \
                mock.patch.object(P, '_oc_pdf_text_rows', side_effect=text_rows), \
                mock.patch.object(P, '_past_deadline', return_value=False), \
                mock.patch.object(P, '_note_source_lag'), mock.patch.object(P, '_set_group_status'), \
                mock.patch.object(P, '_hold_window_start'), \
                mock.patch.object(P, '_hold_freshness', side_effect=lambda *a, **k: held.append((a, k))), \
                mock.patch.object(P.time, 'sleep'), mock.patch.dict(P.os.environ, {'BACKFILL_UNTIL_DATE': '2026-12-12'}):
            out = P.fetch_gloucester_nj(**kw)
        return out, held

    def test_fetch_ships_retail_food_visits_that_are_done(self):
        rows = [
            listed('IEH-RF-000001-2026'),
            listed('IEH-RF-000002-2026', itype='Pre-Operational Inspection (Retail Foods)'),
            listed('IEH-RF-000003-2026', itype='Complaint Inspection (Retail Foods)'),
            listed('IEH-PR-000004-2026', itype='Operational Inspection (PRB)'),
            listed('IEH-RF-000005-2026', status='Scheduled'),
            listed('IEH-RF-000006-2026', itype='Re-Inspection (Retail Foods)', day='2026-12-10'),
            listed('IEH-RF-000007-2026', day='2026-12-10'),              # the report does not download
            listed('IEH-RF-000008-2026', day='2026-12-11'),              # the checks and the blocks disagree
            listed('IEH-RF-000009-2026', day='2026-12-11'),              # booked for December, done in October
            listed('IEH-RF-000010-2026', day='2026-12-11'),              # not a food business by its name
            listed('IEH-RF-000011-2026', day='2026-12-12'),              # the portal answers another visit's report
            listed('IEH-RF-000012-2026', day='2026-12-12'),              # a report dated after today
        ]
        reports = {
            'IEH-RF-000001-2026': report_pages(out=(17,), blocks=[COLD]),
            'IEH-RF-000006-2026': report_pages(name='Harbor Grill', day='12/10/2026', number='IEH-RF-000006-2026'),
            'IEH-RF-000007-2026': None,
            'IEH-RF-000008-2026': report_pages(name='Corner Deli', day='12/11/2026', out=(17,), blocks=[COLD, FLOOR],
                                               number='IEH-RF-000008-2026'),
            'IEH-RF-000009-2026': report_pages(name='Lake Cafe', day='10/20/2026', number='IEH-RF-000009-2026'),
            'IEH-RF-000010-2026': report_pages(name='CVS Pharmacy #1234', day='12/11/2026', number='IEH-RF-000010-2026'),
            'IEH-RF-000011-2026': report_pages(name='Pine Tavern', day='12/12/2026', number='IEH-RF-000099-2026'),
            'IEH-RF-000012-2026': report_pages(name='Elm Bakery', day='12/12/2099', number='IEH-RF-000012-2026'),
        }
        out, held = self.fetch(rows, reports, since_date='2026-12-08')
        self.assertEqual([(r['source_id'], r['inspection_date'], r['inspection_type'], r['risk_score']) for r in out],
                         [('gcnj_IEH-RF-000009-2026', '2026-10-20', 'Routine inspection', 100),   # the day it was done
                          ('gcnj_IEH-RF-000001-2026', '2026-12-09', 'Routine inspection', 95),
                          ('gcnj_IEH-RF-000006-2026', '2026-12-10', 'Re-inspection', 100)])
        self.assertEqual(sorted(k['key'] for _a, k in held),
                         ['IEH-RF-000007-2026', 'IEH-RF-000008-2026', 'IEH-RF-000011-2026', 'IEH-RF-000012-2026'])

    def test_fetch_reads_back_at_least_the_reread_days(self):
        with mock.patch.object(P, '_gcnj_day', return_value=[]) as asked, \
                mock.patch.object(P, '_past_deadline', return_value=False), \
                mock.patch.object(P, '_note_source_lag'), mock.patch.object(P, '_set_group_status'):
            P.fetch_gloucester_nj(since_date='2099-01-01')
        from datetime import date, timedelta
        days = [call[0][0] for call in asked.call_args_list]
        self.assertLessEqual(days[0], (date.today() - timedelta(days=P.GCNJ_REREAD_DAYS - 1)).isoformat())
        self.assertGreaterEqual(days[-1], (date.today() + timedelta(days=P.GCNJ_AHEAD_DAYS - 1)).isoformat())
        self.assertEqual(len(days), len(set(days)))

    def test_a_refused_list_ships_nothing_and_says_blocked(self):
        with mock.patch.object(P, '_gcnj_day', side_effect=P._CuphdBlocked('HTTP 403')), \
                mock.patch.object(P, '_past_deadline', return_value=False), \
                mock.patch.object(P, '_hold_window_start') as hold, mock.patch.object(P, '_set_group_status') as status:
            self.assertEqual(P.fetch_gloucester_nj(since_date='2026-12-01'), [])
        self.assertTrue(hold.called)
        self.assertEqual(status.call_args[0][:2], (P.GCNJ_GROUP, 'blocked'))

    def test_registered_and_on_the_sunday_list(self):
        import re
        with open(P.__file__, encoding='utf-8') as f:
            src = f.read()
        self.assertIn("(('gloucesternj', 'gloucestercountynj', 'deptfordnj', 'gcnj'), GCNJ_GROUP, fetch_gloucester_nj)", src)
        with open(P.os.path.join(P.os.path.dirname(P.__file__), '.github', 'workflows', 'refresh-data.yml'),
                  encoding='utf-8') as f:
            workflow = f.read()
        sunday = re.search(r'SUNDAY="([^"]*)"', workflow).group(1).split()
        self.assertIn('gloucesternj', sunday)


if __name__ == '__main__':
    unittest.main()
