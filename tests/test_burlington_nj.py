"""Burlington County NJ: the Health Department's list and report PDFs into
records (pages and report text laid out as the site's, made-up places and
people)."""
import unittest
from unittest import mock

import dinescores_pipeline as P

CHECKED, EMPTY = P.BCNJ_CHECKED, P.BCNJ_EMPTY
RISK_X = {'IN': 372.0, 'OUT': 391.5, 'N.O.': 414.75, 'N/A': 435.0, 'COS': 456.75, 'REPEAT': 483.0}
GRP_X = {'OUT': 433.5, 'COS': 456.75, 'REPEAT': 483.0}
STATE = "abc+/DEF=="


def list_page(rows, total=None, state=STATE):
    """The list page with `rows` drawn and `total` in its pager."""
    body = ''.join(
        f'<tr id="MainContent_bsgvHDInspection_DXDataRow{n}" tabindex="0">\r\n\t<td><a class="dxbs-hyperlink" '
        f'href="Report.aspx?id={i}" target="_blank">{i}</a></td><td>{m}</td><td>{name}</td><td>{street}</td>'
        f'<td>{town}</td><td class="text-center">{day}</td><td class="dxgRRB">{result}</td>'
        '<td class="dxgvAIC"><button title="..."></button></td>\r\n</tr>'
        for n, (i, m, name, street, town, day, result) in enumerate(rows))
    total = len(rows) if total is None else total
    pager = (f"'stateObject':{{'pageIndex':0,'itemsPerPage':50,'allPagesPageIndex':0,'itemCount':{total}}}"
             if total else '<div>No data to display</div>')
    return ('<input type="hidden" name="__VIEWSTATE" id="__VIEWSTATE" value="vs+1/x=" />'
            '<input type="hidden" name="__EVENTVALIDATION" id="__EVENTVALIDATION" value="ev" />'
            f"ASPx.createControl(dx.BootstrapClientGridView,'MainContent_bsgvHDInspection','',{{'uniqueID':"
            f"'ctl00$MainContent$bsgvHDInspection','stateObject':{{'focusedRow':'','keys':[],'callbackState':'{state}'}}}});"
            f'<table><tbody>{body}</tbody></table>{pager}')


def page_size_answer(rows):
    """The grid's answer to the page-size request: the same rows inside a
    script string."""
    return ("120|ev2/*DX*/({'id':0,'result':{'html':'"
            + list_page(rows).replace('\r\n\t', '\\r\\n\\t').replace("'", "\\'") + "'}})")


def row(i, name='Maple Diner', street='1 High St', town='Mt Laurel, NJ 08054', day='12/9/2026',
        result='Satisfactory', municipality='Mount Laurel Twp'):
    return (i, municipality, name, street, town, day, result)


def report_pages(day='12/9/2026', reason='Annual 1', result='Satisfactory', out=(), cos=(), repeat=(),
                 notes=(), remarks=(), title=P.BCNJ_FOOD_TITLE, na=()):
    """The text rows of a report: [(y, x, bold, text)] rows per page, as
    `_oc_pdf_text_rows` gives them. notes: (item, code, words) rows of the
    Fail Notes Summary; remarks: (chosen, words)."""
    def cell(x, text):
        return (0.0, x, False, text)
    head = [
        [cell(521.25, 'Page 1 of 3')],
        [cell(146.25, 'Burlington County Health Department')],
        [cell(204.0, title)],
        [cell(36.0, 'Insp Date:'), cell(82.5, f'  {day}'), cell(157.5, 'Business ID:'), cell(213.75, '   12'),
         cell(363.75, 'Inspection:'), cell(415.5, '   BZ000001')],
        [cell(36.0, 'Business:'), cell(79.5, '  Maple Diner'), cell(363.75, 'Risk Type:'), cell(412.5, '  3')],
        [cell(363.75, 'REHS:'), cell(393.0, '  B-000000   Quillon Zorvath')],
        [cell(87.0, 'Mt Laurel, NJ   08054'), cell(363.75, 'Reason:'), cell(402.0, f'  {reason}')],
        [cell(36.0, 'Results:'), cell(72.0, f'  {result}')],
        [cell(75.0, 'FMC'), cell(97.5, '  Yes  '), cell(142.5, 'Name'), cell(168.0, 'Marrow Thistlewick')],
        [cell(68.25, 'Business Owner'), cell(132.75, 'Odalys Brackenridge')],
    ]
    if title != P.BCNJ_FOOD_TITLE:
        return [head]
    grid = [[cell(36.0, 'MANAGEMENT AND PERSONNEL')] + [cell(x, lab) for lab, x in RISK_X.items()]]
    for n in range(1, 25):
        if n in out:
            marks = [cell(393.0, CHECKED)]
        elif n in na:
            marks = [cell(437.25, CHECKED)]
        else:
            marks = [cell(372.0, CHECKED)]
        if n in cos:
            marks.append(cell(459.0, CHECKED))
        if n in repeat:
            marks.append(cell(489.75, CHECKED))
        grid.append([cell(47.25, f'{n}. Risk item {n} is in control;')] + marks + [cell(416.25, EMPTY)])
        grid.append([cell(47.25, f'second line of item {n}.')])
        if n == 8:
            grid.append([cell(36.0, 'FOOD SOURCE')] + [cell(x, lab) for lab, x in RISK_X.items()])
    grid.append([cell(36.0, 'GOOD RETAIL PRACTICES')])
    grid.append([cell(36.0, 'SAFE FOOD AND WATER / PROTECTION FROM CONTAMINATION')] + [cell(x, lab) for lab, x in GRP_X.items()])
    for n in range(25, 54):
        marks = [cell(434.25, CHECKED)] if n in out else []
        if n in cos:
            marks.append(cell(459.0, CHECKED))
        grid.append([cell(47.25, f'{n}. Practice item {n}.')] + marks)
    tail = [[cell(36.0, 'Additional Remarks')]]
    for chosen, words in remarks:
        first, _, rest = words.partition('|')
        tail.append([cell(63.0, CHECKED if chosen else EMPTY), cell(88.5, first)])
        if rest:
            tail.append([cell(88.5, rest)])
    fail = [[cell(255.0, 'Fail Notes Summary')], [cell(39.0, 'Code'), cell(99.0, 'Text')]]
    last = None
    for n, code, words in notes:
        if n != last:
            fail.append([cell(39.0, f'{n}. Item {n} title that runs on to')])
            fail.append([cell(39.0, 'a second line.')])
            last = n
        first, _, rest = words.partition('|')
        fail.append([cell(39.0, code), cell(99.0, first)])
        if rest:
            fail.append([cell(99.0, rest)])
    return [head + grid[:20], [[cell(521.25, 'Page 2 of 3')], [cell(204.0, title)]] + grid[20:] + tail,
            [[cell(521.25, 'Page 3 of 3')], [cell(204.0, title)]] + fail]


class Reply:
    def __init__(self, text='', content=b'', status=200):
        self.text, self.content, self.status_code = text, content, status

    def raise_for_status(self):
        if self.status_code >= 400:
            raise P.requests.RequestException(f'HTTP {self.status_code}')


def read(pages):
    with mock.patch.object(P, '_oc_pdf_text_rows', return_value=pages):
        return P._bcnj_report(b'%PDF-made-up')


class ListTest(unittest.TestCase):
    def test_rows_of_a_page_and_of_a_page_size_answer(self):
        rows = [row('BK000001'), row('BK000002', name='O&#39;Brien&#39;s Pub', day='1/5/2026')]
        want = [('BK000001', 'Mount Laurel Twp', 'Maple Diner', '1 High St', 'Mt Laurel, NJ 08054', '2026-12-09',
                 'Satisfactory'),
                ('BK000002', 'Mount Laurel Twp', "O'Brien's Pub", '1 High St', 'Mt Laurel, NJ 08054', '2026-01-05',
                 'Satisfactory')]
        self.assertEqual(P._bcnj_rows(list_page(rows)), want)
        self.assertEqual(P._bcnj_rows(page_size_answer(rows)), want)

    def test_a_row_that_does_not_read_is_an_error(self):
        with self.assertRaises(P.requests.RequestException):
            P._bcnj_rows(list_page([row('not an id')]))
        with self.assertRaises(P.requests.RequestException):
            P._bcnj_rows(list_page([row('BK000001', day='soon')]))

    def test_criteria_name_the_two_days(self):
        from datetime import date
        fields = P._bcnj_criteria(date(2026, 1, 1), date(2026, 1, 4))
        self.assertEqual(fields[P.BCNJ_FIELD + 'bstxtStartDate'], '1/1/2026')
        self.assertEqual(fields[P.BCNJ_FIELD + 'bstxtEndDate'], '1/4/2026')
        self.assertIn('1767225600000', fields[P.BCNJ_FIELD + 'bstxtStartDate$State'])   # midnight UTC, in ms
        self.assertEqual(fields[P.BCNJ_FIELD + 'bscbMunicipality'], 'ALL')

    def window(self, replies):
        from datetime import date
        posts = []

        def post(url, data=None, headers=None, timeout=None):
            posts.append(data)
            return Reply(text=replies[len(posts) - 1])
        with mock.patch.object(P.requests, 'post', side_effect=post), mock.patch.object(P.time, 'sleep'):
            out = P._bcnj_window({'__VIEWSTATE': 'v'}, date(2026, 12, 1), date(2026, 12, 4))
        return out, posts

    def test_a_short_window_is_one_request(self):
        out, posts = self.window([list_page([row('BK000001'), row('BK000002')])])
        self.assertEqual([r[0] for r in out], ['BK000001', 'BK000002'])
        self.assertEqual(len(posts), 1)
        self.assertEqual(posts[0]['__EVENTTARGET'], P.BCNJ_FIELD + 'bstxtEndDate')
        self.assertEqual(posts[0]['__VIEWSTATE'], 'v')

    def test_an_empty_window(self):
        out, _posts = self.window([list_page([])])
        self.assertEqual(out, [])

    def test_a_window_past_one_page_asks_for_the_large_page(self):
        first = [row(f'BK{n:06d}') for n in range(50)]
        every = [row(f'BK{n:06d}') for n in range(60)]
        out, posts = self.window([list_page(first, total=60, state='st8/+A='), page_size_answer(every)])
        self.assertEqual(len(out), 60)
        self.assertEqual(posts[1]['__CALLBACKID'], P.BCNJ_GRID)
        self.assertEqual(posts[1]['__CALLBACKPARAM'], P.BCNJ_PAGE_SIZE_CALL)
        self.assertIn('st8/+A=', posts[1][P.BCNJ_GRID])
        self.assertEqual(posts[1][P.BCNJ_FIELD + 'bstxtStartDate'], '12/1/2026')

    def test_a_large_page_that_comes_back_short_is_an_error(self):
        first = [row(f'BK{n:06d}') for n in range(50)]
        with self.assertRaises(P.requests.RequestException):
            self.window([list_page(first, total=60), page_size_answer(first)])

    def test_a_window_past_the_largest_page_is_split(self):
        from datetime import date
        asked = []

        def window(form, start, end):
            asked.append((start, end))
            if (end - start).days > 1:
                return None
            return [row(f'BK{start.day:06d}')]
        with mock.patch.object(P, '_bcnj_window', side_effect=window), mock.patch.object(P.time, 'sleep'):
            out = P._bcnj_list({}, date(2026, 12, 1), date(2026, 12, 4))
        self.assertEqual([r[0] for r in out], ['BK000001', 'BK000002', 'BK000003'])
        self.assertEqual(asked[0], (date(2026, 12, 1), date(2026, 12, 4)))

    def test_one_day_past_the_largest_page_is_an_error(self):
        from datetime import date
        with mock.patch.object(P, '_bcnj_window', return_value=None), mock.patch.object(P.time, 'sleep'):
            with self.assertRaises(P.requests.RequestException):
                P._bcnj_list({}, date(2026, 12, 1), date(2026, 12, 2))

    def test_a_page_with_no_count_and_no_empty_notice_is_an_error(self):
        with self.assertRaises(P.requests.RequestException):
            self.window(['<html>A system error has occurred</html>'])


class ReportTest(unittest.TestCase):
    def test_header_and_a_clean_report(self):
        report, why = read(report_pages())
        self.assertEqual(why, '')
        self.assertEqual((report['date'], report['reason'], report['evaluation'], report['activity']),
                         ('2026-12-09', 'Annual 1', 'Satisfactory', 'Annual inspection'))
        self.assertEqual(report['marks'], 24)
        self.assertEqual(report['lines'], [])
        self.assertEqual(report['notes'], [])

    def test_cited_items_take_their_fail_notes(self):
        report, _ = read(report_pages(
            result='Conditionally Satisfactory', out=(8, 14, 32, 40), cos=(8,), repeat=(14,),
            notes=[(8, '3.3(a)3', 'Observed bread handled without gloves.|Staff washed hands and put gloves on.'),
                   (14, '4.7(c)', 'Sanitizer at 10 ppm.'), (14, '4.8(e)', 'Wash water at 97 degrees.'),
                   (32, '6.2(n)1, 2', 'Back door propped open.')]))
        self.assertEqual(report['lines'], [
            (8, '3.3(a)3', 'Observed bread handled without gloves. Staff washed hands and put gloves on.'),
            (14, '4.7(c)', 'Sanitizer at 10 ppm.'), (14, '4.8(e)', 'Wash water at 97 degrees.'),
            (32, '6.2(n)1, 2', 'Back door propped open.'),
            (40, '', 'Practice item 40.')])            # marked out, no note: the form's title
        self.assertEqual(report['evaluation'], 'Conditionally Satisfactory')

    def test_an_item_title_keeps_its_second_line(self):
        report, _ = read(report_pages(out=(5,)))
        self.assertEqual(report['lines'], [(5, '', 'Risk item 5 is in control; second line of item 5.')])

    def test_a_note_under_an_item_in_compliance_is_a_note(self):
        report, _ = read(report_pages(notes=[(17, '3.5(f)', 'All cold holding at 38 degrees.'),
                                             (2, '2.1(b)', 'Certificate held by Marrow Thistlewick.')]))
        self.assertEqual(report['lines'], [])
        self.assertEqual(report['notes'], ['All cold holding at 38 degrees.'])   # item 2's remark names a person

    def test_remarks_chosen_and_not(self):
        report, _ = read(report_pages(remarks=[(True, 'Reinspection to occur|within two weeks.'),
                                               (False, 'A printed remark nobody chose|and its second line.'),
                                               (True, 'Sanitizer tablets on site.')]))
        self.assertEqual(report['notes'], ['Reinspection to occur within two weeks.', 'Sanitizer tablets on site.'])

    def test_no_name_on_the_form_is_read(self):
        report, _ = read(report_pages(out=(8,), notes=[(8, '3.3(a)3', 'Bare hand contact.')],
                                      remarks=[(True, 'Reinspection to occur.')]))
        text = repr(report)
        for name in ('Zorvath', 'Quillon', 'Thistlewick', 'Brackenridge', 'Odalys'):
            self.assertNotIn(name, text)

    def test_reasons(self):
        for reason, want in (('Annual 2', 'Annual inspection'), ('Re-inspection 1', 'Re-inspection'),
                             ('Recall', 'Recall (re-check)'), ('Pre-opening', ''), ('Complaint 1', '')):
            self.assertEqual(read(report_pages(reason=reason))[0]['activity'], want, reason)
        # a recall and a re-inspection are follow-ups to the site's rule
        for kind in ('Recall (re-check)', 'Re-inspection'):
            self.assertTrue(any(w in kind.lower() for w in P.FOLLOWUP_TYPE_WORDS), kind)

    def test_another_programs_form_comes_back_with_its_title(self):
        report, why = read(report_pages(title='Swimming Pool/Hot Tub Inspection Report'))
        self.assertEqual((report['title'], report['lines'], why), ('Swimming Pool/Hot Tub Inspection Report', [], ''))

    def test_a_pdf_that_does_not_parse_is_unread(self):
        with mock.patch.object(P, '_oc_pdf_text_rows', side_effect=ValueError('bad')):
            self.assertEqual(P._bcnj_report(b'%PDF-x'), (None, 'the PDF did not parse'))
        self.assertEqual(read([])[0], None)

    def test_a_form_with_no_date_is_unread(self):
        self.assertEqual(read(report_pages(day=''))[0], None)

    def test_the_error_page_is_asked_for_again(self):
        replies = [Reply(content=b'\r\n<!DOCTYPE html><html>A system error has occurred</html>'),
                   Reply(content=b'%PDF-1.2 made up')]
        with mock.patch.object(P.requests, 'get', side_effect=replies) as get, mock.patch.object(P.time, 'sleep'), \
                mock.patch.object(P, '_oc_pdf_text_rows', return_value=report_pages()):
            report, why = P._bcnj_fetch_report('BK000001')
        self.assertEqual(get.call_count, 2)
        self.assertEqual(get.call_args[0][0], 'https://bcnj.co.burlington.nj.us/Views/HealthInspections/Report?id=BK000001')
        self.assertEqual(get.call_args[1]['headers']['User-Agent'], 'DineScores/1.0 (+https://dinescores.com)')
        self.assertEqual(report['evaluation'], 'Satisfactory')

    def test_an_error_page_every_time_is_unread(self):
        with mock.patch.object(P.requests, 'get', return_value=Reply(content=b'<html>error</html>')), \
                mock.patch.object(P.time, 'sleep'):
            self.assertEqual(P._bcnj_fetch_report('BK000001'), (None, "the server's error page"))


class RecordTest(unittest.TestCase):
    def record(self, **kw):
        report, _ = read(report_pages(**kw))
        listed = P._bcnj_rows(list_page([row('BK000001')]))[0]
        return P._bcnj_record(listed, report)

    def test_record_shape(self):
        rec = self.record(out=(41,), notes=[(41, '4.2(k)', 'No thermometer in the reach-in cooler.')])
        self.assertEqual((rec['name'], rec['address'], rec['city'], rec['state'], rec['zip']),
                         ('Maple Diner', '1 High St', 'Mount Laurel', 'NJ', '08054'))
        self.assertEqual((rec['source'], rec['source_id']), ('Burlington County NJ Health Department', 'bcnj_BK000001'))
        self.assertEqual(rec['source_url'], 'https://bcnj.co.burlington.nj.us/Views/HealthInspections/Report?id=BK000001')
        self.assertEqual((rec['inspection_date'], rec['inspection_type'], rec['results'], rec['original_score']),
                         ('2026-12-09', 'Annual inspection', 'Satisfactory', None))
        self.assertEqual(rec['risk_score'], 98)        # item 41: thermometers, priority foundation
        self.assertEqual(rec['violations'], [[rec['violations'][0][0], 'priority_foundation',
                                              'No thermometer in the reach-in cooler.']])

    def test_the_result_caps_the_score(self):
        note = [(50, '6.5(a)', 'A light is out.')]
        self.assertEqual(self.record(out=(50,), notes=note)['risk_score'], 99)
        self.assertEqual(self.record(out=(50,), notes=note, result='Conditionally Satisfactory')['risk_score'],
                         P.VERDICT_CONDITIONAL_RISK_CAP)
        self.assertEqual(self.record(out=(50,), notes=note, result='Unsatisfactory')['risk_score'],
                         P.VERDICT_FAIL_RISK_CAP)

    def test_satisfactory_with_recall_is_satisfactory_with_its_items_counted(self):
        rec = self.record(out=(17,), notes=[(17, '3.5(f)', 'Cold holding at 48 degrees.')],
                          result='Satisfactory with Recall')
        self.assertEqual((rec['results'], rec['risk_score']), ('Satisfactory with Recall', 95))

    def test_remarks_ship_as_notes_that_cost_nothing(self):
        rec = self.record(remarks=[(True, 'Sanitizer tablets on site for sanitizing.')])
        self.assertEqual(rec['risk_score'], 100)
        self.assertEqual([v[2] for v in rec['violations']], ['Sanitizer tablets on site for sanitizing.'])
        self.assertEqual(rec['total_violations'], 0)

    def test_the_source_is_read_by_the_strict_names_net_and_the_findings_reader(self):
        import jev_reader as jr
        self.assertIn(P.BCNJ_SOURCE, P.STRICT_NAME_SOURCES)
        self.assertEqual((jr.score_policy(P.BCNJ_SOURCE), jr.tier_policy(P.BCNJ_SOURCE)),
                         (jr.score_policy(P.CAM_SOURCE), jr.tier_policy(P.CAM_SOURCE)))
        for word in ('nov', 'fmc', 'rehs'):
            self.assertIn(word, P.STRICT_NAME_PLAIN)


class FetchTest(unittest.TestCase):
    def fetch(self, rows, reports, **kw):
        held = []

        def list_rows(form, start, end):
            return [r for r in P._bcnj_rows(list_page(rows)) if start.isoformat() <= r[5] < end.isoformat()]

        self.asked = []

        def fetch_report(insp_id):
            self.asked.append(insp_id)
            got = reports.get(insp_id)
            if got is None:
                return None, "the server's error page"
            if isinstance(got, str):
                return None, got
            with mock.patch.object(P, '_oc_pdf_text_rows', return_value=got):
                return P._bcnj_report(b'%PDF')
        with mock.patch.object(P, '_bcnj_request', return_value=Reply(text=list_page([]))), \
                mock.patch.object(P, '_bcnj_list', side_effect=list_rows), \
                mock.patch.object(P, '_bcnj_fetch_report', side_effect=fetch_report), \
                mock.patch.object(P, '_past_deadline', return_value=False), \
                mock.patch.object(P, '_note_source_lag') as self.lag, \
                mock.patch.object(P, '_set_group_status') as self.status, \
                mock.patch.object(P, '_hold_window_start'), \
                mock.patch.object(P, '_hold_freshness', side_effect=lambda *a, **k: held.append((a, k))), \
                mock.patch.object(P.time, 'sleep'), mock.patch.dict(P.os.environ, {'BACKFILL_UNTIL_DATE': '2026-12-12'}):
            out = P.fetch_burlington_nj(**kw)
        return out, held

    def test_fetch_ships_food_visits_only(self):
        rows = [
            row('BK000001', day='12/9/2026'),
            row('BK000002', name='Taco Cart', street='Mobile Food Vendor-Burlington County, NJ', town='',
                day='12/9/2026', municipality='Burlington County'),
            row('BK000003', name='Maple Inn (pool)', day='12/9/2026'),
            row('BK000004', name='New Bistro', day='12/10/2026'),
            row('BK000005', name='Maple Diner', day='12/11/2026', result='Satisfactory with Recall'),
            row('BK000006', name='Corner Deli', day='12/11/2026'),
            row('BK000007', name='Harbor Grill', day='12/11/2026'),
        ]
        reports = {
            'BK000001': report_pages(out=(41,), notes=[(41, '4.2(k)', 'No thermometer.')]),
            'BK000003': report_pages(title='Swimming Pool/Hot Tub Inspection Report'),
            'BK000004': report_pages(day='12/10/2026', reason='Pre-opening'),
            'BK000005': report_pages(day='12/11/2026', reason='Recall', result='Satisfactory with Recall'),
            'BK000006': None,                                       # the error page, every try
            'BK000007': report_pages(day='12/2/2026'),              # another day's report
        }
        out, held = self.fetch(rows, reports, since_date='2026-12-08')
        self.assertEqual([(r['source_id'], r['inspection_date'], r['inspection_type'], r['risk_score']) for r in out],
                         [('bcnj_BK000001', '2026-12-09', 'Annual inspection', 98),
                          ('bcnj_BK000005', '2026-12-11', 'Recall (re-check)', 100)])
        self.assertEqual(sorted(k['key'] for _a, k in held), ['BK000006', 'BK000007'])

    def test_a_report_server_that_gives_nothing_is_not_asked_all_day(self):
        # 2026-12-28: every report answered the county's error page after 46 s,
        # three tries each, and the first load asked for an hour and read none.
        ids = [f'BK0000{n:02d}' for n in range(1, 13)]
        rows = [row(i, name=f'Maple Diner {n}', day='12/9/2026') for n, i in enumerate(ids)]
        reports = {ids[0]: report_pages()}                      # the rest: the error page, every try
        out, held = self.fetch(rows, reports, since_date='2026-12-08')
        self.assertEqual([r['source_id'] for r in out], ['bcnj_' + ids[0]])
        self.assertEqual(self.asked, ids[:1 + P.BCNJ_DOWN_RUN])
        self.assertEqual(sorted(k['key'] for _a, k in held), ids[1:])
        self.assertEqual({k['counted'] for _a, k in held}, {False})
        self.assertEqual(self.status.call_args[0][:2], (P.BCNJ_GROUP, 'error'))
        self.assertIn('report server', self.status.call_args[0][2])
        self.assertFalse(self.lag.called)

    def test_unread_reports_that_are_not_in_a_row_stop_nothing(self):
        ids = [f'BK0000{n:02d}' for n in range(1, 13)]
        rows = [row(i, name=f'Maple Diner {n}', day='12/9/2026') for n, i in enumerate(ids)]
        # Four the server would not give, one it did, four more; and a report
        # that came but would not read is not the server failing.
        reports = {ids[4]: report_pages(), ids[9]: 'a form with no date', ids[11]: report_pages()}
        out, held = self.fetch(rows, reports, since_date='2026-12-08')
        self.assertEqual(self.asked, ids)
        self.assertEqual([r['source_id'] for r in out], ['bcnj_' + ids[4], 'bcnj_' + ids[11]])
        self.assertEqual({k['counted'] for _a, k in held}, {True})

    def test_no_answer_counts_as_the_server_failing(self):
        self.assertTrue(P._bcnj_server_failed("the server's error page"))
        self.assertTrue(P._bcnj_server_failed('no answer: HTTP 503'))
        self.assertFalse(P._bcnj_server_failed('a form with no date'))
        with mock.patch.object(P.requests, 'get', side_effect=P.requests.RequestException('HTTP 503')), \
                mock.patch.object(P.time, 'sleep'):
            self.assertTrue(P._bcnj_server_failed(P._bcnj_fetch_report('BK000001')[1]))

    def test_fetch_reads_back_at_least_the_reread_days(self):
        with mock.patch.object(P, '_bcnj_request', return_value=Reply(text=list_page([]))), \
                mock.patch.object(P, '_bcnj_list', return_value=[]) as listed, \
                mock.patch.object(P, '_past_deadline', return_value=False), mock.patch.object(P.time, 'sleep'), \
                mock.patch.object(P, '_note_source_lag'), mock.patch.object(P, '_set_group_status'):
            P.fetch_burlington_nj(since_date='2099-01-01')
        from datetime import date, timedelta
        first = listed.call_args_list[0][0][1]
        self.assertLessEqual(first, date.today() - timedelta(days=P.BCNJ_REREAD_DAYS - 1))
        self.assertEqual((listed.call_args_list[0][0][2] - first).days, P.BCNJ_CHUNK_DAYS)

    def test_a_list_page_that_does_not_read_ships_nothing(self):
        with mock.patch.object(P, '_bcnj_request', side_effect=P.requests.RequestException('down')), \
                mock.patch.object(P, '_hold_window_start') as hold, mock.patch.object(P, '_set_group_status') as status:
            self.assertEqual(P.fetch_burlington_nj(since_date='2026-12-01'), [])
        self.assertTrue(hold.called and status.called)

    def test_registered_and_on_the_sunday_list(self):
        import re
        with open(P.__file__, encoding='utf-8') as f:
            src = f.read()
        self.assertIn("(('burlingtonnj', 'burlingtoncountynj', 'mountlaurelnj', 'bcnj'), BCNJ_GROUP, fetch_burlington_nj)", src)
        with open(P.os.path.join(P.os.path.dirname(P.__file__), '.github', 'workflows', 'refresh-data.yml'),
                  encoding='utf-8') as f:
            workflow = f.read()
        sunday = re.search(r'SUNDAY="([^"]*)"', workflow).group(1).split()
        self.assertIn('burlingtonnj', sunday)


if __name__ == '__main__':
    unittest.main()
