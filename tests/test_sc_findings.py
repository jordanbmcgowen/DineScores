"""South Carolina's cited lines (2026-12-07): each inspection's PDF report,
its Points capped by the posted letter, one line per cited Food Code
section in the inspector's words. Captured reports only, no network."""
import os
import sys
import unittest
from unittest import mock

sys.path.insert(0, os.path.join(os.path.dirname(__file__), '..'))
import dinescores_pipeline as dp  # noqa: E402

FIX = os.path.join(os.path.dirname(__file__), 'fixtures', 'south_carolina')


def _pdf(name):
    with open(os.path.join(FIX, name), 'rb') as f:
        return f.read()


def _rec(date, letter, gid='g'):
    return {'inspection_date': date, 'results': letter, '_sc_gid': gid, 'source_id': f'sc_x_{date}',
            'risk_score': dp.SC_GRADE_RISK[letter], 'violations': []}


class ReportTest(unittest.TestCase):
    def test_routine_b(self):
        rep = dp._sc_report(_pdf('routine_b.pdf'))
        self.assertEqual((rep['date'], rep['points'], rep['result']), ('2026-11-20', 85, 'B'))
        self.assertEqual([i for i, _, cs in rep['items'] if cs], [1, 6, 14, 26, 36, 47, 52, 53])
        self.assertEqual(sum(rep['grid'].values()), 9)        # item 53 cites two sections
        self.assertIsNone(dp._sc_check(_rec('2026-11-20', 'B'), rep))

    def test_lines_are_what_the_inspector_saw(self):
        rec = _rec('2026-11-20', 'B')
        dp._sc_fill(rec, dp._sc_report(_pdf('routine_b.pdf')))
        self.assertEqual((rec['original_score'], rec['risk_score']), (85.0, 85))
        texts = [v[2] for v in rec['violations'] if not dp.is_note_line(v)]
        self.assertEqual(len(texts), 9)
        # then the inspector's notes (the footnotes on items 16, 17, 19, 20)
        self.assertEqual([v[2] for v in rec['violations'] if dp.is_note_line(v)], [
            'All observed cooking temperatures are in proper range.',
            'All observed reheating for hot holding temperatures are in proper range.',
            'All observed hot holding temperatures are 135 ºF or higher.',
            'All observed cold holding temperatures are 41 ºF or lower.'])
        self.assertIn('Observed employee coming from restroom without washing her hands before entering kitchen '
                      'area and handling kitchen equipment and food items.', texts)
        self.assertIn('Bathroom disinfectant spray on food prep table and front counter. Corrected during '
                      'inspection.', texts)
        self.assertIn('Observed flies throughout the facility.', texts)
        for t in texts:
            self.assertNotRegex(t, r'[\[\]*]|[Vv]erification|\b\d-\d{3}\.\d+')
        self.assertEqual((rec['priority_violations'], rec['priority_foundation_violations'],
                          rec['core_violations']), (2, 3, 4))

    def test_the_letter_caps_and_an_a_at_88_reads_as_a_b(self):
        rec = _rec('2026-10-31', 'A')
        rep = dp._sc_report(_pdf('routine_a_88.pdf'))
        rec['inspection_date'] = rep['date']
        self.assertIsNone(dp._sc_check(rec, rep))
        dp._sc_fill(rec, rep)
        self.assertEqual(rec['risk_score'], 88)
        rec = _rec('2026-11-20', 'C')
        rep = dict(dp._sc_report(_pdf('routine_b.pdf')), result='C')
        dp._sc_fill(rec, rep)
        self.assertEqual(rec['risk_score'], 79)

    def test_a_closure_is_an_f_and_chapter_9_lines_are_core(self):
        rep = dp._sc_report(_pdf('routine_c_closure.pdf'))
        rec = _rec(rep['date'], 'C')
        self.assertIsNone(dp._sc_check(rec, rep))
        dp._sc_fill(rec, rep)
        self.assertEqual(rec['risk_score'], dp.SC_CLOSURE_RISK_CAP)
        last = rec['violations'][-1]
        self.assertEqual(last[1], 'core')
        self.assertTrue(last[2].startswith('Mobile name does not match name on permit.'))

    def test_consecutive_is_a_repeat(self):
        rep = dp._sc_report(_pdf('followup_b_consecutive.pdf'))
        rec = _rec(rep['date'], 'B')
        self.assertIsNone(dp._sc_check(rec, rep))
        dp._sc_fill(rec, rep)
        cited = [v for v in rec['violations'] if not dp.is_note_line(v)]
        self.assertTrue(cited)
        for _, _, t in cited:
            self.assertTrue(t.endswith('Repeat violation.'), t)
            self.assertNotIn('Enforcement', t)
            self.assertNotIn('onsecutive', t)
        self.assertEqual(rec['risk_score'], min(rep['points'], 89))

    def test_a_follow_up_at_100_ships_no_reprinted_line(self):
        rep = dp._sc_report(_pdf('followup_100.pdf'))
        self.assertEqual(rep['points'], 100)
        self.assertTrue(rep['items'])                         # the reprinted finding
        rec = _rec(rep['date'], 'A')
        self.assertIsNone(dp._sc_check(rec, rep))
        dp._sc_fill(rec, rep)
        self.assertEqual(rec['risk_score'], 100)
        self.assertEqual([v[1:] for v in rec['violations']], [       # the inspector's notes only
            ['note', 'All items corrected.'],
            ['note', 'All observed reheating for hot holding temperatures are in proper range.']])

    def test_mismatches(self):
        rep = dp._sc_report(_pdf('routine_b.pdf'))
        self.assertEqual(dp._sc_check(_rec('2026-11-21', 'B'), rep), 'the report is another inspection')
        self.assertEqual(dp._sc_check(_rec('2026-11-20', 'A'), rep), 'the report is another inspection')
        grid = rep['grid'].copy()
        grid['6-501.111'] -= 1
        self.assertEqual(dp._sc_check(_rec('2026-11-20', 'B'), dict(rep, grid=+grid)),
                         'the summary and the form disagree')
        self.assertEqual(dp._sc_check(_rec('2026-11-20', 'B'), dict(rep, items=[], grid=dp.collections_Counter())),
                         'points without a cited section')
        self.assertEqual(dp._sc_check(_rec('2026-11-20', 'B'), None), 'the report does not read')
        self.assertIsNone(dp._sc_report(b'<html>not found</html>'))


class PhotoReportTest(unittest.TestCase):
    """A report with photos (1-3 MB) adds pointer rows to the summary."""
    def test_media_and_unlabeled_rows_are_skipped(self):
        def row(y, *runs):
            return [(y, x, False, t) for x, t in runs]
        pages = [[row(621, (36, 'Insp Date:'), (83, '12/2/2026')), row(563, (159, 'Points:'), (191, '97'),
                                                                        (366, 'Results:'), (405, 'A')),
                  row(445, (60, '8. Handwashing sinks supplied and accessible')),
                  row(430, (72, 'Fail Notes'), (121, '5-205.11'), (165, 'Priority Foundation; Using a Handwashing Sink')),
                  row(300, (266, 'Fail Notes Summary'))],
                 [row(704, (40, 'Code'), (107, 'Text')),
                  row(692, (40, "[Unlabeled section starting with 'Permit #' within 'Establishment Information']")),
                  row(681, (40, 'This item has Media/Attachments. See Footnote 1 at end of questionnaire.')),
                  row(661, (40, '8. Handwashing sinks supplied and accessible')),
                  row(649, (40, 'This item has Media/Attachments. See Footnote 2 at end of questionnaire.')),
                  row(640, (40, '5-205.11'), (107, 'Priority Foundation; Using a Handwashing Sink')),
                  row(629, (50, 'Addl Notes:'), (107, '[Handsink blocked during inspection. Corrected - verification required]')),
                  row(503, (40, "[Unlabeled section starting with '' within 'Comments']")),
                  row(400, (36, 'Footnote 1'))]]
        with mock.patch.object(dp, '_oc_pdf_text_rows', return_value=pages):
            rep = dp._sc_report(b'%PDF')
        self.assertIsNone(dp._sc_check({'inspection_date': '2026-12-02', 'results': 'A'}, rep))
        rec = {'results': 'A'}
        dp._sc_fill(rec, rep)
        self.assertEqual(rec['violations'][0][1:], ['priority_foundation',
                                                    'Handsink blocked during inspection. Corrected during inspection.'])


class FormOnlyReportTest(unittest.TestCase):
    """Reports filed before about April 2026 have no Fail Notes Summary: the
    form itself carries each cited section, its tier and the inspector's
    bracketed words (13,236 of a backfill's reports were unread for it)."""
    def test_the_form_is_read(self):
        rep = dp._sc_report(_pdf('form_only_b.pdf'))
        self.assertFalse(rep['summary'])
        self.assertEqual((rep['date'], rep['points'], rep['result']), ('2026-02-10', 80, 'B'))
        self.assertEqual([i for i, _, cs in rep['items'] if cs], [1, 13, 14, 18, 19, 21, 31, 43, 53])
        rec = _rec('2026-02-10', 'B')
        self.assertIsNone(dp._sc_check(rec, rep))
        dp._sc_fill(rec, rep)
        texts = [v[2] for v in rec['violations'] if not dp.is_note_line(v)]
        self.assertEqual(len(texts), 9)
        self.assertIn('Raw chicken stored over sliced cabbage mixture.', texts)
        self.assertIn('Ceiling tiles with grease build up.', texts)
        for t in texts:                                   # no state titles, no footnote text
            self.assertNotRegex(t, r'Separation|Segregation|Additional reference|cooking temperatures')
        self.assertEqual((rec['priority_violations'], rec['priority_foundation_violations'],
                          rec['core_violations']), (5, 3, 1))

    def test_stacked_sections_keep_their_own_words(self):
        rep = dp._sc_report(_pdf('form_only_stacked.pdf'))
        items = {i: [c[0] for c in cs] for i, _, cs in rep['items'] if cs}
        self.assertEqual(items[13], ['3-302.11(A)(1)&(2)', '3-304.11'])
        self.assertEqual(items[21], ['3-501.17', '3-501.18'])
        rec = _rec(rep['date'], 'C')
        self.assertIsNone(dp._sc_check(rec, rep))
        dp._sc_fill(rec, rep)
        self.assertEqual((len([v for v in rec['violations'] if not dp.is_note_line(v)]), rec['risk_score']), (13, 76))
        self.assertIn('Facility does not have a date marking system in place.', [v[2] for v in rec['violations']])

    def test_words_that_cross_a_page_break(self):
        def row(y, *runs):
            return [(y, x, False, t) for x, t in runs]
        pages = [[row(700, (36, 'Insp Date:'), (83, '3/4/2025')),
                  row(690, (159, 'Points:'), (191, '96'), (366, 'Results:'), (405, 'A')),
                  row(500, (60, '20. Proper cold holding temperature')),
                  row(490, (72, 'Fail Notes'), (121, '3-501.16(A)(2)'), (186, 'Priority; Cold Holding')),
                  row(480, (186, '[Prep cooler / sliced tomatoes 48 F,')),
                  row(40, (525, 'Page 1 of 4'))],
                 [row(760, (186, 'Retail Food Establishment Inspection Report')),
                  row(740, (48, 'Time/Temperature Control for Safety (TCS Food)'), (422, 'IN'), (440, 'OUT')),
                  row(730, (186, 'ham 47 F. Not corrected - verification required.]')),
                  row(720, (60, '21. Proper date marking and disposition')),
                  row(700, (36, 'Footnote 1')), row(690, (54, 'Notes:')),
                  row(680, (54, '[All cooking temperatures in range.]'))]]
        with mock.patch.object(dp, '_oc_pdf_text_rows', return_value=pages):
            rep = dp._sc_report(b'%PDF')
        rec = {'inspection_date': '2025-03-04', 'results': 'A'}
        self.assertIsNone(dp._sc_check(rec, rep))
        dp._sc_fill(rec, rep)
        self.assertEqual([v[1:] for v in rec['violations']],
                         [['priority', 'Prep cooler / sliced tomatoes 48 F, ham 47 F.'],
                          ['note', 'All cooking temperatures in range.']])

    def test_a_permit_visit_is_not_an_inspection(self):
        rep = dp._sc_report(_pdf('permit_visit.pdf'))
        self.assertEqual(dp._sc_check(_rec('2024-08-20', 'A'), rep), dp.SC_PERMIT_VISIT)


class LineTest(unittest.TestCase):
    def text(self, notes, item=20, title='Proper cold holding temperature'):
        return dp._sc_line(item, title, 'priority', notes)[2]

    def test_status_tags(self):
        self.assertEqual(self.text('[Chicken at 50 F. *Not Corrected - Verification Required* ]'), 'Chicken at 50 F.')
        self.assertEqual(self.text('[Test strips not provided (not corrected / verification required).]'),
                         'Test strips not provided.')
        self.assertEqual(self.text('[Chicken discarded. Corrected- Verification Required.]'),
                         'Chicken discarded. Corrected during inspection.')
        self.assertEqual(self.text('[Chicken at 50 F. Violation Corrected. Verification Required. ]'),
                         'Chicken at 50 F. Corrected during inspection.')

    def test_tags_cut_in_two_leave_no_bracket(self):
        # the source QA audit of 2026-12-09: 'certificate. ). Repeat violation.'
        self.assertEqual(self.text('[PIC does not possess a CFH certificate. (NOT CORRECTED  VERIFICATION REQUIRED. '
                                   'THE VIOLATION IDENTIFIED AS CONSECUTIVE MAY BE REFERRED TO ENFORCEMENT.)]'),
                         'PIC does not possess a CFH certificate. Repeat violation.')
        self.assertEqual(self.text('[Floor sink drains observed with build up and debris -  (NOT CORRECTED  '
                                   'VERIFICATION REQUIRED. CONSECUTIVE VIOLATION  THE VIOLATION IDENTIFIED AS '
                                   'CONSECUTIVE MAY BE REFERRED TO ENFORCEMENT.)]'),
                         'Floor sink drains observed with build up and debris. Repeat violation.')
        self.assertEqual(self.text('[Raw eggs above lettuce (walk-in cooler). (CORRECTED - VERIFICATION REQUIRED)]'),
                         'Raw eggs above lettuce (walk-in cooler). Corrected during inspection.')

    def test_empty_notes_use_the_item_and_never_name_pests(self):
        self.assertEqual(self.text(None), 'Proper cold holding temperature')
        self.assertEqual(self.text('', item=36, title='Insects and rodents not present; no unauthorized animals'),
                         'Insects, rodents, and animals not present')
        self.assertEqual(self.text('[]', item=50, title='Sewage and wastewater properly disposed'),
                         'Wastewater properly disposed')

    def test_untiered_rule_is_core(self):
        self.assertEqual(dp._sc_line(56, 'Chapter 9', None, '[Unit not returning to commissary.]')[1], 'core')


class _Resp:
    def __init__(self, content, status=200):
        self.content, self.status_code = content, status


class _Session:
    down = set()
    mounted = []

    def mount(self, prefix, adapter):
        type(self).mounted.append((prefix, adapter))

    def get(self, url, headers=None, timeout=None):
        gid = url.rsplit('/', 1)[1][:-4]
        if gid in self.down:
            raise dp.requests.ConnectionError('down')
        return _Resp(_pdf(gid + '.pdf'))


class DetailsTest(unittest.TestCase):
    def setUp(self):
        for p in (mock.patch.object(dp.requests, 'Session', _Session),
                  mock.patch.object(dp.time, 'sleep'),
                  mock.patch.object(dp, '_FRESHNESS', {'sources': {}, 'groups': {}}),
                  mock.patch.dict(dp._FRESHNESS_HOLDS, clear=True),
                  mock.patch.dict(dp._GROUP_NOTES, clear=True),
                  mock.patch.dict(dp._GROUP_STATUS, clear=True),
                  mock.patch.dict(os.environ, {'BACKFILL_UNTIL_DATE': ''})):
            p.start()
            self.addCleanup(p.stop)
        _Session.down = set()
        _Session.mounted = []
        if hasattr(dp._SC_LOCAL, 'session'):
            del dp._SC_LOCAL.session

    def test_the_report_site_gets_the_cipher_suite_it_needs_and_nothing_weaker(self):
        # the site has only RSA key exchange suites, which Python's own list leaves out
        import ssl
        dp._sc_details(self.recs())
        self.assertEqual({prefix for prefix, _ in _Session.mounted}, {'https://pubdoc.dhec.sc.gov/'})
        self.assertTrue(all(isinstance(a, dp._ScTLSAdapter) for _, a in _Session.mounted))
        self.assertTrue(dp.SC_REPORT_URL.startswith(dp.SC_REPORT_HOST))
        ctx = dp._ScTLSAdapter._context()
        names = {c['name'] for c in ctx.get_ciphers()}
        self.assertIn('AES256-GCM-SHA384', names)
        self.assertIn('ECDHE-RSA-AES256-GCM-SHA384', names)
        self.assertFalse({n for n in names if 'RC4' in n or 'NULL' in n or n.endswith('-SHA') or 'DES' in n})
        self.assertEqual(ctx.verify_mode, ssl.CERT_REQUIRED)       # the certificate is still verified
        self.assertTrue(ctx.check_hostname)
        self.assertNotIn('SECLEVEL', dp._ScTLSAdapter.CIPHERS)

    def recs(self):
        return [_rec('2026-11-20', 'B', 'routine_b'), _rec(dp._sc_report(_pdf('routine_a_88.pdf'))['date'],
                                                          'A', 'routine_a_88')]

    def test_reports_fill(self):
        out = dp._sc_details(self.recs())
        self.assertEqual([r['risk_score'] for r in out], [85, 88])
        self.assertEqual(dp._FRESHNESS_HOLDS, {})

    def test_an_unread_report_is_held_then_given_up_ships_the_letter(self):
        _Session.down = {'routine_b'}
        out = dp._sc_details(self.recs())
        self.assertEqual(len(out), 1)
        self.assertEqual(list(dp._FRESHNESS_HOLDS[dp.SC_SOURCE]), ['2026-11-20|sc_x_2026-11-20'])
        dp._FRESHNESS['sources'][dp.SC_SOURCE] = {
            'hold': {'date': '2026-11-20', 'failures': {'2026-11-20|sc_x_2026-11-20': 2}}}
        out = dp._sc_details(self.recs())
        self.assertEqual(len(out), 2)
        self.assertEqual((out[0]['risk_score'], out[0]['violations']), (dp.SC_GRADE_RISK['B'], []))

    def test_a_site_outage_stops_asking_and_holds_without_counting(self):
        calls = []
        get = _Session.get

        def counted_get(sess, url, headers=None, timeout=None):
            calls.append(url)
            return get(sess, url, headers, timeout)
        recs = [_rec(f'2026-11-{d:02d}', 'A', f'gone{d}') for d in range(1, 21)]
        _Session.down = {r['_sc_gid'] for r in recs}
        with mock.patch.object(dp, 'SC_OUTAGE_STREAK', 3), mock.patch.object(dp, 'SC_DETAIL_WORKERS', 1), \
                mock.patch.object(_Session, 'get', counted_get):
            out = dp._sc_details(recs)
        self.assertEqual(out, [])
        # three reports a pass, each read SC_DETAIL_ATTEMPTS times, two passes
        self.assertEqual(len(calls), 2 * 3 * dp.SC_DETAIL_ATTEMPTS)
        hold = dp._FRESHNESS_HOLDS[dp.SC_SOURCE]
        self.assertEqual(len(hold), 20)
        self.assertTrue(all(not counted for counted, _ in hold.values()))
        self.assertEqual(dp._GROUP_STATUS['South Carolina'][0], 'error')
        self.assertIn('not answering', dp._GROUP_STATUS['South Carolina'][1])

    def test_reports_are_asked_one_at_a_time_with_a_pause_under_the_sites_own_name(self):
        # the site drops a client that asks too fast (2026-12-24): one worker,
        # one connection, a pause after every report, an honest user agent
        self.assertEqual(dp.SC_DETAIL_WORKERS, 1)
        self.assertGreaterEqual(dp.SC_DETAIL_DELAY, 0.4)
        seen, made = [], []
        get = _Session.get

        class Counted(_Session):
            def __init__(self):
                made.append(self)

        def recording_get(sess, url, headers=None, timeout=None):
            seen.append(headers['User-Agent'])
            return get(sess, url, headers, timeout)
        with mock.patch.object(dp.requests, 'Session', Counted), mock.patch.object(_Session, 'get', recording_get):
            dp._sc_details(self.recs())
        self.assertEqual(len(made), 1)                                      # one kept-open connection
        self.assertEqual(set(seen), {dp.SC_USER_AGENT})
        self.assertIn('DineScores', dp.SC_USER_AGENT)
        self.assertNotIn('Chrome', dp.SC_USER_AGENT)
        self.assertEqual(dp.time.sleep.call_args_list.count(mock.call(dp.SC_DETAIL_DELAY)), 2)

    def test_a_report_not_answered_is_asked_again_later_not_at_once(self):
        _Session.down = {'routine_b'}
        dp._sc_details(self.recs()[:1])
        pauses = [c.args[0] for c in dp.time.sleep.call_args_list]
        self.assertIn(dp.SC_RETRY_PAUSE, pauses)
        self.assertGreaterEqual(dp.SC_RETRY_PAUSE, 20)
        self.assertGreaterEqual(dp.SC_REREAD_PAUSE, 120)

    def test_a_few_failures_still_count(self):
        _Session.down = {'routine_b'}
        with mock.patch.object(dp, 'SC_OUTAGE_STREAK', 3):
            dp._sc_details(self.recs())
        self.assertNotIn('South Carolina', dp._GROUP_STATUS)
        self.assertEqual(list(dp._FRESHNESS_HOLDS[dp.SC_SOURCE].values()), [(True, False)])

    def test_another_inspection_is_not_retried(self):
        recs = self.recs()
        recs[0]['inspection_date'] = '2026-11-19'
        out = dp._sc_details(recs)
        self.assertEqual(len(out), 1)

    def test_permit_visits_and_2024_layouts_drop_without_a_hold(self):
        old = _Resp(b'%PDF-1.4\r\n%\xf9\xfa\x9a\xe7\r\n%ABCpdf 12510\r\n')
        get = _Session.get

        def fake(sess, url, headers=None, timeout=None):
            return old if 'rizepoint' in url else get(sess, url, headers, timeout)
        recs = self.recs() + [_rec('2024-08-20', 'A', 'permit_visit'), _rec('2024-03-01', 'A', 'rizepoint')]
        with mock.patch.object(_Session, 'get', fake):
            out = dp._sc_details(recs)
        self.assertEqual([r['_sc_gid'] for r in out], ['routine_b', 'routine_a_88'])
        self.assertEqual(dp._FRESHNESS_HOLDS, {})
        self.assertNotIn('South Carolina', dp._GROUP_STATUS)

    def test_listed_permit_visits_are_never_fetched(self):
        fac = [{'attributes': {'PERMIT_ID': '1', 'FACILITY': 'X', 'ADDRESS': 'A', 'CITY': 'C', 'ZIPCODE': '29201'},
                'geometry': {}}]
        ins = [{'attributes': {'PERMIT_ID': '1', 'POSTED_GRADE': 'A', 'INSP_DATE': 1724112000000,
                               'AC_CODE': code, 'AuditResultGlobalID': '{G}'}}
               for code in ('COMPL', 'COO', 'Permit', 'Routine')]
        with mock.patch.object(dp, '_arcgis_query_all', side_effect=[fac, ins]):
            out = dp.fetch_sc('2024-08-01', details=False)
        self.assertEqual([r['inspection_type'] for r in out], ['Routine'])


if __name__ == '__main__':
    unittest.main()
