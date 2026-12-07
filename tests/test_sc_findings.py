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
        texts = [v[2] for v in rec['violations']]
        self.assertEqual(len(texts), 9)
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
        self.assertTrue(rec['violations'])
        for _, _, t in rec['violations']:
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
        self.assertEqual((rec['risk_score'], rec['violations']), (100, []))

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

    def test_another_inspection_is_not_retried(self):
        recs = self.recs()
        recs[0]['inspection_date'] = '2026-11-19'
        out = dp._sc_details(recs)
        self.assertEqual(len(out), 1)


if __name__ == '__main__':
    unittest.main()
