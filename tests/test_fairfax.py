"""Fairfax County VA (2026-12-10): each inspection's report PDF from the
county's Accela site, its FDA form grid and cited provisions, scored
100 - 5P - 2PF - C with each form item once, and the local date of the
layer's UTC timestamp. Captured reports only (fonts removed), no network."""
import os
import sys
import unittest
from unittest import mock

sys.path.insert(0, os.path.join(os.path.dirname(__file__), '..'))
import dinescores_pipeline as dp  # noqa: E402

FIX = os.path.join(os.path.dirname(__file__), 'fixtures', 'fairfax')

# The layer rows of the captured reports: INSPECTIONDATE (UTC ms), result.
LAYER = {
    '4264488': (1793821500000, 'Failed - Self Closed'),
    '4230918': (1790959738000, 'Passed'),
    '4237220': (1791493008000, 'Partial Pass'),
    '4241704': (1792003963000, 'Partial Pass'),
    '4236830': (1791564017000, 'Partial Pass'),
    '4238842': (1791596280000, 'Partial Pass'),     # finished 9:38 pm EDT
}


def _pdf(iid):
    with open(os.path.join(FIX, f'r{iid}.pdf'), 'rb') as f:
        return f.read()


def _rec(iid):
    ts, result = LAYER[iid]
    return {'_ffx_id': iid, 'inspection_date': dp._us_eastern_date(ts), 'results': result,
            'source_id': f'ffx_{iid}', 'risk_score': dp.FAIRFAX_RESULT_RISK[result.upper()],
            'violations': [], 'source_url': f'https://plus.example/urlrouting.ashx?SeqNo={iid}'}


def _filled(iid):
    rec = _rec(iid)
    rep = dp._ffx_report(_pdf(iid))
    assert dp._ffx_check(rec, rep) is None
    dp._ffx_fill(rec, rep)
    return rec


class LocalDateTest(unittest.TestCase):
    def test_evening_reports_keep_their_day(self):
        self.assertEqual(dp._us_eastern_date(1791596280000), '2026-10-09')    # 2026-10-10 01:38 UTC
        self.assertEqual(dp._us_eastern_date(1791564017000), '2026-10-09')    # mid-afternoon

    def test_standard_time_and_the_switch_days(self):
        # 2026-12-02 03:30 UTC is 10:30 pm EST on the 1st
        self.assertEqual(dp._us_eastern_date(1796182200000), '2026-12-01')
        # 2026-03-08 06:30 UTC: 1:30 am EST, before the 2 am switch
        self.assertEqual(dp._us_eastern_date(1772951400000), '2026-03-08')
        # 2026-03-08 03:30 UTC: 10:30 pm EST on the 7th
        self.assertEqual(dp._us_eastern_date(1772940600000), '2026-03-07')
        # 2026-03-09 04:30 UTC: 12:30 am EDT (11:30 pm on the 8th in EST)
        self.assertEqual(dp._us_eastern_date(1773030600000), '2026-03-09')
        # 2026-11-01 05:30 UTC: 1:30 am EDT, before the switch back
        self.assertEqual(dp._us_eastern_date(1793511000000), '2026-11-01')
        # 2026-11-01 03:30 UTC: 11:30 pm EDT on Oct 31
        self.assertEqual(dp._us_eastern_date(1793503800000), '2026-10-31')
        # 2026-11-02 04:30 UTC: 11:30 pm EST on Nov 1
        self.assertEqual(dp._us_eastern_date(1793593800000), '2026-11-01')


class ReportTest(unittest.TestCase):
    def test_every_capture_reads(self):
        for iid in LAYER:
            rep = dp._ffx_report(_pdf(iid))
            self.assertIsNone(dp._ffx_check(_rec(iid), rep), iid)
            self.assertEqual((rep['number'], rep['purpose']), (iid, 'Routine'))

    def test_a_clean_report(self):
        rec = _filled('4230918')
        self.assertEqual((rec['risk_score'], rec['total_violations'], rec['violations']), (100, 0, []))
        self.assertEqual(rec['facility_type'], 'Carry Out Food Service')

    def test_lines_are_the_department_and_the_inspector(self):
        rec = _filled('4241704')
        lines = [v for v in rec['violations'] if not dp.is_note_line(v)]
        self.assertEqual(len(lines), 13)
        self.assertEqual((rec['priority_violations'], rec['priority_foundation_violations'],
                          rec['core_violations'], rec['risk_score']), (4, 4, 4, 68))
        self.assertTrue(lines[0][2].startswith('22: 3-501.16(A)(2) The following food item(s) were observed cold '
                                               'holding at improper temperatures'))
        self.assertIn('tomatillo sauce (74 F)', lines[0][2])
        self.assertEqual(lines[0][1], 'priority')
        self.assertTrue(lines[2][2].endswith('Corrected during inspection.'))
        # the corrective action never ships
        for v in lines:
            self.assertNotIn('Corrective Action', v[2])

    def test_each_item_counts_once(self):
        rec = _filled('4241704')
        # item 10 cited twice (paper towels, PF; hand wash sign, core): one PF
        tens = [v for v in rec['violations'] if v[2].startswith('10: ')]
        self.assertEqual([v[1] for v in tens], ['priority_foundation', 'core'])

    def test_a_cited_item_the_grid_leaves_in_ships(self):
        rec = _filled('4237220')          # item 43 corrected on site, grid marks it IN
        self.assertEqual([v[2][:3] for v in rec['violations']], ['2: ', '43:'])
        self.assertEqual(rec['risk_score'], 97)

    def test_a_risk_factor_inspection_has_29_items(self):
        rep = dp._ffx_report(_pdf('4236830'))
        self.assertEqual(sorted(rep['grid']), list(range(1, 30)))
        rec = _filled('4236830')
        self.assertEqual(rec['risk_score'], 91)

    def test_a_closure_caps_at_65(self):
        rec = _filled('4264488')
        self.assertLessEqual(rec['risk_score'], dp.FAIRFAX_CLOSURE_RISK_CAP)
        self.assertIn('1: 8-404.11(A)', ' '.join(v[2] for v in rec['violations']))

    def test_a_closure_code_caps_a_passed_report(self):
        rec = _rec('4264488')
        rec['results'] = 'Passed'
        rep = dp._ffx_report(_pdf('4264488'))
        rep['items'] = [it for it in rep['items'] if it['code'].startswith('8-404')]
        rep['grid'] = {n: 'IN' for n in rep['grid']}
        rep['counts'] = {k: 0 for k in rep['counts']}
        self.assertIsNone(dp._ffx_check(rec, rep))
        dp._ffx_fill(rec, rep)
        self.assertEqual(rec['risk_score'], 65)

    def test_notes_drop_the_standard_sentences(self):
        notes = [v[2] for v in _filled('4241704')['violations'] if dp.is_note_line(v)]
        self.assertEqual(len(notes), 1)
        self.assertTrue(notes[0].startswith('Discussed the following with the person in charge: 1) storage of '
                                            'tools/personal belongings'))
        for rows, kept in (
                (['Routine inspection conducted. Thank you for your time.'], []),
                (['The purpose of today’s visit was to conduct a routine health inspection. Quat sanitizer '
                  'solution (3 vat sink): 250ppm. Thank you for your time.'],
                 ['Quat sanitizer solution (3 vat sink): 250ppm.']),
                (['This visit was to conduct a risk factor assessment due to a confirmed food illness.'],
                 ['This visit was to conduct a risk factor assessment due to a confirmed food illness.']),
                (['A routine inspection was conducted. Please contact EHS if you have any questions. Thank you.',
                  'Reflects inspection time only.', 'A follow-up inspection will be conducted within 10 days.',
                  'This was a joint inspection conducted by ZL with SS.', 'PIC signature is attached in PLUS.'],
                 []),
                (['Few steps away from the trash compactor were rat burrows.'],
                 ['Few steps away from the trash compactor were rat burrows.'])):
            self.assertEqual([v[2] for v in dp._ffx_notes(rows)], kept, rows)


class CheckTest(unittest.TestCase):
    def test_mismatches(self):
        rep = dp._ffx_report(_pdf('4241704'))
        rec = _rec('4241704')
        self.assertEqual(dp._ffx_check(dict(rec, _ffx_id='4241705'), rep), 'the report is another inspection')
        self.assertEqual(dp._ffx_check(dict(rec, inspection_date='2026-10-15'), rep),
                         'the report is dated another day')
        self.assertEqual(dp._ffx_check(rec, dict(rep, read=rep['read'] - 1)), 'pages missing')
        grid = dict(rep['grid'])
        del grid[30]
        self.assertEqual(dp._ffx_check(rec, dict(rep, grid=grid)), 'the form grid does not read')
        self.assertEqual(dp._ffx_check(rec, dict(rep, grid={**rep['grid'], 30: 'OUT'})),
                         'the counts and the grid disagree')
        items = [it for it in rep['items'] if it['item'] != 55]
        self.assertEqual(dp._ffx_check(rec, dict(rep, items=items)), 'an item marked out has no citation')
        items = [dict(rep['items'][0], obs=[])] + rep['items'][1:]
        self.assertEqual(dp._ffx_check(rec, dict(rep, items=items)), 'a citation does not read')
        self.assertEqual(dp._ffx_check(rec, None), 'the report does not read')

    def test_a_partial_pass_citing_nothing_is_unread(self):
        rep = dp._ffx_report(_pdf('4230918'))
        rec = dict(_rec('4230918'), results='Partial Pass')
        self.assertEqual(dp._ffx_check(rec, rep), 'a failed or partial pass with nothing cited')

    def test_an_error_page_is_not_a_report(self):
        self.assertIsNone(dp._ffx_report(b'<!DOCTYPE html><html>An error has occurred.</html>'))


class _Resp:
    def __init__(self, content, status=200):
        self.content, self.status_code = content, status


class _Session:
    error = set()

    def get(self, url, headers=None, timeout=None):
        iid = url.rsplit('=', 1)[1]
        if iid in self.error:
            return _Resp(b'<!DOCTYPE html><html>An error has occurred.</html>')
        return _Resp(_pdf(iid))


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
        _Session.error = set()

    def test_reports_fill(self):
        out = dp._ffx_details([_rec('4241704'), _rec('4230918')])
        self.assertEqual([r['risk_score'] for r in out], [68, 100])
        self.assertEqual(dp._FRESHNESS_HOLDS, {})

    def test_an_error_page_is_held_then_given_up_ships_the_result(self):
        _Session.error = {'4241704'}
        out = dp._ffx_details([_rec('4241704'), _rec('4230918')])
        self.assertEqual([r['source_id'] for r in out], ['ffx_4230918'])
        self.assertEqual(list(dp._FRESHNESS_HOLDS[dp.FAIRFAX_SOURCE]), ['2026-10-14|ffx_4241704'])
        dp._FRESHNESS['sources'][dp.FAIRFAX_SOURCE] = {
            'hold': {'date': '2026-10-14', 'failures': {'2026-10-14|ffx_4241704': 2}}}
        out = dp._ffx_details([_rec('4241704'), _rec('4230918')])
        self.assertEqual(len(out), 2)
        self.assertEqual((out[0]['risk_score'], out[0]['violations']), (80, []))


class FetchTest(unittest.TestCase):
    def test_layer_rows_become_records(self):
        fac = [{'attributes': {'RECORDID': 'HFOOD-1', 'ESTABLISHMENT_NAME': 'BARTACO', 'PERMIT_ADDRESS': '1 MAIN ST',
                               'PERMIT_CITY': 'RESTON', 'PERMIT_STATE': 'VA', 'PERMIT_ZIP': '20190-1234'},
                'geometry': {'x': -77.3, 'y': 38.9}}]
        ins = [{'attributes': {'INSPECTIONID': iid, 'RECORDID': 'HFOOD-1', 'INSPECTIONDATE': LAYER[iid][0],
                               'INSPECTIONRESULT': LAYER[iid][1],
                               'WEBSITE_LINK': f'https://plus.example/urlrouting.ashx?SeqNo={iid}'}}
               for iid in ('4241704', '4238842')]
        with mock.patch.object(dp, '_arcgis_query_all', side_effect=[fac, ins]):
            out = dp.fetch_fairfax('2026-10-01', details=False)
        self.assertEqual([(r['inspection_date'], r['source_id']) for r in out],
                         [('2026-10-14', 'ffx_4241704'), ('2026-10-09', 'ffx_4238842')])
        r = out[0]
        self.assertEqual((r['name'], r['city'], r['zip'], r['results']), ('Bartaco', 'Reston', '20190', 'Partial Pass'))
        self.assertEqual(r['source_url'], 'https://plus.example/urlrouting.ashx?SeqNo=4241704')
        self.assertNotIn('_ffx_id', r)


if __name__ == '__main__':
    unittest.main()
