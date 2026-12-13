"""Fixes from the 2026-12-13 catch-up refresh (weekly health check): Marion
County IN's report pages answering HTTP 500 site-wide are held without
counting, a HealthSpace history that leaves the licence-posting citation out
of its counts still matches its report, and an inspection dated after
tomorrow is dropped and never moves a recorded latest date. No network: the
fixtures and fakes of test_expansion_2026_12_03."""
import os
import re
import sys
import unittest
from datetime import datetime, timedelta
from unittest import mock

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import dinescores_pipeline as dp  # noqa: E402
import test_expansion_2026_12_03 as t3  # noqa: E402


class _MariDown(t3._MariSession):
    """Every report page answers HTTP 500 (or only the ids in `bad`)."""
    def __init__(self, bad=None):
        super().__init__()
        self.bad = bad

    def get(self, url, **kw):
        m = re.search(r'/Violations/Index\?id=(\d+)&', url)
        if m and (self.bad is None or m.group(1) in self.bad):
            self.urls.append(url)
            return t3._Resp('<html>Error.</html>', status=500)
        return super().get(url, **kw)


class MarionOutageTests(unittest.TestCase):
    def test_site_wide_report_outage_holds_without_counting(self):
        with mock.patch.object(dp, 'MARI_OUTAGE_MIN', 2):
            records, status, hold, _ = t3._mari_run(_MariDown())
        self.assertEqual(records, [])
        self.assertTrue(hold.called)
        self.assertTrue(all(c.kwargs.get('counted') is False for c in hold.call_args_list))
        self.assertEqual(status[dp.MARI_GROUP][0], 'error')
        self.assertIn('held, not counted', status[dp.MARI_GROUP][1])

    def test_a_few_failed_pages_still_count(self):
        # one page of many: that visit's own problem, given up after three runs
        records, status, hold, _ = t3._mari_run(_MariDown(bad={'33299362'}))
        self.assertTrue(records)
        failed = [c for c in hold.call_args_list if c.kwargs.get('key') == '33299362']
        self.assertTrue(failed)
        self.assertTrue(all(c.kwargs.get('counted') is True for c in failed))
        self.assertNotIn('not counted', status[dp.MARI_GROUP][1])


def _with_licence_line(page):
    """The fixture report with Milwaukee's licence-posting citation added
    between its two lines, as item 57."""
    block = (
        '<span id="x:repeat1:2:_id345:violationSectionCF1" class="info">57</span>&nbsp;-&nbsp;'
        '<span id="x:repeat1:2:_id345:violationCodeCF1" class="info">ATCP 75.06 (1) (b)</span>&nbsp;-&nbsp;'
        '<span id="x:repeat1:2:_id345:violationDescriptionCF1" class="info">'
        'OPERATING WITHOUT A LICENSE - POSTING A RETAIL FOOD LICENSE</span>'
        '<a id="x:repeat1:2:_id345:violationCritSetLink1" href="#">Core</a>'
        '<div><span id="x:repeat1:2:_id345:violationCF3" class="label">Observation:</span>&nbsp;&nbsp;'
        '<span id="x:repeat1:2:_id345:violationCF4">The current license is not posted.</span></div>')
    at = page.index('repeat1:1:_id345:violationSectionCF1')
    at = page.rindex('<span', 0, at)
    return page[:at] + block + page[at:]


class HealthSpaceLicenceLineTests(unittest.TestCase):
    def test_history_without_the_licence_citation_matches(self):
        report = _with_licence_line(t3.HS_REPORT)
        self.assertEqual(len(dp._hsp_report_lines(report)), 3)
        records, status, hold, _ = t3._hs_run(t3._HsSession(report=report))
        r = next(r for r in records if r['name'] == 'Belair Cantina Tosa')
        self.assertTrue(any(v[2].startswith('57: ATCP 75.06') for v in r['violations']))   # still ships
        self.assertEqual(r['risk_score'], 97)                       # item 48 PF, item 57 core
        self.assertEqual(status, {})
        hold.assert_not_called()

    def test_another_extra_code_is_still_a_mismatch(self):
        report = _with_licence_line(t3.HS_REPORT).replace('ATCP 75.06 (1) (b)', '4-601.11 (C)')
        records, status, hold, _ = t3._hs_run(t3._HsSession(report=report))
        self.assertFalse(any(r['name'] == 'Belair Cantina Tosa' for r in records))
        self.assertEqual(status[dp.HSP_GROUP][0], 'error')
        hold.assert_called()


class FutureDateTests(unittest.TestCase):
    def test_dated_after_tomorrow(self):
        day = lambda n: (datetime.now() + timedelta(days=n)).strftime('%Y-%m-%d')  # noqa: E731
        self.assertTrue(dp._dated_after_tomorrow({'inspection_date': day(10)}))
        self.assertFalse(dp._dated_after_tomorrow({'inspection_date': day(1)}))
        self.assertFalse(dp._dated_after_tomorrow({'inspection_date': day(-3)}))
        self.assertFalse(dp._dated_after_tomorrow({'inspection_date': ''}))

    def test_a_future_date_never_moves_the_latest(self):
        today = datetime.now().strftime('%Y-%m-%d')
        later = (datetime.now() + timedelta(days=10)).strftime('%Y-%m-%d')
        fresh = {'groups': {}, 'sources': {}}
        recs = [{'inspection_date': today, 'source': 'S'}, {'inspection_date': later, 'source': 'S'}]
        with mock.patch.object(dp, '_FRESHNESS', fresh), mock.patch.dict(dp._RUN_GROUPS, clear=True):
            dp._record_group('G', recs)
            self.assertEqual(dp._RUN_GROUPS['G']['latest'], today)
        self.assertEqual(fresh['sources']['S']['latest'], today)


if __name__ == '__main__':
    unittest.main()
