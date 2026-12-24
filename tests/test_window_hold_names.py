"""A window-start hold is dated at its window's first day. Once the hold is
older than the lookback cap that day moves every run, so the same failure
used to come back under a new date, count 1 again and never be given up:
Hendricks County IN and Burleson TX re-read 400 days of reports every week
(December 2026). A named window-start failure now keeps its count whatever
date it comes back with."""
import os
import sys
import unittest
from datetime import datetime, timedelta

sys.path.insert(0, os.path.join(os.path.dirname(__file__), '..'))
import dinescores_pipeline as dp  # noqa: E402

SRC = 'Sample County Health Department'
GROUP = 'Sample County'


def _day(days_ago):
    return (datetime.now() - timedelta(days=days_ago)).strftime('%Y-%m-%d')


class WindowHoldCase(unittest.TestCase):

    def setUp(self):
        self._saved = (dp._FRESHNESS, dict(dp._FRESHNESS_HOLDS), dict(dp._FRESHNESS_WINDOW_HOLDS),
                       dict(dp._GROUP_STATUS), os.environ.pop('BACKFILL_UNTIL_DATE', None))
        dp._FRESHNESS = {'groups': {GROUP: {}}, 'sources': {SRC: {'group': GROUP}}}
        dp._FRESHNESS_HOLDS.clear()
        dp._FRESHNESS_WINDOW_HOLDS.clear()

    def tearDown(self):
        dp._FRESHNESS = self._saved[0]
        dp._FRESHNESS_HOLDS.clear(); dp._FRESHNESS_HOLDS.update(self._saved[1])
        dp._FRESHNESS_WINDOW_HOLDS.clear(); dp._FRESHNESS_WINDOW_HOLDS.update(self._saved[2])
        dp._GROUP_STATUS.clear(); dp._GROUP_STATUS.update(self._saved[3])
        if self._saved[4] is not None:
            os.environ['BACKFILL_UNTIL_DATE'] = self._saved[4]

    def run_week(self, window_start_days_ago=None, key='place:2595-427', counted=True, window=True, shipped=1):
        """One weekly run: something failed (or not) and the newest record shipped `shipped` days ago."""
        if window_start_days_ago is not None:
            if window:
                dp._hold_window_start(SRC, _day(window_start_days_ago), counted=counted, key=key)
            else:
                dp._hold_freshness(SRC, _day(window_start_days_ago), counted=counted, key=key)
        dp._record_group(GROUP, [{'inspection_date': _day(shipped), 'source': SRC}])
        return dp._FRESHNESS['sources'][SRC]

    def counts(self):
        return sorted(((dp._FRESHNESS['sources'][SRC].get('hold') or {}).get('failures') or {}).values())


class CappedWindowTests(WindowHoldCase):

    def test_a_place_that_fails_under_a_moving_window_start_is_given_up_after_three_runs(self):
        # the lookback cap moves the window's first day a week at a time
        self.run_week(400)
        self.assertEqual(self.counts(), [1])
        self.run_week(393)
        self.assertEqual(self.counts(), [2])                     # the same place: its count carried over
        e = self.run_week(386)
        self.assertNotIn('hold', e)                              # given up: the window is free again
        self.assertEqual(e['latest'], _day(1))
        self.assertEqual(e['given_up'], [dp.FRESHNESS_WINDOW_GIVEN_UP + 'place:2595-427'])

    def test_once_given_up_it_holds_nothing_while_it_goes_on_failing(self):
        for start in (400, 393, 386):
            self.run_week(start)
        for start in (30, 23, 16):
            e = self.run_week(start)
            self.assertNotIn('hold', e)
            self.assertEqual(e['latest'], _day(1))
            self.assertEqual(e['given_up'], [dp.FRESHNESS_WINDOW_GIVEN_UP + 'place:2595-427'])

    def test_a_run_in_which_it_reads_forgets_it(self):
        for start in (400, 393, 386):
            self.run_week(start)
        e = self.run_week(None)                                  # nothing failed this run
        self.assertNotIn('given_up', e)
        e = self.run_week(30)                                    # it fails again: a first failure, held
        self.assertEqual(self.counts(), [1])
        self.assertEqual(e['hold']['date'], _day(30 - 1 - dp.FRESHNESS_OVERLAP_DAYS))

    def test_another_place_failing_does_not_keep_a_forgotten_one(self):
        for start in (400, 393, 386):
            self.run_week(start)
        e = self.run_week(30, key='place:9999-1')                # the first place reads now, another fails
        self.assertEqual(e.get('given_up', []), [])
        self.assertEqual(self.counts(), [1])

    def test_two_places_count_on_their_own(self):
        self.run_week(400, key='place:1')
        dp._hold_window_start(SRC, _day(393), key='place:1')
        dp._hold_window_start(SRC, _day(393), key='place:2')
        dp._record_group(GROUP, [{'inspection_date': _day(1), 'source': SRC}])
        self.assertEqual(self.counts(), [1, 2])


class UnchangedRulesTests(WindowHoldCase):

    def test_a_failure_the_deadline_or_a_block_caused_still_never_counts(self):
        for start in (400, 393, 386, 379):
            e = self.run_week(start, counted=False)
            self.assertEqual(self.counts(), [])
            self.assertIn('hold', e)                             # held, with no age limit, never given up

    def test_an_unnamed_window_hold_is_counted_by_its_date_alone(self):
        for start in (400, 393, 386):
            self.run_week(start, key='')
        self.assertEqual(self.counts(), [1])                     # a new date each run: no name to follow

    def test_a_record_hold_is_counted_by_its_date_and_key_as_before(self):
        # two visits of one permit, failing in turn, are two failures
        for start in (20, 13, 6):
            self.run_week(start, key='permit:77', window=False)
        self.assertEqual(self.counts(), [1])
        self.assertNotIn('given_up', dp._FRESHNESS['sources'][SRC])

    def test_a_window_hold_that_does_not_move_is_given_up_as_before(self):
        self.run_week(20, key='permit:77')
        self.run_week(20, key='permit:77')
        e = self.run_week(20, key='permit:77')
        self.assertNotIn('hold', e)
        self.assertEqual(e['given_up'], [dp.FRESHNESS_WINDOW_GIVEN_UP + 'permit:77'])

    def test_a_backfill_chunk_touches_nothing(self):
        self.run_week(30)
        before = dict(dp._FRESHNESS['sources'][SRC])
        os.environ['BACKFILL_UNTIL_DATE'] = _day(100)
        try:
            dp._hold_window_start(SRC, _day(300), key='place:2595-427')
            self.assertEqual(dp._FRESHNESS_HOLDS, {})
            self.assertEqual(dp._FRESHNESS_WINDOW_HOLDS, {})
        finally:
            os.environ.pop('BACKFILL_UNTIL_DATE', None)
        self.assertEqual(dp._FRESHNESS['sources'][SRC], before)


if __name__ == '__main__':
    unittest.main()
