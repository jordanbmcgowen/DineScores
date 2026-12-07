"""A detail page that fails on its own must not hold an MHD window forever.

Tennessee's ZIP-prefix search held its window at 2026-09-10 for three
Thursdays with an uncounted hold (nothing counts it, it never gives up):
the runs ended banned, so every unread page was held uncounted, including
an oldest-day page that failed on every pass while later pages read."""
import unittest
from unittest import mock

import dinescores_pipeline as dp


class Session:
    pass


def _rec(sid, day):
    return {'source_id': sid, 'source': 'Test MHD', 'inspection_date': day,
            'original_score': 95, 'risk_score': 95}


class OwnFailureTest(unittest.TestCase):
    def _bulk(self, records, detail):
        with mock.patch.object(dp, '_mhd_fetch_inspection_detail', side_effect=detail), \
             mock.patch.object(dp, '_mhd_session', return_value=Session()), \
             mock.patch.object(dp, 'MHD_DETAIL_WORKERS', 1), \
             mock.patch.object(dp, 'MHD_BAN_COOLDOWNS', 1), \
             mock.patch.object(dp, '_MHD_COOLDOWNS_USED', 0), \
             mock.patch.object(dp, '_MHD_DETAIL_BANNED', False), \
             mock.patch.object(dp, '_MHD_PORTAL_BLOCKED', False), \
             mock.patch.object(dp, '_MHD_DETAIL_BLOCK_STREAK', 0), \
             mock.patch.object(dp, '_FETCH_DEADLINE', None), \
             mock.patch.object(dp.time, 'sleep'):
            fetched, failed = dp._mhd_fetch_details_bulk('tennessee', records)
            blocked = dp._MHD_PORTAL_BLOCKED
        return fetched, failed, blocked

    def test_a_page_failing_on_every_pass_is_marked_ban_drops_are_not(self):
        poison, a, b, c = (_rec('P', '2026-09-10'), _rec('A', '2026-09-11'),
                           _rec('B', '2026-09-12'), _rec('C', '2026-09-13'))
        calls = []

        def detail(session, path, sid):
            calls.append(sid)
            if dp._MHD_DETAIL_BANNED:
                return None                 # the breaker's instant no-op
            if sid == 'P':
                return None                 # an error page, every time
            if sid == 'B':
                dp._MHD_DETAIL_BANNED = True    # B's 403 trips the ban, on both passes
                return None
            return []
        fetched, failed, blocked = self._bulk([poison, a, b, c], detail)
        self.assertEqual(fetched, 1)
        self.assertTrue(blocked, 'second ban with no cooldown left trips the breaker')
        self.assertEqual({r['source_id'] for r in failed}, {'P', 'B', 'C'})
        self.assertTrue(poison.get('_mhd_own_failure'))
        self.assertFalse(b.get('_mhd_own_failure'))
        self.assertFalse(c.get('_mhd_own_failure'))
        self.assertNotIn('_mhd_own_failure', a)

    def test_one_own_failure_is_not_enough(self):
        flaky = _rec('F', '2026-09-10')
        seen = {'F': 0}

        def detail(session, path, sid):
            if dp._MHD_DETAIL_BANNED:
                return None
            if sid == 'F':
                seen['F'] += 1
                if seen['F'] == 1:
                    return None             # a timeout once
                dp._MHD_DETAIL_BANNED = True
                return None
            return []
        fetched, failed, _ = self._bulk([flaky, _rec('A', '2026-09-11')], detail)
        self.assertEqual([r['source_id'] for r in failed], ['F'])
        self.assertFalse(flaky.get('_mhd_own_failure'))

    def test_retry_passes_keep_the_oldest_first_order(self):
        """A page that hangs until its timeout finishes after the ban's
        instant no-ops. Requeued in completion order it went to the back of
        every later pass and held the window at its old date (Tennessee,
        2026-09-11, 2026-12-07); requeued oldest first it is retried first,
        and a cut drops only the newest tail."""
        slow, a, b, c, d = (_rec('S', '2026-09-11'), _rec('A', '2026-09-12'),
                            _rec('B', '2026-09-13'), _rec('C', '2026-09-14'),
                            _rec('D', '2026-09-15'))
        tries = {}

        def detail(session, path, sid):
            if dp._MHD_DETAIL_BANNED:
                return None                 # the breaker's instant no-op
            tries[sid] = tries.get(sid, 0) + 1
            if sid == 'S' and tries[sid] == 1:
                return None                 # a timeout, once
            if sid in ('B', 'C') and tries[sid] == 1:
                dp._MHD_DETAIL_BANNED = True    # B trips pass 1's ban, C pass 2's
                return None
            return []

        def slow_last(futures):
            # the hung page completes after everything else of its pass
            dp_futures = list(futures)
            for f in dp_futures:
                f.result()
            return sorted(dp_futures, key=lambda f: (f.result()[0]['source_id'] == 'S'
                                                     and f.result()[1] is None))
        with mock.patch.object(dp, 'as_completed', side_effect=slow_last):
            fetched, failed, blocked = self._bulk([slow, a, b, c, d], detail)
        self.assertTrue(blocked)
        self.assertEqual(fetched, 3, 'A, then S and B on the second pass')
        self.assertEqual([r['source_id'] for r in failed], ['C', 'D'])
        self.assertIsNotNone(slow.get('violations'))

    def _holds(self, unreadable, counted):
        with mock.patch.object(dp, '_hold_freshness') as hold:
            n = dp._mhd_hold_unreadable(unreadable, counted, 'Test MHD')
        return n, [(c.args[0], c.args[1], c.args[2], c.kwargs['key']) for c in hold.call_args_list]

    def test_own_failures_are_counted_in_a_banned_run(self):
        poison = {**_rec('P', '2026-09-10'), '_mhd_own_failure': True}
        tail = _rec('T', '2026-12-01')
        n, calls = self._holds([poison, tail], counted=False)
        self.assertEqual(n, 1)
        self.assertEqual(calls, [('Test MHD', '2026-09-10', True, 'P'),
                                 ('Test MHD', '2026-12-01', False, 'T')])

    def test_counted_runs_count_everything(self):
        n, calls = self._holds([_rec('P', '2026-09-10'), _rec('T', '2026-12-01')], counted=True)
        self.assertEqual(n, 2)
        self.assertTrue(all(c[2] for c in calls))

    def test_many_own_failures_look_like_the_portal_and_stay_uncounted(self):
        many = [{**_rec(f'P{i}', '2026-09-10'), '_mhd_own_failure': True}
                for i in range(dp.MHD_OWN_FAILURE_MAX + 1)]
        n, calls = self._holds(many, counted=False)
        self.assertEqual(n, 0)
        self.assertFalse(any(c[2] for c in calls))


if __name__ == '__main__':
    unittest.main()
