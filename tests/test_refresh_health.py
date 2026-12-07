"""Tests for scripts/refresh_health.py (no network)."""
import os
import sys
import unittest
from datetime import date, datetime, timezone

sys.path.insert(0, os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))), 'scripts'))
import refresh_health as h  # noqa: E402


def _run(conclusion, status='completed', start='2026-12-06T17:50:00Z', end='2026-12-06T21:56:00Z'):
    return {'status': status, 'conclusion': conclusion, 'run_started_at': start, 'updated_at': end,
            'created_at': start}


def _jobs(*failed_steps):
    steps = [{'name': 'Fetch data', 'conclusion': 'success'}]
    steps += [{'name': s, 'conclusion': 'failure'} for s in failed_steps]
    return [{'name': 'refresh', 'steps': steps}]


class ClassifyRunTest(unittest.TestCase):
    def test_the_designed_alert_step_alone_is_not_a_crash(self):
        self.assertEqual(h.classify_run(_run('failure'), _jobs(h.ALERT_STEP))[0], 'source-alert')

    def test_any_other_failed_step_is_a_crash(self):
        kind, detail = h.classify_run(_run('failure'), _jobs('Apply incremental SQL to D1', h.ALERT_STEP))
        self.assertEqual(kind, 'crashed')
        self.assertIn('Apply incremental SQL to D1', detail)

    def test_a_cancelled_run_with_no_job_never_started(self):
        self.assertEqual(h.classify_run(_run('cancelled'), []), ('cancelled', 'never started'))

    def test_a_run_cancelled_at_the_job_timeout_timed_out(self):
        run = _run('cancelled', start='2026-12-06T09:00:00Z', end='2026-12-06T14:50:00Z')
        self.assertEqual(h.classify_run(run, _jobs())[0], 'timed-out')

    def test_running_and_ok(self):
        self.assertEqual(h.classify_run(_run(None, status='in_progress'), [])[0], 'running')
        self.assertEqual(h.classify_run(_run('success'), _jobs())[0], 'ok')


class CronTest(unittest.TestCase):
    def test_weekly_and_daily_crons(self):
        start = datetime(2026, 11, 30, tzinfo=timezone.utc)      # a Monday
        end = datetime(2026, 12, 7, tzinfo=timezone.utc)
        sundays = h.cron_fires('17 9 * * 0', start, end)
        self.assertEqual([t.date() for t in sundays], [date(2026, 12, 6)])
        self.assertEqual(len(h.cron_fires('0 5 * * 1-6', start, end)), 6)
        self.assertEqual(len(h.cron_fires('0 12 * * 2,5', start, end)), 2)

    def test_day_of_month_and_weekday_together_match_either(self):
        start = datetime(2026, 12, 1, tzinfo=timezone.utc)
        end = datetime(2026, 12, 8, tzinfo=timezone.utc)
        days = [t.day for t in h.cron_fires('0 3 1 * 0', start, end)]
        self.assertEqual(days, [1, 6])


TODAY = date(2026, 12, 7)


def _fresh(**over):
    data = {
        'groups': {
            'Louisiana': {'latest': '2026-09-28', 'fail_streak': 3,
                          'last_run': {'status': 'error', 'records': 12620, 'at': '2026-12-06T21:56',
                                       'detail': 'search page(s) that error on every try were skipped'}},
            'Jefferson County AL': {'latest': '2026-12-01', 'fail_streak': 1,
                                    'last_run': {'status': 'error', 'records': 0, 'at': '2026-12-06T21:56',
                                                 'detail': 'the page changed'}},
            'Waco': {'latest': '2026-11-25', 'last_run': {'status': 'ok', 'records': 327, 'at': '2026-12-06T21:56'}},
            'LA County': {'latest': '2026-09-30', 'last_run': {
                'status': 'ok', 'records': 0, 'at': '2026-12-06T21:56',
                'detail': "STALE: the source's own newest row is 2026-09-30"}},
        },
        'sources': {
            'Louisiana LDH': {'group': 'Louisiana', 'latest': '2026-09-28',
                              'hold': {'date': '2026-10-06', 'failures': {'2026-10-07|x': 2}}},
            'Tennessee DOH': {'group': 'MHD metros (Thursday)', 'latest': '2026-12-01',
                              'hold': {'date': '2026-09-10', 'failures': {}}},
            'Waco Health': {'group': 'Waco', 'latest': '2026-11-25'},
            'LA County DPH': {'group': 'LA County', 'latest': '2026-09-30'},
            'Maricopa': {'group': 'Maricopa County', 'latest': '2026-11-30', 'pending_details': {'a': 1, 'b': 2}},
        },
        'jev': {'status': 'ok', 'lines': 100, 'reader': {'lines_fallback': 40, 'fallback_reasons': {'timeout': 40}}},
    }
    data.update(over)
    return data


class FreshnessTest(unittest.TestCase):
    def test_failing_groups_list_zero_record_failures_first(self):
        out = h.analyse_freshness(_fresh(), [], TODAY)
        self.assertEqual([g['group'] for g in out['failing']], ['Jefferson County AL', 'Louisiana'])
        self.assertIn('page changed', out['failing'][0]['hint'])
        self.assertIn('poison page', out['failing'][1]['hint'])

    def test_old_and_uncounted_holds(self):
        holds = {r['source']: r for r in h.analyse_freshness(_fresh(), [], TODAY)['holds']}
        self.assertTrue(holds['Tennessee DOH']['uncounted'])
        self.assertEqual(holds['Louisiana LDH']['age'], 62)
        self.assertFalse(holds['Louisiana LDH']['uncounted'])

    def test_stale_skips_groups_that_carry_a_source_lag_note(self):
        stale = [s['source'] for s in h.analyse_freshness(_fresh(), [], TODAY)['stale']]
        self.assertIn('Louisiana LDH', stale)
        self.assertNotIn('LA County DPH', stale)

    def test_a_latest_that_does_not_move_over_three_shipping_runs_is_a_treadmill(self):
        def snap(at):
            s = _fresh()
            s['groups']['Louisiana']['last_run']['at'] = at
            return ('2026-12-01', 'Auto-refresh', s)
        snaps = [snap('2026-11-29T20:00'), snap('2026-11-22T20:00')]
        out = h.analyse_freshness(_fresh(), snaps, TODAY)
        self.assertEqual([t['source'] for t in out['treadmill']], ['Louisiana LDH'])
        moved = snap('2026-11-22T20:00')
        moved[2]['sources']['Louisiana LDH']['latest'] = '2026-09-20'
        out = h.analyse_freshness(_fresh(), [snaps[0], moved], TODAY)
        self.assertEqual(out['treadmill'], [])

    def test_pending_queues_and_jev(self):
        out = h.analyse_freshness(_fresh(), [], TODAY)
        self.assertEqual(out['pending'], [{'source': 'Maricopa', 'queue': 'pending_details', 'count': 2}])
        self.assertEqual(out['jev']['fallback'], 40)

    def test_render_flags_what_needs_a_look(self):
        rep = {'generated': 'now', 'days': 8, 'freshness_updated': '2026-12-06',
               'freshness': h.analyse_freshness(_fresh(), [], TODAY), 'schedules': [
                   {'workflow': 'x', 'name': 'Poll', 'crons': [], 'expected': 6, 'fired': 4,
                    'conclusions': {'success': 4}, 'max_gap_hours': 50}],
               'refresh_runs': [{'id': 9, 'event': 'schedule', 'created': '2026-12-04T22:00:00Z', 'weekday': 'Fri',
                                 'minutes': 0, 'kind': 'cancelled', 'detail': 'never started', 'job_ids': []}],
               'running': [], 'logs': {}}
        text = h.render(rep)
        self.assertIn('Scheduled refresh 9 (Fri) was cancelled', text)
        self.assertIn('Poll: 4 scheduled runs for about 6 expected', text)
        self.assertIn('Tennessee DOH: held at 2026-09-10', text)
        self.assertIn('it will never give up', text)
        self.assertIn('Jev pass ok: 40 of 100 lines fell back', text)
        self.assertNotIn('—', text)


LOG = """\
2026-12-06T17:52:12.9Z 2026-12-06 17:52:12,976 INFO Fetching Louisiana data (since=2026-09-27, limit=None)
2026-12-06T17:52:12.9Z 2026-12-06 17:52:12,984 INFO Fetching Waco data (since=2026-10-07, limit=None)
2026-12-06T17:52:13.6Z 2026-12-06 17:52:13,661 INFO Waco: 327 inspections (source newest 2026-11-25)
2026-12-06T18:30:00.0Z 2026-12-06 18:30:00,000 INFO   MHD: detail ban, cooldown 2/16 (900s)
2026-12-06T21:50:00.0Z 2026-12-06 21:50:00,000 INFO   Louisiana: 6000 notices read
2026-12-06T21:51:00.0Z 2026-12-06 21:51:00,000 ERROR Jefferson County AL fetch failed: page 12 changed
2026-12-06T21:51:00.0Z 2026-12-06 21:51:00,100 INFO Waco: 327 records
2026-12-06T21:51:00.0Z 2026-12-06 21:51:00,200 INFO Louisiana: holding Louisiana LDH at 2026-10-05
2026-12-06T21:52:00.0Z 2026-12-06 21:52:00,000 INFO Jev pass: mode=decide
2026-12-06T21:56:00.0Z 2026-12-06 21:56:00,000 INFO   Waco: 234
"""


class LogDigestTest(unittest.TestCase):
    def test_times_run_to_each_source_s_own_last_line(self):
        d = h.log_digest(LOG)
        self.assertEqual(d['slowest'], [(238, 'Louisiana'), (0, 'Waco')])
        self.assertEqual(d['mhd_cooldowns'], 2)
        self.assertEqual(d['errors'], [('Jefferson County AL fetch failed: page N changed', 1)])


if __name__ == '__main__':
    unittest.main()
