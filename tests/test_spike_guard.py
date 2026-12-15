"""Tests for scripts/spike_guard.py (no network)."""

import datetime as dt
import io
import json
import os
import sys
import tempfile
import unittest

sys.path.insert(0, os.path.join(os.path.dirname(__file__), '..', 'scripts'))
import spike_guard as sg  # noqa: E402

NOW = dt.datetime(2026, 12, 15, 15, 0, tzinfo=dt.timezone.utc)


class FakeResponse(io.BytesIO):
    def __enter__(self):
        return self

    def __exit__(self, *exc):
        return False


def opener_for(answers, seen):
    def opener(req, timeout=None):
        body = json.loads(req.data)
        seen.append(body)
        key = 'rum' if 'rumPageload' in body['query'] else 'd1'
        return FakeResponse(json.dumps(answers[key]).encode())
    return opener


def account(**groups):
    return {'data': {'viewer': {'accounts': [groups]}}}


class Env:
    def __init__(self, **extra):
        self.tmp = tempfile.TemporaryDirectory()
        self.out = os.path.join(self.tmp.name, 'out')
        self.summary = os.path.join(self.tmp.name, 'summary')
        toml = os.path.join(self.tmp.name, 'wrangler.toml')
        with open(toml, 'w') as fh:
            fh.write('[[d1_databases]]\nbinding = "DB"\n'
                     'database_id = "00000000-1111-2222-3333-444444444444"\n')
        self.env = {'GITHUB_OUTPUT': self.out, 'GITHUB_STEP_SUMMARY': self.summary,
                    'CF_ANALYTICS_TOKEN': 'tok', 'CF_ACCOUNT_ID': 'acct',
                    'WRANGLER_TOML': toml, **extra}

    def output(self):
        with open(self.out) as fh:
            return fh.read().strip()

    def summary_text(self):
        try:
            with open(self.summary) as fh:
                return fh.read()
        except FileNotFoundError:
            return ''


class ReadLoadTest(unittest.TestCase):
    def test_sums_both_windows(self):
        seen = []
        answers = {
            'rum': account(rumPageloadEventsAdaptiveGroups=[{'count': 120}]),
            'd1': account(d1QueriesAdaptiveGroups=[{'sum': {'queryDurationMs': 180000}}]),
        }
        pageloads, busy = sg.read_load('tok', 'acct', 'db-1', NOW,
                                       opener_for(answers, seen))
        self.assertEqual(pageloads, 120)
        self.assertAlmostEqual(busy, 0.1)  # 3 minutes of 30
        rum = seen[0]['variables']
        self.assertEqual(rum['host'], 'dinescores.com')
        self.assertEqual(rum['s'], '2026-12-15T14:00:00Z')
        self.assertEqual(seen[1]['variables']['s'], '2026-12-15T14:30:00Z')
        self.assertEqual(seen[1]['variables']['db'], 'db-1')

    def test_no_database_reads_page_loads_only(self):
        seen = []
        answers = {'rum': account(rumPageloadEventsAdaptiveGroups=[])}
        self.assertEqual(sg.read_load('t', 'a', None, NOW, opener_for(answers, seen)),
                         (0, None))
        self.assertEqual(len(seen), 1)

    def test_error_answer_is_unavailable(self):
        answers = {'rum': {'errors': [{'message': 'not authorized for that account'}]}}
        with self.assertRaises(sg.GuardUnavailable):
            sg.read_load('t', 'a', None, NOW, opener_for(answers, []))

    def test_network_error_is_unavailable_and_hides_the_token(self):
        def opener(req, timeout=None):
            raise OSError('connection reset')
        with self.assertRaises(sg.GuardUnavailable) as ctx:
            sg.read_load('secret-token', 'a', None, NOW, opener)
        self.assertNotIn('secret-token', str(ctx.exception))


class DatabaseIdTest(unittest.TestCase):
    def test_reads_wrangler_toml(self):
        e = Env()
        self.assertEqual(sg.database_id(e.env['WRANGLER_TOML']),
                         '00000000-1111-2222-3333-444444444444')

    def test_missing_file(self):
        self.assertIsNone(sg.database_id('/nonexistent/wrangler.toml'))


class SpikeTest(unittest.TestCase):
    def test_lines(self):
        self.assertEqual(sg.is_spike(283, 0.20, 2500, 0.35), [])
        self.assertEqual(len(sg.is_spike(2500, 0.0, 2500, 0.35)), 1)
        self.assertEqual(len(sg.is_spike(0, 0.35, 2500, 0.35)), 1)
        self.assertEqual(len(sg.is_spike(9000, 0.9, 2500, 0.35)), 2)
        self.assertEqual(sg.is_spike(10, None, 2500, 0.35), [])


class GuardCase(unittest.TestCase):
    def run_guard(self, env, loads, sleeps=None):
        loads = list(loads)
        sleeps = [] if sleeps is None else sleeps

        def reader(token, acct, db, now):
            item = loads.pop(0)
            if isinstance(item, Exception):
                raise item
            return item
        return sg.run(env.env, now_fn=lambda: NOW, sleep=sleeps.append, reader=reader)


class RunTest(GuardCase):
    def test_calm_site_runs(self):
        e = Env()
        self.assertEqual(self.run_guard(e, [(58, 0.013)]), 0)
        self.assertEqual(e.output(), 'go=true')
        self.assertEqual(e.summary_text(), '')

    def test_waits_for_a_spike_to_pass(self):
        e = Env()
        sleeps = []
        self.assertEqual(self.run_guard(e, [(9000, 0.5), (4000, 0.1), (300, 0.05)], sleeps), 0)
        self.assertEqual(e.output(), 'go=true')
        self.assertEqual(sleeps, [900, 900])
        self.assertIn('waited 30 minutes', e.summary_text())

    def test_gives_up_after_the_longest_wait(self):
        e = Env(SPIKE_MAX_WAIT_MINUTES='30', SPIKE_CHECK_MINUTES='15')
        sleeps = []
        self.assertEqual(self.run_guard(e, [(9000, 0.5)] * 3, sleeps), 1)
        self.assertEqual(e.output(), 'go=false')
        self.assertEqual(len(sleeps), 2)
        self.assertIn('skipped', e.summary_text())

    def test_fails_open_when_analytics_unreadable(self):
        e = Env()
        self.assertEqual(self.run_guard(e, [sg.GuardUnavailable('no access')]), 0)
        self.assertEqual(e.output(), 'go=true')

    def test_fails_open_mid_wait(self):
        e = Env()
        self.assertEqual(self.run_guard(e, [(9000, 0.5), sg.GuardUnavailable('x')]), 0)
        self.assertEqual(e.output(), 'go=true')

    def test_no_token_runs(self):
        e = Env(CF_ANALYTICS_TOKEN='')
        self.assertEqual(self.run_guard(e, []), 0)
        self.assertEqual(e.output(), 'go=true')

    def test_switched_off(self):
        e = Env(SPIKE_GUARD='off')
        self.assertEqual(self.run_guard(e, []), 0)
        self.assertEqual(e.output(), 'go=true')

    def test_thresholds_from_variables(self):
        e = Env(SPIKE_PAGELOADS_PER_HOUR='100', SPIKE_MAX_WAIT_MINUTES='0')
        self.assertEqual(self.run_guard(e, [(150, 0.0)]), 1)
        e = Env(SPIKE_PAGELOADS_PER_HOUR='not-a-number')
        self.assertEqual(self.run_guard(e, [(150, 0.0)]), 0)


class ReportModeTest(GuardCase):
    def test_report_reads_once_and_never_waits(self):
        e = Env(SPIKE_GUARD_MODE='report')
        sleeps = []
        self.assertEqual(self.run_guard(e, [(9000, 0.5)], sleeps), 0)
        self.assertEqual(sleeps, [])
        self.assertEqual(e.output(), 'go=false')
        self.assertIn('a traffic spike', e.summary_text())

    def test_report_calm(self):
        e = Env(SPIKE_GUARD_MODE='report')
        self.assertEqual(self.run_guard(e, [(58, 0.013)]), 0)
        self.assertIn('no traffic spike', e.summary_text())
        self.assertIn('Page loads in the last hour: 58', e.summary_text())

    def test_report_fails_when_blind(self):
        e = Env(SPIKE_GUARD_MODE='report')
        self.assertEqual(self.run_guard(e, [sg.GuardUnavailable('no access')]), 1)
        self.assertIn('could not read', e.summary_text())
        e = Env(SPIKE_GUARD_MODE='report', CF_ANALYTICS_TOKEN='')
        self.assertEqual(self.run_guard(e, []), 1)

    def test_report_ignores_the_off_switch(self):
        e = Env(SPIKE_GUARD_MODE='report', SPIKE_GUARD='off')
        self.assertEqual(self.run_guard(e, [(58, 0.0)]), 0)
        self.assertIn('no traffic spike', e.summary_text())


if __name__ == '__main__':
    unittest.main()
