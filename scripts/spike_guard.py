#!/usr/bin/env python3
"""Hold the background data jobs while dinescores.com is under a traffic spike.

D1 answers one query at a time, and the refresh, the Orange County poll, the
map pins and storefront jobs, the source audit and the seed loads all read or
write it in bulk. When the site goes viral those jobs should wait
(docs/traffic-spike-runbook.md). This script is the first job of each of
those workflows (through .github/workflows/spike-guard.yml): it reads two
numbers from Cloudflare's GraphQL analytics and decides whether the job may
start.

  * real-browser page loads on dinescores.com in the last hour (Web
    Analytics, `rumPageloadEventsAdaptiveGroups`): the busiest hour of
    2026-12-08 to 12-15 had 283, the median hour 58. A spike is
    `SPIKE_PAGELOADS_PER_HOUR` (2,500) or more.
  * the share of the last 30 minutes D1 spent answering queries
    (`d1QueriesAdaptiveGroups`, summed query time over the window): the
    busiest quarter hour of that week was 20%, the 95th percentile 4%. A
    spike is `SPIKE_D1_BUSY` (0.35) or more.

While either is over its line the job waits, checking every
`SPIKE_CHECK_MINUTES` (15), for at most `SPIKE_MAX_WAIT_MINUTES` (300). When
the site calms down it writes go=true and the job runs; the weekly windows
heal what a late run missed. If the spike outlasts the wait it writes
go=false and exits 1, so the run goes red and the owner's failure e-mail says
why: the job is skipped, nothing half-done.

It fails OPEN: no token, a token without analytics access, a network error
or an answer it cannot read all write go=true with a warning. The guard must
never be the reason data stops shipping. The repository variable SPIKE_GUARD
set to 'off' turns it off without a commit.

`--report` (SPIKE_GUARD_MODE=report: the guard workflow run by hand, or a
pull request that changes it) reads the numbers once, writes them to the run
summary and never waits; there a blind guard (no token, no analytics access)
exits 1, so a token that cannot read the analytics shows up as a red check
instead of a quiet warning.

Stdlib only. Prints numbers, never the token.
"""

import argparse
import datetime as dt
import json
import os
import re
import sys
import time
import urllib.error
import urllib.request

GRAPHQL_URL = 'https://api.cloudflare.com/client/v4/graphql'
SITE_HOST = 'dinescores.com'

DEFAULT_PAGELOADS_PER_HOUR = 2500
DEFAULT_D1_BUSY = 0.35
DEFAULT_CHECK_MINUTES = 15
DEFAULT_MAX_WAIT_MINUTES = 300
D1_WINDOW_MINUTES = 30
PAGELOAD_WINDOW_MINUTES = 60

RUM_QUERY = '''query($a: String!, $s: Time!, $e: Time!, $host: String!) {
  viewer { accounts(filter: {accountTag: $a}) {
    rumPageloadEventsAdaptiveGroups(limit: 1,
        filter: {datetime_geq: $s, datetime_lt: $e, requestHost: $host}) {
      count
    }
  } }
}'''

D1_QUERY = '''query($a: String!, $s: Time!, $e: Time!, $db: String!) {
  viewer { accounts(filter: {accountTag: $a}) {
    d1QueriesAdaptiveGroups(limit: 1,
        filter: {datetime_geq: $s, datetime_lt: $e, databaseId: $db}) {
      sum { queryDurationMs }
    }
  } }
}'''


class GuardUnavailable(Exception):
    """The analytics could not be read; the guard lets the job run."""


def _iso(t):
    return t.strftime('%Y-%m-%dT%H:%M:%SZ')


def database_id(wrangler_toml='wrangler.toml'):
    """The D1 database id from the committed wrangler.toml, else None."""
    try:
        with open(wrangler_toml, encoding='utf-8') as fh:
            text = fh.read()
    except OSError:
        return None
    m = re.search(r'^\s*database_id\s*=\s*"([0-9a-f-]{36})"', text, re.M)
    return m.group(1) if m else None


def graphql(token, query, variables, opener=urllib.request.urlopen):
    body = json.dumps({'query': query, 'variables': variables}).encode()
    req = urllib.request.Request(GRAPHQL_URL, data=body, headers={
        'Authorization': 'Bearer ' + token,
        'Content-Type': 'application/json',
        'User-Agent': 'DineScores spike guard (+https://dinescores.com)',
    })
    try:
        with opener(req, timeout=60) as resp:
            answer = json.load(resp)
    except (urllib.error.URLError, OSError, ValueError) as exc:
        # The message of an HTTPError names only the status; never the token.
        raise GuardUnavailable(f'analytics request failed: {type(exc).__name__}')
    if answer.get('errors'):
        first = answer['errors'][0]
        raise GuardUnavailable('analytics answered an error: '
                               + str(first.get('message', ''))[:200])
    try:
        return answer['data']['viewer']['accounts'][0]
    except (KeyError, IndexError, TypeError):
        raise GuardUnavailable('analytics answer had no account data')


def read_load(token, account, db_id, now, opener=urllib.request.urlopen):
    """(page loads in the last hour, D1 busy share of the last 30 minutes)."""
    acc = graphql(token, RUM_QUERY, {
        'a': account, 'host': SITE_HOST,
        's': _iso(now - dt.timedelta(minutes=PAGELOAD_WINDOW_MINUTES)),
        'e': _iso(now)}, opener)
    rows = acc.get('rumPageloadEventsAdaptiveGroups') or []
    pageloads = sum(int(r.get('count') or 0) for r in rows)
    busy = None
    if db_id:
        acc = graphql(token, D1_QUERY, {
            'a': account, 'db': db_id,
            's': _iso(now - dt.timedelta(minutes=D1_WINDOW_MINUTES)),
            'e': _iso(now)}, opener)
        rows = acc.get('d1QueriesAdaptiveGroups') or []
        ms = sum(float((r.get('sum') or {}).get('queryDurationMs') or 0)
                 for r in rows)
        busy = ms / (D1_WINDOW_MINUTES * 60_000)
    return pageloads, busy


def is_spike(pageloads, busy, max_pageloads, max_busy):
    """The reasons the site counts as spiking now (empty: it does not)."""
    reasons = []
    if pageloads >= max_pageloads:
        reasons.append(f'{pageloads:,} page loads in the last hour '
                       f'(line {max_pageloads:,})')
    if busy is not None and busy >= max_busy:
        reasons.append(f'D1 busy {busy:.0%} of the last {D1_WINDOW_MINUTES} '
                       f'minutes (line {max_busy:.0%})')
    return reasons


def _env_number(env, name, default, cast):
    raw = (env.get(name) or '').strip()
    if not raw:
        return default
    try:
        return cast(raw)
    except ValueError:
        print(f'::warning::{name}={raw!r} is not a number; using {default}')
        return default


def write_output(path, go):
    if path:
        with open(path, 'a', encoding='utf-8') as fh:
            fh.write(f'go={"true" if go else "false"}\n')


def write_summary(path, text):
    if path:
        with open(path, 'a', encoding='utf-8') as fh:
            fh.write(text + '\n')


def run(env=os.environ, now_fn=None, sleep=time.sleep, reader=read_load):
    now_fn = now_fn or (lambda: dt.datetime.now(dt.timezone.utc))
    out = env.get('GITHUB_OUTPUT')
    summary = env.get('GITHUB_STEP_SUMMARY')
    report = (env.get('SPIKE_GUARD_MODE') or '').strip().lower() == 'report'
    if not report and (env.get('SPIKE_GUARD') or '').strip().lower() == 'off':
        print('Spike guard is off (repository variable SPIKE_GUARD).')
        write_output(out, True)
        return 0
    token = (env.get('CF_ANALYTICS_TOKEN') or '').strip()
    account = (env.get('CF_ACCOUNT_ID') or '').strip()
    if not token or not account:
        if report:
            print('::error::Spike guard has no Cloudflare token or account '
                  'id: it cannot see a spike.')
            write_summary(summary, '**Spike guard:** no Cloudflare token or '
                          'account id; it cannot see a spike.')
            return 1
        print('::warning::Spike guard has no Cloudflare token or account id; '
              'the job runs unguarded.')
        write_output(out, True)
        return 0
    max_pageloads = _env_number(env, 'SPIKE_PAGELOADS_PER_HOUR',
                                DEFAULT_PAGELOADS_PER_HOUR, int)
    max_busy = _env_number(env, 'SPIKE_D1_BUSY', DEFAULT_D1_BUSY, float)
    check = _env_number(env, 'SPIKE_CHECK_MINUTES', DEFAULT_CHECK_MINUTES, float)
    max_wait = _env_number(env, 'SPIKE_MAX_WAIT_MINUTES',
                           DEFAULT_MAX_WAIT_MINUTES, float)
    db_id = database_id(env.get('WRANGLER_TOML', 'wrangler.toml'))
    if not db_id:
        print('::warning::No database_id in wrangler.toml; only page loads '
              'are checked.')
    waited = 0.0
    while True:
        try:
            pageloads, busy = reader(token, account, db_id, now_fn())
        except GuardUnavailable as exc:
            if report:
                print(f'::error::Spike guard could not read the analytics '
                      f'({exc}): it cannot see a spike.')
                write_summary(summary, '**Spike guard:** could not read the '
                              f'analytics ({exc}).')
                return 1
            print(f'::warning::Spike guard could not read the analytics '
                  f'({exc}); the job runs unguarded.')
            write_output(out, True)
            return 0
        busy_text = 'n/a' if busy is None else f'{busy:.1%}'
        line = (f'Page loads in the last hour: {pageloads:,} (line '
                f'{max_pageloads:,}); D1 busy over the last '
                f'{D1_WINDOW_MINUTES} minutes: {busy_text} (line '
                f'{max_busy:.0%}).')
        print(line)
        reasons = is_spike(pageloads, busy, max_pageloads, max_busy)
        if report:
            verdict = ('a traffic spike: guarded jobs would wait'
                       if reasons else 'no traffic spike')
            write_summary(summary, f'**Spike guard:** {line} Now: {verdict}.')
            write_output(out, not reasons)
            return 0
        if not reasons:
            if waited:
                write_summary(summary, f'Spike guard: waited {waited:.0f} '
                              'minutes for a traffic spike to pass, then ran.')
            print('No traffic spike: the job runs.')
            write_output(out, True)
            return 0
        if waited + check > max_wait:
            msg = (f'Traffic spike for {waited:.0f}+ minutes ('
                   + '; '.join(reasons) + '). This run is skipped so D1 can '
                   'serve visitors; the next scheduled run heals the window. '
                   'Re-run it by hand once the site is calm, or set the '
                   'repository variable SPIKE_GUARD to off.')
            print('::error::' + msg)
            write_summary(summary, '**Spike guard:** ' + msg)
            write_output(out, False)
            return 1
        print('::notice::Traffic spike (' + '; '.join(reasons) + '). Waiting '
              f'{check:.0f} minutes before checking again.')
        sleep(check * 60)
        waited += check


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__.split('\n\n')[0])
    parser.add_argument('--report', action='store_true',
                        help='read the numbers once and never wait')
    args = parser.parse_args(argv)
    if args.report:
        return run(dict(os.environ, SPIKE_GUARD_MODE='report'))
    return run()


if __name__ == '__main__':
    sys.exit(main())
