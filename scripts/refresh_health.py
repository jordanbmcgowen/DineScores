#!/usr/bin/env python3
"""refresh_health.py: the weekly scraper health report.

Reads data/source_freshness.json, its earlier versions in git, and the
GitHub Actions runs of the last few days, and prints a Markdown report of
what needs a look:

  - scheduled runs that never fired, were cancelled or crashed (a refresh
    whose only red step is "Fail the run if any source did not refresh" is
    the designed source alert: its data shipped);
  - fetch groups that failed, for how many runs in a row, and whether they
    shipped anything;
  - windows pinned by freshness holds (old holds, and holds nothing counts,
    which never give themselves up);
  - sources whose recorded latest has not moved for several runs while
    their group ran (a treadmill: Louisiana sat at 2026-09-28 for a month);
  - pending queues and the Jev pass;
  - with --logs, a digest of each scheduled refresh's log: the slowest
    sources, MHD ban cooldowns, ERROR lines and deadline cuts.

docs/refresh-health.md says what to do with each kind of finding.

Usage:
  python3 scripts/refresh_health.py [--days 8] [--logs] [--json out.json]
      [--repo owner/name] [--freshness data/source_freshness.json]
      [--snapshots 8] [--no-github]

GitHub is read with GITHUB_TOKEN or GH_TOKEN when one is set, otherwise
through the `gh` CLI. Stdlib only, like the pipeline.
"""
import argparse
import json
import os
import re
import subprocess
import sys
import urllib.parse
import urllib.request
from collections import Counter, defaultdict
from datetime import datetime, timedelta, timezone

API = 'https://api.github.com'
REPO = 'jordanbmcgowen/DineScores'
REFRESH_WORKFLOW = '.github/workflows/refresh-data.yml'
ALERT_STEP = 'Fail the run if any source did not refresh'
FAILED = ('error', 'blocked', 'skipped')
JOB_TIMEOUT_MINUTES = 350
SCHEDULE_GRACE_HOURS = 20       # GitHub starts this repo's crons up to ~18 h late
STALE_DAYS = 21                 # the run summary's STALE flag
OLD_HOLD_DAYS = 45              # trim_holds.py's horizon
UNCOUNTED_HOLD_DAYS = 14
TREADMILL_RUNS = 3              # latest unchanged across this many group runs
LAG_NOTE = "source's own newest row"
WEEKDAYS = ('Mon', 'Tue', 'Wed', 'Thu', 'Fri', 'Sat', 'Sun')


# ---------------------------------------------------------------- GitHub

class _StripAuthRedirect(urllib.request.HTTPRedirectHandler):
    """Log downloads redirect to a signed storage URL: never send the token there."""
    def redirect_request(self, req, fp, code, msg, headers, newurl):
        new = super().redirect_request(req, fp, code, msg, headers, newurl)
        if new is not None and urllib.parse.urlsplit(newurl).netloc != urllib.parse.urlsplit(req.full_url).netloc:
            new.remove_header('Authorization')
        return new


def gh_get(path, raw=False):
    """GET an API path ('repos/o/r/...'), as JSON or (raw=True) text."""
    path = path.lstrip('/')
    token = os.environ.get('GITHUB_TOKEN') or os.environ.get('GH_TOKEN')
    if token:
        req = urllib.request.Request(f'{API}/{path}', headers={
            'Authorization': f'Bearer {token}', 'Accept': 'application/vnd.github+json',
            'User-Agent': 'dinescores-refresh-health'})
        with urllib.request.build_opener(_StripAuthRedirect).open(req, timeout=120) as r:
            body = r.read()
    else:
        body = subprocess.run(['gh', 'api', path], capture_output=True, check=True, timeout=600).stdout
    text = body.decode('utf-8', 'replace')
    return text if raw else json.loads(text)


def list_runs(repo, since):
    runs, page = [], 1
    while True:
        got = gh_get(f'repos/{repo}/actions/runs?per_page=100&page={page}'
                     f'&created=%3E%3D{since:%Y-%m-%d}')['workflow_runs']
        runs.extend(got)
        if len(got) < 100 or page >= 20:
            return runs
        page += 1


def _ts(s):
    return datetime.strptime(s, '%Y-%m-%dT%H:%M:%SZ').replace(tzinfo=timezone.utc) if s else None


def run_minutes(run):
    a, b = _ts(run.get('run_started_at') or run.get('created_at')), _ts(run.get('updated_at'))
    return round((b - a).total_seconds() / 60) if a and b else None


def classify_run(run, jobs):
    """(kind, detail): ok, source-alert, crashed, timed-out, cancelled,
    running. A crash means a step other than the designed alert failed,
    so the run's data may not have shipped."""
    if run.get('status') != 'completed':
        return 'running', run.get('status') or ''
    if run.get('conclusion') == 'success':
        return 'ok', ''
    bad = [(j.get('name'), s.get('name')) for j in jobs for s in (j.get('steps') or [])
           if s.get('conclusion') in ('failure', 'cancelled', 'timed_out')]
    if run.get('conclusion') == 'cancelled':
        mins = run_minutes(run) or 0
        if mins >= JOB_TIMEOUT_MINUTES - 5 and jobs:
            return 'timed-out', f'{mins} min'
        return 'cancelled', 'never started' if not jobs else ', '.join(s for _, s in bad)
    if bad and all(step == ALERT_STEP for _, step in bad):
        return 'source-alert', ''
    return 'crashed', ', '.join(f'{s}' for _, s in bad) or run.get('conclusion') or ''


# ---------------------------------------------------------------- crons

def _cron_field(field, lo, hi):
    out = set()
    for part in field.split(','):
        step = 1
        if '/' in part:
            part, step = part.split('/')
            step = int(step)
        if part == '*':
            a, b = lo, hi
        elif '-' in part:
            a, b = (int(x) for x in part.split('-'))
        else:
            a = b = int(part)
        out.update(range(a, b + 1, step))
    return out


def cron_fires(expr, start, end):
    """Fire times (UTC) of a 5-field cron between start and end."""
    m, h, dom, mon, dow = expr.split()
    mins, hours = _cron_field(m, 0, 59), _cron_field(h, 0, 23)
    doms, mons = _cron_field(dom, 1, 31), _cron_field(mon, 1, 12)
    dows = {d % 7 for d in _cron_field(dow, 0, 7)}
    out, day = [], start.replace(hour=0, minute=0, second=0, microsecond=0)
    while day <= end:
        cron_dow = (day.weekday() + 1) % 7        # cron: 0 = Sunday
        dom_ok, dow_ok = day.day in doms, cron_dow in dows
        if dom != '*' and dow != '*':
            hit = dom_ok or dow_ok
        else:
            hit = dom_ok and dow_ok
        if hit and day.month in mons:
            for hh in sorted(hours):
                for mm in sorted(mins):
                    t = day.replace(hour=hh, minute=mm)
                    if start <= t <= end:
                        out.append(t)
        day += timedelta(days=1)
    return out


def workflow_crons(root):
    out = {}
    wf_dir = os.path.join(root, '.github', 'workflows')
    for name in sorted(os.listdir(wf_dir)):
        if not name.endswith(('.yml', '.yaml')):
            continue
        with open(os.path.join(wf_dir, name)) as f:
            crons = re.findall(r"^\s*-\s*cron:\s*['\"]([^'\"]+)['\"]", f.read(), re.M)
        if crons:
            out[f'.github/workflows/{name}'] = crons
    return out


# ---------------------------------------------------------------- freshness

def load_snapshots(root, path, n):
    """Earlier versions of the freshness file written by refresh runs,
    newest first: [(commit date, subject, data)]."""
    rel = os.path.relpath(path, root)
    try:
        log = subprocess.run(['git', '-C', root, 'log', '--format=%H%x09%cs%x09%s', '-n', '200', '--', rel],
                             capture_output=True, text=True, check=True).stdout
    except (OSError, subprocess.CalledProcessError):
        return []
    out = []
    for line in log.splitlines():
        sha, day, subject = line.split('\t', 2)
        if 'Auto-refresh' not in subject:
            continue
        try:
            text = subprocess.run(['git', '-C', root, 'show', f'{sha}:{rel}'], capture_output=True,
                                  text=True, check=True).stdout
            out.append((day, subject, json.loads(text)))
        except (subprocess.CalledProcessError, ValueError):
            continue
        if len(out) >= n:
            break
    return out


def _age(day, today):
    try:
        return (today - datetime.strptime(day[:10], '%Y-%m-%d').date()).days
    except (TypeError, ValueError):
        return None


def analyse_freshness(fresh, snapshots, today):
    groups, sources = fresh.get('groups') or {}, fresh.get('sources') or {}
    out = {'failing': [], 'holds': [], 'stale': [], 'treadmill': [], 'pending': [], 'jev': None}
    for g, v in groups.items():
        run = v.get('last_run') or {}
        if run.get('status') in FAILED or (run.get('status') == 'empty' and v.get('latest')):
            out['failing'].append({
                'group': g, 'status': run.get('status'), 'streak': v.get('fail_streak') or 1,
                'records': run.get('records', 0), 'at': run.get('at'), 'detail': run.get('detail', ''),
                'latest': v.get('latest'), 'hint': failure_hint(run)})
    out['failing'].sort(key=lambda r: (r['records'] > 0, -r['streak'], r['group']))
    lag_groups = {g for g, v in groups.items() if LAG_NOTE in ((v.get('last_run') or {}).get('detail') or '')}
    for s, v in sources.items():
        hold = v.get('hold')
        if hold:
            fails = hold.get('failures') or {}
            age = _age(hold.get('date'), today)
            uncounted = not fails
            if (age or 0) > OLD_HOLD_DAYS or (uncounted and (age or 0) > UNCOUNTED_HOLD_DAYS):
                out['holds'].append({
                    'source': s, 'group': v.get('group'), 'hold': hold.get('date'), 'age': age,
                    'failures': len(fails), 'max_runs': max(fails.values(), default=0),
                    'uncounted': uncounted, 'latest': v.get('latest')})
        age = _age(v.get('latest'), today)
        if age is not None and age > STALE_DAYS and v.get('group') not in lag_groups:
            out['stale'].append({'source': s, 'group': v.get('group'), 'latest': v.get('latest'),
                                 'age': age, 'held': bool(hold)})
        for key in ('pending_details', 'pending_rejected'):
            if v.get(key):
                out['pending'].append({'source': s, 'queue': key, 'count': len(v[key])})
    out['holds'].sort(key=lambda r: -(r['age'] or 0))
    out['stale'].sort(key=lambda r: -r['age'])
    out['treadmill'] = treadmills(fresh, snapshots, today, lag_groups)
    jev = fresh.get('jev')
    if jev:
        reader = jev.get('reader') or {}
        lines = jev.get('lines') or 0
        out['jev'] = {'status': jev.get('status'), 'lines': lines,
                      'fallback': reader.get('lines_fallback', 0),
                      'fallback_reasons': reader.get('fallback_reasons') or {},
                      'request_failures': reader.get('request_failures', 0),
                      'record_errors': jev.get('record_errors', 0)}
    return out


def treadmills(fresh, snapshots, today, lag_groups):
    """Sources whose latest stayed put over TREADMILL_RUNS runs of their
    group in which the group shipped records, and is older than STALE_DAYS."""
    sources = fresh.get('sources') or {}
    out = []
    for s, v in sources.items():
        latest, group = v.get('latest'), v.get('group')
        if not latest or group in lag_groups or (_age(latest, today) or 0) <= STALE_DAYS:
            continue
        seen_runs, same = set(), True
        for _, _, snap in [(None, None, fresh)] + list(snapshots):
            run = ((snap.get('groups') or {}).get(group) or {}).get('last_run') or {}
            if not run.get('records') or run.get('at') in seen_runs:
                continue
            if ((snap.get('sources') or {}).get(s) or {}).get('latest') != latest:
                same = False
                break
            seen_runs.add(run.get('at'))
            if len(seen_runs) >= TREADMILL_RUNS:
                break
        if same and len(seen_runs) >= TREADMILL_RUNS:
            out.append({'source': s, 'group': group, 'latest': latest, 'runs': len(seen_runs),
                        'held': bool(v.get('hold'))})
    return out


def failure_hint(run):
    d = (run.get('detail') or '').lower()
    if 'portal blocked' in d or 'blocked (403)' in d:
        return 'MHD ban: did a manual run spend the ban windows that day? re-run the day list when the queue is clear'
    if 'error on every try' in d:
        return 'poison page: gives itself up after 3 runs; check it is not a whole day lost'
    if 'deadline' in d:
        return 'fetch deadline: the run ran out of time; find the slow source in the log digest'
    if 'page changed' in d or 'layout' in d or 'header' in d:
        return 'page changed: capture the live page and fix the fetcher'
    if not run.get('records'):
        return 'shipped nothing: read the log for the exception'
    if 'unread' in d or 'held' in d:
        return 'records unread and held: gives up after 3 runs; check the reason in the log'
    return 'read the log'


# ---------------------------------------------------------------- logs

_LOG_TS = r'(\d{4}-\d\d-\d\d \d\d:\d\d:\d\d),\d+'
_FETCH_RE = re.compile(_LOG_TS + r' INFO Fetching (.+?) data\b')
_DONE_RE = re.compile(_LOG_TS + r' INFO (.+?): (\d+) records\s*$')
_ERROR_RE = re.compile(_LOG_TS + r' ERROR (.*)$')
_COOLDOWN_RE = re.compile(r'cooldown (\d+)/(\d+)')
_GH_TS_RE = re.compile(r'^\d{4}-\d\d-\d\dT[\d:.]+Z ')      # the runner's own timestamp on each log line


def log_digest(text):
    """The slowest sources, ERROR lines, deadline cuts and MHD cooldowns of a
    refresh log. Pool sources all print their record counts when the pool
    finishes, so a source's time runs from its 'Fetching' line to the last
    line it logged itself."""
    starts, last, errors, cuts, cooldown, tracebacks = {}, {}, Counter(), [], 0, 0
    fetching = True
    for raw in text.splitlines():
        line = _GH_TS_RE.sub('', raw, count=1)
        if ' INFO Jev pass:' in line:
            fetching = False          # the fetch phase is over; later lines are reports
        m = _FETCH_RE.search(line)
        if m:
            starts.setdefault(m.group(2), m.group(1))
            continue
        m = fetching and re.match(_LOG_TS + r' \w+ +(.+?): ', line)
        if m and m.group(2) in starts and not _DONE_RE.search(line) and ': holding ' not in line:
            last[m.group(2)] = m.group(1)
        m = _ERROR_RE.search(line)
        if m:
            errors[re.sub(r'\d+', 'N', m.group(2))[:160]] += 1
        if 'deadline reached' in line or 'not read before the deadline' in line:
            cuts.append(line.strip()[:200])
        c = _COOLDOWN_RE.search(line)
        if c:
            cooldown = max(cooldown, int(c.group(1)))
        if line.startswith('Traceback'):
            tracebacks += 1
    fmt = '%Y-%m-%d %H:%M:%S'
    slow = sorted(((round((datetime.strptime(last[n], fmt) - datetime.strptime(t, fmt)).total_seconds() / 60), n)
                   for n, t in starts.items() if n in last), reverse=True)
    return {'slowest': slow[:10], 'errors': errors.most_common(15), 'deadline_cuts': cuts[:10],
            'mhd_cooldowns': cooldown, 'tracebacks': tracebacks}


# ---------------------------------------------------------------- report

def build(args):
    now = datetime.now(timezone.utc)
    today = now.date()
    since = now - timedelta(days=args.days)
    root = args.root
    with open(args.freshness) as f:
        fresh = json.load(f)
    report = {'generated': now.strftime('%Y-%m-%d %H:%M UTC'), 'days': args.days,
              'freshness_updated': fresh.get('updated'),
              'freshness': analyse_freshness(fresh, load_snapshots(root, args.freshness, args.snapshots), today),
              'schedules': [], 'refresh_runs': [], 'running': [], 'logs': {}}
    if args.no_github:
        return report
    runs = list_runs(args.repo, since)
    by_path = defaultdict(list)
    for r in runs:
        by_path[r.get('path', '').split('@')[0]].append(r)
    for path, crons in workflow_crons(root).items():
        fires = [t for c in crons for t in cron_fires(c, since, now - timedelta(hours=SCHEDULE_GRACE_HOURS))]
        sched = sorted((r for r in by_path.get(path, []) if r.get('event') == 'schedule'),
                       key=lambda r: r['created_at'])
        gap = 0
        for a, b in zip(sched, sched[1:]):
            gap = max(gap, (_ts(b['created_at']) - _ts(a['created_at'])).total_seconds() / 3600)
        report['schedules'].append({
            'workflow': path, 'name': (sched or by_path.get(path) or [{}])[0].get('name') or path,
            'crons': crons, 'expected': len(fires), 'fired': len(sched),
            'conclusions': dict(Counter(r.get('conclusion') or r.get('status') for r in sched)),
            'max_gap_hours': round(gap, 1)})
    for r in sorted(by_path.get(REFRESH_WORKFLOW, []), key=lambda r: r['created_at']):
        jobs = gh_get(f"repos/{args.repo}/actions/runs/{r['id']}/jobs")['jobs'] if r.get('status') == 'completed' else []
        kind, detail = classify_run(r, jobs)
        created = _ts(r['created_at'])
        entry = {'id': r['id'], 'event': r.get('event'), 'created': r['created_at'],
                 'weekday': WEEKDAYS[created.weekday()], 'minutes': run_minutes(r), 'kind': kind,
                 'detail': detail, 'job_ids': [j['id'] for j in jobs]}
        report['refresh_runs'].append(entry)
        if args.logs and r.get('event') == 'schedule' and jobs:
            try:
                report['logs'][str(r['id'])] = log_digest(gh_get(f"repos/{args.repo}/actions/jobs/{jobs[0]['id']}/logs", raw=True))
            except Exception as e:     # a log that cannot be read is a line in the report, not a crash
                report['logs'][str(r['id'])] = {'error': str(e)[:200]}
    report['running'] = [{'id': r['id'], 'name': r.get('name'), 'status': r.get('status'), 'created': r['created_at']}
                         for r in runs if r.get('status') in ('queued', 'in_progress', 'pending', 'waiting')]
    return report


def render(rep):
    f = rep['freshness']
    L = [f"# Scraper health, {rep['generated']}",
         '', f"Window: last {rep['days']} days. Freshness file updated {rep['freshness_updated']}."]
    crashed = [r for r in rep['refresh_runs'] if r['kind'] in ('crashed', 'timed-out')]
    lost = [r for r in rep['refresh_runs'] if r['kind'] == 'cancelled' and r['event'] == 'schedule']
    missed = [s for s in rep['schedules'] if s['fired'] < s['expected']]
    L += ['', '## Needs a look', '']
    items = []
    items += [f"Refresh run {r['id']} ({r['weekday']}, {r['event']}) {r['kind']}: {r['detail']}" for r in crashed]
    items += [f"Scheduled refresh {r['id']} ({r['weekday']}) was cancelled ({r['detail']}): its sources missed a run"
              for r in lost]
    items += [f"{s['name']}: {s['fired']} scheduled runs for about {s['expected']} expected" for s in missed]
    items += [f"{g['group']}: {g['status']} {g['streak']} run(s) in a row, {g['records']} records. {g['hint']}"
              for g in f['failing'] if g['streak'] >= 2 or not g['records']]
    items += [f"{h['source']}: held at {h['hold']} ({h['age']} days)"
              f"{', nothing counts it, it will never give up' if h['uncounted'] else ''}" for h in f['holds']]
    items += [f"{t['source']}: latest {t['latest']} unchanged over {t['runs']} runs of {t['group']}"
              for t in f['treadmill']]
    j = f.get('jev')
    if j and (j['status'] != 'ok' or (j['lines'] and j['fallback'] > 0.2 * j['lines'])):
        items.append(f"Jev pass {j['status']}: {j['fallback']} of {j['lines']} lines fell back {j['fallback_reasons']}")
    L += [f'- {x}' for x in items] or ['- Nothing. Every scheduled run fired and every group shipped.']
    if rep['running']:
        L += ['', 'Running or queued now (do not dispatch or merge data files until they finish): '
              + ', '.join(f"{r['name']} {r['id']} ({r['status']})" for r in rep['running'])]
    if rep['schedules']:
        L += ['', '## Scheduled workflows', '', '| Workflow | Expected | Fired | Outcomes | Longest gap (h) |',
              '|---|---|---|---|---|']
        L += [f"| {s['name']} | {s['expected']} | {s['fired']} | "
              f"{', '.join(f'{k} {v}' for k, v in sorted(s['conclusions'].items()))} | {s['max_gap_hours']} |"
              for s in rep['schedules']]
    if rep['refresh_runs']:
        L += ['', '## Refresh runs', '', '| Run | Day | Trigger | Minutes | Outcome |', '|---|---|---|---|---|']
        L += [f"| {r['id']} | {r['weekday']} {r['created'][:10]} | {r['event']} | {r['minutes']} | "
              f"{r['kind']}{': ' + r['detail'] if r['detail'] else ''} |" for r in rep['refresh_runs']]
    L += ['', '## Failing fetch groups', '']
    if f['failing']:
        L += ['| Group | Status | Runs in a row | Records | Detail |', '|---|---|---|---|---|']
        L += [f"| {g['group']} | {g['status']} | {g['streak']} | {g['records']} | {g['detail'][:140]} |"
              for g in f['failing']]
    else:
        L.append('None.')
    if f['holds']:
        L += ['', '## Old or uncounted holds', '', '| Source | Group | Hold | Days | Failures (max runs) | Counted |',
              '|---|---|---|---|---|---|']
        L += [f"| {h['source']} | {h['group']} | {h['hold']} | {h['age']} | {h['failures']} ({h['max_runs']}) | "
              f"{'no' if h['uncounted'] else 'yes'} |" for h in f['holds']]
    if f['treadmill']:
        L += ['', '## Latest not moving', '']
        L += [f"- {t['source']} ({t['group']}): {t['latest']} over {t['runs']} runs{' (held)' if t['held'] else ''}"
              for t in f['treadmill']]
    if f['stale']:
        L += ['', f"## Sources older than {STALE_DAYS} days with no source-lag note", '']
        L += [f"- {s['source']} ({s['group']}): {s['latest']}, {s['age']} days{' (held)' if s['held'] else ''}"
              for s in f['stale'][:40]]
        if len(f['stale']) > 40:
            L.append(f"- ... and {len(f['stale']) - 40} more")
    if f['pending']:
        L += ['', '## Pending queues', ''] + [f"- {p['source']}: {p['count']} in {p['queue']}" for p in f['pending']]
    if j:
        L += ['', '## Jev', '', f"{j['status']}: {j['lines']} lines, {j['fallback']} fell back, "
              f"{j['request_failures']} request failures, {j['record_errors']} record errors."]
    for rid, d in rep['logs'].items():
        L += ['', f'## Log digest, run {rid}', '']
        if 'error' in d:
            L.append(f"Could not read the log: {d['error']}")
            continue
        L.append(f"MHD ban cooldowns used: {d['mhd_cooldowns']}. Tracebacks: {d['tracebacks']}.")
        if d['slowest']:
            L += ['', 'Slowest sources (minutes): ' + ', '.join(f'{n} {m}' for m, n in d['slowest'])]
        if d['deadline_cuts']:
            L += ['', 'Deadline cuts:'] + [f'- {c}' for c in d['deadline_cuts']]
        if d['errors']:
            L += ['', 'ERROR lines:'] + [f'- {n}x {e}' for e, n in d['errors']]
    return '\n'.join(L) + '\n'


def main(argv=None):
    here = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
    ap = argparse.ArgumentParser(description=__doc__.split('\n')[0])
    ap.add_argument('--days', type=int, default=8)
    ap.add_argument('--repo', default=REPO)
    ap.add_argument('--root', default=here)
    ap.add_argument('--freshness', default=os.path.join(here, 'data', 'source_freshness.json'))
    ap.add_argument('--snapshots', type=int, default=8, help='earlier freshness versions to compare')
    ap.add_argument('--logs', action='store_true', help='digest the scheduled refresh logs')
    ap.add_argument('--json', help='also write the report as JSON here')
    ap.add_argument('--no-github', action='store_true', help='freshness file only')
    args = ap.parse_args(argv)
    rep = build(args)
    if args.json:
        with open(args.json, 'w') as f:
            json.dump(rep, f, indent=1, default=str)
    sys.stdout.write(render(rep))
    return 0


if __name__ == '__main__':
    sys.exit(main())
