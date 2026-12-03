#!/usr/bin/env python3
"""
stuck_closure_audit.py: find places whose latest stored visit is a failed or
closed inspection, and ask the agency's own feed whether a newer visit exists
that we never loaded. Read-only on D1 and on every source. Stdlib only.

    CLOUDFLARE_API_TOKEN=... CLOUDFLARE_ACCOUNT_ID=... \\
        python3 scripts/stuck_closure_audit.py [--summary FILE] [--min-age-days 14]

Why: agencies re-inspect a failed or closed place within days, and the
re-inspection is often posted late. On 2026-12-02, 128 of 173 such Boston
places and 99 of 143 Chicago F's had a newer visit at the agency that the
weekly window had passed by (fixed with LATE_POSTING_GROUPS in the pipeline).
A source this finds with many newer visits needs the same treatment.

Sources with a checker below are asked; every other source is counted only.
"""
import argparse
import json
import os
import sys
import time
import urllib.parse
import urllib.request
from collections import Counter, defaultdict
from datetime import date, timedelta

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, HERE)
from d1_export import API, database_id, query  # noqa: E402

# The verdicts that mean "failed" or "closed" across the sources, as stored in
# inspections.results (matched with LIKE, case-insensitive in SQLite).
STUCK_PATTERNS = ('%clos%', 'fail%', '%(fail%', 'HE_Fail%', 'Emergency order rec%',
                  'Emergency Order Callback Not%', 'Emergency Order Callback Time%',
                  'Red placard%', 'Not In Compliance')
NOT_STUCK = ('%out of business%', 'CLOS-NO%')

STUCK_SQL = """
SELECT r.id, r.source, r.inspection_date, r.vetted_grade, i.source_id, i.results
FROM restaurants r JOIN inspections i
  ON i.restaurant_id = r.id AND i.inspection_date = r.inspection_date
WHERE r.inspection_date < ?1 AND ({stuck}) AND NOT ({not_stuck})
""".format(stuck=' OR '.join(f"i.results LIKE '{p}'" for p in STUCK_PATTERNS),
           not_stuck=' OR '.join(f"i.results LIKE '{p}'" for p in NOT_STUCK))


def _get(url, params, tries=4):
    req = urllib.request.Request(url + '?' + urllib.parse.urlencode(params),
                                 headers={'User-Agent': 'DineScores/1.0 (+https://dinescores.com)'})
    for attempt in range(tries):
        try:
            with urllib.request.urlopen(req, timeout=120) as resp:
                return json.loads(resp.read().decode('utf-8'))
        except (OSError, ValueError):
            if attempt == tries - 1:
                raise
            time.sleep(5 * (attempt + 1))


def _chunks(items, n=60):
    items = list(items)
    for k in range(0, len(items), n):
        yield items[k:k + n]


def _quoted(keys):
    return ','.join("'%s'" % str(k).replace("'", "''") for k in keys)


def _socrata_newer(url, key_field, date_field, latest_by_key):
    """Keys of latest_by_key with a row dated after their stored date."""
    newer = set()
    for chunk in _chunks(latest_by_key):
        rows = _get(url, {'$select': f'{key_field},max({date_field}) as m',
                          '$where': f'{key_field} in ({_quoted(chunk)})',
                          '$group': key_field, '$limit': 50000})
        for row in rows:
            if str(row.get('m') or '')[:10] > latest_by_key.get(row.get(key_field), '9'):
                newer.add(row[key_field])
    return newer


def check_boston(rows):
    res = '4582bec6-2b4f-4f9e-bc55-cbaa73117f4c'
    latest = {}
    for r in rows:
        parts = r['source_id'].split('_')       # bos_<licence>_<date>
        if len(parts) == 3:
            latest[parts[1]] = r['inspection_date']
    newer = set()
    for chunk in _chunks(latest, 200):
        sql = (f'SELECT licenseno, max(resultdttm) m FROM "{res}" '
               f'WHERE licenseno IN ({_quoted(chunk)}) GROUP BY licenseno')
        out = _get('https://data.boston.gov/api/3/action/datastore_search_sql', {'sql': sql})
        for row in out['result']['records']:
            if str(row.get('m') or '')[:10] > latest.get(row['licenseno'], '9'):
                newer.add(row['licenseno'])
    return sum(1 for r in rows if len(r['source_id'].split('_')) == 3 and r['source_id'].split('_')[1] in newer)


def check_nyc(rows):
    latest = {r['source_id'].split('_')[0]: r['inspection_date'] for r in rows}
    newer = _socrata_newer('https://data.cityofnewyork.us/resource/43nn-pn8j.json',
                           'camis', 'inspection_date', latest)
    return sum(1 for r in rows if r['source_id'].split('_')[0] in newer)


def check_sf(rows):
    latest = {r['source_id'].rsplit('_', 1)[0]: r['inspection_date'] for r in rows}
    newer = _socrata_newer('https://data.sfgov.org/resource/tvy3-wexg.json',
                           'permit_number', 'inspection_date', latest)
    return sum(1 for r in rows if r['source_id'].rsplit('_', 1)[0] in newer)


def check_cincinnati(rows):
    # cin_<licence>-<yy>IN<n>: the licence is the inspection record's prefix
    latest = {r['source_id'][4:].rsplit('-', 1)[0]: r['inspection_date'] for r in rows}
    newer = _socrata_newer('https://data.cincinnati-oh.gov/resource/rg6p-b3h3.json',
                           'license_no', 'action_date', latest)
    return sum(1 for r in rows if r['source_id'][4:].rsplit('-', 1)[0] in newer)


def check_chicago(rows):
    url = 'https://data.cityofchicago.org/resource/4ijn-s7e5.json'
    by_insp = {r['source_id']: r['inspection_date'] for r in rows}
    latest = {}
    for chunk in _chunks(by_insp):
        for row in _get(url, {'$select': 'inspection_id,license_',
                              '$where': f'inspection_id in ({_quoted(chunk)})'}):
            if row.get('license_'):
                latest[row['license_']] = by_insp[row['inspection_id']]
    return len(_socrata_newer(url, 'license_', 'inspection_date', latest))


def check_montgomery(rows):
    # moco_<inspection number>; a place's visits share its registration number
    url = 'https://data.montgomerycountymd.gov/resource/dkrp-gr48.json'
    by_insp = {r['source_id'][5:]: r['inspection_date'] for r in rows}
    latest = {}
    for chunk in _chunks(by_insp):
        for row in _get(url, {'$select': 'inspection_number,registration_number',
                              '$where': f'inspection_number in ({_quoted(chunk)})',
                              '$group': 'inspection_number,registration_number'}):
            if row.get('registration_number'):
                latest[row['registration_number']] = by_insp[row['inspection_number']]
    return len(_socrata_newer(url, 'registration_number', 'inspection_start_date', latest))


CHECKERS = {
    'Boston Open Data': check_boston,
    'Chicago Open Data': check_chicago,
    'NYC Open Data': check_nyc,
    'DataSF': check_sf,
    'Cincinnati Open Data': check_cincinnati,
    'Montgomery County Open Data': check_montgomery,
}


def audit(min_age_days=14):
    token = os.environ.get('CLOUDFLARE_API_TOKEN', '')
    account = os.environ.get('CLOUDFLARE_ACCOUNT_ID', '')
    if not token or not account:
        raise SystemExit('set CLOUDFLARE_API_TOKEN and CLOUDFLARE_ACCOUNT_ID')
    url = API.format(account=account, database=database_id())
    cutoff = (date.today() - timedelta(days=min_age_days)).isoformat()
    rows = query(url, token, STUCK_SQL, [cutoff])
    by_source = defaultdict(list)
    for r in rows:
        by_source[r['source']].append(r)
    report = []
    for source, items in sorted(by_source.items(), key=lambda kv: -len(kv[1])):
        grades = Counter(r['vetted_grade'] for r in items)
        newer = None
        if source in CHECKERS:
            try:
                newer = CHECKERS[source](items)
            except Exception as e:  # one feed down must not hide the rest
                newer = f'check failed ({type(e).__name__})'
        report.append((source, len(items), grades.get('F', 0), newer))
    return cutoff, report


def render(cutoff, report):
    lines = ['## Places stuck on a failed or closed visit',
             '',
             f'Latest stored visit is a fail or closure from before {cutoff}. '
             '"Newer upstream" counts places whose agency feed has a later visit '
             'we never loaded; a source with many needs a wider re-read window.',
             '',
             '| Source | Stuck | of them F | Newer upstream |',
             '|---|---|---|---|']
    for source, n, f, newer in report:
        lines.append(f'| {source} | {n} | {f} | {"not checked" if newer is None else newer} |')
    return '\n'.join(lines) + '\n'


def main(argv=None):
    ap = argparse.ArgumentParser(description=__doc__.split('\n\n')[0])
    ap.add_argument('--summary', help='append the markdown report to this file')
    ap.add_argument('--min-age-days', type=int, default=14)
    args = ap.parse_args(argv)
    text = render(*audit(args.min_age_days))
    print(text)
    if args.summary:
        with open(args.summary, 'a', encoding='utf-8') as f:
            f.write(text)


if __name__ == '__main__':
    main()
