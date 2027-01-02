#!/usr/bin/env python3
"""
d1_export.py: export every restaurant's stored row plus its latest inspection
from the live D1 database to gzipped JSONL, for offline regrades and audits.
Read-only: it only runs SELECTs. Stdlib only.

    CLOUDFLARE_API_TOKEN=... CLOUDFLARE_ACCOUNT_ID=... \\
        python3 scripts/d1_export.py --out d1_export.jsonl.gz [--summary FILE]

The committed seeds lag D1 (every weekly run writes straight to it), so a
regrade has to read the live rows. One line per restaurant:

    {"id", "name", "city", "state", "metro", "source", "inspection_date",
     "original_score", "risk_score", "weighted_score", "vetted_grade",
     "infractions", "summaries", "inspection_count", "updated_at",
     "latest": {"id", "risk_score", "original_score", "violations"} | null}

`latest` is the inspection row the restaurant row was built from (same
restaurant, same date). Stored violation text is what write_d1_sql kept: at
most 20 lines per inspection, each cut at 400 characters.

With --sources "A|B" only the restaurants of those source labels are
exported, each with EVERY stored inspection, newest first, in place of
`latest`:

    "inspections": [{"id", "inspection_date", "risk_score", "original_score",
                     "inspection_type", "results", "violations", "source_id"}]

A regrade that moves scores needs the history: the weighted score is built
from a restaurant's last three inspections.

With --grades every restaurant is exported with what its grade is built
from and nothing more: its row's grade columns, every stored visit as
[date, risk_score, inspection_type] (newest first) and the violations of the
rows dated on its latest inspection day:

    {"id", "name", "city", "state", "metro", "source", "inspection_date",
     "risk_score", "weighted_score", "vetted_grade", "summaries",
     "inspection_count", "updated_at", "kind",
     "visits": [[date, risk_score, inspection_type], ...],
     "latest": [{"risk_score", "inspection_type", "violations"}, ...]}

That is what scripts/d1_reweight.py reads to re-weight every stored grade
from the whole history (the weekly SQL re-weights only the places a run
touches). Pages are paused between so the live site's reads are not queued
behind the export.

With --grades --until DAY, `latest` holds the reports of each restaurant's
newest inspection day on or before DAY instead ("until" in the header). That
is how a closed period, such as a calendar year, is counted again after newer
visits have arrived. The row's own columns and `visits` are as they stand.

With --places every restaurant is exported with where it is and the days it
was inspected, and no finding text (the lightest read of the four: the days
come from the inspections index alone):

    {"id", "name", "address", "city", "state", "zip", "lat", "lng", "metro",
     "source", "source_url", "inspection_date", "original_score",
     "risk_score", "weighted_score", "vetted_grade", "inspection_count",
     "kind", "days": ["2026-12-18", ...]}

That is what scripts/duplicate_places.py and scripts/merge_places.py read to
find one place stored under several records.
"""
import argparse
import gzip
import json
import os
import re
import sys
import time
import urllib.error
import urllib.request
from collections import Counter

HERE = os.path.dirname(os.path.abspath(__file__))
REPO = os.path.dirname(HERE)
API = 'https://api.cloudflare.com/client/v4/accounts/{account}/d1/database/{database}/query'

# Restaurants are paged by primary key in a subquery so a page boundary never
# splits one restaurant's inspection rows; inspections join on the index
# (restaurant_id, inspection_date).
PAGE_SQL = """
SELECT r.id, r.name, r.city, r.state, r.metro, r.source, r.inspection_date,
       r.original_score, r.risk_score, r.weighted_score, r.vetted_grade,
       r.infractions, r.summaries, r.inspection_count, r.updated_at,
       i.id AS insp_id, i.risk_score AS insp_risk_score,
       i.original_score AS insp_original_score, i.violations AS insp_violations
FROM (SELECT * FROM restaurants WHERE id > ?1 ORDER BY id LIMIT ?2) AS r
LEFT JOIN inspections AS i
  ON i.id = COALESCE(
    (SELECT visit.id FROM inspections visit
       WHERE visit.restaurant_id = r.id AND visit.inspection_date = r.inspection_date
         AND visit.source_url = r.source_url AND visit.risk_score IS r.risk_score
       ORDER BY visit.id LIMIT 1),
    (SELECT visit.id FROM inspections visit
       WHERE visit.restaurant_id = r.id AND visit.inspection_date = r.inspection_date
         AND visit.risk_score IS r.risk_score AND visit.original_score IS r.original_score
       ORDER BY visit.id LIMIT 1),
    (SELECT visit.id FROM inspections visit
       WHERE visit.restaurant_id = r.id AND visit.inspection_date = r.inspection_date
       ORDER BY visit.risk_score ASC, visit.id LIMIT 1)
  )
ORDER BY r.id
"""

# --sources: the same paging, limited to the given source labels, joined to
# every inspection of each restaurant. The labels are bound parameters.
HISTORY_SQL = """
SELECT r.id, r.name, r.city, r.state, r.metro, r.source, r.inspection_date,
       r.original_score, r.risk_score, r.weighted_score, r.vetted_grade,
       r.infractions, r.summaries, r.inspection_count, r.updated_at,
       i.id AS insp_id, i.inspection_date AS insp_date, i.risk_score AS insp_risk_score,
       i.original_score AS insp_original_score, i.inspection_type AS insp_type,
       i.results AS insp_results, i.violations AS insp_violations,
       i.source_id AS insp_source_id
FROM (SELECT * FROM restaurants WHERE id > ?1 AND source IN ({marks}) ORDER BY id LIMIT ?2) AS r
LEFT JOIN inspections AS i ON i.restaurant_id = r.id
ORDER BY r.id, i.inspection_date DESC, i.id
"""

# --grades: every restaurant, every visit, violations only on the latest day.
GRADES_SQL = """
SELECT r.id, r.name, r.city, r.state, r.metro, r.source, r.inspection_date,
       r.risk_score, r.weighted_score, r.vetted_grade, r.summaries,
       r.inspection_count, r.updated_at,
       i.inspection_date AS insp_date, i.risk_score AS insp_risk_score,
       i.inspection_type AS insp_type,
       CASE WHEN i.inspection_date = r.inspection_date THEN i.violations END AS insp_violations,
       r.kind, r.inspection_date AS shown_day
FROM (SELECT id, name, city, state, metro, source, inspection_date, risk_score,
             weighted_score, vetted_grade, summaries, inspection_count, updated_at, kind
        FROM restaurants WHERE id > ?1 ORDER BY id LIMIT ?2) AS r
LEFT JOIN inspections AS i ON i.restaurant_id = r.id
ORDER BY r.id, i.inspection_date DESC
"""

# --grades --until: the same, with the violations of the newest day on or
# before ?3. The day is looked up once a restaurant, in
# idx_inspections_restaurant (restaurant_id, inspection_date).
GRADES_UNTIL_SQL = (GRADES_SQL
                    .replace('i.inspection_date = r.inspection_date THEN', 'i.inspection_date = r.shown_day THEN')
                    .replace('r.inspection_date AS shown_day', 'r.shown_day')
                    .replace('updated_at, kind\n', 'updated_at, kind,\n'
                             '             (SELECT MAX(day.inspection_date) FROM inspections AS day\n'
                             '               WHERE day.restaurant_id = restaurants.id\n'
                             '                 AND day.inspection_date <= ?3) AS shown_day\n'))

# --places: every restaurant, its place and its inspection days. The days are
# read from idx_inspections_restaurant alone (restaurant_id, inspection_date).
PLACES_SQL = """
SELECT r.id, r.name, r.address, r.city, r.state, r.zip, r.lat, r.lng, r.metro,
       r.source, r.source_url, r.inspection_date, r.original_score,
       r.risk_score, r.weighted_score, r.vetted_grade, r.inspection_count, r.kind,
       (SELECT group_concat(i.inspection_date) FROM inspections AS i
         WHERE i.restaurant_id = r.id) AS days
FROM restaurants AS r WHERE r.id > ?1 ORDER BY r.id LIMIT ?2
"""

GRADE_COLS = ('id', 'name', 'city', 'state', 'metro', 'source', 'inspection_date',
              'risk_score', 'weighted_score', 'vetted_grade', 'summaries',
              'inspection_count', 'updated_at', 'kind')

REST_COLS = ('id', 'name', 'city', 'state', 'metro', 'source', 'inspection_date',
             'original_score', 'risk_score', 'weighted_score', 'vetted_grade',
             'infractions', 'summaries', 'inspection_count', 'updated_at')


def database_id(path=os.path.join(REPO, 'wrangler.toml')):
    with open(path, encoding='utf-8') as f:
        m = re.search(r'database_id\s*=\s*"([0-9a-f-]{36})"', f.read())
    if not m:
        raise SystemExit('no database_id in wrangler.toml')
    return m.group(1)


def query(url, token, sql, params, tries=6):
    body = json.dumps({'sql': sql, 'params': params}).encode('utf-8')
    for attempt in range(tries):
        req = urllib.request.Request(url, data=body, method='POST', headers={
            'Authorization': f'Bearer {token}', 'Content-Type': 'application/json'})
        try:
            with urllib.request.urlopen(req, timeout=120) as resp:
                payload = json.loads(resp.read().decode('utf-8'))
            if not payload.get('success'):
                raise RuntimeError(f"D1 query failed: {payload.get('errors')}")
            return payload['result'][0]['results']
        except urllib.error.HTTPError as e:
            # never echo the request (it carries nothing secret, but the
            # Authorization header must not reach a log either)
            if e.code in (429, 500, 502, 503, 504) and attempt < tries - 1:
                time.sleep(min(60, 2 ** attempt * 2))
                continue
            raise RuntimeError(f'D1 query HTTP {e.code}: {e.read()[:300]!r}') from None
        except (urllib.error.URLError, TimeoutError) as e:
            if attempt < tries - 1:
                time.sleep(min(60, 2 ** attempt * 2))
                continue
            raise RuntimeError(f'D1 query failed: {type(e).__name__}') from None


def export(out, page_size=1000, summary=None):
    token = os.environ.get('CLOUDFLARE_API_TOKEN', '')
    account = os.environ.get('CLOUDFLARE_ACCOUNT_ID', '')
    if not token or not account:
        raise SystemExit('CLOUDFLARE_API_TOKEN and CLOUDFLARE_ACCOUNT_ID are required')
    url = API.format(account=account, database=database_id())
    started = time.strftime('%Y-%m-%dT%H:%M:%SZ', time.gmtime())
    stats = Counter()
    by_source = Counter()
    last = ''
    t0 = time.time()
    with gzip.open(out, 'wt', encoding='utf-8') as f:
        f.write(json.dumps({'exported_at': started, 'page_size': page_size}) + '\n')
        while True:
            rows = query(url, token, PAGE_SQL, [last, page_size])
            if not rows:
                break
            grouped = {}
            for row in rows:
                rec = grouped.get(row['id'])
                if rec is None:
                    rec = grouped[row['id']] = {k: row.get(k) for k in REST_COLS}
                    rec['latest'] = None
                    rec['_extra'] = 0
                if row.get('insp_id'):
                    if rec['latest'] is None:
                        rec['latest'] = {'id': row['insp_id'], 'risk_score': row.get('insp_risk_score'),
                                         'original_score': row.get('insp_original_score'),
                                         'violations': row.get('insp_violations')}
                    else:
                        rec['_extra'] += 1
            for rid in sorted(grouped):
                rec = grouped[rid]
                stats['restaurants'] += 1
                by_source[rec.get('source') or '?'] += 1
                if rec['latest'] is None:
                    stats['no_latest_inspection'] += 1
                else:
                    try:
                        vio = json.loads(rec['latest']['violations'] or '[]')
                    except ValueError:
                        vio = []
                        stats['unreadable_violations'] += 1
                    if len(vio) >= 20:
                        stats['latest_with_20_lines'] += 1
                    if any(isinstance(v, list) and len(v) >= 3 and len(str(v[2])) >= 400 for v in vio):
                        stats['latest_with_a_400_char_line'] += 1
                if rec.pop('_extra'):
                    stats['restaurants_with_extra_same_day_rows'] += 1
                f.write(json.dumps(rec, ensure_ascii=False, separators=(',', ':')) + '\n')
            last = max(grouped)
            if stats['restaurants'] % 20000 < page_size:
                print(f"  {stats['restaurants']} restaurants ({time.time() - t0:.0f}s)", flush=True)
            if len(grouped) < page_size:
                break
    lines = [f"Exported {stats['restaurants']} restaurants at {started} in {time.time() - t0:.0f}s",
             '', '| check | count |', '|---|---|']
    lines += [f'| {k} | {v} |' for k, v in sorted(stats.items())]
    lines += ['', '| source | restaurants |', '|---|---|']
    lines += [f'| {s} | {n} |' for s, n in by_source.most_common()]
    print('\n'.join(lines))
    if summary:
        with open(summary, 'a', encoding='utf-8') as f:
            f.write('\n'.join(lines) + '\n')
    return stats


def export_history(out, sources, page_size=500, summary=None):
    """Every stored inspection of the restaurants of the given source labels."""
    token = os.environ.get('CLOUDFLARE_API_TOKEN', '')
    account = os.environ.get('CLOUDFLARE_ACCOUNT_ID', '')
    if not token or not account:
        raise SystemExit('CLOUDFLARE_API_TOKEN and CLOUDFLARE_ACCOUNT_ID are required')
    if not sources or len(sources) > 50:
        raise SystemExit('--sources needs 1 to 50 source labels')
    url = API.format(account=account, database=database_id())
    sql = HISTORY_SQL.format(marks=', '.join(f'?{n}' for n in range(3, 3 + len(sources))))
    started = time.strftime('%Y-%m-%dT%H:%M:%SZ', time.gmtime())
    stats = Counter()
    by_source = Counter()
    last = ''
    t0 = time.time()
    with gzip.open(out, 'wt', encoding='utf-8') as f:
        f.write(json.dumps({'exported_at': started, 'page_size': page_size, 'sources': sources,
                            'history': True}) + '\n')
        while True:
            rows = query(url, token, sql, [last, page_size] + list(sources))
            if not rows:
                break
            grouped = {}
            for row in rows:
                rec = grouped.get(row['id'])
                if rec is None:
                    rec = grouped[row['id']] = {k: row.get(k) for k in REST_COLS}
                    rec['inspections'] = []
                if row.get('insp_id'):
                    rec['inspections'].append({
                        'id': row['insp_id'], 'inspection_date': row.get('insp_date'),
                        'risk_score': row.get('insp_risk_score'),
                        'original_score': row.get('insp_original_score'),
                        'inspection_type': row.get('insp_type'), 'results': row.get('insp_results'),
                        'violations': row.get('insp_violations'), 'source_id': row.get('insp_source_id')})
            for rid in sorted(grouped):
                rec = grouped[rid]
                stats['restaurants'] += 1
                stats['inspections'] += len(rec['inspections'])
                by_source[rec.get('source') or '?'] += 1
                if not rec['inspections']:
                    stats['no_inspection_rows'] += 1
                f.write(json.dumps(rec, ensure_ascii=False, separators=(',', ':')) + '\n')
            last = max(grouped)
            if len(grouped) < page_size:
                break
    lines = [f"Exported {stats['restaurants']} restaurants and {stats['inspections']} inspections of "
             f"{len(sources)} sources at {started} in {time.time() - t0:.0f}s",
             '', '| check | count |', '|---|---|']
    lines += [f'| {k} | {v} |' for k, v in sorted(stats.items())]
    lines += ['', '| source | restaurants |', '|---|---|']
    lines += [f'| {s} | {n} |' for s, n in by_source.most_common()]
    print('\n'.join(lines))
    if summary:
        with open(summary, 'a', encoding='utf-8') as f:
            f.write('\n'.join(lines) + '\n')
    return stats


def group_grade_rows(rows):
    """{restaurant id: record} from one page of GRADES_SQL rows."""
    grouped = {}
    for row in rows:
        rec = grouped.get(row['id'])
        if rec is None:
            rec = grouped[row['id']] = {k: row.get(k) for k in GRADE_COLS}
            rec['visits'] = []
            rec['latest'] = []
        if row.get('insp_date') is None:
            continue
        rec['visits'].append([row['insp_date'], row.get('insp_risk_score'), row.get('insp_type')])
        if row['insp_date'] == row['shown_day']:
            rec['latest'].append({'risk_score': row.get('insp_risk_score'),
                                  'inspection_type': row.get('insp_type'),
                                  'violations': row.get('insp_violations')})
    return grouped


def export_grades(out, page_size=1000, summary=None, pause=0.25, until=None):
    """Every restaurant with its stored visits (see the module docstring)."""
    token = os.environ.get('CLOUDFLARE_API_TOKEN', '')
    account = os.environ.get('CLOUDFLARE_ACCOUNT_ID', '')
    if not token or not account:
        raise SystemExit('CLOUDFLARE_API_TOKEN and CLOUDFLARE_ACCOUNT_ID are required')
    url = API.format(account=account, database=database_id())
    started = time.strftime('%Y-%m-%dT%H:%M:%SZ', time.gmtime())
    stats = Counter()
    last = ''
    t0 = time.time()
    with gzip.open(out, 'wt', encoding='utf-8') as f:
        f.write(json.dumps({'exported_at': started, 'page_size': page_size, 'grades': True,
                            **({'until': until} if until else {})}) + '\n')
        while True:
            rows = (query(url, token, GRADES_UNTIL_SQL, [last, page_size, until]) if until
                    else query(url, token, GRADES_SQL, [last, page_size]))
            if not rows:
                break
            grouped = group_grade_rows(rows)
            for rid in sorted(grouped):
                rec = grouped[rid]
                stats['restaurants'] += 1
                stats['inspections'] += len(rec['visits'])
                days = {v[0] for v in rec['visits']}
                if len(days) >= 2:
                    stats['restaurants_with_2+_visit_days'] += 1
                if not rec['latest']:
                    stats['no_row_on_latest_day'] += 1
                f.write(json.dumps(rec, ensure_ascii=False, separators=(',', ':')) + '\n')
            last = max(grouped)
            if stats['restaurants'] % 50000 < page_size:
                print(f"  {stats['restaurants']} restaurants ({time.time() - t0:.0f}s)", flush=True)
            if len(grouped) < page_size:
                break
            time.sleep(pause)
    lines = [f"Exported {stats['restaurants']} restaurants and {stats['inspections']} inspections "
             f"(grades) at {started} in {time.time() - t0:.0f}s",
             '', '| check | count |', '|---|---|']
    lines += [f'| {k} | {v} |' for k, v in sorted(stats.items())]
    print('\n'.join(lines))
    if summary:
        with open(summary, 'a', encoding='utf-8') as f:
            f.write('\n'.join(lines) + '\n')
    return stats


def export_places(out, page_size=2000, summary=None, pause=0.25):
    """Every restaurant's place and inspection days (see the module docstring)."""
    token = os.environ.get('CLOUDFLARE_API_TOKEN', '')
    account = os.environ.get('CLOUDFLARE_ACCOUNT_ID', '')
    if not token or not account:
        raise SystemExit('CLOUDFLARE_API_TOKEN and CLOUDFLARE_ACCOUNT_ID are required')
    url = API.format(account=account, database=database_id())
    started = time.strftime('%Y-%m-%dT%H:%M:%SZ', time.gmtime())
    stats = Counter()
    last = ''
    t0 = time.time()
    with gzip.open(out, 'wt', encoding='utf-8') as f:
        f.write(json.dumps({'exported_at': started, 'page_size': page_size, 'places': True}) + '\n')
        while True:
            rows = query(url, token, PLACES_SQL, [last, page_size])
            for row in rows:
                rec = dict(row)
                rec['days'] = sorted(set((rec.get('days') or '').split(',')) - {''}, reverse=True)
                stats['restaurants'] += 1
                stats['no_address'] += not (rec.get('address') or '').strip()
                stats['no_inspection_stored'] += not rec['days']
                f.write(json.dumps(rec, ensure_ascii=False, separators=(',', ':')) + '\n')
            if len(rows) < page_size:
                break
            last = rows[-1]['id']
            if stats['restaurants'] % 100000 < page_size:
                print(f"  {stats['restaurants']} restaurants ({time.time() - t0:.0f}s)", flush=True)
            time.sleep(pause)
    lines = [f"Exported {stats['restaurants']} restaurants (places) at {started} "
             f"in {time.time() - t0:.0f}s",
             '', '| check | count |', '|---|---|']
    lines += [f'| {k} | {v} |' for k, v in sorted(stats.items())]
    print('\n'.join(lines))
    if summary:
        with open(summary, 'a', encoding='utf-8') as f:
            f.write('\n'.join(lines) + '\n')
    return stats


def main(argv=None):
    ap = argparse.ArgumentParser(description=__doc__.split('\n\n')[0])
    ap.add_argument('--out', default='d1_export.jsonl.gz')
    ap.add_argument('--page-size', type=int, default=None)
    ap.add_argument('--summary', default=None, help='append a markdown summary here (e.g. $GITHUB_STEP_SUMMARY)')
    ap.add_argument('--sources', default='',
                    help='source labels separated by "|": export only their restaurants, each with '
                         'every stored inspection (see the module docstring)')
    ap.add_argument('--grades', action='store_true',
                    help='every restaurant with its stored visits and latest-day violations, '
                         'for scripts/d1_reweight.py (see the module docstring)')
    ap.add_argument('--until', default='',
                    help='with --grades: YYYY-MM-DD, the violations of the newest day on or before it')
    ap.add_argument('--places', action='store_true',
                    help='every restaurant with its address and inspection days, for '
                         'scripts/duplicate_places.py (see the module docstring)')
    args = ap.parse_args(argv)
    sources = [s.strip() for s in args.sources.split('|') if s.strip()]
    if args.until and not (args.grades and re.fullmatch(r'\d{4}-\d\d-\d\d', args.until)):
        raise SystemExit('--until goes with --grades and is a YYYY-MM-DD day')
    if args.places:
        if sources or args.grades:
            raise SystemExit('--places exports every restaurant; leave --sources and --grades out')
        export_places(args.out, args.page_size or 2000, args.summary)
    elif args.grades:
        if sources:
            raise SystemExit('--grades exports every restaurant; leave --sources out')
        export_grades(args.out, args.page_size or 1000, args.summary, **({'until': args.until} if args.until else {}))
    elif sources:
        export_history(args.out, sources, args.page_size or 500, args.summary)
    else:
        export(args.out, args.page_size or 1000, args.summary)


if __name__ == '__main__':
    sys.exit(main())
