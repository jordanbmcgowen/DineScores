#!/usr/bin/env python3
"""
dfw_event_booths.py: remove the temporary-event booths that the Plano portal
tenant shipped as restaurants. Stdlib only.

    python3 scripts/dfw_event_booths.py --export d1_export.jsonl.gz \\
        [--seed data/d1_seed_<date>_plano_event_booths.sql.gz] \\
        [--data-js public/data.js --write-data-js]

--export is the per-source history export (export-d1.yml with `sources`
including 'Plano Health Dept').

Plano files each event vendor's booth inspection as permitType 'Temporary
Event', purpose 'Temporary Event', a name ending '(Temp)' and the vendor's
home address; until 2026-12-25 those shipped as restaurants in Houston,
Austin, Fort Worth, Little Elm and outside Texas (DFW_EVENT_EXCLUDE leaves
them out since). The stored row keeps the name, and every '(Temp)' name the
portal search found from 2024 on was a 'Temporary Event' permit or purpose,
so a place is a booth when its stored name carries '(Temp'.

What is removed: the place and its inspections, follow-ups and recent-lows
rows. Every DELETE is guarded in SQL (the restaurant by source and name, the
rest by the restaurant being gone), so a load twice changes nothing more.
The seed leaves the city, state and map-cell rebuilds to the next scheduled
refresh (a rebuild holds D1 for about 13 s; the daily Orange County poll
and every scheduled refresh run them). The same records leave data.js.
"""
import argparse
import gzip
import io
import json
import os
import re
import sys

HERE = os.path.dirname(os.path.abspath(__file__))
REPO = os.path.dirname(HERE)
sys.path.insert(0, REPO)

import dinescores_pipeline as dp   # noqa: E402

SOURCE = 'Plano Health Dept'
BOOTH_NAME_RE = re.compile(r'\(\s*temp\b', re.I)
IDS_PER_STATEMENT = 200


def booths(rows):
    """The exported restaurants that are event booths."""
    return [r for r in rows if r.get('source') == SOURCE and BOOTH_NAME_RE.search(r.get('name') or '')]


def read_export(path):
    with gzip.open(path, 'rt', encoding='utf-8') as f:
        head = json.loads(f.readline())
        if not head.get('history') or SOURCE not in (head.get('sources') or []):
            raise SystemExit(f"{path} is not a history export of '{SOURCE}'")
        return [json.loads(line) for line in f if line.strip()]


def _chunks(items, n=IDS_PER_STATEMENT):
    for i in range(0, len(items), n):
        yield items[i:i + n]


def seed_sql(places):
    q = dp._sql_quote
    ids = sorted({r['id'] for r in places})
    parts = ["-- 2026-12-25: Plano's temporary-event booths (names ending '(Temp)', permit\n"
             "-- type and purpose 'Temporary Event') shipped as restaurants under each\n"
             "-- vendor's home address. The reader leaves them out since\n"
             "-- (DFW_EVENT_EXCLUDE). A place is deleted only while its stored source is\n"
             "-- Plano's and its stored name still carries '(Temp'.\n"]
    for chunk in _chunks(ids):
        lst = ','.join(q(i) for i in chunk)
        parts.append(f"DELETE FROM restaurants WHERE id IN ({lst}) AND source = {q(SOURCE)} "
                     f"AND name LIKE '%(temp%';\n")
    for table in ('inspections', 'inspection_followups', 'recent_lows'):
        for chunk in _chunks(ids):
            lst = ','.join(q(i) for i in chunk)
            parts.append(f"DELETE FROM {table} WHERE restaurant_id IN ({lst}) "
                         f"AND NOT EXISTS (SELECT 1 FROM restaurants WHERE restaurants.id = {table}.restaurant_id);\n")
    for stmt in parts:
        if len(stmt.encode('utf-8')) >= 100_000:
            raise RuntimeError('statement over the D1 100KB limit')
    return ''.join(parts)


def clean_data_js(content, places):
    """(new content, records removed)."""
    head, body = content.split('window.DATA = ', 1)
    recs = json.loads(body.rstrip().rstrip(';'))
    gone = {r['id'] for r in places}
    kept = [rec for rec in recs if not (rec.get('i') in gone and BOOTH_NAME_RE.search(rec.get('n') or ''))]
    out = head + 'window.DATA = ' + json.dumps(kept, separators=(',', ':'), default=str) + ';\n'
    return out, len(recs) - len(kept)


def main(argv=None):
    ap = argparse.ArgumentParser(description=__doc__.split('\n\n')[0])
    ap.add_argument('--export', required=True)
    ap.add_argument('--seed', default='')
    ap.add_argument('--data-js', default='')
    ap.add_argument('--write-data-js', action='store_true')
    args = ap.parse_args(argv)
    places = booths(read_export(args.export))
    visits = sum(len(r.get('inspections') or []) for r in places)
    print(f"{len(places)} event booths stored as restaurants, {visits} visits")
    if args.seed:
        sql = seed_sql(places)
        buf = io.BytesIO()
        with gzip.GzipFile(fileobj=buf, mode='wb', mtime=0) as g:
            g.write(sql.encode('utf-8'))
        with open(args.seed, 'wb') as f:
            f.write(buf.getvalue())
        print(f"wrote {args.seed}")
    if args.data_js:
        with open(args.data_js, encoding='utf-8') as f:
            content = f.read()
        new, removed = clean_data_js(content, places)
        print(f"data.js: {removed} records removed")
        if args.write_data_js:
            with open(args.data_js, 'w', encoding='utf-8') as f:
                f.write(new)
    return 0


if __name__ == '__main__':
    sys.exit(main())
