#!/usr/bin/env python3
"""
non_kitchen_cleanup.py: remove the tattoo studios, hotels, campgrounds and
pools that were stored as restaurants. Stdlib only.

    python3 scripts/non_kitchen_cleanup.py --export d1_export.jsonl.gz \\
        [--report report.csv] [--seed data/d1_seed_<date>_non_kitchens.sql.gz] \\
        [--data-js public/data.js --write-data-js]

--export is a grades export (export-d1.yml with `grades`) or a history
export of the sources concerned (`sources`): each lists a place's stored
visits with their types.

Until 2026-12-27 the MyHealthDepartment reader shipped a tenant's body-art,
tattoo, campground, hotel and pool inspections as kitchen visits when the
permit's name gave no sign (Utah County's 'Body Art Inspection (2025 Code)',
Memphis' 'Organized Campgrounds Inspection', 'Hotels Motels Inspection');
`_mhd_is_food_record` leaves them out since. Florida DBPR's old 'Routine -
Lodging' rows are from before its reader kept the food class alone.

A visit is not a kitchen's when its type names one of those programs and no
food word (`_MHD_NON_FOOD_TYPE_RE`, `_MHD_FOOD_RE`, the reader's own rule).
A place whose every visit is such goes, with its inspections, follow-ups and
recent-lows rows; a place that also holds kitchen visits loses only the
others and is re-weighted from what D1 holds (`_d1_reweight_sql`). Every
DELETE is guarded in SQL on the stored rows themselves (a place goes only
while no stored visit of it is a kitchen's), so a load twice changes nothing
more. The city, state and map-cell rebuilds are left to the next scheduled
refresh. The same records leave data.js.
"""
import argparse
import csv
import gzip
import io
import json
import os
import sys
from datetime import datetime, timezone

HERE = os.path.dirname(os.path.abspath(__file__))
REPO = os.path.dirname(HERE)
sys.path.insert(0, REPO)

import dinescores_pipeline as dp   # noqa: E402

IDS_PER_STATEMENT = 200
# The SQL twin of the rule: the words the two patterns hold, lower-cased.
NON_FOOD_WORDS = ('body art', 'bodyart', 'tattoo', 'piercing', 'campground', 'hotel', 'motel', 'lodging')
FOOD_WORDS = ('food', 'restaurant', 'retail', 'grocer', 'meat', 'bakery', 'deli', 'market', 'caf')


def non_kitchen(itype):
    t = str(itype or '')
    return bool(dp._MHD_NON_FOOD_TYPE_RE.search(t)) and not dp._MHD_FOOD_RE.search(t)


def _type_sql(col='inspection_type'):
    """SQL true when a stored visit's type is not a kitchen's."""
    t = f"lower(COALESCE({col},''))"
    non = ' OR '.join(f"{t} LIKE '%{w}%'" for w in NON_FOOD_WORDS)
    food = ' OR '.join(f"{t} LIKE '%{w}%'" for w in FOOD_WORDS)
    return f"(({non}) AND NOT ({food}))"


def plan(rows):
    """{'places': [row...], 'visits': [(row, [(day, type)...])...],
    'skipped': [row...]}: a kitchen whose newest visit is not a kitchen's is
    skipped (its restaurant row was built from that visit; the re-weight
    keeps the row's own newest score), for a person to look at."""
    places, partial, skipped = [], [], []
    for row in rows:
        visits = row.get('visits') or []
        odd = [(v[0], v[2]) for v in visits if len(v) > 2 and non_kitchen(v[2])]
        if not odd:
            continue
        if len(odd) == len(visits):
            places.append(row)
        elif non_kitchen(visits[0][2] if len(visits[0]) > 2 else ''):
            skipped.append(row)
        else:
            partial.append((row, odd))
    return {'places': places, 'visits': partial, 'skipped': skipped}


def read_export(path):
    """Records with `visits` [[day, score, type]...], newest first, from a
    grades export or a history export (export-d1.yml `sources`)."""
    with gzip.open(path, 'rt', encoding='utf-8') as f:
        head = json.loads(f.readline())
        if not (head.get('grades') or head.get('history')):
            raise SystemExit(f"{path} is neither a grades nor a history export")
        for line in f:
            if not line.strip():
                continue
            rec = json.loads(line)
            if head.get('history'):
                rec['visits'] = [[i.get('inspection_date'), i.get('risk_score'), i.get('inspection_type')]
                                 for i in sorted(rec.get('inspections') or [],
                                                 key=lambda i: str(i.get('inspection_date') or ''),
                                                 reverse=True)]
            yield rec


def _chunks(items, n=IDS_PER_STATEMENT):
    for i in range(0, len(items), n):
        yield items[i:i + n]


def seed_statements(p, now_iso):
    q = dp._sql_quote
    odd = _type_sql()
    ids = sorted({r['id'] for r in p['places']})
    parts = ["-- 2026-12-27: tattoo, body-art, campground, hotel and pool inspections\n"
             "-- stored as kitchen visits (the reader leaves them out since:\n"
             "-- _mhd_is_food_record). A place goes only while none of its stored\n"
             "-- visits is a kitchen's; a place with kitchen visits loses the others\n"
             "-- and is re-weighted.\n"]
    for chunk in _chunks(ids):
        lst = ','.join(q(i) for i in chunk)
        parts.append(f"DELETE FROM restaurants WHERE id IN ({lst}) AND NOT EXISTS ("
                     f"SELECT 1 FROM inspections i WHERE i.restaurant_id = restaurants.id "
                     f"AND NOT {_type_sql('i.inspection_type')});\n")
    for table in ('inspections', 'inspection_followups', 'recent_lows'):
        for chunk in _chunks(ids):
            lst = ','.join(q(i) for i in chunk)
            parts.append(f"DELETE FROM {table} WHERE restaurant_id IN ({lst}) "
                         f"AND NOT EXISTS (SELECT 1 FROM restaurants WHERE restaurants.id = {table}.restaurant_id);\n")
    mixed = sorted({row['id'] for row, _ in p['visits']})
    for chunk in _chunks(mixed):
        lst = ','.join(q(i) for i in chunk)
        # a place keeps at least one kitchen visit, or the row is left alone
        parts.append(f"DELETE FROM inspections WHERE restaurant_id IN ({lst}) AND {odd} "
                     f"AND EXISTS (SELECT 1 FROM inspections k WHERE k.restaurant_id = inspections.restaurant_id "
                     f"AND NOT {_type_sql('k.inspection_type')});\n")
    if mixed:
        parts += dp._d1_reweight_sql(mixed, {}, now_iso, file_wrote_rows=False)
    for stmt in parts:
        if len(stmt.encode('utf-8')) >= 100_000:
            raise RuntimeError('statement over the D1 100KB limit')
    return parts


def clean_data_js(content, p):
    """(new content, records removed, records changed)."""
    head, body = content.split('window.DATA = ', 1)
    recs = json.loads(body.rstrip().rstrip(';'))
    gone = {r['id'] for r in p['places']}
    odd_days = {row['id']: {d for d, _ in odd} for row, odd in p['visits']}
    kept, changed = [], 0
    for rec in recs:
        rid = rec.get('i')
        if rid in gone:
            continue
        if rid in odd_days and isinstance(rec.get('h'), list):
            # history entries are [date, score, ...]; the odd day's entry goes
            # only when the record keeps another (its grade is left as is: the
            # dropped visits blend at 100 like the kitchen's own, see report)
            h = [e for e in rec['h'] if not (isinstance(e, list) and e and e[0] in odd_days[rid])]
            if h and len(h) != len(rec['h']):
                rec['h'] = h
                changed += 1
        kept.append(rec)
    out = head + 'window.DATA = ' + json.dumps(kept, separators=(',', ':'), default=str) + ';\n'
    return out, len(recs) - len(kept), changed


def main(argv=None):
    ap = argparse.ArgumentParser(description=__doc__.split('\n\n')[0])
    ap.add_argument('--export', required=True)
    ap.add_argument('--report', default='')
    ap.add_argument('--seed', default='')
    ap.add_argument('--data-js', default='')
    ap.add_argument('--write-data-js', action='store_true')
    args = ap.parse_args(argv)
    p = plan(read_export(args.export))
    by_source = {}
    for row in p['places']:
        by_source[row.get('source')] = by_source.get(row.get('source'), 0) + 1
    print(f"{len(p['places'])} places hold only non-kitchen visits; "
          f"{len(p['visits'])} kitchens also hold some; "
          f"{len(p['skipped'])} skipped (newest visit not a kitchen's)")
    for row in p['skipped']:
        print(f"  skipped {row['id']} {row.get('source')}")
    for src, n in sorted(by_source.items(), key=lambda x: -x[1]):
        print(f"  {n:5d}  {src}")
    if args.report:
        with open(args.report, 'w', newline='', encoding='utf-8') as f:
            w = csv.writer(f)
            w.writerow(['action', 'id', 'name', 'city', 'state', 'source', 'grade', 'visits'])
            for row in p['places']:
                w.writerow(['delete place', row['id'], row.get('name'), row.get('city'), row.get('state'),
                            row.get('source'), row.get('vetted_grade'),
                            '; '.join(f"{v[0]} {v[2]}" for v in row.get('visits') or [])])
            for row, odd in p['visits']:
                w.writerow(['delete visits', row['id'], row.get('name'), row.get('city'), row.get('state'),
                            row.get('source'), row.get('vetted_grade'), '; '.join(f"{d} {t}" for d, t in odd)])
    if args.seed:
        now_iso = datetime.now(timezone.utc).isoformat()
        sql = ''.join(seed_statements(p, now_iso))
        buf = io.BytesIO()
        with gzip.GzipFile(fileobj=buf, mode='wb', mtime=0) as g:
            g.write(sql.encode('utf-8'))
        with open(args.seed, 'wb') as f:
            f.write(buf.getvalue())
        print(f"wrote {args.seed}")
    if args.data_js:
        with open(args.data_js, encoding='utf-8') as f:
            content = f.read()
        new, removed, changed = clean_data_js(content, p)
        print(f"data.js: {removed} records removed, {changed} histories trimmed")
        if args.write_data_js:
            with open(args.data_js, 'w', encoding='utf-8') as f:
                f.write(new)
    return 0


if __name__ == '__main__':
    sys.exit(main())
