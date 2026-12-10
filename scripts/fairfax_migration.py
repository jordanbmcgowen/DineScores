#!/usr/bin/env python3
"""Fairfax County's stored rows, before the first run that reads its reports
(2026-12-10).

Until then `fetch_fairfax` dated each inspection by the UTC day of the
layer's timestamp, which is the next day for a report finished after 7 or
8 pm Eastern, and shipped every row with the county's generic food page as
its link. The reader that replaced it dates by the county's own day and
links each inspection's report. Without this seed the backfill would file a
second copy of every evening inspection a day before the stored one, and a
place whose stored newest visit is that UTC day would keep its made-up score
(D1's upsert never moves a place to an older day). So, from the live layer:

  * an inspection stored on its UTC day moves to its local day (to the day's
    plain id, where the place has no other row there; else it is deleted
    and the backfill writes it again);
  * each place whose stored newest visit is its newest layer inspection gets
    that inspection's local day and report link, so the backfill's re-read
    of the same report replaces the made-up score (D1's same-day rule takes
    a re-read of the same link); where two reports share that day it gets
    the day before, so the backfill's newer day replaces it either way;
  * the embedded data.js records of those places are removed: their history
    carries the UTC days and no link, and the backfill embeds them again.

Every statement is guarded (source, source_id, stored day), so a reload
changes nothing more.

    python3 scripts/fairfax_migration.py --seed data/d1_seed_2026-12-10_fairfax_dates.sql.gz \
        --data-js public/data.js [--write-data-js]
"""
import argparse
import gzip
import json
import os
import sys
from collections import Counter, defaultdict
from datetime import datetime, timedelta, timezone

sys.path.insert(0, os.path.join(os.path.dirname(__file__), '..'))
import dinescores_pipeline as dp  # noqa: E402

SINCE = '2024-12-01'


def _q(v):
    return "'" + str(v).replace("'", "''") + "'"


def layer_rows():
    """[(restaurant id, source_id, local day, UTC day, report link)] for every
    inspection the layer lists, named as fetch_fairfax names them."""
    recs = dp.fetch_fairfax(SINCE, details=False)
    utc = {}
    for f in dp._arcgis_query_all(f'{dp.FAIRFAX_BASE}/1', where="INSPECTIONDATE >= DATE '2024-11-30'",
                                  out_fields='INSPECTIONID,INSPECTIONDATE'):
        a = f.get('attributes', {})
        if a.get('INSPECTIONDATE'):
            utc[f"ffx_{a.get('INSPECTIONID')}"] = datetime.fromtimestamp(
                a['INSPECTIONDATE'] / 1000, timezone.utc).strftime('%Y-%m-%d')
    out = []
    for r in recs:
        if r['source_id'] in utc:
            out.append((dp.make_restaurant_id(r['name'], r['address'], r['city']), r['source_id'],
                        r['inspection_date'], utc[r['source_id']], r['source_url']))
    return out


def seed_sql(rows):
    src = _q(dp.FAIRFAX_SOURCE)
    stmts, stats = [], Counter()
    for rid, sid, local, u, _ in rows:
        if local == u:
            continue
        stats['inspections moved to their local day'] += 1
        new_id = dp.make_inspection_id(rid, local)
        where = f"restaurant_id={_q(rid)} AND inspection_date={_q(u)} AND source_id={_q(sid)}"
        stmts.append(f"UPDATE OR IGNORE inspections SET id={_q(new_id)}, inspection_date={_q(local)} "
                     f"WHERE {where};")
        stmts.append(f"DELETE FROM inspections WHERE {where};")
    by_place = defaultdict(list)
    for row in rows:
        by_place[row[0]].append(row)
    for rid, items in sorted(by_place.items()):
        newest = max(r[2] for r in items)
        top = [r for r in items if r[2] == newest]
        stored = sorted({newest} | {r[3] for r in top})
        if len(top) == 1:
            day, link = newest, top[0][4]
            stats['places set to their newest report'] += 1
        else:
            day = (datetime.strptime(newest, '%Y-%m-%d') - timedelta(days=1)).strftime('%Y-%m-%d')
            link = ''
            stats['places with two reports on their newest day'] += 1
        stmts.append(f"UPDATE restaurants SET inspection_date={_q(day)}, source_url={_q(link)} "
                     f"WHERE id={_q(rid)} AND source={src} "
                     f"AND inspection_date IN ({','.join(_q(d) for d in stored)});")
    ids = sorted(by_place)
    for start in range(0, len(ids), dp.D1_RECOUNT_IDS):
        id_list = ','.join(_q(r) for r in ids[start:start + dp.D1_RECOUNT_IDS])
        stmts.append("UPDATE restaurants SET inspection_count = (SELECT COUNT(*) FROM inspections "
                     "WHERE inspections.restaurant_id = restaurants.id) "
                     f"WHERE id IN ({id_list});")
    return '\n'.join(stmts) + '\n', stats


def patch_data_js(content, rows):
    head, body = content.split('window.DATA = ', 1)
    recs = json.loads(body.rstrip().rstrip(';'))
    places = {r[0] for r in rows}
    out = [r for r in recs if r.get('i') not in places]
    return (head + 'window.DATA = ' + json.dumps(out, separators=(',', ':'), default=str) + ';\n',
            len(recs) - len(out))


def main(argv=None):
    ap = argparse.ArgumentParser(description=__doc__.split('\n\n')[0])
    ap.add_argument('--seed', required=True)
    ap.add_argument('--data-js')
    ap.add_argument('--write-data-js', action='store_true')
    args = ap.parse_args(argv)
    rows = layer_rows()
    sql, stats = seed_sql(rows)
    with gzip.open(args.seed, 'wt', encoding='utf-8') as f:
        f.write(sql)
    print(f'{len(rows)} layer inspections, {len({r[0] for r in rows})} places')
    for k, v in sorted(stats.items()):
        print(f'{k}: {v}')
    if args.data_js:
        with open(args.data_js, encoding='utf-8') as f:
            content = f.read()
        new, removed = patch_data_js(content, rows)
        print(f'data.js: {removed} embedded records removed')
        if args.write_data_js:
            with open(args.data_js, 'w', encoding='utf-8') as f:
                f.write(new)


if __name__ == '__main__':
    main()
