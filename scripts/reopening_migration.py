#!/usr/bin/env python3
"""Move the stored reopenings onto the 2026-12-10 rule and cap Arlington's
closures (one-off, 2026-12-10).

Owner decision 2026-12-10: an unscored "cleared to reopen" visit counts as one
of the three blended inspections, one letter above the grade before it
(REOPENINGS in the pipeline). Until then the 30 stored clearances were tags
only (`inspection_followups`). And Arlington's 'Closed by COA' and 'Fail'
visits shipped their score as it stood (a closure at 95 read as an A); the
fetcher caps them at 65 now, like every agency's closure or failed visit.

The seed (idempotent, safe to load twice):
  1. caps Arlington's stored closure and fail visits at 65;
  2. adds each stored clearance as a 'Reopening' inspection
     (`_d1_reopening_sql`, the weekly run's own SQL, which scores it from the
     stored, capped history at load time);
  3. regrades the Arlington places holding a capped visit or an older
     reopening from their stored scores (Arlington publishes no text, so the
     scores are the whole grade);
  4. gives each place whose newest visit is now a reopening its letter, and
     recounts the places.
The data.js patch does the same to the embedded records.

The two lists below are what D1 held on 2026-12-10:
  CAPPED_DAYS: SELECT rid:date of every Arlington day holding a 'Closed by
    COA' or 'Fail' visit scored over 65 (43 days, 43 places);
  REOPENINGS: SELECT restaurant_id:inspection_date FROM inspection_followups
    WHERE status = 'cleared_to_reopen' (30 clearances, 30 places).

    python3 scripts/reopening_migration.py \\
        --seed data/d1_seed_2026-12-10_reopenings.sql.gz --data-js public/data.js
"""
import argparse
import gzip
import json
import os
import sys
from collections import Counter
from datetime import datetime, timezone

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), '..'))
import dinescores_pipeline as dp  # noqa: E402

ARLINGTON = "SELECT id FROM restaurants WHERE city = 'Arlington' AND state = 'TX' AND source = 'Arlington Open Data'"
VERDICTS = "('Closed by COA','Fail')"
CAP = dp.VERDICT_FAIL_RISK_CAP

CAPPED_DAYS = """
0e7b32aed9174f89:2025-07-24 116affd6896b82ef:2025-12-29 1ae2cf7ecec0e8ff:2026-02-27 266ff6b3344827ce:2025-12-17
2e31e4c6da56a411:2026-01-06 2ec1d54bb04cba1c:2026-06-08 326cb00f3ca6c921:2025-10-29 35ad9e75664f5ba2:2026-08-06
37595538daf4fa61:2026-04-01 395101e4c27d3b0e:2026-09-09 39f345efbf75c130:2026-11-18 3d04506e8a17099b:2026-04-02
470181843216bac0:2026-02-18 47422e7fb25d24b4:2026-03-30 4ccb1ec12a94ca60:2026-04-22 699603874a20a04d:2026-02-27
73b7a8a3a5b87b34:2026-06-30 7dae3e69dd5d6b35:2026-08-12 82b9c1f9caaa0d7a:2026-09-17 8816793c873b882d:2026-10-08
90aca46779429ba1:2026-11-10 90e6a6f15003e7f7:2026-05-06 a0807771ed348485:2026-06-17 a77fb2e04d0ab30d:2026-10-13
ae1ffb25e0799c30:2026-06-24 b0d4cceb8f5bbb2c:2026-03-04 b44a3bd9cace4854:2025-11-04 b7dd0a00314c5b4a:2026-06-30
b9a3d6a6e8f605e4:2026-09-21 b9aa531167a42334:2025-12-29 c04d6dc0b6c6d572:2026-10-06 c28ce41f04a85ef3:2026-08-12
ce69ecde2b4fe18f:2026-03-04 ced2702b123fe760:2026-02-06 d39a5a92c375e7e7:2026-06-23 d502c1219805ddd5:2026-03-31
d5d05ba100a692d3:2026-10-15 d8f1f7e030360ccd:2026-09-29 e24cbd2f0c9bb586:2026-03-30 eece99f467858e70:2026-06-23
f06b55fd9a702a3b:2026-07-31 f23c758e249d615a:2026-11-19 fc95264611f66a41:2026-04-16
"""

REOPENINGS = """
06d227ef5bc5ffea:2026-11-05 0da201fe86e95dc7:2026-08-18 116affd6896b82ef:2025-12-29 14b5d092c3831980:2026-11-16
266ff6b3344827ce:2025-12-18 2ec1d54bb04cba1c:2026-06-11 32568b911f091d54:2026-09-23 35ad9e75664f5ba2:2026-08-07
37595538daf4fa61:2026-04-02 395101e4c27d3b0e:2026-09-11 39f345efbf75c130:2026-11-20 529133399a985efc:2026-08-24
690d91288d702ae7:2026-09-25 90e6a6f15003e7f7:2026-05-07 9eed904daff10169:2026-04-21 a0807771ed348485:2026-07-06
a77fb2e04d0ab30d:2026-10-13 add8ff1d3afaa903:2026-08-24 b9aa531167a42334:2026-08-03 c28ce41f04a85ef3:2026-08-14
c73831eae8ce3ab9:2026-08-17 c76c749650855622:2026-08-10 d5d05ba100a692d3:2026-10-16 d8f1f7e030360ccd:2026-09-30
e15b25184c51eac2:2026-06-12 e24cbd2f0c9bb586:2026-04-01 e5daa48bed73648d:2026-08-25 eece99f467858e70:2026-06-24
efb0860500d8c575:2026-07-22 f06b55fd9a702a3b:2026-08-05
"""

ORANGE_TX = '14b5d092c3831980'
ORANGE_TX_URL = ('https://inspections.myhealthdepartment.com/orangecotx/inspection/'
                 '?inspectionID=8C182CE3-DA66-47BE-87B9-1EC6CC4D254A')


def pairs(text):
    return [tuple(p.split(':')) for p in text.split()]


def events():
    """[(restaurant id, {inspection_date, source_url, source})]"""
    out = []
    for rid, day in pairs(REOPENINGS):
        if rid == ORANGE_TX:
            out.append((rid, {'inspection_date': day, 'source_url': ORANGE_TX_URL,
                              'source': 'Orange County TX Health Dept'}))
        else:
            out.append((rid, {'inspection_date': day, 'source_url': dp.ARLINGTON_SOURCE_URL,
                              'source': 'Arlington Open Data'}))
    return out


def regrade_sql(ids, now_iso):
    """Arlington places with a capped visit, regraded from their stored
    scores while their newest visit is a scored one (one entry per day, its
    lowest score; F when the newest is under 70)."""
    id_list = ','.join(dp._sql_quote(r) for r in ids)
    entries = dp._d1_entries_sql(f"restaurant_id IN ({id_list})")
    return (
        f"WITH e AS ({entries}), "
        "top AS (SELECT rid, d, s FROM e WHERE rn = 1 AND NOT ro), "
        f"b AS (SELECT rid, {dp._D1_BLEND} AS ws FROM e WHERE rn <= 3 GROUP BY rid) "
        "UPDATE restaurants SET risk_score = t.s, weighted_score = t.ws, vetted_grade = t.vg, "
        f"updated_at = {dp._sql_quote(now_iso)} "
        "FROM (SELECT top.rid, top.d, top.s, b.ws, CASE WHEN top.s < 70 OR b.ws < 70 THEN 'F' "
        "WHEN b.ws < 80 THEN 'C' WHEN b.ws < 90 THEN 'B' ELSE 'A' END AS vg "
        "FROM top JOIN b ON b.rid = top.rid) AS t "
        "WHERE restaurants.id = t.rid AND restaurants.inspection_date = t.d "
        "AND restaurants.source = 'Arlington Open Data' "
        "AND (restaurants.risk_score IS NOT t.s OR restaurants.weighted_score IS NOT t.ws "
        "OR restaurants.vetted_grade IS NOT t.vg);\n")


def seed_sql(now_iso):
    evs = events()
    inserts, updates, reopen_ids = dp._d1_reopening_sql(evs, now_iso)
    regrade_ids = sorted({rid for rid, _ in pairs(CAPPED_DAYS)} | set(reopen_ids))
    parts = [
        "-- 1. Arlington's closures and failed visits score at most 65 (2026-12-10).\n",
        f"UPDATE inspections SET risk_score = {CAP} WHERE restaurant_id IN ({ARLINGTON}) "
        f"AND results IN {VERDICTS} AND risk_score > {CAP};\n",
        "-- 2. Every stored clearance as a 'Reopening' inspection, scored from the capped history.\n",
        *inserts,
        "-- 3. Arlington places with a capped visit or an older reopening, regraded from\n"
        "--    their stored scores while a scored visit is their newest.\n",
        regrade_sql(regrade_ids, now_iso),
        "-- 4. Places whose newest visit is now the reopening take its letter.\n",
        *updates,
    ]
    ids = ','.join(dp._sql_quote(r) for r in sorted(set(reopen_ids)))
    parts.append("UPDATE restaurants SET inspection_count = (SELECT COUNT(*) FROM inspections "
                 f"WHERE inspections.restaurant_id = restaurants.id) WHERE id IN ({ids});\n")
    return ''.join(parts)


def patch_data_js(content):
    """The embedded records: cap each capped day's history entry, then put
    the reopenings in and regrade (the weekly run's own functions)."""
    head, body = content.split('window.DATA = ', 1)
    recs = json.loads(body.rstrip().rstrip(';'))
    caps = {}
    for rid, day in pairs(CAPPED_DAYS):
        caps.setdefault(rid, set()).add(day)
    evs = {}
    for rid, rec in events():
        evs.setdefault(rid, []).append((rec['inspection_date'], rec['source_url'], rec['source']))
    stats = Counter()
    for rec in recs:
        rid = rec.get('i')
        if rid not in caps and rid not in evs:
            continue
        before = (rec.get('d'), rec.get('rs'), rec.get('ws'), rec.get('vg'))
        for entry in rec.get('h') or []:
            if entry and entry[0] in caps.get(rid, ()) and (entry[1] or 0) > CAP:
                entry[1] = CAP
                stats['history entries capped'] += 1
        if rec.get('d') in caps.get(rid, ()) and (rec.get('rs') or 0) > CAP:
            rec['rs'] = CAP
        if rid in caps and rec.get('vg') != 'F' and dp.calculate_vetted_grade(rec.get('rs') or 0) == 'F':
            stats['latest visit now an F'] += 1
        dp._apply_reopenings(rec, evs.get(rid, ()))
        dp._apply_grades(rec)
        after = (rec.get('d'), rec.get('rs'), rec.get('ws'), rec.get('vg'))
        stats['records touched'] += 1
        if after != before:
            stats['records changed'] += 1
            stats[f'grade {before[3]} -> {after[3]}'] += 1
    return head + 'window.DATA = ' + json.dumps(recs, separators=(',', ':'), default=str) + ';\n', stats


def main(argv=None):
    ap = argparse.ArgumentParser(description=__doc__.split('\n\n')[0])
    ap.add_argument('--seed')
    ap.add_argument('--data-js')
    ap.add_argument('--dry-run', action='store_true', help='report the data.js changes, write nothing')
    args = ap.parse_args(argv)
    now_iso = datetime.now(timezone.utc).isoformat()
    if args.seed and not args.dry_run:
        with gzip.open(args.seed, 'wt', encoding='utf-8') as f:
            f.write('-- Reopenings counted as inspections, Arlington closures capped (2026-12-10).\n')
            f.write('-- scripts/reopening_migration.py; idempotent, safe to load twice.\n')
            f.write(seed_sql(now_iso))
        print(f'wrote {args.seed}')
    if args.data_js:
        with open(args.data_js, encoding='utf-8') as f:
            content = f.read()
        new, stats = patch_data_js(content)
        print('data.js: ' + ', '.join(f'{k} {v}' for k, v in sorted(stats.items()))
              + f'; {len(content):,} -> {len(new):,} bytes')
        if len(new.encode('utf-8')) > dp.DATA_JS_MAX_BYTES:
            print('data.js would pass the size cap; not written')
            return 1
        if not args.dry_run:
            with open(args.data_js, 'w', encoding='utf-8') as f:
                f.write(new)


if __name__ == '__main__':
    sys.exit(main())
