#!/usr/bin/env python3
"""Take Arlington closures that were not about food safety out of the grade
(one-off, 2026-12-10).

Arlington's layer says only 'Closed by COA', never why. The city's spokesperson
gives the reason to the Star-Telegram's weekly Arlington roundups, and one of
the eleven closures they explained in the year to 2026-12-10 was not a hazard:
Cafe Bali was "closed" on 2026-08-24 because nobody was on site for its
scheduled follow-up, which was done the next day. The owner's rule
(2026-12-10): a closure tied to a hazard found on an inspection is an F and the
reopening after it a C; a closure for anything else changes no grade.

The fetcher now leaves such a closure out (`ARLINGTON_NOT_HEALTH_CLOSURES`);
this seed does the same to what is stored: it deletes the unscored closure row
(a scored one keeps its score without the cap), drops the reopening row an F
had earned, and regrades the place from its stored visits. Idempotent; it
regrades only Arlington rows and only the places listed. None of them is in
data.js (checked 2026-12-10), so the seed is the whole change.

    python3 scripts/arlington_not_health_closures.py \\
        --seed data/d1_seed_2026-12-10_z_arlington_not_health_closures.sql.gz

The file name sorts after the day's other seeds: a database rebuilt from every
seed in path order must not have the unscored-closure and reopening seeds put
Cafe Bali's F back after this one.
"""
import argparse
import gzip
import os
import sys
from datetime import datetime, timezone

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), '..'))
import dinescores_pipeline as dp  # noqa: E402

# The city's 'Reopened by COA' after each listed closure: (restaurant id, day).
REOPENINGS = {('529133399a985efc', '2026-08-24')}
SOURCE = 'Arlington Open Data'


def seed_sql(now_iso):
    q = dp._sql_quote
    parts = ["-- 1. Each listed closure: an unscored row goes, a scored one loses the cap.\n"]
    rids = sorted({rid for rid, _ in dp.ARLINGTON_NOT_HEALTH_CLOSURES})
    for rid, day in sorted(dp.ARLINGTON_NOT_HEALTH_CLOSURES):
        where = (f"restaurant_id = {q(rid)} AND inspection_date = {q(day)} "
                 "AND results = 'Closed by COA'")
        parts.append(f"DELETE FROM inspections WHERE {where} AND original_score IS NULL;\n")
        parts.append(f"UPDATE inspections SET risk_score = MAX(0, MIN(100, original_score)) "
                     f"WHERE {where} AND original_score IS NOT NULL;\n")
    events = [(rid, {'inspection_date': day, 'source_url': dp.ARLINGTON_SOURCE_URL,
                     'source_id': f"arlington_{rid}_{day.replace('-', '')}"})
              for rid, day in sorted(REOPENINGS)]
    inserts, _, _ = dp._d1_reopening_sql(events, now_iso)
    parts.append("-- 2. The reopening after it is counted only after an F (now: a tag only).\n")
    parts += inserts
    id_list = ','.join(q(r) for r in rids)
    entries = dp._d1_entries_sql(f"restaurant_id IN ({id_list})")
    parts.append(
        "-- 3. Each place regraded from its stored visits: the newest sets the score,\n"
        "--    the last three blend 60/30/10 (Arlington publishes no lines, so no text rule).\n"
        f"WITH e AS ({entries}), "
        "top AS (SELECT rid, d, s, ro FROM e WHERE rn = 1), "
        f"b AS (SELECT rid, {dp._D1_BLEND} AS ws FROM e WHERE rn <= 3 GROUP BY rid), "
        "t AS (SELECT top.rid, top.d, top.s, CASE WHEN top.ro THEN MIN(MAX(b.ws, 70), 79) ELSE b.ws END AS ws, "
        "top.ro FROM top JOIN b ON b.rid = top.rid) "
        "UPDATE restaurants SET inspection_date = t.d, risk_score = t.s, "
        "original_score = (SELECT MIN(i.original_score) FROM inspections i WHERE i.restaurant_id = t.rid "
        "AND i.inspection_date = t.d AND i.risk_score = t.s), "
        "weighted_score = t.ws, vetted_grade = CASE WHEN t.ro THEN 'C' WHEN t.ws >= 90 THEN 'A' "
        "WHEN t.ws >= 80 THEN 'B' WHEN t.ws >= 70 THEN 'C' ELSE 'F' END, "
        f"updated_at = {q(now_iso)} FROM t WHERE restaurants.id = t.rid AND restaurants.source = {q(SOURCE)};\n")
    parts.append("UPDATE restaurants SET inspection_count = (SELECT COUNT(*) FROM inspections "
                 f"WHERE inspections.restaurant_id = restaurants.id) WHERE id IN ({id_list});\n")
    return ''.join(parts)


def main(argv=None):
    ap = argparse.ArgumentParser(description=__doc__.split('\n\n')[0])
    ap.add_argument('--seed', required=True)
    args = ap.parse_args(argv)
    with gzip.open(args.seed, 'wt', encoding='utf-8') as f:
        f.write('-- Arlington closures that were not about food safety, out of the grade (2026-12-10).\n')
        f.write('-- scripts/arlington_not_health_closures.py; idempotent, safe to load twice.\n')
        f.write(seed_sql(datetime.now(timezone.utc).isoformat()))
    print(f'wrote {args.seed}')


if __name__ == '__main__':
    sys.exit(main())
