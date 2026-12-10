#!/usr/bin/env python3
"""Add Arlington's unscored closures to the stored history (one-off, 2026-12-10).

Arlington closes places on follow-up visits it does not score ('Closed by COA'
with a blank score). The fetcher skipped every unscored row but the reopening,
so the reopening after such a closure read as following the visit before it:
five places closed between July and November went from B to A on the
reopening rule of 2026-12-10, and a sixth (a Pizza Hut) stayed an A. The
fetcher now ships those closures as F visits at the verdict cap (65,
ARLINGTON_UNSCORED_CLOSURE); this seed and data.js patch do the same to what
is stored. Four more closures carry a score of 0 (no real visit there scores
under 49; only closures carry a 0): they were stored at 0 and are set to the
same 65 (ZERO_CLOSURES).

The seed (idempotent, safe to load twice):
  1. adds each closure as an inspection, keyed exactly as the weekly run keys
     it (`_d1_report_identity`), so a later re-read updates the same row, and
     sets each 0-score closure to 65;
  2. re-scores each place's reopening from the history now holding the
     closure (`_d1_reopening_sql`, the weekly run's own SQL: a C after an F)
     and gives the place the reopening's letter while it is the newest visit;
  3. regrades the one place whose newest visit is a 0-score closure (Pearl's
     Cherokee, no reopening) and recounts the places' inspections.

CLOSURES is what the city's layer held on 2026-12-10 (every 'Closed by COA'
row with no score: 10 rows, 9 places), REOPENINGS each place's reopening.

    python3 scripts/arlington_closures_migration.py \\
        --seed data/d1_seed_2026-12-10_arlington_unscored_closures.sql.gz \\
        --data-js public/data.js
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

CLOSURES = """
c73831eae8ce3ab9:2026-08-13 add8ff1d3afaa903:2026-08-21 9eed904daff10169:2026-04-20
529133399a985efc:2026-08-24 06d227ef5bc5ffea:2026-11-05 e15b25184c51eac2:2026-06-03
e15b25184c51eac2:2026-06-05 efb0860500d8c575:2026-07-20 0da201fe86e95dc7:2026-08-15
690d91288d702ae7:2026-09-24
"""

REOPENINGS = """
c73831eae8ce3ab9:2026-08-17 add8ff1d3afaa903:2026-08-24 9eed904daff10169:2026-04-21
529133399a985efc:2026-08-24 06d227ef5bc5ffea:2026-11-05 e15b25184c51eac2:2026-06-12
efb0860500d8c575:2026-07-22 0da201fe86e95dc7:2026-08-18 690d91288d702ae7:2026-09-25
"""

# 'Closed by COA' rows the city scored 0 (stored at 0 until 2026-12-10).
ZERO_CLOSURES = """
008db947e5255683:2026-10-30 e5daa48bed73648d:2026-08-24 32568b911f091d54:2026-09-15
c76c749650855622:2026-05-08
"""
ZERO_REOPENINGS = """
e5daa48bed73648d:2026-08-25 32568b911f091d54:2026-09-23 c76c749650855622:2026-08-10
"""
# Pearl's Cherokee: (newest day, history before it) for its restaurant row.
PEARLS = ('008db947e5255683', '2026-10-30', [['2025-10-21', 92]])

CLOSURE_TYPE = 'Food Establishment Follow-Up'
CLOSURE_RESULT = 'Closed by COA'
SCORE = dp.ARLINGTON_UNSCORED_CLOSURE


def pairs(text):
    return [tuple(p.split(':')) for p in text.split()]


def closure_record(rid, day):
    """The record the fetcher ships for such a row."""
    return {'inspection_date': day, 'inspection_type': CLOSURE_TYPE, 'results': CLOSURE_RESULT,
            'risk_score': SCORE, 'original_score': None,
            'source_id': f"arlington_{rid}_{day.replace('-', '')}",
            'source_url': dp.ARLINGTON_SOURCE_URL}


def seed_sql(now_iso):
    q = dp._sql_quote
    parts = ["-- 1. Each unscored closure as an F visit at the verdict cap.\n"]
    for rid, day in pairs(CLOSURES):
        rec = closure_record(rid, day)
        insp_id, _, _ = dp._d1_report_identity(rid, rec)
        parts.append(
            "INSERT INTO inspections (id,restaurant_id,inspection_date,risk_score,original_score,"
            "inspection_type,results,violations,source_id,source_url) "
            f"SELECT {q(insp_id)},{q(rid)},{q(day)},{SCORE},NULL,{q(CLOSURE_TYPE)},{q(CLOSURE_RESULT)},"
            f"'[]',{q(rec['source_id'])},{q(rec['source_url'])} "
            f"WHERE EXISTS (SELECT 1 FROM restaurants WHERE id = {q(rid)}) "
            "ON CONFLICT(id) DO UPDATE SET risk_score=excluded.risk_score, results=excluded.results;\n")
    for rid, day in pairs(ZERO_CLOSURES):
        parts.append(
            f"UPDATE inspections SET risk_score = {SCORE}, original_score = NULL "
            f"WHERE restaurant_id = {q(rid)} AND inspection_date = {q(day)} "
            f"AND results = {q(CLOSURE_RESULT)} AND COALESCE(risk_score, 0) = 0;\n")
    events = [(rid, {'inspection_date': day, 'source_url': dp.ARLINGTON_SOURCE_URL,
                     'source_id': f"arlington_{rid}_{day.replace('-', '')}"})
              for rid, day in pairs(REOPENINGS) + pairs(ZERO_REOPENINGS)]
    inserts, updates, ids = dp._d1_reopening_sql(events, now_iso)
    parts.append("-- 2. Each reopening re-scored from the history holding its closure; the place\n"
                 "--    takes the reopening's letter while it is the newest visit.\n")
    parts += inserts + updates
    rid, day, before = PEARLS
    ws = dp._weighted_from_history([[day, SCORE]] + before)
    parts.append(
        "-- 3. The place whose newest visit is a 0-score closure, then the recount.\n"
        f"UPDATE restaurants SET risk_score = {SCORE}, original_score = NULL, weighted_score = {ws}, "
        f"vetted_grade = 'F', updated_at = {q(now_iso)} WHERE id = {q(rid)} "
        f"AND inspection_date = {q(day)} AND COALESCE(risk_score, 0) = 0;\n")
    id_list = ','.join(q(r) for r in sorted(set(ids) | {rid}))
    parts.append("UPDATE restaurants SET inspection_count = (SELECT COUNT(*) FROM inspections "
                 f"WHERE inspections.restaurant_id = restaurants.id) WHERE id IN ({id_list});\n")
    return ''.join(parts)


def patch_data_js(content):
    """The embedded records: add each closure day to the history at the cap
    (a day already there keeps its lower score), then re-score the
    reopenings and regrade (the weekly run's own functions)."""
    head, body = content.split('window.DATA = ', 1)
    recs = json.loads(body.rstrip().rstrip(';'))
    closures = {}
    for rid, day in pairs(CLOSURES) + pairs(ZERO_CLOSURES):
        closures.setdefault(rid, []).append(day)
    stats = Counter()
    for rec in recs:
        rid = rec.get('i')
        if rid not in closures:
            continue
        before = (rec.get('d'), rec.get('rs'), rec.get('ws'), rec.get('vg'))
        h = [list(e) for e in (rec.get('h') or [[rec.get('d', ''), rec.get('rs', 0)]]) if e and e[0]]
        for day in closures[rid]:
            same = [e for e in h if e[0] == day and not dp._h_is_reopening(e)]
            if same:
                for e in same:      # a 0 is the city's unscored closure, not a score
                    e[1] = min(e[1] if isinstance(e[1], (int, float)) and e[1] else 100, SCORE)
                if rec.get('d') == day and not rec.get('rs'):
                    rec['rs'], rec['os'] = SCORE, None
            else:
                h.append([day, SCORE])
                rec['ic'] = (rec.get('ic') or 0) + 1
                stats['closures added'] += 1
        rec['h'] = sorted(h, key=dp._h_sort_key, reverse=True)[:dp.MAX_HISTORY]
        dp._apply_reopenings(rec)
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
            f.write('-- Arlington closures on unscored follow-ups, added as F visits (2026-12-10).\n')
            f.write('-- scripts/arlington_closures_migration.py; idempotent, safe to load twice.\n')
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
