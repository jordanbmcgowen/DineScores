#!/usr/bin/env python3
"""
nyc_dedupe.py: merge the NYC restaurants that were stored twice because the
city rewrote a name or an address. Stdlib only.

    python3 scripts/nyc_dedupe.py --export d1_export.jsonl.gz \\
        [--seed data/d1_seed_<date>_nyc_dedupe.sql.gz] \\
        [--data-js public/data.js --write-data-js]

--export is export-d1.yml run with sources 'NYC Open Data' (every stored
inspection per restaurant; each NYC inspection's source_id starts with the
city's permit number, CAMIS).

Why: a restaurant id hashes name, address and city. When DOHMH republishes a
place as "55 Water Street" instead of "55 Water St", or "Lukes Lobster" as
"Luke's Lobster", the next refresh files the place under a new id and the old
record stays on the map with whatever it last showed, often a closure the
city has long since lifted. On 2026-12-03, 1,208 CAMIS numbers were split
over 2,434 stored records.

What changes, per CAMIS split over several records:
  - The keeper is the record with the newest inspection (then the one most
    recently written): the one the city's current spelling produces, so the
    weekly refresh keeps updating it.
  - Every other record's inspections are copied to the keeper under the
    keeper's inspection id (a date the keeper already holds keeps the
    keeper's row), its reopening follow-ups move to it, and the old record
    and its inspections are deleted. Each statement is guarded on the keeper
    still existing, so a reload changes nothing more.
  - The keeper's weighted score is recomputed from the merged history when
    the stored one equals its own history's (rows a single run wrote carry
    only the latest score and are left alone), guarded on the exported
    date, score and grade. A grade worse than the score's (a text F, a cap)
    stays.
  - A record that holds several CAMIS (one name and address shared by
    several permits, like a food hall) is never touched, nor is any CAMIS it
    shares.
data.js loses the old records; an embedded keeper gets the merged history.
"""
import argparse
import gzip
import json
import os
import sys
from collections import Counter, defaultdict

HERE = os.path.dirname(os.path.abspath(__file__))
REPO = os.path.dirname(HERE)
sys.path.insert(0, REPO)

import dinescores_pipeline as dp   # noqa: E402

GRADE_ORDER = {'A': 0, 'B': 1, 'C': 2, 'F': 3}


def load_export(path):
    with gzip.open(path, 'rt', encoding='utf-8') as f:
        lines = [json.loads(line) for line in f if line.strip()]
    header = lines[0] if lines and 'exported_at' in lines[0] else {}
    return header, [r for r in lines if 'id' in r]


def camis(insp):
    return str(insp.get('source_id') or '').split('_')[0]


def _hist(inspections):
    by_date = {}
    for i in inspections:
        d = i.get('inspection_date') or ''
        if d and d not in by_date:
            by_date[d] = i.get('risk_score')
    return [[d, by_date[d]] for d in sorted(by_date, reverse=True)]


def _worse(a, b):
    return a if GRADE_ORDER.get(a, 0) >= GRADE_ORDER.get(b, 0) else b


def plan(rows):
    byid = {r['id']: r for r in rows}
    camis_of = {r['id']: {camis(i) for i in r.get('inspections') or []} - {''} for r in rows}
    groups = defaultdict(set)
    for rid, cs in camis_of.items():
        for c in cs:
            groups[c].add(rid)
    stats = Counter()
    merges = []
    for c, ids in sorted(groups.items()):
        if len(ids) < 2:
            continue
        if any(len(camis_of[x]) != 1 for x in ids):
            stats['CAMIS skipped: a record holds several permits'] += 1
            continue
        recs = sorted((byid[x] for x in ids),
                      key=lambda r: (r.get('inspection_date') or '', r.get('updated_at') or '', r['id']),
                      reverse=True)
        keep, olds = recs[0], recs[1:]
        own = keep.get('inspections') or []
        merged = list(own)
        held = {i.get('inspection_date') for i in own}
        for o in olds:
            for i in o.get('inspections') or []:
                if i.get('inspection_date') not in held:
                    merged.append(i)
                    held.add(i.get('inspection_date'))
        merged.sort(key=lambda i: i.get('inspection_date') or '', reverse=True)
        old_hist, new_hist = _hist(own), _hist(merged)
        ws, vg = keep.get('weighted_score'), keep.get('vetted_grade')
        regrade = None
        if ws == dp._weighted_from_history(old_hist) and old_hist[:3] != new_hist[:3]:
            new_ws = dp._weighted_from_history(new_hist)
            score_grade = dp.calculate_vetted_grade(ws or 0)
            new_vg = dp.calculate_vetted_grade(new_ws)
            if vg and vg != score_grade:
                new_vg = _worse(new_vg, vg)           # a text F or cap stays
            if dp.calculate_vetted_grade(keep.get('risk_score') or 0) == 'F':
                new_vg = 'F'
            if (new_ws, new_vg) != (ws, vg):
                regrade = {'weighted_score': new_ws, 'vetted_grade': new_vg}
                stats[f'keeper grade {vg} -> {new_vg}'] += 1
        stats['CAMIS merged'] += 1
        stats['old records deleted'] += len(olds)
        stats['inspections moved'] += len(merged) - len(own)
        stats[f"old record grade {'/'.join(sorted({o.get('vetted_grade') or '?' for o in olds}))}"] += 1
        merges.append({'camis': c, 'keep': keep, 'olds': olds, 'merged': merged,
                       'history': new_hist, 'regrade': regrade})
    return merges, stats


def _q(v):
    return dp._sql_quote(v) if v is not None else 'NULL'


def seed_sql(merges, now_iso=None):
    import merge_places as mp
    now_iso = now_iso or dp.datetime.now(dp.timezone.utc).isoformat()
    parts = [dp.D1_REDIRECTS_SCHEMA_SQL.strip(), dp.D1_RECENT_LOWS_SCHEMA_SQL.strip(),
             mp.FOLLOWS_SCHEMA_SQL.strip(), mp.QUIET_SCHEMA_SQL.strip()]
    every = [m['keep']['id'] for m in merges] + [o['id'] for m in merges for o in m['olds']]
    # a follow whose letter moves only because the copies were joined is told
    # nothing (merge_places' rule): noted before any letter moves
    for k in range(0, len(every), dp.D1_RECOUNT_IDS):
        ids = ','.join(_q(x) for x in every[k:k + dp.D1_RECOUNT_IDS])
        parts.append("INSERT OR IGNORE INTO merge_quiet_follows (id) SELECT f.id FROM alert_follows f "
                     f"JOIN restaurants r ON r.id = f.restaurant_id WHERE f.restaurant_id IN ({ids}) "
                     "AND f.last_grade IS r.vetted_grade;")
    cols = ('inspection_date, risk_score, original_score, inspection_type, results, '
            'violations, source_id, source_url')
    for m in merges:
        k = m['keep']['id']
        alive = f"EXISTS (SELECT 1 FROM restaurants WHERE id = {_q(k)})"
        for o in m['olds']:
            oid = o['id']
            parts.append(
                f"INSERT OR IGNORE INTO inspections (id, restaurant_id, {cols}) "
                f"SELECT {_q(k)} || substr(id, {len(oid) + 1}), {_q(k)}, {cols} "
                f"FROM inspections WHERE restaurant_id = {_q(oid)} AND {alive};")
            parts.append(f"UPDATE OR IGNORE inspection_followups SET restaurant_id = {_q(k)} "
                         f"WHERE restaurant_id = {_q(oid)} AND {alive};")
            parts.append(f"DELETE FROM inspection_followups WHERE restaurant_id = {_q(oid)} AND {alive};")
            parts.append(f"DELETE FROM inspections WHERE restaurant_id = {_q(oid)} AND {alive};")
            parts.append(dp.d1_redirect_sql(oid, k, 'nyc_dedupe'))
            parts.append(f"DELETE FROM restaurants WHERE id = {_q(oid)} AND {alive};")
        r = m['regrade']
        if r:
            row = m['keep']
            parts.append(
                f"UPDATE restaurants SET weighted_score = {_q(r['weighted_score'])}, "
                f"vetted_grade = {_q(r['vetted_grade'])} WHERE id = {_q(k)} "
                f"AND inspection_date IS {_q(row.get('inspection_date'))} "
                f"AND weighted_score IS {_q(row.get('weighted_score'))} "
                f"AND vetted_grade IS {_q(row.get('vetted_grade'))};")
    keepers = [m['keep']['id'] for m in merges]
    for k in range(0, len(keepers), dp.D1_RECOUNT_IDS):
        ids = ','.join(_q(x) for x in keepers[k:k + dp.D1_RECOUNT_IDS])
        parts.append(f"UPDATE restaurants SET inspection_count = (SELECT COUNT(*) FROM inspections "
                     f"WHERE inspections.restaurant_id = restaurants.id) WHERE id IN ({ids});")
    olds = [o['id'] for m in merges for o in m['olds']]
    for k in range(0, len(olds), dp.D1_RECOUNT_IDS):
        ids = ','.join(_q(x) for x in olds[k:k + dp.D1_RECOUNT_IDS])
        # the city pages' low visits of a deleted copy go; the keeper's are read again
        parts.append(f"DELETE FROM recent_lows WHERE restaurant_id IN ({ids}) "
                     "AND NOT EXISTS (SELECT 1 FROM restaurants WHERE id = recent_lows.restaurant_id);")
    parts += [x.strip() for x in dp._d1_recent_lows_sql(keepers, now_iso)]
    # a followed copy: the follow moves to the record kept (one per address)
    parts.append("UPDATE OR IGNORE alert_follows SET restaurant_id = (SELECT x.new_id FROM restaurant_redirects x "
                 "WHERE x.old_id = alert_follows.restaurant_id) "
                 "WHERE restaurant_id IN (SELECT old_id FROM restaurant_redirects) "
                 "AND restaurant_id NOT IN (SELECT id FROM restaurants WHERE id = alert_follows.restaurant_id);")
    parts.append("DELETE FROM alert_follows WHERE restaurant_id IN (SELECT old_id FROM restaurant_redirects) "
                 "AND restaurant_id NOT IN (SELECT id FROM restaurants WHERE id = alert_follows.restaurant_id);")
    for k in range(0, len(keepers), dp.D1_RECOUNT_IDS):
        ids = ','.join(_q(x) for x in keepers[k:k + dp.D1_RECOUNT_IDS])
        parts.append("UPDATE alert_follows SET last_grade = r.vetted_grade, last_date = r.inspection_date "
                     "FROM restaurants r WHERE r.id = alert_follows.restaurant_id "
                     f"AND alert_follows.restaurant_id IN ({ids}) "
                     "AND alert_follows.id IN (SELECT id FROM merge_quiet_follows) "
                     "AND alert_follows.last_grade IS NOT r.vetted_grade;")
    parts.append("DELETE FROM merge_quiet_follows;")
    parts.append(dp.D1_CITY_INDEX_SQL.strip())
    return '\n'.join(parts) + '\n'


def patch_data_js(content, merges):
    head, body = content.split('window.DATA = ', 1)
    recs = json.loads(body.rstrip().rstrip(';'))
    gone = {o['id'] for m in merges for o in m['olds']}
    keep = {m['keep']['id']: m for m in merges}
    stats = Counter()
    out = []
    for rec in recs:
        rid = rec.get('i')
        if rid in gone:
            stats['records removed'] += 1
            continue
        m = keep.get(rid)
        if m:
            h = {d: s for d, s in (rec.get('h') or [])}
            for d, s in m['history']:
                h.setdefault(d, s)
            rec['h'] = [[d, h[d]] for d in sorted(h, reverse=True)]
            if m['regrade']:
                rec['ws'] = m['regrade']['weighted_score']
                rec['vg'] = m['regrade']['vetted_grade']
            if rec.get('ic'):
                rec['ic'] = max(rec['ic'], len(m['history']))
            stats['keepers updated'] += 1
        out.append(rec)
    return head + 'window.DATA = ' + json.dumps(out, separators=(',', ':'), default=str) + ';\n', stats


def main(argv=None):
    ap = argparse.ArgumentParser(description=__doc__.split('\n\n')[0])
    ap.add_argument('--export', required=True)
    ap.add_argument('--seed')
    ap.add_argument('--data-js')
    ap.add_argument('--write-data-js', action='store_true')
    args = ap.parse_args(argv)
    header, rows = load_export(args.export)
    merges, stats = plan(rows)
    print(f"{len(rows)} NYC restaurants in the export taken {header.get('exported_at')}")
    for k, v in sorted(stats.items()):
        print(f'  {k}: {v}')
    if args.seed:
        with gzip.open(args.seed, 'wt', encoding='utf-8') as f:
            f.write(f"-- NYC duplicate merge: {stats['CAMIS merged']} permits, "
                    f"{stats['old records deleted']} old records folded into the current one; "
                    f"export {header.get('exported_at')}.\n")
            f.write('-- Guarded on the keeper existing; safe to load twice.\n')
            f.write(seed_sql(merges))
        print(f'wrote {args.seed}')
    if args.data_js:
        with open(args.data_js, encoding='utf-8') as f:
            content = f.read()
        new, s = patch_data_js(content, merges)
        print('data.js: ' + ', '.join(f'{k} {v}' for k, v in sorted(s.items()))
              + f'; {len(content):,} -> {len(new):,} bytes')
        if args.write_data_js:
            with open(args.data_js, 'w', encoding='utf-8') as f:
                f.write(new)


if __name__ == '__main__':
    sys.exit(main())
