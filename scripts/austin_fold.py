#!/usr/bin/env python3
"""
austin_fold.py: fold the Austin places stored twice after the city's address
format change into the record each one had before. Stdlib only.

    python3 scripts/austin_fold.py --export d1_export.jsonl.gz \\
        [--dataset ds.json] [--seed data/d1_seed_<date>_austin_fold.sql.gz] \\
        [--data-js public/data.js --write-data-js]

--export is export-d1.yml run with sources 'Austin Open Data' (every stored
inspection per restaurant; each Austin inspection's source_id is
'atx_<facility id>_<date>'). --dataset is the city's rows as JSON (default:
read live from ecmv-9xxi).

Why: in about December 2026 the dataset started writing every address as
'<street> <Town>, TX <zip>', and fetch_austin hashed the whole string as the
street, so each place inspected since got a second id holding one visit
(1,270 of 7,464 stored places on 2026-12-18). PR #293 cut the tail, and the
three-year reload filed every visit under the id the place had before.

What changes, per stored record whose facility now files under another id
(the keeper, which fetch_austin produces today):
  - Its URL answers 301 to the keeper (restaurant_redirects), and the record,
    its inspections and its follow-ups are deleted.
  - Every statement is guarded on the keeper existing and holding an
    inspection on every date the old record does, so nothing is lost when
    the reload has not landed, and a second load changes nothing.
  - A record whose inspections name more than one facility, or a facility
    with no keeper in the export, is left alone and counted.
data.js loses the folded records (the keeper came in with the reload).
"""
import argparse
import gzip
import json
import os
import sys
from collections import Counter, defaultdict
from unittest import mock

HERE = os.path.dirname(os.path.abspath(__file__))
REPO = os.path.dirname(HERE)
sys.path.insert(0, REPO)

import dinescores_pipeline as dp   # noqa: E402

DATASET = 'https://datahub.austintexas.gov/resource/ecmv-9xxi.json'
SOURCE = 'Austin Open Data'


def load_export(path):
    with gzip.open(path, 'rt', encoding='utf-8') as f:
        lines = [json.loads(line) for line in f if line.strip()]
    header = lines[0] if lines and 'exported_at' in lines[0] else {}
    return header, [r for r in lines if 'id' in r and r.get('source') == SOURCE]


def load_dataset(path=None):
    if path:
        with open(path, encoding='utf-8') as f:
            return json.load(f)
    r = dp.requests.get(DATASET, params={'$limit': 100000}, timeout=300)
    r.raise_for_status()
    return r.json()


def keepers(rows):
    """facility id -> the id fetch_austin files the facility under today."""
    with mock.patch.object(dp, '_socrata_fetch_pages', return_value=rows), \
            mock.patch.object(dp.requests, 'get', side_effect=dp.requests.RequestException('offline')):
        recs = dp.fetch_austin(since_date='2000-01-01')
    out = defaultdict(set)
    for r in recs:
        fid = facility(r.get('source_id'))
        if fid:
            out[fid].add(dp.make_restaurant_id(r['name'], r['address'], r['city']))
    return out


def facility(source_id):
    parts = str(source_id or '').split('_')
    return parts[1] if len(parts) >= 3 and parts[0] == 'atx' and parts[1] else ''


def plan(stored, keeper_ids):
    by_id = {r['id']: r for r in stored}
    stats = Counter()
    folds = []
    for r in stored:
        fids = {facility(i.get('source_id')) for i in r.get('inspections') or []} - {''}
        if not fids:
            stats['no facility on record'] += 1
            continue
        if len(fids) > 1:
            stats['several facilities on one record (left alone)'] += 1
            continue
        ks = keeper_ids.get(next(iter(fids)), set())
        if r['id'] in ks:
            stats['already the keeper'] += 1
            continue
        if len(ks) != 1:
            stats['facility not in the dataset or under several ids (left alone)'] += 1
            continue
        k = next(iter(ks))
        keep = by_id.get(k)
        if not keep:
            stats['keeper not stored yet (left alone)'] += 1
            continue
        kd = {i.get('inspection_date') for i in keep.get('inspections') or []}
        od = {i.get('inspection_date') for i in r.get('inspections') or []}
        if not od <= kd:
            stats['keeper lacks a date (left alone)'] += 1
            continue
        folds.append((r['id'], k))
        stats['folded'] += 1
    return folds, stats


def _q(v):
    return "'" + str(v).replace("'", "''") + "'"


def seed_sql(folds):
    out = ['CREATE TABLE IF NOT EXISTS restaurant_redirects (\n  old_id TEXT PRIMARY KEY,\n'
           '  new_id TEXT NOT NULL,\n  reason TEXT,\n  created_at TEXT\n);\n'
           'CREATE INDEX IF NOT EXISTS idx_redirects_new ON restaurant_redirects(new_id);\n']
    for old, new in folds:
        o, n = _q(old), _q(new)
        moved = f"EXISTS (SELECT 1 FROM restaurant_redirects WHERE old_id = {o} AND new_id = {n})"
        out.append(
            f"INSERT OR REPLACE INTO restaurant_redirects (old_id, new_id, reason, created_at) "
            f"SELECT {o}, {n}, 'austin_fold', datetime('now') "
            f"WHERE EXISTS (SELECT 1 FROM restaurants WHERE id = {n}) "
            f"AND NOT EXISTS (SELECT 1 FROM inspections x WHERE x.restaurant_id = {o} AND NOT EXISTS "
            f"(SELECT 1 FROM inspections k WHERE k.restaurant_id = {n} AND k.inspection_date = x.inspection_date)) "
            f"AND NOT {moved};\n"
            f"UPDATE restaurant_redirects SET new_id = {n} WHERE new_id = {o} AND {moved};\n"
            f"DELETE FROM inspection_followups WHERE restaurant_id = {o} AND {moved};\n"
            f"DELETE FROM inspections WHERE restaurant_id = {o} AND {moved};\n"
            f"DELETE FROM restaurants WHERE id = {o} AND {moved};\n")
    return ''.join(out)


def patch_data_js(content, folds):
    head, body = content.split('window.DATA = ', 1)
    recs = json.loads(body.rstrip().rstrip(';'))
    gone = {o for o, _ in folds}
    out = [r for r in recs if r.get('i') not in gone]
    return (head + 'window.DATA = ' + json.dumps(out, separators=(',', ':'), default=str) + ';\n',
            len(recs) - len(out))


def main(argv=None):
    ap = argparse.ArgumentParser(description=__doc__.split('\n\n')[0])
    ap.add_argument('--export', required=True)
    ap.add_argument('--dataset')
    ap.add_argument('--seed')
    ap.add_argument('--data-js')
    ap.add_argument('--write-data-js', action='store_true')
    args = ap.parse_args(argv)
    header, stored = load_export(args.export)
    folds, stats = plan(stored, keepers(load_dataset(args.dataset)))
    print(f"{len(stored)} Austin restaurants in the export taken {header.get('exported_at')}")
    for k, v in sorted(stats.items()):
        print(f'  {k}: {v}')
    if args.seed:
        with gzip.open(args.seed, 'wt', encoding='utf-8') as f:
            f.write(f"-- Austin: fold {len(folds)} places stored twice after the city's address format "
                    f"change into the record each had before (PR #293); export "
                    f"{header.get('exported_at')}.\n-- Guarded on the keeper existing and holding "
                    "every date of the old record; safe to load twice.\n")
            f.write(seed_sql(folds))
        print(f'wrote {args.seed}')
    if args.data_js:
        with open(args.data_js, encoding='utf-8') as f:
            content = f.read()
        new, removed = patch_data_js(content, folds)
        print(f'data.js: {removed} records removed; {len(content):,} -> {len(new):,} bytes')
        if args.write_data_js:
            with open(args.data_js, 'w', encoding='utf-8') as f:
                f.write(new)


if __name__ == '__main__':
    sys.exit(main())
