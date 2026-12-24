#!/usr/bin/env python3
"""
followup_regrade.py: bring stored grades into line with the rule that a
follow-up or re-inspection never lifts a grade (owner decision 2026-12-24;
FOLLOW-UPS in dinescores_pipeline.py). Stdlib only.

    python3 scripts/followup_regrade.py seed --export d1_export.jsonl.gz \\
        --out data/d1_seed_<date>_followups_never_lift.sql.gz [--check DIR]
    python3 scripts/followup_regrade.py data-js --export d1_export.jsonl.gz \\
        --data-js public/data.js [--out FILE]

--export is the grades export (export-d1.yml with `grades`): every restaurant
row with the date, score and type of every stored inspection.

`seed` lists the places whose stored history holds a follow-up that lifts the
grade today and writes, for those, the refresh's own re-weight statements
(`_d1_reweight_sql`): the seed recomputes each row from what D1 holds when it
loads, so a row a refresh rewrote since is graded from its newer history, and
a second load changes nothing. No stored inspection is changed or deleted:
the rule is applied when the grade is computed. With --check it first builds
a SQLite copy of the export in DIR, runs the seed there and reports every
letter that moves (report.md), the counts the live load will give.

`data-js` marks the follow-up days in every embedded record's history `h`
from the export's report types (dp.mark_followups) and writes the file
through write_data_js, which re-grades every record.

Left out: Sacramento, whose stored follow-ups the thread moving it to the
county's own reports regrades as it re-reads them (SKIP_SOURCES); the
departments whose re-inspection is a full inspection need nothing
(dp.FULL_REINSPECTION_SOURCES: the rule never applies there).
"""
import argparse
import gzip
import json
import os
import sqlite3
import sys
from collections import Counter, defaultdict
from datetime import datetime, timezone

HERE = os.path.dirname(os.path.abspath(__file__))
REPO = os.path.dirname(HERE)
sys.path.insert(0, REPO)
sys.path.insert(0, HERE)

import dinescores_pipeline as dp  # noqa: E402

SKIP_SOURCES = frozenset({'Sacramento County Open Data', 'Sacramento County Health Dept'})


def read_export(path):
    """Yield the grades export's restaurant rows."""
    with gzip.open(path, 'rt', encoding='utf-8') as f:
        header = json.loads(next(f))
        if not header.get('grades'):
            raise SystemExit(f'{path} is not a grades export (export-d1.yml with `grades`)')
        for line in f:
            line = line.strip()
            if line:
                yield json.loads(line)


def flagged_history(row):
    """Newest-first entries [day, score(, flag)] of a row's stored visits, one
    a day (its lowest score; a reopening its own entry), follow-up days
    flagged as the pipeline flags them."""
    days, classes = {}, defaultdict(list)
    for v in row.get('visits') or []:
        day, score, kind = (list(v) + [None, None, None])[:3]
        if not day or score is None:
            continue
        ro = (kind or '') == dp.REOPENING_TYPE
        days[(day, ro)] = score if (day, ro) not in days else min(days[(day, ro)], score)
        if not ro:
            classes[day].append(dp.followup_type_class(kind))
    entries = [[d, s, dp.REOPENING_FLAG] if ro else [d, s]
               for (d, ro), s in sorted(days.items(), key=lambda kv: kv[0], reverse=True)]
    return dp.mark_followups(entries, {d: dp._day_type_class(c) for d, c in classes.items()},
                             row.get('source') or '')


def lifts(entries):
    """True when a follow-up in the history would lift the grade today."""
    return dp.followup_effective(entries) != [list(e) for e in entries]


def affected_ids(export):
    ids, by_source = [], Counter()
    for row in read_export(export):
        if row.get('source') in SKIP_SOURCES or row.get('source') in dp.FULL_REINSPECTION_SOURCES:
            continue
        if lifts(flagged_history(row)):
            ids.append(row['id'])
            by_source[row.get('source') or ''] += 1
    return sorted(ids), by_source


def seed_statements(ids, now_iso):
    return dp._d1_reweight_sql(ids, {}, now_iso, file_wrote_rows=False)


# ─── CHECK: the seed on a SQLite copy of the export ─────────────────────────

def build_sqlite(export, path):
    if os.path.exists(path):
        os.remove(path)
    db = sqlite3.connect(path)
    db.executescript(
        "CREATE TABLE restaurants (id TEXT PRIMARY KEY, name TEXT, city TEXT, state TEXT, source TEXT, "
        "inspection_date TEXT, risk_score REAL, weighted_score INTEGER, vetted_grade TEXT, updated_at TEXT);"
        "CREATE TABLE inspections (id TEXT PRIMARY KEY, restaurant_id TEXT, inspection_date TEXT, "
        "risk_score REAL, inspection_type TEXT, source_url TEXT);")
    rest, insp = [], []
    for row in read_export(export):
        rest.append((row['id'], row.get('name'), row.get('city'), row.get('state'), row.get('source'),
                     row.get('inspection_date'), row.get('risk_score'), row.get('weighted_score'),
                     row.get('vetted_grade'), row.get('updated_at')))
        for n, v in enumerate(row.get('visits') or []):
            day, score, kind = (list(v) + [None, None, None])[:3]
            insp.append((f"{row['id']}_{n}", row['id'], day, score, kind, ''))
        if len(insp) > 200000:
            db.executemany('INSERT INTO restaurants VALUES (?,?,?,?,?,?,?,?,?,?)', rest)
            db.executemany('INSERT INTO inspections VALUES (?,?,?,?,?,?)', insp)
            rest, insp = [], []
    db.executemany('INSERT INTO restaurants VALUES (?,?,?,?,?,?,?,?,?,?)', rest)
    db.executemany('INSERT INTO inspections VALUES (?,?,?,?,?,?)', insp)
    db.execute('CREATE INDEX idx_insp_rest ON inspections(restaurant_id, inspection_date)')
    db.commit()
    return db


def check(export, statements, ids, out_dir):
    os.makedirs(out_dir, exist_ok=True)
    db = build_sqlite(export, os.path.join(out_dir, 'export.sqlite'))
    marks = ','.join('?' * len(ids))
    before = {}
    for start in range(0, len(ids), 900):
        chunk = ids[start:start + 900]
        q = ','.join('?' * len(chunk))
        for rid, src, ws, vg in db.execute(
                f'SELECT id, source, weighted_score, vetted_grade FROM restaurants WHERE id IN ({q})', chunk):
            before[rid] = (src, ws, vg)
    for stmt in statements:
        db.execute(stmt)
    db.commit()
    moves, by_source, examples = Counter(), defaultdict(Counter), defaultdict(list)
    after = {}
    for start in range(0, len(ids), 900):
        chunk = ids[start:start + 900]
        q = ','.join('?' * len(chunk))
        for rid, name, city, ws, vg in db.execute(
                f'SELECT id, name, city, weighted_score, vetted_grade FROM restaurants WHERE id IN ({q})', chunk):
            after[rid] = (name, city, ws, vg)
    for rid, (src, ws0, vg0) in before.items():
        name, city, ws1, vg1 = after[rid]
        if vg0 != vg1:
            moves[(vg0, vg1)] += 1
            by_source[src][(vg0, vg1)] += 1
            if len(examples[src]) < 3:
                examples[src].append((name, city, vg0, vg1))
    # a second load changes nothing
    changes = db.total_changes
    for stmt in statements:
        db.execute(stmt)
    second = db.total_changes - changes
    db.close()
    lines = [f'# Follow-ups never lift a grade: the seed on a copy of the export', '',
             f'Places with a follow-up that lifts today: {len(ids):,}', '',
             f'Letters that move: {sum(moves.values()):,}', '']
    for (a, b), n in moves.most_common():
        lines.append(f'- {a} to {b}: {n:,}')
    lines += ['', f'Rows a second load changes: {second}', '', '| Source | Letters moved | Most common |',
              '| --- | --- | --- |']
    for src, c in sorted(by_source.items(), key=lambda kv: -sum(kv[1].values())):
        top = ', '.join(f'{a} to {b} {n:,}' for (a, b), n in c.most_common(3))
        lines.append(f'| {src} | {sum(c.values()):,} | {top} |')
    with open(os.path.join(out_dir, 'report.md'), 'w') as f:
        f.write('\n'.join(lines) + '\n')
    with open(os.path.join(out_dir, 'examples.json'), 'w') as f:
        json.dump(examples, f, indent=1)
    return moves, by_source, second


def cmd_seed(args):
    ids, by_source = affected_ids(args.export)
    now_iso = datetime.now(timezone.utc).replace(microsecond=0).isoformat()
    statements = seed_statements(ids, now_iso)
    print(f'{len(ids):,} places with a follow-up that lifts the grade; {len(statements)} statements')
    if args.check:
        moves, _, second = check(args.export, statements, ids, args.check)
        print(f'letters that move: {sum(moves.values()):,} {dict(moves.most_common())}; '
              f'a second load changes {second} rows; report in {args.check}/report.md')
    with gzip.open(args.out, 'wt', encoding='utf-8') as f:
        f.write('-- Follow-ups never lift a grade (owner decision 2026-12-24): each place with a\n'
                '-- follow-up that lifts its grade re-weighted from what D1 holds\n'
                '-- (scripts/followup_regrade.py; `_d1_reweight_sql`). Idempotent.\n')
        for stmt in statements:
            f.write(stmt)
    print(f'wrote {args.out}')
    return 0


def cmd_data_js(args):
    rows = {}
    for row in read_export(args.export):
        rows[row['id']] = row
    records = dp._load_existing_data_js(args.data_js)
    stats = Counter()
    for rec in records:
        row = rows.get(rec.get('i'))
        if row is None or row.get('source') in SKIP_SOURCES:
            continue
        stored = {e[0]: e for e in flagged_history(row) if not dp._h_is_reopening(e)}
        h = [list(e) for e in (rec.get('h') or []) if e and e[0]]
        new_h = []
        for e in h:
            s = stored.get(e[0])
            if not dp._h_is_reopening(e):
                del e[2:]
                if s is not None and dp._h_is_followup(s):
                    e.append(dp.FOLLOWUP_FLAG)
            new_h.append(e)
        if new_h != rec.get('h'):
            stats['flagged'] += 1
            rec['h'] = new_h
    before = {r['i']: r.get('vg') for r in records}
    out = args.out or args.data_js
    sys.path.insert(0, HERE)
    import d1_fill_history as fh
    written = fh.write_through_pipeline(records, out)
    moves = Counter((before.get(r['i']), r.get('vg')) for r in written if before.get(r['i']) != r.get('vg'))
    print(f"{stats['flagged']:,} embedded records got follow-up flags; letters moved: "
          f"{sum(moves.values()):,} {dict(moves.most_common())}; {len(written):,} records written")
    return 0


def main(argv=None):
    ap = argparse.ArgumentParser(description=__doc__.split('\n\n')[0])
    sub = ap.add_subparsers(dest='cmd', required=True)
    s = sub.add_parser('seed')
    s.add_argument('--export', required=True)
    s.add_argument('--out', required=True)
    s.add_argument('--check', help='a directory for the SQLite copy and the report')
    d = sub.add_parser('data-js')
    d.add_argument('--export', required=True)
    d.add_argument('--data-js', required=True)
    d.add_argument('--out')
    args = ap.parse_args(argv)
    return cmd_seed(args) if args.cmd == 'seed' else cmd_data_js(args)


if __name__ == '__main__':
    sys.exit(main())
