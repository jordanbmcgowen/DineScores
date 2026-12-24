#!/usr/bin/env python3
"""
d1_fill_history.py: give embedded data.js records the earlier visits D1
holds and they lack, then re-grade them. Stdlib only.

Why: data.js blends a record's newest three visits from its own history `h`.
A restaurant that enters data.js in a weekly run (a new inspection, a city
with room) brings only what the run read, usually that one visit, so its
grade there was that visit alone while D1 held two or three more (2026-12-14:
19,579 of 62,398 embedded records lacked a day of their blend; 1,689 showed
another letter than the full history gives). D1 itself is re-weighted from
every stored visit since PR #262 (`_d1_reweight_sql`).

Three ways to run it:

    # weekly, after the D1 update: ask D1 for the run's restaurants that
    # have fewer than three visits in data.js (CLOUDFLARE_API_TOKEN and
    # CLOUDFLARE_ACCOUNT_ID; fails open)
    python3 scripts/d1_fill_history.py --data-js public/data.js \\
        --records /tmp/run_records.json.gz --save-fill /tmp/history_fill.json.gz

    # again after a re-merge (scripts/push_refresh_commit.sh), with no D1
    python3 scripts/d1_fill_history.py --data-js public/data.js \\
        --fill /tmp/history_fill.json.gz

    # once, for every embedded record, from a grades export
    # (export-d1.yml with `grades`)
    python3 scripts/d1_fill_history.py --data-js public/data.js \\
        --export d1_export.jsonl.gz

The rules: a stored day counts once (the day's lowest score; a reopening is
its own entry, as `_d1_entries_sql` reads them), only days up to the
record's own latest visit `d` are added, a day the record already holds is
never replaced, and the history keeps at most MAX_HISTORY entries. The file
is then written through `write_data_js`, so each record is re-graded by
data.js's own rules (`_apply_reopenings`, `_apply_grades`: a stored F and a
minor pest C cap stay) and the file is trimmed to its size cap.
"""
import argparse
import gzip
import json
import os
import shutil
import sys
import time
from collections import Counter

HERE = os.path.dirname(os.path.abspath(__file__))
REPO = os.path.dirname(HERE)
sys.path.insert(0, REPO)
sys.path.insert(0, HERE)

import dinescores_pipeline as dp  # noqa: E402

BLEND_DAYS = 3          # the newest visits the grade blends
D1_IDS_PER_QUERY = 90   # D1 binds at most 100 parameters a query
HISTORY_SQL = ('SELECT restaurant_id, inspection_date, risk_score, inspection_type '
               'FROM inspections WHERE restaurant_id IN ({marks}) AND risk_score IS NOT NULL')


def entries_of(visits):
    """[(day, is_reopening, score)] newest first: one entry a day (a
    reopening its own, after the visit of its day), the day's lowest score;
    visits with no score are left out. As `_d1_entries_sql` reads D1. A day
    whose reports are all follow-ups, or none has a type, carries its class
    ('f' / 'u', dp._day_type_class) as a fourth element, for marking the
    follow-ups that never lift the grade (dp.mark_followups)."""
    days, classes = {}, {}
    for v in visits or []:
        day, score, kind = (list(v) + [None, None, None])[:3]
        if not day or score is None:
            continue
        key = (str(day), (kind or '') == dp.REOPENING_TYPE)
        days[key] = score if key not in days else min(days[key], score)
        classes.setdefault(key, []).append(dp.followup_type_class(kind))
    out = []
    for (d, ro), s in sorted(days.items(), reverse=True):
        cls = None if ro else dp._day_type_class(classes[(d, ro)])
        out.append((d, ro, s, cls) if cls in ('f', 'u') else (d, ro, s))
    return out


def history_entries(rec):
    """The record's own history as data.js keeps it, newest first."""
    h = rec.get('h') or [[rec.get('d', ''), rec.get('rs', 0)]]
    return [list(e) for e in h if e and e[0]]


def fill_record(rec, entries):
    """Add to rec['h'] the stored entries of the record's blend that it lacks.
    entries: entries_of(...) for the record's stored visits. Returns how many
    entries were added (0 leaves the record untouched)."""
    latest = str(rec.get('d') or '')
    h = history_entries(rec)
    held = {dp._h_sort_key(e) for e in h}
    # The blend may leave a follow-up out (dp.followup_effective): when one
    # of the days could be one, a day more than the blend reads is added.
    older = [e for e in entries if e[0] <= latest]
    wanted = older[:BLEND_DAYS]
    if any(len(e) > 3 and e[3] for e in wanted):
        wanted = older[:BLEND_DAYS + 1]
    added, classes = [], {}
    for entry in wanted:
        day, ro, score = entry[:3]
        e = [day, score, dp.REOPENING_FLAG] if ro else [day, score]
        if dp._h_sort_key(e) not in held:
            added.append(e)
            held.add(dp._h_sort_key(e))
            classes[day] = entry[3] if len(entry) > 3 and entry[3] else 'o'
    if not added:
        return 0
    h = sorted(h + added, key=dp._h_sort_key, reverse=True)[:dp.MAX_HISTORY]
    rec['h'] = dp.mark_followups(h, classes, rec.get('src') or '')
    return len(added)


def needs_history(rec):
    """A record with fewer visits in its history than the grade blends."""
    return len(history_entries(rec)) < BLEND_DAYS


# ─── WHERE THE STORED VISITS COME FROM ───────────────────────────────────────

def entries_from_export(path, ids):
    """{id: entries} for ids, from a grades export (d1_export.py --grades)."""
    out = {}
    with gzip.open(path, 'rt', encoding='utf-8') as f:
        header = json.loads(next(f))
        if not header.get('grades'):
            raise SystemExit(f'{path} is not a grades export (export-d1.yml with `grades`)')
        for line in f:
            row = json.loads(line)
            if row['id'] in ids:
                out[row['id']] = entries_of(row.get('visits'))
    return out


def entries_from_d1(ids, deadline=None, query=None):
    """{id: entries} for ids, asked of live D1 on the inspections index, 90
    ids a query. Stops at the deadline (what was read is kept)."""
    if query is None:
        import d1_export
        token = os.environ.get('CLOUDFLARE_API_TOKEN', '')
        account = os.environ.get('CLOUDFLARE_ACCOUNT_ID', '')
        if not token or not account:
            raise RuntimeError('CLOUDFLARE_API_TOKEN and CLOUDFLARE_ACCOUNT_ID are not set')
        url = d1_export.API.format(account=account, database=d1_export.database_id())

        def query(sql, params):
            return d1_export.query(url, token, sql, params)
    visits = {}
    ids = sorted(ids)
    for at in range(0, len(ids), D1_IDS_PER_QUERY):
        if deadline and time.time() > deadline:
            print(f'::warning::deadline reached after {at} of {len(ids)} restaurants; the rest keep their history')
            break
        batch = ids[at:at + D1_IDS_PER_QUERY]
        rows = query(HISTORY_SQL.format(marks=','.join('?' * len(batch))), batch)
        for rid in batch:
            visits.setdefault(rid, [])
        for row in rows:
            visits.setdefault(row['restaurant_id'], []).append(
                [row['inspection_date'], row['risk_score'], row.get('inspection_type')])
    return {rid: entries_of(v) for rid, v in visits.items()}


def run_ids(records_path):
    """Restaurant ids of a run's records file (--output-records)."""
    return {dp.make_restaurant_id(r.get('name', ''), r.get('address', ''), r.get('city', ''))
            for r in dp.read_records_json([records_path]) if not r.get('followup_status')}


# ─── WRITING ─────────────────────────────────────────────────────────────────

def write_through_pipeline(records, out):
    """Write records to out through write_data_js (re-grading every record and
    trimming to the size cap). Returns the records written."""
    scratch = out + '.filled'
    with open(scratch, 'w', encoding='utf-8') as f:
        f.write('window.DATA = ' + json.dumps(records, separators=(',', ':')) + ';\n')
    rebuilt = out + '.rebuilt'
    try:
        dp.write_data_js([], rebuilt, merge_from=scratch, city_sizes=dp.load_city_sizes())
    finally:
        os.remove(scratch)
    size = os.path.getsize(rebuilt)
    if size > dp.DATA_JS_MAX_BYTES:
        os.remove(rebuilt)
        raise RuntimeError(f'over the size cap: {size:,} bytes; nothing written')
    written = dp._load_existing_data_js(rebuilt)
    os.replace(rebuilt, out)
    return written


def apply_fill(records, fill):
    """Fill every record named in fill ({id: entries}); Counter of what moved."""
    stats = Counter()
    for rec in records:
        entries = fill.get(rec.get('i'))
        if entries is None:
            continue
        stats['asked'] += 1
        n = fill_record(rec, [tuple(e) for e in entries])
        if n:
            stats['filled'] += 1
            stats['entries_added'] += n
    return stats


def main(argv=None):
    ap = argparse.ArgumentParser(description=__doc__.split('\n\n')[0])
    ap.add_argument('--data-js', required=True, help='the file to fill (rewritten in place unless --out)')
    ap.add_argument('--out')
    src = ap.add_mutually_exclusive_group()
    src.add_argument('--export', help='a grades export: fill every embedded record from it')
    src.add_argument('--fill', help='a fill saved by --save-fill: apply it, nothing asked')
    ap.add_argument('--records', help="a run's records file: ask only for its restaurants")
    ap.add_argument('--save-fill', help='write the stored visits used here, for --fill')
    ap.add_argument('--deadline-minutes', type=float, default=10)
    ap.add_argument('--strict', action='store_true', help='fail instead of leaving data.js as it is')
    args = ap.parse_args(argv)
    out = args.out or args.data_js
    try:
        records = dp._load_existing_data_js(args.data_js)
        if not records:
            raise RuntimeError(f'could not read {args.data_js}')
        before = {r['i']: r.get('vg') for r in records if r.get('i')}
        if args.fill:
            with gzip.open(args.fill, 'rt', encoding='utf-8') as f:
                fill = json.load(f)
        elif args.export:
            fill = entries_from_export(args.export, set(before))
        else:
            wanted = {r['i'] for r in records if r.get('i') and needs_history(r)}
            if args.records:
                wanted &= run_ids(args.records)
            print(f'{len(wanted)} embedded restaurants of this run have fewer than {BLEND_DAYS} visits in data.js')
            deadline = time.time() + args.deadline_minutes * 60
            fill = entries_from_d1(wanted, deadline=deadline)
        stats = apply_fill(records, fill)
        if args.save_fill:
            with gzip.open(args.save_fill, 'wt', encoding='utf-8') as f:
                json.dump({k: v for k, v in fill.items() if v}, f, separators=(',', ':'))
        if not stats['filled']:
            print(f'nothing to fill ({dict(stats)}); data.js left as it is')
            if out != args.data_js:
                shutil.copyfile(args.data_js, out)
            return 0
        written = write_through_pipeline(records, out)
        after = {r['i']: r.get('vg') for r in written if r.get('i')}
        moved = Counter((before[i], after[i]) for i in after if i in before and before[i] != after[i])
        print(f"filled {stats['filled']} of {stats['asked']} records asked "
              f"({stats['entries_added']} visits added); {sum(moved.values())} letters moved: "
              + ', '.join(f'{a}->{b} {n}' for (a, b), n in moved.most_common())
              + f'; {len(written)} records written ({len(before) - len(written)} trimmed)')
        return 0
    except Exception as e:  # fail open: a weekly run must not lose data.js over this
        if args.strict:
            raise
        print(f'::warning::history fill skipped: {type(e).__name__}: {e}')
        return 0


if __name__ == '__main__':
    sys.exit(main())
