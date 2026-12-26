#!/usr/bin/env python3
"""
unscored_null_cleanup.py: remove the stored portal visits that were never
scored (a row with no score on a tenant that scores its visits) and Fort
Worth's child care sanitation and lodging inspections, then re-weight the
places they touched. Stdlib only.

    python3 scripts/unscored_null_cleanup.py --export d1_export.jsonl.gz \\
        [--check DIR] [--seed data/d1_seed_<date>_unscored_null_cleanup.sql.gz] \\
        [--data-js public/data.js --write-data-js]

--export is a per-source history export (export-d1.yml with `sources`): every
restaurant row of the sources with every stored inspection.

Until 2026-12-25 a MyHealthDepartment row with NO published score on a tenant
that scores its visits ('100', 'tx-demerit', 'points', 'neg-points') shipped
at a placeholder risk of 70 when its report page was never read (the
search-only history loads of 2024 to July 2026: a C with nothing cited) and at
a made-up 100 when the page listed nothing (an unscored complaint or follow-up
visit read as a clean A). The reader now treats it like a published 0
(`unscored_zero` in _fetch_mhd_jurisdiction_api): graded from its findings,
left out when it has none. Fort Worth's 'Child Care Facility', 'Childcare
Tier N' and 'Hotels/Motels' inspections are not food inspections and the
config now leaves them out (DFW_FW_NON_FOOD_TYPE_RE).

What changes:
  - A stored inspection goes when it is one of those: no score and no line
    (never a counted reopening, type 'Reopening'), or a Fort Worth non-food
    form whatever its score. An unscored visit WITH lines stays: the reader
    graded it from them, as it does now.
  - A restaurant whose every stored inspection goes is deleted with them,
    guarded in SQL (a place that gained any other inspection since stays).
  - Any other place loses those inspections; when its row stood on a removed
    visit's day it is rebuilt from its newest remaining day (date, score,
    findings chips and summaries), guarded on the exported row; then every
    such place is re-weighted from what D1 holds with the refresh's own
    statements (`_d1_reweight_sql`, follow-ups and reopenings included).
  - recent_lows rows of removed visits go; inspection_count is recounted.
Loading the seed twice changes nothing more. --check runs the seed on a
SQLite copy of the export and reports every letter that moves. The same
records change in data.js (written through write_data_js, which re-grades).
"""
import argparse
import gzip
import json
import os
import re
import sqlite3
import sys
from collections import Counter, defaultdict
from datetime import datetime, timezone

HERE = os.path.dirname(os.path.abspath(__file__))
REPO = os.path.dirname(HERE)
sys.path.insert(0, REPO)
sys.path.insert(0, HERE)

import dinescores_pipeline as dp   # noqa: E402
import jev_reader as jr            # noqa: E402
import co_nonfood as cn            # noqa: E402
import d1_reweight as rw           # noqa: E402

IDS_PER_STATEMENT = 300
FW_SOURCE = 'Fort Worth Health Dept'
FW_NON_FOOD_RE = re.compile(dp.DFW_FW_NON_FOOD_TYPE_RE)
FW_NON_FOOD_SQL = ("(inspection_type LIKE 'Hotels/Motels%' OR inspection_type LIKE 'Hotel/Motel%' "
                   "OR inspection_type LIKE 'Child Care Facility%' OR inspection_type LIKE 'Childcare Tier%')")
EMPTY_SQL = ("(original_score IS NULL AND COALESCE(violations, '') IN ('', '[]', 'null') "
             "AND COALESCE(inspection_type, '') != 'Reopening')")


def scored_sources():
    """Source labels of the portal tenants that score their visits."""
    out = set()
    for key, cfg in list(dp.DFW_JURISDICTIONS.items()) + list(dp.MHD_METRO_JURISDICTIONS.items()):
        if cfg.get('score_scale', '100') in dp.MHD_TRUSTED_SCORE_SCALES:
            out.add(f"{cfg['display_name']} Health Dept")
    return out


SOURCES = frozenset(scored_sources())
# Plano's event-vendor booths ('... (Temp)') have their own cleanup (PR 400,
# thread "Remove Plano event vendors from listings"): left to it here, so the
# two seeds never count the same place.
EVENT_NAME_RE = re.compile(dp.DFW_EVENT_EXCLUDE['establishmentName'])


def _lines(insp):
    raw = insp.get('violations')
    if isinstance(raw, list):
        vio = raw
    else:
        try:
            vio = json.loads(raw or '[]') or []
        except ValueError:
            return []
    return [v for v in vio if isinstance(v, (list, tuple)) and len(v) >= 3 and str(v[2]).strip()]


def verdict(source, insp):
    """'empty' (no score, nothing cited), 'nonfood' (a Fort Worth child care
    or lodging form) or '' (keep) for one stored inspection."""
    if source not in SOURCES:
        return ''
    itype = insp.get('inspection_type') or ''
    if source == FW_SOURCE and FW_NON_FOOD_RE.search(itype):
        return 'nonfood'
    if (insp.get('original_score') is None and not _lines(insp)
            and itype != dp.REOPENING_TYPE and not str(insp.get('id') or '').endswith('_reopen')):
        return 'empty'
    return ''


def _day_worst(insps):
    """The day's worst report (the one the row stands on)."""
    return min(insps, key=lambda i: (i.get('risk_score') if i.get('risk_score') is not None else 999))


def rebuild(row, kept, judgments):
    """The row as the weekly run writes it from its newest remaining day: that
    day's worst report, and the text cap of the day's reports as the weekly run
    reads them (Jev's cached decision, else the regex; dead or trapped pests
    alone a C at best, live pests, droppings or sewage an F)."""
    newest = kept[0].get('inspection_date')
    day = [i for i in kept if i.get('inspection_date') == newest]
    worst = _day_worst(day)
    order = [worst] + [i for i in kept if i is not worst]
    nb = cn._rebuild(row, order, judgments)
    nb['risk_score'] = worst.get('risk_score')
    caps = [rw.report_cap(i, row.get('source') or '', judgments)[0] for i in day]
    cap = 'F' if 'F' in caps else ('C' if 'C' in caps else None)
    vg = dp.calculate_vetted_grade(nb['weighted_score'] or 0)
    if (nb['risk_score'] or 0) < 70:
        vg = 'F'
    nb['vetted_grade'] = dp.cap_grade(vg, cap)
    nb['text_cap'] = cap
    return nb


def plan(rows, judgments=None):
    judgments = judgments or {}
    out = {'delete': [], 'mixed': [], 'stats': Counter(), 'by_source': defaultdict(Counter),
           'only_kinds': Counter()}
    for row in rows:
        src = row.get('source') or ''
        insps = sorted(row.get('inspections') or [], key=lambda i: i.get('inspection_date') or '',
                       reverse=True)
        verdicts = [verdict(src, i) for i in insps]
        if not any(verdicts):
            continue
        if EVENT_NAME_RE.search(row.get('name') or ''):
            out['stats']['event-vendor places left to their own cleanup'] += 1
            continue
        gone = [i for i, v in zip(insps, verdicts) if v]
        for v in verdicts:
            if v:
                out['stats'][f'inspections removed: {v}'] += 1
                out['by_source'][src][f'inspections: {v}'] += 1
        if all(verdicts):
            out['delete'].append({'row': row, 'remove': gone})
            out['stats']['restaurants deleted'] += 1
            out['by_source'][src]['restaurants deleted'] += 1
            out['by_source'][src][f"deleted, graded {row.get('vetted_grade')}"] += 1
            for i in gone:
                out['only_kinds'][(src, (i.get('inspection_type') or '').split(' (')[0])] += 1
            continue
        kept = [i for i, v in zip(insps, verdicts) if not v]
        removed_days = {i.get('inspection_date') for i in gone}
        item = {'row': row, 'remove': gone, 'kept': kept, 'rebuild': None}
        if row.get('inspection_date') in removed_days or row.get('inspection_date') != kept[0].get('inspection_date'):
            item['rebuild'] = rebuild(row, kept, judgments)
        out['mixed'].append(item)
        out['stats']['restaurants kept, re-weighted'] += 1
        out['by_source'][src]['restaurants re-weighted'] += 1
        if item['rebuild']:
            out['stats']['rows rebuilt from their newest remaining day'] += 1
    return out


def _chunks(items, n=IDS_PER_STATEMENT):
    for i in range(0, len(items), n):
        yield items[i:i + n]


def _removable_sql():
    return f"({EMPTY_SQL} OR (r_src = {dp._sql_quote(FW_SOURCE)} AND {FW_NON_FOOD_SQL}))"


def seed_statements(p, now_iso):
    q = dp._sql_quote
    sources = ','.join(q(s) for s in sorted(SOURCES))
    fw = q(FW_SOURCE)
    # an inspection that may go, given its restaurant's source
    removable = (f"({EMPTY_SQL} OR ((SELECT source FROM restaurants rr WHERE rr.id = inspections.restaurant_id) "
                 f"= {fw} AND {FW_NON_FOOD_SQL}))")
    parts = []
    gone_ids = sorted({i['id'] for item in p['delete'] + p['mixed'] for i in item['remove']})
    for chunk in _chunks(gone_ids):
        lst = ','.join(q(i) for i in chunk)
        parts.append(f"DELETE FROM recent_lows WHERE inspection_id IN ({lst});\n")
    ids = sorted(item['row']['id'] for item in p['delete'])
    for chunk in _chunks(ids):
        lst = ','.join(q(i) for i in chunk)
        parts.append(
            f"DELETE FROM restaurants WHERE id IN ({lst}) AND source IN ({sources}) "
            f"AND NOT EXISTS (SELECT 1 FROM inspections WHERE inspections.restaurant_id = restaurants.id "
            f"AND NOT ({EMPTY_SQL} OR (restaurants.source = {fw} AND {FW_NON_FOOD_SQL})));\n")
    for chunk in _chunks(ids):
        lst = ','.join(q(i) for i in chunk)
        parts.append(
            f"DELETE FROM inspections WHERE restaurant_id IN ({lst}) "
            f"AND NOT EXISTS (SELECT 1 FROM restaurants WHERE restaurants.id = inspections.restaurant_id);\n")
    mixed_gone = sorted(i['id'] for item in p['mixed'] for i in item['remove'])
    for chunk in _chunks(mixed_gone):
        lst = ','.join(q(i) for i in chunk)
        parts.append(f"DELETE FROM inspections WHERE id IN ({lst}) AND {removable};\n")
    for item in p['mixed']:
        row, nb = item['row'], item['rebuild']
        if not nb:
            continue
        guard = (f"id = {q(row['id'])} AND inspection_date IS {q(row.get('inspection_date'))} "
                 f"AND updated_at IS {q(row.get('updated_at'))}")
        parts.append(
            "UPDATE restaurants SET "
            f"inspection_date = {q(nb['inspection_date'])}, original_score = {q(nb['original_score'])}, "
            f"risk_score = {q(nb['risk_score'])}, weighted_score = {q(nb['weighted_score'])}, "
            f"vetted_grade = {q(nb['vetted_grade'])}, infractions = {dp._sql_json(nb['infractions'])}, "
            f"summaries = {dp._sql_json(nb['summaries'])}, "
            f"source_url = COALESCE((SELECT source_url FROM inspections WHERE id = {q(nb['inspection_id'])}), "
            f"source_url), updated_at = {q(now_iso)} WHERE {guard};\n")
    mixed_ids = sorted(item['row']['id'] for item in p['mixed'])
    for chunk in _chunks(mixed_ids):
        lst = ','.join(q(i) for i in chunk)
        count = "(SELECT COUNT(*) FROM inspections WHERE inspections.restaurant_id = restaurants.id)"
        parts.append(f"UPDATE restaurants SET inspection_count = {count} WHERE id IN ({lst}) "
                     f"AND inspection_count IS NOT {count};\n")
    parts += dp._d1_reweight_sql(mixed_ids, {}, now_iso, file_wrote_rows=False)
    for stmt in parts:
        if len(stmt.encode('utf-8')) >= 100_000:
            raise RuntimeError('statement over the D1 100KB limit')
    return parts


# ─── CHECK: the seed on a SQLite copy of the export ─────────────────────────

def build_sqlite(rows, path):
    if os.path.exists(path):
        os.remove(path)
    db = sqlite3.connect(path)
    db.executescript(
        "CREATE TABLE restaurants (id TEXT PRIMARY KEY, name TEXT, city TEXT, state TEXT, source TEXT, "
        "inspection_date TEXT, original_score INTEGER, risk_score INTEGER, weighted_score INTEGER, "
        "vetted_grade TEXT, infractions TEXT, summaries TEXT, source_url TEXT, inspection_count INTEGER, "
        "updated_at TEXT);"
        "CREATE TABLE inspections (id TEXT PRIMARY KEY, restaurant_id TEXT, inspection_date TEXT, "
        "risk_score INTEGER, original_score INTEGER, inspection_type TEXT, results TEXT, violations TEXT, "
        "source_id TEXT, source_url TEXT);"
        "CREATE TABLE recent_lows (inspection_id TEXT PRIMARY KEY, restaurant_id TEXT, city TEXT, "
        "state TEXT, inspection_date TEXT, added_at TEXT);")
    for row in rows:
        db.execute('INSERT INTO restaurants VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)',
                   (row['id'], row.get('name'), row.get('city'), row.get('state'), row.get('source'),
                    row.get('inspection_date'), row.get('original_score'), row.get('risk_score'),
                    row.get('weighted_score'), row.get('vetted_grade'), None, None, None,
                    row.get('inspection_count'), row.get('updated_at')))
        for i in row.get('inspections') or []:
            v = i.get('violations')
            db.execute('INSERT INTO inspections VALUES (?,?,?,?,?,?,?,?,?,?)',
                       (i['id'], row['id'], i.get('inspection_date'), i.get('risk_score'),
                        i.get('original_score'), i.get('inspection_type'), i.get('results'),
                        v if isinstance(v, str) or v is None else json.dumps(v), i.get('source_id'), None))
    db.execute('CREATE INDEX idx_insp_rest ON inspections(restaurant_id, inspection_date)')
    db.commit()
    return db


def check(rows, statements, out_dir):
    os.makedirs(out_dir, exist_ok=True)
    db = build_sqlite(rows, os.path.join(out_dir, 'export.sqlite'))
    before = {rid: (src, vg) for rid, src, vg in db.execute('SELECT id, source, vetted_grade FROM restaurants')}
    for stmt in statements:
        db.execute(stmt)
    db.commit()
    after = {rid: vg for rid, vg in db.execute('SELECT id, vetted_grade FROM restaurants')}
    moves, by_source, deleted = Counter(), defaultdict(Counter), Counter()
    for rid, (src, vg0) in before.items():
        if rid not in after:
            deleted[(src, vg0)] += 1
            continue
        if after[rid] != vg0:
            moves[(vg0, after[rid])] += 1
            by_source[src][(vg0, after[rid])] += 1
    changes = db.total_changes
    for stmt in statements:
        db.execute(stmt)
    second = db.total_changes - changes
    db.close()
    return moves, by_source, deleted, second


def report(p, moves, by_source, deleted, second, header):
    lines = ['# Unscored visits and Fort Worth non-food forms: the cleanup on a copy of the export', '',
             f"Export taken {header.get('exported_at')}, sources {', '.join(header.get('sources') or [])}", '']
    for k, v in sorted(p['stats'].items()):
        lines.append(f'- {k}: {v:,}')
    lines += ['', '| Source | What goes |', '| --- | --- |']
    for src, c in sorted(p['by_source'].items()):
        lines.append(f"| {src} | {', '.join(f'{k} {v:,}' for k, v in sorted(c.items()))} |")
    lines += ['', f'Letters that move on places that stay: {sum(moves.values()):,}', '']
    for (a, b), n in moves.most_common():
        lines.append(f'- {a} to {b}: {n:,}')
    lines += ['', '| Source | Letters moved |', '| --- | --- |']
    for src, c in sorted(by_source.items(), key=lambda kv: -sum(kv[1].values())):
        lines.append(f"| {src} | {', '.join(f'{a} to {b} {n:,}' for (a, b), n in c.most_common())} |")
    lines += ['', 'Places deleted, by the letter they showed:', '']
    for (src, vg), n in sorted(deleted.items()):
        lines.append(f'- {src} {vg}: {n:,}')
    lines += ['', 'Places deleted, by the kind of visit they held:', '']
    for (src, kind), n in p['only_kinds'].most_common(20):
        lines.append(f'- {src}, {kind}: {n:,} visits')
    lines += ['', f'Rows a second load changes: {second}']
    return '\n'.join(lines) + '\n'


# ─── data.js ────────────────────────────────────────────────────────────────

def clean_data_js(records, p):
    """Records of deleted places leave; a kept place's record loses the
    removed days from its history (rebuilt from its newest remaining day when
    the record stood on a removed one). Returns (records, stats); the caller
    writes them through write_data_js, which re-grades every record."""
    gone = {item['row']['id'] for item in p['delete']}
    mixed = {item['row']['id']: item for item in p['mixed']}
    stats = Counter()
    out = []
    for rec in records:
        rid = rec.get('i')
        if rid in gone:
            stats['records removed'] += 1
            continue
        item = mixed.get(rid)
        if item:
            kept_days = defaultdict(list)
            for i in item['kept']:
                kept_days[i.get('inspection_date')].append(i.get('risk_score'))
            removed = {i.get('inspection_date') for i in item['remove']}
            h = []
            for e in rec.get('h') or []:
                if not e or e[0] not in removed or dp._h_is_reopening(e):
                    h.append(e)
                elif kept_days.get(e[0]):
                    h.append([e[0], min(s for s in kept_days[e[0]] if s is not None)] + list(e[2:]))
            nb = item['rebuild']
            if nb and rec.get('d') != nb['inspection_date']:
                rec['d'], rec['rs'], rec['os'] = nb['inspection_date'], nb['risk_score'], nb['original_score']
                rec['inf'] = list(nb['infractions'])
                if 'vs' in rec or nb['summaries']:
                    rec['vs'] = [dict(s) for s in nb['summaries']]
                stats['records rebuilt'] += 1
            elif nb:
                rec['rs'] = nb['risk_score']
            if not h or h[0][0] != rec.get('d'):
                h = [[rec.get('d'), rec.get('rs')]] + [e for e in h if e and e[0] != rec.get('d')]
            rec['h'] = h
            rec['ic'] = len({i.get('inspection_date') for i in item['kept']}) or 1
            for k in ('ro', 'fx'):
                if rec.get(k) and rec[k] in removed:
                    rec.pop(k)
            stats['records re-weighted'] += 1
        out.append(rec)
    return out, stats


def load_affected(path):
    """(header, rows, total): the export streamed, keeping only the rows with
    an inspection to remove (an export of every scored tenant is ~73k rows
    with their whole history; the rest change nothing)."""
    rows, total = [], 0
    with gzip.open(path, 'rt', encoding='utf-8') as f:
        header = json.loads(f.readline())
        if not header.get('history'):
            raise SystemExit('this needs the per-source history export (export-d1.yml with `sources`)')
        for line in f:
            if not line.strip():
                continue
            total += 1
            row = json.loads(line)
            src = row.get('source') or ''
            if src in SOURCES and any(verdict(src, i) for i in row.get('inspections') or []):
                rows.append(row)
    return header, rows, total


def load_judgments(rows, cache_dir):
    """Jev's cached judgments of the affected rows' lines only: the whole cache
    (hundreds of MB gzipped) does not fit in memory beside the export. Files
    are read in name order and a later file wins, as JudgmentCache.load does."""
    wanted = {}
    for row in rows:
        for i in row.get('inspections') or []:
            for v in _lines(i):
                nt = jr.normalize_text(str(v[2]))
                if nt:
                    wanted[jr.judgment_key(nt)] = nt
    found = {}
    if os.path.isdir(cache_dir):
        for name in sorted(os.listdir(cache_dir)):
            if not name.endswith('.jsonl.gz'):
                continue
            try:
                with gzip.open(os.path.join(cache_dir, name), 'rt', encoding='utf-8') as f:
                    for line in f:
                        k = None
                        for head in ('{"k":"', '{"k": "'):
                            if line.startswith(head):
                                k = line[len(head):len(head) + 80].split('"', 1)[0]
                                break
                        if k is not None and k not in wanted:
                            continue
                        try:
                            rec = json.loads(line)
                        except ValueError:
                            continue
                        if rec.get('k') in wanted and isinstance(rec.get('a'), dict):
                            found[rec['k']] = rec
            except (OSError, EOFError):
                continue
    judgments = {}
    for k, rec in found.items():
        j = jr.judgment_from_record(rec)
        if j:
            judgments[wanted[k]] = j
    return judgments


def main(argv=None):
    ap = argparse.ArgumentParser(description=__doc__.split('\n\n')[0])
    ap.add_argument('--export', required=True)
    ap.add_argument('--cache-dir', default=jr.CACHE_DIR)
    ap.add_argument('--check', default=None, help='directory for the SQLite check and its report.md')
    ap.add_argument('--seed', default=None)
    ap.add_argument('--data-js', default=None)
    ap.add_argument('--write-data-js', action='store_true')
    args = ap.parse_args(argv)

    header, rows, total = load_affected(args.export)
    judgments = load_judgments(rows, args.cache_dir)
    p = plan(rows, judgments)
    print(f"{total:,} restaurants in the export taken {header.get('exported_at')}, "
          f"{len(rows):,} with something to remove")
    for k, v in sorted(p['stats'].items()):
        print(f'  {k}: {v:,}')
    now_iso = datetime.now(timezone.utc).replace(microsecond=0).isoformat()
    statements = seed_statements(p, now_iso)
    if args.check:
        moves, by_source, deleted, second = check(rows, statements, args.check)
        text = report(p, moves, by_source, deleted, second, header)
        with open(os.path.join(args.check, 'report.md'), 'w') as f:
            f.write(text)
        print(f"letters that move: {sum(moves.values()):,} {dict(moves.most_common())}; "
              f"places deleted {sum(deleted.values()):,}; a second load changes {second} rows; "
              f"report in {args.check}/report.md")
    if args.seed:
        with gzip.open(args.seed, 'wt', encoding='utf-8') as f:
            f.write(f"-- Unscored portal visits and Fort Worth child care / lodging forms removed "
                    f"(scripts/unscored_null_cleanup.py); export {header.get('exported_at')}.\n"
                    f"-- {p['stats'].get('restaurants deleted', 0)} places deleted, "
                    f"{p['stats'].get('restaurants kept, re-weighted', 0)} re-weighted. Guarded: safe to load twice.\n")
            for stmt in statements:
                f.write(stmt)
        print(f'wrote {len(statements)} statements to {args.seed}')
    if args.data_js:
        records = dp._load_existing_data_js(args.data_js)
        new, stats = clean_data_js(records, p)
        print('data.js: ' + (', '.join(f'{k} {v}' for k, v in sorted(stats.items())) or 'nothing to change'))
        if args.write_data_js and stats:
            import d1_fill_history as fh
            before = {r['i']: r.get('vg') for r in records}
            written = fh.write_through_pipeline(new, args.data_js)
            moved = Counter((before.get(r['i']), r.get('vg')) for r in written
                            if r['i'] in before and before[r['i']] != r.get('vg'))
            print(f'data.js written: {len(written):,} records; letters moved {dict(moved.most_common())}')
    return 0


if __name__ == '__main__':
    sys.exit(main())
