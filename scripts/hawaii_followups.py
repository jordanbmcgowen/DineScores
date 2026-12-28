#!/usr/bin/env python3
"""
hawaii_followups.py: take Hawaii's stored recheck visits out of the grade.
Stdlib only.

    python3 scripts/hawaii_followups.py --export d1_export.jsonl.gz \\
        --row-ids mhd_probe.json [--seed data/d1_seed_<date>_hawaii_followups.sql.gz] \\
        [--data-js public/data.js --write-data-js]

--export is the per-source history export (export-d1.yml, sources 'Hawaii
Health Dept'); --row-ids the probe's list of every portal row's inspection
id, date and purpose (probe-sources.yml, mhd_slugs soh, mhd_row_ids true),
which says which stored report was a recheck: a report stored before
2026-12-08 does not say so in its type.

Hawaii rechecks a yellow-placard visit within days, and until 2026-12-22 the
recheck was graded as a full inspection, so a place that failed on Monday
read as an A on Wednesday. Jordan's pick of 2026-12-22: a recheck is the
"Corrected" tag (green placard), the reopening clearance after a red one, a
closure when it is red itself, else nothing (_mhd_placard_followups, the same
rule the fetcher applies since). This applies it to what D1 and data.js
already hold:
  - each graded recheck that the rule does not keep is deleted (guarded on
    its id, restaurant and source id), and a green one is written as the
    ungraded follow-up event it is now;
  - a place whose row stood on a deleted recheck takes its newest remaining
    visit (date, score, chips, summaries, link), every touched place is
    re-weighted from what D1 then holds (_d1_reweight_sql, the refresh's own
    rules; a reopening after a red recheck is counted by _d1_reopening_sql);
  - a place with no full visit stored (its last routine visit is older than
    what D1 holds) is left alone and counted: the history load brings its
    visits, and the script is run again on a fresh export after it.
Every statement is guarded, so the seed loads twice safely and leaves alone a
row a refresh rewrote since the export.
"""
import argparse
import gzip
import json
import os
import re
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

SOURCE = 'Hawaii Health Dept'
URL = 'https://inspections.myhealthdepartment.com/soh/inspection/?inspectionID={}'


def set_source(source, slug):
    """Run the cleanup for another placard tenant with the same rule
    (Placer County CA, 'pchd', 2026-12-23)."""
    global SOURCE, URL
    SOURCE = source
    URL = f'https://inspections.myhealthdepartment.com/{slug}/inspection/?inspectionID={{}}'
PLACARD_RE = re.compile(r'(green|yellow|red)\b', re.I)


def load_row_ids(path):
    """{INSPECTIONID: purpose} from the probe's JSON (a list of slugs)."""
    with open(path, encoding='utf-8') as f:
        data = json.load(f)
    out = {}
    for res in data if isinstance(data, list) else [data]:
        for iid, _day, purpose, *_ in res.get('row_ids') or []:
            if iid:
                out[str(iid).strip().upper()] = purpose or ''
    return out


def is_followup(insp, purposes):
    purpose = purposes.get(str(insp.get('source_id') or '').strip().upper(), '')
    return bool(dp.MHD_PLACARD_FOLLOWUP_RE.search(purpose)
                or dp.MHD_PLACARD_FOLLOWUP_RE.search(str(insp.get('inspection_type') or '')))


def color_of(insp):
    m = PLACARD_RE.match(str(insp.get('results') or ''))
    return m.group(1).lower() if m else ''


def listed(insp):
    """The findings a stored report lists (inspector's notes aside): a green
    recheck that still lists one is not the "Corrected" event (2026-12-22)."""
    try:
        vio = json.loads(insp.get('violations') or '[]')
    except (TypeError, ValueError):
        return []
    return dp._mhd_cited_lines([v for v in vio if isinstance(v, (list, tuple)) and len(v) >= 3])


def plan_row(row, purposes):
    """(remove, events, kept) for one exported restaurant: the graded rechecks
    to delete, the follow-up events [(inspection, status)] and the graded
    visits that stay (newest first). The rule is _mhd_placard_followups'."""
    insps = [i for i in row.get('inspections') or []
             if (i.get('inspection_type') or '') != dp.REOPENING_TYPE]
    order = sorted(insps, key=lambda i: (i.get('inspection_date') or '', is_followup(i, purposes)))
    last, remove, events = '', [], []
    for i in order:
        color = color_of(i)
        prior = last
        if color:
            last = color
        if not is_followup(i, purposes) or color == 'red':
            continue
        remove.append(i)
        if color == 'green' and (prior == 'red' or not listed(i)):
            events.append((i, dp.REOPENING_STATUS if prior == 'red' else 'violations_corrected'))
    gone = {id(i) for i in remove}
    kept = sorted((i for i in insps if id(i) not in gone),
                  key=lambda i: (i.get('inspection_date') or '', i.get('id') or ''), reverse=True)
    return remove, events, kept


def one_per_day(kept):
    """[[day, score]] newest first, the lowest score of a day (the grade's
    entries)."""
    days = {}
    for i in kept:
        d, s = i.get('inspection_date') or '', i.get('risk_score')
        if s is None:
            continue
        days[d] = s if d not in days else min(days[d], s)
    return [[d, days[d]] for d in sorted(days, reverse=True)]


def plan(rows, purposes, judgments=None):
    judgments = judgments or {}
    out = {'items': [], 'stats': Counter()}
    for row in rows:
        if (row.get('source') or '') != SOURCE:
            continue
        remove, events, kept = plan_row(row, purposes)
        if not remove:
            continue
        if not kept:
            out['stats']['left alone: no full visit stored'] += 1
            continue
        newest_day = kept[0].get('inspection_date')
        rebuild = None
        if row.get('inspection_date') != newest_day:
            rebuild = cn._rebuild(row, kept, judgments)
        cap, _ = rw.report_cap(kept[0], SOURCE, judgments)
        out['items'].append({'row': row, 'remove': remove, 'events': events, 'kept': kept,
                             'rebuild': rebuild, 'cap': cap, 'history': one_per_day(kept)})
        st = out['stats']
        st['places changed'] += 1
        st['rechecks deleted'] += len(remove)
        st['rows rebuilt from an earlier visit'] += bool(rebuild)
        for _, status in events:
            st[f'event: {status}'] += 1
    return out


def _guard(row):
    q = dp._sql_quote
    g = f"id = {q(row['id'])} AND inspection_date IS {q(row.get('inspection_date'))}"
    if row.get('updated_at'):
        g += f" AND updated_at = {q(row['updated_at'])}"
    return g


def seed_sql(p, now_iso):
    q = dp._sql_quote
    parts, followups, reopenings, caps, ids = [], [], [], {}, []
    for item in p['items']:
        row, rid = item['row'], item['row']['id']
        for i in item['remove']:
            parts.append(f"DELETE FROM inspections WHERE id = {q(i['id'])} AND restaurant_id = {q(rid)} "
                         f"AND source_id = {q(i.get('source_id') or '')};\n")
        for i, status in item['events']:
            rec = {'followup_status': status, 'inspection_date': i.get('inspection_date'),
                   'source_url': URL.format(str(i.get('source_id') or '').strip()),
                   'source_id': i.get('source_id')}
            fu = dp._d1_followup_row(rid, rec)
            if fu:
                followups.append(fu)
            if status == dp.REOPENING_STATUS:
                reopenings.append((rid, rec))
        nb = item['rebuild']
        sets = [f"updated_at = {q(now_iso)}"]
        if nb:
            sets = [f"inspection_date = {q(nb['inspection_date'])}",
                    f"original_score = {q(nb['original_score'])}",
                    f"risk_score = {q(nb['risk_score'])}",
                    f"infractions = {dp._sql_json(nb['infractions'])}",
                    f"summaries = {dp._sql_json(nb['summaries'])}",
                    "source_url = COALESCE((SELECT source_url FROM inspections WHERE id = "
                    f"{q(nb['inspection_id'])}), source_url)"] + sets
        parts.append(f"UPDATE restaurants SET {', '.join(sets)} WHERE {_guard(row)};\n")
        if item['cap']:
            caps[rid] = item['cap']
        ids.append(rid)
    for batch in dp._d1_row_batches(followups):
        parts.append("INSERT INTO inspection_followups (id,restaurant_id,inspection_date,status,source_url) "
                     "VALUES\n" + ',\n'.join(batch) +
                     " ON CONFLICT(id) DO UPDATE SET inspection_date=excluded.inspection_date, "
                     "status=excluded.status, source_url=excluded.source_url;\n")
    inserts, updates, _ = dp._d1_reopening_sql(reopenings, now_iso)
    parts += inserts + updates
    parts += dp._d1_reweight_sql(ids, caps, now_iso)
    for start in range(0, len(ids), dp.D1_RECOUNT_IDS):
        lst = ','.join(q(r) for r in ids[start:start + dp.D1_RECOUNT_IDS])
        parts.append("UPDATE restaurants SET inspection_count = (SELECT COUNT(*) FROM inspections "
                     f"WHERE inspections.restaurant_id = restaurants.id) WHERE id IN ({lst});\n")
    for stmt in parts:
        if len(stmt.encode('utf-8')) >= 100_000:
            raise RuntimeError('statement over the D1 100KB limit')
    return ''.join(parts), len(parts)


def clean_data_js(content, p):
    """(new content, stats): an embedded record of a changed place takes the
    same history, newest visit, tags and grade."""
    head, body = content.split('window.DATA = ', 1)
    recs = json.loads(body.rstrip().rstrip(';'))
    items = {m['row']['id']: m for m in p['items']}
    stats = Counter()
    for rec in recs:
        m = items.get(rec.get('i'))
        if not m:
            continue
        nb = m['rebuild']
        if nb:
            rec['d'], rec['rs'], rec['os'] = nb['inspection_date'], nb['risk_score'], nb['original_score']
            rec['inf'] = list(nb['infractions'])
            # data.js keeps summaries and links within a byte budget: a
            # record that had none gets none (the file sits at its cap)
            if 'vs' in rec:
                rec['vs'] = [dict(s) for s in nb['summaries']]
            if 'url' in rec:
                rec['url'] = URL.format(str(m['kept'][0].get('source_id') or '').strip())
        h = [list(e) for e in m['history']][:dp.MAX_HISTORY]
        rec['h'] = h or [[rec.get('d', ''), rec.get('rs', 0)]]
        rec['ic'] = max(1, len(m['kept']))
        reopen = []
        for i, status in m['events']:
            key = 'ro' if status == dp.REOPENING_STATUS else 'fx'
            day = i.get('inspection_date') or ''
            if day > (rec.get(key) or ''):
                rec[key] = day
            if status == dp.REOPENING_STATUS:
                reopen.append((day, URL.format(i.get('source_id') or ''), SOURCE))
        dp._apply_reopenings(rec, reopen)
        if rec['h'] and dp._h_is_reopening(rec['h'][0]):
            rec['ws'], rec['vg'] = dp.reopening_grade(rec['h'])
            rec.pop('tc', None)
        else:
            rec['ws'] = dp._weighted_from_history(rec['h'])
            cap = m['cap']
            if dp.calculate_vetted_grade(rec.get('rs') or 0) == 'F':
                cap = 'F'
            rec['vg'] = dp.cap_grade(dp.calculate_vetted_grade(rec['ws']), cap)
            if cap == dp.TEXT_CAP_GRADE:
                rec['tc'] = 1
            else:
                rec.pop('tc', None)
        stats['records changed'] += 1
    return head + 'window.DATA = ' + json.dumps(recs, separators=(',', ':'), default=str) + ';\n', stats


def retract_plan(rows, purposes):
    """The "Corrected" events the first seed (2026-12-22, PR #320) wrote for
    green rechecks that still listed findings, read from the export taken
    before it: [(restaurant id, recheck)]. Only places that seed changed
    (at least one full visit stored) got events."""
    out = []
    for row in rows:
        if (row.get('source') or '') != SOURCE:
            continue
        insps = [i for i in row.get('inspections') or []
                 if (i.get('inspection_type') or '') != dp.REOPENING_TYPE]
        order = sorted(insps, key=lambda i: (i.get('inspection_date') or '', is_followup(i, purposes)))
        last, wrong, full = '', [], False
        for i in order:
            color = color_of(i)
            prior = last
            if color:
                last = color
            if not is_followup(i, purposes) or color == 'red':
                full = full or not is_followup(i, purposes) or color == 'red'
                continue
            if color == 'green' and prior != 'red' and listed(i):
                wrong.append(i)
        if wrong and full:
            out += [(row['id'], i) for i in wrong]
    return out


def retract_sql(wrong, chunk_window=None):
    """Guarded deletes of those events; with chunk_window (from, to) also
    every "Corrected" event of a Hawaii recheck dated in that window (a
    history chunk that ran on the first rule; no report text is stored for
    an event, so they cannot be told apart: a true one comes back when the
    window is read again)."""
    q = dp._sql_quote
    parts = []
    for rid, i in wrong:
        rec = {'followup_status': 'violations_corrected', 'inspection_date': i.get('inspection_date'),
               'source_url': URL.format(str(i.get('source_id') or '').strip())}
        row = dp._d1_followup_row(rid, rec)
        if row:
            fid = row[1:].split(',', 1)[0]
            parts.append(f"DELETE FROM inspection_followups WHERE id = {fid} AND restaurant_id = {q(rid)} "
                         f"AND status = 'violations_corrected';\n")
    if chunk_window:
        lo, hi = chunk_window
        # No LIKE: D1 refuses a pattern over 50 bytes ("LIKE or GLOB pattern
        # too complex"), which this prefix is; the seed of 2026-12-23 failed so.
        prefix = URL.split('?', 1)[0]
        parts.append("DELETE FROM inspection_followups WHERE status = 'violations_corrected' "
                     f"AND substr(source_url, 1, {len(prefix)}) = {q(prefix)} "
                     f"AND inspection_date >= {q(lo)} AND inspection_date <= {q(hi)};\n")
    return ''.join(parts)


def retract_data_js(content, wrong, chunk_window=None):
    """An embedded record's "Corrected" tag (`fx`) goes when its day is a
    retracted event's (or in the chunk window), unless another event of
    the place stands on that day."""
    head, body = content.split('window.DATA = ', 1)
    recs = json.loads(body.rstrip().rstrip(';'))
    days = defaultdict(set)
    for rid, i in wrong:
        days[rid].add(i.get('inspection_date') or '')
    n = 0
    for rec in recs:
        fx = rec.get('fx')
        if not fx or rec.get('s') != 'HI':
            continue
        in_window = bool(chunk_window) and chunk_window[0] <= fx <= chunk_window[1]
        if fx in days.get(rec.get('i'), ()) or in_window:
            rec.pop('fx')
            n += 1
    return head + 'window.DATA = ' + json.dumps(recs, separators=(',', ':'), default=str) + ';\n', n


def load_judgments(rows, cache_dir):
    need = set()
    for row in rows:
        for i in row.get('inspections') or []:
            for v in rw._report_lines(i) or []:
                need.add(jr.normalize_text(str(v[2])))
    cache = jr.JudgmentCache(cache_dir).load()
    out = {}
    for nt in need:
        rec = cache.get(jr.judgment_key(nt))
        j = jr.judgment_from_record(rec) if rec else None
        if j:
            out[nt] = j
    return out


def main(argv=None):
    ap = argparse.ArgumentParser(description=__doc__.split('\n\n')[0])
    ap.add_argument('--export', required=True)
    ap.add_argument('--row-ids', required=True)
    ap.add_argument('--cache-dir', default=jr.CACHE_DIR)
    ap.add_argument('--seed', default=None)
    ap.add_argument('--data-js', default=None)
    ap.add_argument('--write-data-js', action='store_true')
    ap.add_argument('--retract', action='store_true',
                    help='write only the deletes of the "Corrected" events the first seed put on '
                         'green rechecks that still listed findings (the export must predate it)')
    ap.add_argument('--chunk-window', default=None,
                    help='with --retract: FROM..TO, also every Hawaii "Corrected" event dated in it')
    ap.add_argument('--source', default=SOURCE,
                    help="the source label (default Hawaii's; Placer County: 'Placer County Health Dept')")
    ap.add_argument('--slug', default='soh', help="the portal slug in the record links (Placer: 'pchd')")
    args = ap.parse_args(argv)
    set_source(args.source, args.slug)

    header, rows = cn.load_export(args.export)
    purposes = load_row_ids(args.row_ids)
    if args.retract:
        window = tuple(args.chunk_window.split('..')) if args.chunk_window else None
        wrong = retract_plan(rows, purposes)
        print(f"{len(wrong)} \"Corrected\" events on rechecks that still listed findings, "
              f"{len({r for r, _ in wrong})} places" + (f"; plus every event dated {window[0]}..{window[1]}"
                                                        if window else ''))
        if args.seed:
            sql = retract_sql(wrong, window)
            with gzip.open(args.seed, 'wt', encoding='utf-8') as f:
                f.write("-- Hawaii: a green recheck that still lists findings is not \"Corrected\" "
                        f"(Jordan, 2026-12-22); export {header.get('exported_at')}. Safe to load twice.\n")
                f.write(sql)
            print(f'wrote {sql.count(chr(10))} statements to {args.seed}')
        if args.data_js:
            with open(args.data_js, encoding='utf-8') as f:
                content = f.read()
            new_content, n = retract_data_js(content, wrong, window)
            print(f'data.js: {n} "Corrected" tags removed')
            if args.write_data_js and n:
                with open(args.data_js, 'w', encoding='utf-8') as f:
                    f.write(new_content)
                print('data.js written')
        return 0
    judgments = load_judgments(rows, args.cache_dir)
    p = plan(rows, purposes, judgments)
    print(f"{len(rows)} restaurants in the export taken {header.get('exported_at')}; "
          f"{len(purposes)} portal rows with a purpose")
    for k, v in sorted(p['stats'].items()):
        print(f'  {k}: {v}')
    if args.seed:
        now_iso = datetime.now(timezone.utc).isoformat()
        sql, n = seed_sql(p, now_iso)
        with gzip.open(args.seed, 'wt', encoding='utf-8') as f:
            f.write(f"-- {SOURCE}: rechecks out of the grade (Jordan, 2026-12-22): {p['stats']['rechecks deleted']} "
                    f"graded rechecks at {p['stats']['places changed']} places; export "
                    f"{header.get('exported_at')}.\n")
            f.write('-- Guarded: safe to load twice; a row rewritten since the export is left alone.\n')
            f.write(sql)
        print(f'wrote {n} statements to {args.seed}')
    if args.data_js:
        with open(args.data_js, encoding='utf-8') as f:
            content = f.read()
        new_content, stats = clean_data_js(content, p)
        print('data.js: ' + (', '.join(f'{k} {v}' for k, v in sorted(stats.items())) or 'nothing to change'))
        if args.write_data_js:
            with open(args.data_js, 'w', encoding='utf-8') as f:
                f.write(new_content)
            print('data.js written')


if __name__ == '__main__':
    sys.exit(main())
