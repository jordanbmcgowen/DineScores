#!/usr/bin/env python3
"""
sacramento_followups.py: take Sacramento's stored follow-up visits out of the
grade. Stdlib only.

    python3 scripts/sacramento_followups.py --export d1_export.jsonl.gz \\
        [--seed data/d1_seed_<date>_sacramento_followups.sql.gz] \\
        [--data-js public/data.js --write-data-js]

--export is the per-source history export (export-d1.yml, sources
'Sacramento County Open Data').

Until 2026-12-24 Sacramento shipped from the county's open layer
(fetch_sacramento): every listed visit graded on a made-up score for its
result word, so a follow-up that read PASS was a 100 a few days after the
visit that earned it. The owner's pick of 2026-12-24 ("Grade on the
findings") switched the county to its own reports (the SACRAMENTO ON THE
PORTAL section of the pipeline), where a follow-up never lifts a grade (the
owner's Hawaii rule of 2026-12-22). This applies that rule to what D1 and
data.js already hold from the layer (source_id 'sac_...'):
  - a follow-up of an inspection is deleted unless it closed the place; after
    a closure the first follow-up that is not one is written as the
    'cleared_to_reopen' follow-up (the reopening that counts as a C, the
    owner's rule of 2026-12-10), and one that finds the place still closed is
    deleted;
  - a visit whose result is a reinstatement of the permit is that reopening
    too, never a graded visit;
  - a place whose row stood on a deleted visit takes its newest remaining one
    (date, score, chips, summaries), and every touched place is re-weighted
    from what D1 then holds (_d1_reweight_sql, the refresh's own rules);
  - a place with no graded visit left is left as it is and counted.
Left as stored: permit visits ('INITIAL/PERMIT (EH)': an opening visit, and
a food truck's yearly permit inspection), attempted visits and the
follow-ups of those. The new reader ships none of them, but taking them out
would grade a truck on a visit of two years ago.
The kept visits keep the layer's scores until the history is read again from
the county's reports. Every statement is guarded, so the seed loads twice
safely and leaves alone a row a refresh rewrote since the export.
"""
import argparse
import gzip
import json
import os
import sys
from collections import Counter
from datetime import datetime, timezone

HERE = os.path.dirname(os.path.abspath(__file__))
REPO = os.path.dirname(HERE)
sys.path.insert(0, REPO)
sys.path.insert(0, HERE)

import dinescores_pipeline as dp   # noqa: E402
import co_nonfood as cn            # noqa: E402
import d1_reweight as rw           # noqa: E402
import hawaii_followups as hf      # noqa: E402

SOURCE = dp.SACP_OLD_SOURCE
PREFIX = 'sac_'


def of_layer(insp):
    return str(insp.get('source_id') or '').startswith(PREFIX)


def read(insp):
    """(class, follow-up?, closed?, reinstated?) of one stored visit of the
    layer, from its type and result."""
    kind = str(insp.get('inspection_type') or '').upper()
    result = str(insp.get('results') or '').upper()
    return (dp._sacp_visit_class(kind, result), 'FOLLOW' in kind, result in dp.SACP_CLOSED_RESULTS,
            bool(dp.SACP_REINSTATED_RE.search(result)))


def plan_row(row):
    """(remove, events, kept) for one exported restaurant: the layer's visits
    to delete, the reopenings [(visit, status)] and the visits that stay
    (newest first)."""
    insps = [i for i in row.get('inspections') or []
             if (i.get('inspection_type') or '') != dp.REOPENING_TYPE]
    order = sorted(insps, key=lambda i: (i.get('inspection_date') or '', of_layer(i) and read(i)[1],
                                         i.get('id') or ''))
    closed_now, last, remove, events = False, '', [], []
    for i in order:
        if not of_layer(i):
            # a visit already read from the county's reports
            closed_now, last = str(i.get('results') or '').upper() in dp.SACP_CLOSED_RESULTS, 'visit'
            continue
        cls, followup, closed, reinstated = read(i)
        if reinstated:
            remove.append(i)
            events.append((i, dp.REOPENING_STATUS))
            closed_now = False
        elif not followup:
            # an inspection; or a permit or attempted visit, left as stored
            last = cls
            if cls == 'visit':
                closed_now = closed
        elif cls == 'none' or last == 'none':
            last = 'none'                       # the follow-up of a permit visit: left as stored
        elif closed and not closed_now:
            closed_now, last = True, 'visit'    # a follow-up that closed the place stays
        else:
            remove.append(i)
            if not closed and closed_now:
                events.append((i, dp.REOPENING_STATUS))
                closed_now = False
    gone = {id(i) for i in remove}
    kept = sorted((i for i in insps if id(i) not in gone),
                  key=lambda i: (i.get('inspection_date') or '', i.get('id') or ''), reverse=True)
    return remove, events, kept


def plan(rows, judgments=None):
    judgments = judgments or {}
    out = {'items': [], 'stats': Counter()}
    for row in rows:
        if (row.get('source') or '') != SOURCE:
            continue
        remove, events, kept = plan_row(row)
        if not remove:
            continue
        st = out['stats']
        if not any(i.get('risk_score') is not None for i in kept):
            st['left alone: no graded visit stored'] += 1
            continue
        rebuild = None
        if row.get('inspection_date') != kept[0].get('inspection_date'):
            rebuild = cn._rebuild(row, kept, judgments)
        cap, _ = rw.report_cap(kept[0], SOURCE, judgments)
        out['items'].append({'row': row, 'remove': remove, 'events': events, 'kept': kept,
                             'rebuild': rebuild, 'cap': cap, 'history': hf.one_per_day(kept)})
        st['places changed'] += 1
        st['rows rebuilt from an earlier visit'] += bool(rebuild)
        for i in remove:
            _cls, _followup, closed, reinstated = read(i)
            st['deleted: ' + ('a reinstatement (kept as the reopening)' if reinstated
                              else 'a follow-up that found the place still closed' if closed
                              else 'a follow-up')] += 1
        st['visits deleted'] += len(remove)
        st['reopenings written'] += len(events)
    return out


def _event(rid, insp):
    return {'followup_status': dp.REOPENING_STATUS, 'inspection_date': insp.get('inspection_date'),
            'source_url': dp.SACP_PAGE, 'source_id': f"{insp.get('source_id') or ''}_reopen"}


def seed_sql(p, now_iso):
    q = dp._sql_quote
    parts, followups, reopenings, caps, ids = [], [], [], {}, []
    for item in p['items']:
        row, rid = item['row'], item['row']['id']
        for i in item['remove']:
            parts.append(f"DELETE FROM inspections WHERE id = {q(i['id'])} AND restaurant_id = {q(rid)} "
                         f"AND source_id = {q(i.get('source_id') or '')};\n")
        for i, _status in item['events']:
            rec = _event(rid, i)
            fu = dp._d1_followup_row(rid, rec)
            if fu:
                followups.append(fu)
            reopenings.append((rid, rec))
        nb = item['rebuild']
        sets = [f"updated_at = {q(now_iso)}"]
        if nb:
            sets = [f"inspection_date = {q(nb['inspection_date'])}",
                    f"original_score = {q(nb['original_score'])}",
                    f"risk_score = {q(nb['risk_score'])}",
                    f"infractions = {dp._sql_json(nb['infractions'])}",
                    f"summaries = {dp._sql_json(nb['summaries'])}"] + sets
        parts.append(f"UPDATE restaurants SET {', '.join(sets)} WHERE {hf._guard(row)};\n")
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
    same history, newest visit, reopenings and grade."""
    head, body = content.split('window.DATA = ', 1)
    recs = json.loads(body.rstrip().rstrip(';'))
    items = {m['row']['id']: m for m in p['items']}
    stats = Counter()
    for rec in recs:
        m = items.get(rec.get('i'))
        if not m:
            continue
        before = rec.get('vg')
        nb = m['rebuild']
        if nb:
            rec['d'], rec['rs'], rec['os'] = nb['inspection_date'], nb['risk_score'], nb['original_score']
            rec['inf'] = list(nb['infractions'])
            for key in ('pv', 'pfv', 'cv', 'tv'):
                rec[key] = 0
            # data.js keeps summaries within a byte budget: a record that had
            # none gets none (the file sits at its cap)
            if 'vs' in rec:
                rec['vs'] = [dict(s) for s in nb['summaries']]
        # the file sits at its size cap: no more entries than the record
        # held (the grade blends the newest three)
        keep = min(dp.MAX_HISTORY, max(3, len(rec.get('h') or ())))
        h = [list(e) for e in m['history']][:keep]
        rec['h'] = h or [[rec.get('d', ''), rec.get('rs', 0)]]
        rec['ic'] = max(1, len(m['kept']))
        reopen = []
        for i, _status in m['events']:
            day = i.get('inspection_date') or ''
            if day > (rec.get('ro') or ''):
                rec['ro'] = day
            reopen.append((day, dp.SACP_PAGE, SOURCE))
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
        if before != rec.get('vg'):
            stats[f'letter {before} to {rec.get("vg")}'] += 1

    def render():
        return head + 'window.DATA = ' + json.dumps(recs, separators=(',', ':'), default=str) + ';\n'

    # The file sits at its size cap and must not grow past it: the rebuilt
    # summaries (the layer's violation titles, replaced when the place is
    # read again from the county's reports) give way first, longest first.
    out = render()
    over = len(out.encode('utf-8')) - max(dp.DATA_JS_MAX_BYTES, len(content.encode('utf-8')))
    if over > 0:
        for rec in sorted((r for r in recs if r.get('i') in items and r.get('vs')),
                          key=lambda r: -len(json.dumps(r['vs']))):
            over -= len(json.dumps(rec['vs'], separators=(',', ':')).encode('utf-8')) - 2
            rec['vs'] = []
            stats['summaries left out to fit the size cap'] += 1
            if over <= 0:
                break
        out = render()
    return out, stats


def letters(p):
    """Counter of 'X to Y' over the changed places, as the seed will leave
    them: the blend of the kept visits' scores (one entry a day), an F for a
    newest visit under 70 or a text cap, a C in its band after a counted
    reopening."""
    out = Counter()
    for item in p['items']:
        row = item['row']
        entries = [list(e) for e in item['history']]
        days = {i.get('inspection_date') for i, _ in item['events'] if i.get('inspection_date')}
        h = dp.score_reopenings(entries, days) if days else entries
        if h and dp._h_is_reopening(h[0]):
            _, vg = dp.reopening_grade(h)
        else:
            ws = dp._weighted_from_history(h)
            cap = item['cap']
            if h and dp.calculate_vetted_grade(h[0][1] or 0) == 'F':
                cap = 'F'
            vg = dp.cap_grade(dp.calculate_vetted_grade(ws), cap)
        old = row.get('vetted_grade') or '?'
        out[f'{old} to {vg}' if old != vg else 'letter unchanged'] += 1
    return out


def main(argv=None):
    ap = argparse.ArgumentParser(description=__doc__.split('\n\n')[0])
    ap.add_argument('--export', required=True)
    ap.add_argument('--cache-dir', default=None)
    ap.add_argument('--seed', default=None)
    ap.add_argument('--data-js', default=None)
    ap.add_argument('--write-data-js', action='store_true')
    args = ap.parse_args(argv)

    header, rows = cn.load_export(args.export)
    judgments = hf.load_judgments(rows, args.cache_dir or hf.jr.CACHE_DIR)
    p = plan(rows, judgments)
    print(f"{len(rows)} restaurants in the export taken {header.get('exported_at')}")
    for k, v in sorted(p['stats'].items()):
        print(f'  {k}: {v}')
    print('  letters: ' + ', '.join(f'{k} {v}' for k, v in sorted(letters(p).items())))
    if args.seed:
        now_iso = datetime.now(timezone.utc).isoformat()
        sql, n = seed_sql(p, now_iso)
        with gzip.open(args.seed, 'wt', encoding='utf-8') as f:
            f.write(f"-- {SOURCE}: follow-ups and visits that are not inspections out of the grade (the owner's "
                    f"pick of 2026-12-24): {p['stats']['visits deleted']} visits at "
                    f"{p['stats']['places changed']} places, {p['stats']['reopenings written']} reopenings; "
                    f"export {header.get('exported_at')}.\n")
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
    return 0


if __name__ == '__main__':
    sys.exit(main())
