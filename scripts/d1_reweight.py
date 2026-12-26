#!/usr/bin/env python3
"""
d1_reweight.py: re-weight every stored restaurant's weighted score and letter
from all of its stored inspections, as the refresh does since 2026-12-14
(`_d1_reweight_sql` in dinescores_pipeline.py). Stdlib only.

    python3 scripts/d1_reweight.py --export d1_export.jsonl.gz --report-dir OUT \\
        [--seed data/d1_seed_<date>_reweight.sql.gz] [--data-js public/data.js]

--export is the grades export (export-d1.yml with `grades`,
scripts/d1_export.py --grades): every restaurant row with the date, score and
type of every stored inspection and the text of its newest day. The report
(report.md, changes.jsonl.gz) is written either way; --seed writes the
change. --data-js only measures: how many embedded records' letters agree
with D1 before and after. data.js blends its own `h`, but a record that
entered it in a run held only that run's visits: scripts/d1_fill_history.py
fills those from the same export.

Why: until 2026-12-14 `write_d1_sql` wrote a restaurant's weighted score and
letter from the inspections the RUN read. A weekly run reads only the newest
visit, so the row held that visit's score alone, and a backfill of older
visits never changed it. The refresh now re-weights each place it writes
from what D1 holds; this brings every row written before into line.

The rules are the refresh's, so a later refresh of the same place changes
nothing more:
  - One entry a day, the day's lowest score; a reopening is its own entry,
    after the visit of its day. Inspections with no score are not entries.
    The newest day's score is the row's own risk_score (the day's worst
    report, which the upsert kept).
  - A row whose newest stored scored day is not its inspection_date is left
    alone.
  - Newest three entries blended 6/3/1 (whole numbers, half up).
  - A newest visit under 70, or a blend under 70, is an F.
  - A reopening on top is its own letter (a C) with the blend held in the C
    band.
  - The newest visit's text cap. Where the stored letter shows it for
    certain it is kept: an F over a newest score and a blend both 70 or
    more is a text F, a C over a blend of 80 or more a minor pest C. Where
    the stored blend could explain the letter (an F over a blend under 70, a
    C over a blend of 70-79) the newest day's stored text is read as the
    weekly run reads it (Jev's cached judgment, else the regex), every
    report of that day, the most severe cap winning; a C is never turned
    into a cap above it. Text that may be cut (older rows kept 20 lines of
    400 characters) is not read: the stored summaries decide (a roach,
    rodent or sewage phrase keeps the cap, a summary list that names none
    lifts it), and when they cannot, the stored letter's cap is kept.
  - An A or B has no cap.
Every UPDATE is guarded on id, inspection_date, updated_at and the stored
weighted score and letter, so a row a refresh rewrote after the export is
left alone and loading the seed twice changes nothing more. updated_at is
not moved. The seed ends with the city index rebuild (map cells count
letters).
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
sys.path.insert(0, HERE)

import dinescores_pipeline as dp   # noqa: E402
import jev_reader as jr            # noqa: E402
import jev_regrade as jg           # noqa: E402

LETTERS = ('A', 'B', 'C', 'F')
WEIGHTS = (6, 3, 1)

_shown = dp.display_summary_text
FORCING_PHRASES = frozenset(q for p, h in jr.HAZARD_REQUIRED_BY_PHRASE.items() if h in jr.F_FORCING_HAZARDS
                            for q in (p, _shown(p)))
KNOWN_PHRASES = frozenset(q for p in jr.SUMMARY_LEVEL_BY_PHRASE for q in (p, _shown(p)))
SUMMARIES_KEPT = 5


# ─── LOADING ─────────────────────────────────────────────────────────────────

def load_export(path):
    with gzip.open(path, 'rt', encoding='utf-8') as f:
        header = json.loads(f.readline())
        rows = [json.loads(line) for line in f if line.strip()]
    if not header.get('grades'):
        raise SystemExit('this needs the grades export (d1_export.py --grades)')
    return header, rows


def data_js_letters(path):
    """{restaurant id: letter} of the embedded records."""
    return {r['i']: r.get('vg') for r in dp._load_existing_data_js(path) if r.get('i')}


# ─── THE BLEND ───────────────────────────────────────────────────────────────

def letter(score):
    return dp.calculate_vetted_grade(score or 0)


def entries_of(visits):
    """[(day, is_reopening, score)] newest first: one entry a day (a
    reopening its own, after the visit of its day), the day's lowest score;
    visits with no score are left out. As _d1_entries_sql."""
    days = {}
    for v in visits or []:
        day, score, kind = (list(v) + [None, None, None])[:3]
        if not day or score is None:
            continue
        key = (day, (kind or '') == dp.REOPENING_TYPE)
        days[key] = score if key not in days else min(days[key], score)
    return [(d, ro, s) for (d, ro), s in sorted(days.items(), key=lambda kv: (kv[0][0], kv[0][1]), reverse=True)]


def blend(scores):
    """The 6/3/1 blend of up to three newest-first scores, rounded half up,
    as SQLite's ROUND over the whole-number sum gives it."""
    n = sum(s * w for s, w in zip(scores, WEIGHTS))
    d = sum(WEIGHTS[:len(scores)])
    return (2 * n + d) // (2 * d)


def clamp_to_band(ws, grade):
    lo, hi = dp.GRADE_BANDS[grade]
    return max(lo, min(hi, ws))


# ─── THE TEXT CAP ────────────────────────────────────────────────────────────

def _report_lines(report):
    """The stored [category, tier, text] lines of one report, or None."""
    try:
        vio = json.loads(report.get('violations') or '[]')
    except (TypeError, ValueError):
        return None
    if not isinstance(vio, list):
        return None
    return [v for v in vio if isinstance(v, (list, tuple)) and len(v) >= 3 and str(v[2]).strip()]


def _new_stats():
    return {'decisions': defaultdict(Counter), 'f_vs_regex': Counter(),
            'retiered_lines': 0, 'rescored_records': 0}


def report_cap(report, source, judgments):
    """(cap, complete) of one stored report, read as the weekly run reads it:
    Jev's decision where any line has a cached judgment, else the regex."""
    lines = _report_lines(report)
    if lines is None:
        return None, False
    if not lines:
        return None, True
    texts = [str(v[2]) for v in lines]
    rec = {'source': source, 'risk_score': report.get('risk_score'),
           'violations': [list(v) for v in lines]}
    jr._apply_to_record(rec, [list(v) for v in lines], judgments, jg.USE, _new_stats(), dp)
    cap = dp._text_cap(dp.build_violation_text([tuple(v) for v in lines]), rec.get('_jev'))
    return cap, jg.complete(texts, source)


def day_cap(row, judgments):
    """(cap, complete): the most severe cap over the newest day's reports."""
    reports = row.get('latest') or []
    if not reports:
        return None, False
    caps, complete = [], True
    for rep in reports:
        cap, ok = report_cap(rep, row.get('source') or '', judgments)
        caps.append(cap)
        complete = complete and ok
    if 'F' in caps:
        return 'F', complete
    if 'C' in caps:
        return 'C', complete
    return None, complete


def summary_hazard(row):
    """'forcing', 'none' or 'unclear' from the stored summaries."""
    summ = jg._json_or_empty(row.get('summaries'))
    if summ is None or not all(isinstance(x, dict) for x in summ):
        return 'unclear'
    texts = [str(x.get('text') or '') for x in summ]
    if any(t in FORCING_PHRASES for t in texts):
        return 'forcing'
    critical = [x for x in summ if x.get('severity') == 'CRITICAL']
    if len(critical) >= SUMMARIES_KEPT:
        return 'unclear'
    if any(str(x.get('text') or '') not in KNOWN_PHRASES for x in critical):
        return 'unclear'
    return 'none'


def decide_cap(row, s1, judgments):
    """(cap, how): the newest visit's text cap for a row the refresh did not
    write in this run, as certain as the stored row allows."""
    vg, ws = row.get('vetted_grade'), row.get('weighted_score')
    if vg not in ('F', 'C'):
        return None, 'none'
    if vg == 'F':
        if s1 is not None and s1 < 70:
            return 'F', 'newest_under_70'
        if ws is not None and ws >= 70:
            return 'F', 'certain_f'
    elif ws is not None and ws >= 80:
        return 'C', 'certain_c'
    cap, complete = day_cap(row, judgments)
    if complete and row.get('latest'):
        if vg == 'C' and cap == 'F':
            cap = 'C'                    # the run read it as minor: never raised past the stored C
        return cap, 'text'
    hz = summary_hazard(row)
    if hz == 'forcing':
        return vg, 'summary'
    if hz == 'none':
        return None, 'summary'
    return vg, 'kept'


# ─── ONE ROW ─────────────────────────────────────────────────────────────────

def reweight_row(row, judgments):
    out = {'id': row['id'], 'source': row.get('source') or '', 'city': row.get('city'),
           'state': row.get('state'), 'inspection_date': row.get('inspection_date'),
           'updated_at': row.get('updated_at'), 'old_ws': row.get('weighted_score'),
           'old_vg': row.get('vetted_grade'), 'skip': None, 'changed': False}
    entries = entries_of(row.get('visits'))
    if not entries:
        out['skip'] = 'no_scored_visit'
        return out
    top_day, top_ro, top_s = entries[0]
    if top_day != row.get('inspection_date'):
        out['skip'] = 'newest_day_not_row_date'
        return out
    s1 = top_s if top_ro else (row.get('risk_score') if row.get('risk_score') is not None else top_s)
    scores = [s1] + [s for _, _, s in entries[1:3]]
    ws = blend(scores)
    out['visits'] = len(entries)
    if top_ro:
        vg = letter(s1)
        ws = clamp_to_band(ws, vg)
        out['cap_how'] = 'reopening'
    else:
        cap, how = decide_cap(row, s1, judgments)
        out['cap_how'] = how
        vg = 'F' if (s1 < 70 or cap == 'F' or ws < 70) else dp.cap_grade(letter(ws), cap)
    out.update({'new_ws': ws, 'new_vg': vg})
    out['changed'] = ws != out['old_ws'] or vg != out['old_vg']
    return out


# ─── SQL ─────────────────────────────────────────────────────────────────────

REST_HEAD = 'UPDATE restaurants SET weighted_score = v.column6, vetted_grade = v.column7 FROM (VALUES\n'
REST_TAIL = ('\n) AS v WHERE restaurants.id = v.column1 AND restaurants.inspection_date = v.column2 '
             'AND restaurants.updated_at IS v.column3 AND restaurants.weighted_score IS v.column4 '
             'AND restaurants.vetted_grade IS v.column5;\n')


def seed_sql(results):
    """(sql, counts): guarded UPDATEs of the rows that move, then the city
    index rebuild."""
    rows = []
    for r in results:
        if r.get('skip') or not r.get('changed'):
            continue
        rows.append('(' + ','.join(dp._sql_quote(x) for x in (
            r['id'], r['inspection_date'], r['updated_at'], r['old_ws'], r['old_vg'],
            r['new_ws'], r['new_vg'])) + ')')
    parts = []
    for batch in dp._d1_row_batches(rows):
        stmt = REST_HEAD + ',\n'.join(batch) + REST_TAIL
        if len(stmt.encode('utf-8')) >= 100_000:
            raise RuntimeError('statement over the D1 100KB limit')
        parts.append(stmt)
    parts.append(dp.D1_CITY_INDEX_SQL.strip() + '\n')
    return ''.join(parts), {'restaurants': len(rows), 'statements': len(parts)}


# ─── REPORT ──────────────────────────────────────────────────────────────────

def summarize(results, dj=None):
    s = {'rows': len(results), 'skipped': Counter(), 'changed': 0, 'ws_only': 0, 'letters_moved': 0,
         'transitions': Counter(), 'cap_how': Counter(), 'by_source': defaultdict(Counter),
         'before': Counter(), 'after': Counter(), 'ws_delta': Counter()}
    for r in results:
        if r.get('skip'):
            s['skipped'][r['skip']] += 1
            continue
        s['cap_how'][r.get('cap_how')] += 1
        s['before'][r['old_vg']] += 1
        s['after'][r['new_vg']] += 1
        src = s['by_source'][r['source']]
        src['places'] += 1
        if not r['changed']:
            continue
        s['changed'] += 1
        src['changed'] += 1
        if r['old_ws'] is not None:
            d = r['new_ws'] - r['old_ws']
            s['ws_delta']['0' if d == 0 else ('+1..4' if 0 < d < 5 else ('-1..4' if -5 < d < 0 else ('+5+' if d > 0 else '-5+')))] += 1
        if r['new_vg'] != r['old_vg']:
            s['letters_moved'] += 1
            src['letters'] += 1
            s['transitions'][(r['old_vg'], r['new_vg'])] += 1
            src['up' if LETTERS.index(r['new_vg']) < LETTERS.index(r['old_vg'] or 'F') else 'down'] += 1
        else:
            s['ws_only'] += 1
    if dj is not None:
        agree = Counter()
        for r in results:
            if r.get('skip') or r['id'] not in dj:
                continue
            agree['embedded'] += 1
            agree['before'] += dj[r['id']] == r['old_vg']
            agree['after'] += dj[r['id']] == r['new_vg']
        s['data_js'] = agree
    return s


def report_md(s, header):
    out = ['# D1 re-weight from stored inspections', '',
           f"Export {header.get('exported_at')}: {s['rows']:,} restaurants.", '',
           f"- skipped: {dict(s['skipped'])}",
           f"- rows that move: {s['changed']:,} ({s['letters_moved']:,} letters, {s['ws_only']:,} score only)",
           f"- weighted score change: {dict(s['ws_delta'])}",
           f"- cap decided by: {dict(s['cap_how'])}", '']
    if s.get('data_js'):
        a = s['data_js']
        out += [f"- data.js letters agreeing with D1: before {a['before']:,} / {a['embedded']:,}, "
                f"after {a['after']:,} / {a['embedded']:,}", '']
    out += ['## Letters before and after', '', '| | ' + ' | '.join(LETTERS) + ' |', '|---|' + '---|' * 4]
    out.append('| before | ' + ' | '.join(f"{s['before'][g]:,}" for g in LETTERS) + ' |')
    out.append('| after | ' + ' | '.join(f"{s['after'][g]:,}" for g in LETTERS) + ' |')
    out += ['', '## Letters moved (from row, to column)', '', '| from \\ to | ' + ' | '.join(LETTERS) + ' |',
            '|---|' + '---|' * 4]
    for a in LETTERS:
        out.append(f'| {a} | ' + ' | '.join(f"{s['transitions'][(a, b)]:,}" if a != b else '' for b in LETTERS) + ' |')
    out += ['', '## By source (most letters moved)', '', '| source | places | rows moved | letters | up | down |',
            '|---|---|---|---|---|---|']
    top = sorted(s['by_source'].items(), key=lambda kv: (-kv[1]['letters'], -kv[1]['changed'], kv[0]))
    for name, c in top[:60]:
        if not c['changed']:
            break
        out.append(f"| {name or '(none)'} | {c['places']:,} | {c['changed']:,} | {c['letters']:,} | {c['up']:,} | {c['down']:,} |")
    return '\n'.join(out) + '\n'


# ─── MAIN ────────────────────────────────────────────────────────────────────

def load_judgments(rows, cache_dir):
    """Cached judgments for the newest-day lines of the rows whose cap is read
    from text."""
    need = set()
    for row in rows:
        vg, ws = row.get('vetted_grade'), row.get('weighted_score')
        if not ((vg == 'F' and (ws is None or ws < 70)) or (vg == 'C' and (ws is None or ws < 80))):
            continue
        for rep in row.get('latest') or []:
            for v in _report_lines(rep) or []:
                need.add(jr.normalize_text(str(v[2])))
    if not need:
        return {}
    cache = jr.JudgmentCache(cache_dir).load(only={jr.judgment_key(nt) for nt in need})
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
    ap.add_argument('--report-dir', required=True)
    ap.add_argument('--seed')
    ap.add_argument('--data-js')
    ap.add_argument('--jev-cache', default=os.path.join(REPO, 'data', 'jev_judgments'))
    args = ap.parse_args(argv)

    header, rows = load_export(args.export)
    judgments = load_judgments(rows, args.jev_cache)
    results = [reweight_row(r, judgments) for r in rows]
    dj = data_js_letters(args.data_js) if args.data_js else None
    s = summarize(results, dj)
    os.makedirs(args.report_dir, exist_ok=True)
    with open(os.path.join(args.report_dir, 'report.md'), 'w') as f:
        f.write(report_md(s, header))
    with gzip.open(os.path.join(args.report_dir, 'changes.jsonl.gz'), 'wt', encoding='utf-8') as f:
        for r in results:
            if r.get('changed'):
                f.write(json.dumps(r, sort_keys=True) + '\n')
    if args.seed:
        sql, counts = seed_sql(results)
        with gzip.open(args.seed, 'wt', encoding='utf-8') as f:
            f.write(sql)
        print(f"seed {args.seed}: {counts}")
    print(report_md(s, header))


if __name__ == '__main__':
    main()
