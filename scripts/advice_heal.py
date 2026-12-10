#!/usr/bin/env python3
"""
advice_heal.py: re-read the stored restaurants whose latest inspection carries
a department's standard advice ("Corrective Actions: ...") with the readers of
2026-12-10, which leave that advice out (dinescores_pipeline.finding_text),
and ship what moves: the issue chips, the summaries and a grade the text rule
set from the advice alone. Stdlib only.

    python3 scripts/advice_heal.py --export d1_export.jsonl.gz --report-dir OUT \\
        [--seed data/d1_seed_<date>_advice_heal.sql.gz] \\
        [--data-js public/data.js --write-data-js]

--export comes from the export-d1 workflow (scripts/d1_export.py, no
`sources`: every restaurant's row and its latest inspection).

The owner's example (2026-12-10): a Mills WY donut shop's card showed a red
"Pests" tile with no pest on the report. Its floor-cleaning line ends in the
Casper-Natrona library's advice "... that become encrusted or attract insects
and rodents", which the keyword chips read as a pest finding.

Only this change moves anything:
  - each row is read twice from the same stored lines and the same cached
    Jev answers, once with the readers as they were (advice read as part of
    the finding) and once as they are now. A row changes only when the old
    reading reproduces what D1 stores (chips, summaries and grade), so drift
    from any other rule, a row the weekly wrote from lines D1 no longer holds
    in full, or a grade set by a reopening or a verdict is left alone;
  - a line D1 stored cut (400 characters before 2026-12-09) is read whole
    from the Jev cache (every line the weekly read since November was judged
    whole): the longest cached line it starts, when every cached line it
    starts is a start of that one (the same line judged at an older fetch
    cut); otherwise the row is left alone;
  - scores never move: the keyword category, which sets the tier of a
    keyword-scored source, still reads the whole line;
  - every UPDATE is guarded by id + inspection_date + updated_at, as in
    jev_regrade.py, so a row the weekly rewrote since the export is skipped
    and loading the seed twice changes nothing more;
  - data.js records get the same values when they hold the same inspection
    and their own chips and grade match the old reading.
"""
import argparse
import contextlib
import copy
import gzip
import json
import os
import re
import sys
from collections import Counter

HERE = os.path.dirname(os.path.abspath(__file__))
REPO = os.path.dirname(HERE)
sys.path.insert(0, REPO)
sys.path.insert(0, HERE)

import dinescores_pipeline as dp   # noqa: E402
import jev_reader as jr            # noqa: E402
import jev_regrade as jg           # noqa: E402

USE = jg.USE                      # the weekly run's JEV_DECIDE (hazard, summary)
OLD_CUT = 400                     # write_d1_sql's cut before 2026-12-09
PREFIX = 120                      # cache index key: the first characters of a line

# detect_infractions as it was before 2026-12-10 (no finding_text, and the
# pest words without cockroach / mouse / droppings).
_OLD_CHIP_RES = (
    ('pests', r'\b(vermin|roach(?:es)?|rodents?|rats?|mice|insects?|fly|flies|gnats?|pests?|ants?|maggots?)\b'),
    ('temp', r'(temp|cool|heat|thaw|thermometer|refrigerat|hot|cold|hold)'),
    ('hygiene', r'(hand|glove|hair|eat|drink|tobacco|fingernail|hygiene|wash)'),
    ('equipment', r'(sink|plumbing|water|equipment|warewash|surface|repair|door|wall|ceiling|floor|light|vent|clean)'),
    ('docs', r'(permit|sign|post|certified|manager|knowledge|certificate)'),
)


def _old_detect_infractions(text):
    lower = (text or '').lower()
    return [chip for chip, pat in _OLD_CHIP_RES if re.search(pat, lower)]


@contextlib.contextmanager
def old_readers():
    """The pipeline's readers as they were before finding_text."""
    saved = (dp.finding_text, dp.findings_only, dp.detect_infractions)
    dp.finding_text = lambda t: t or ''
    dp.findings_only = lambda t: t or ''
    dp.detect_infractions = _old_detect_infractions
    try:
        yield
    finally:
        dp.finding_text, dp.findings_only, dp.detect_infractions = saved


# ─── LOADING ─────────────────────────────────────────────────────────────────

def stored_violations(row):
    """The latest inspection's stored [category, tier, text] lines, or None."""
    latest = row.get('latest') or {}
    try:
        vio = json.loads(latest.get('violations') or '[]')
    except ValueError:
        return None
    if not isinstance(vio, list):
        return None
    return [list(v) for v in vio if isinstance(v, (list, tuple)) and len(v) >= 3 and str(v[2]).strip()]


def carries_advice(vio):
    return any(dp.ADVICE_LABEL_RE.search(str(v[2])) for v in vio or [])


def load_candidates(path):
    """(header, [(row, lines)]) for the export's rows whose latest stored
    inspection carries advice, streamed (the whole export is ~780k rows)."""
    out = []
    with gzip.open(path, 'rt', encoding='utf-8') as f:
        header = json.loads(f.readline())
        for line in f:
            if 'orrective' not in line and 'ORRECTIVE' not in line:
                continue
            row = json.loads(line)
            vio = stored_violations(row)
            if vio and carries_advice(vio) and row.get('inspection_date') \
                    and row.get('weighted_score') is not None:
                out.append((row, vio))
    return header, out


def maybe_cut(text):
    """True when D1 may have stored the line shortened."""
    n = len(text)
    return n == OLD_CUT or n >= dp.LINE_TEXT_MAX - 5


def load_judgments(cache_dir, wanted, cut_keys):
    """({normalized text: judgment}, {cut prefix key: set of full texts}).
    Streams the append-only cache (later file wins per key) and keeps only
    what the rows need."""
    records = {}
    fulls = {}
    for name in sorted(os.listdir(cache_dir)):
        if not name.endswith('.jsonl.gz'):
            continue
        with gzip.open(os.path.join(cache_dir, name), 'rt', encoding='utf-8') as f:
            for line in f:
                try:
                    rec = json.loads(line)
                except ValueError:
                    continue
                t = rec.get('t') or ''
                if rec.get('m') != jr.JEV_MODEL or rec.get('q') != jr.QUESTION_SET_VERSION:
                    continue
                if t in wanted:
                    records[t] = rec
                if len(t) > OLD_CUT - 20 and t[:PREFIX] in cut_keys:
                    fulls.setdefault(t[:PREFIX], set()).add(t)
                    records[t] = rec
    return {t: jr.judgment_from_record(r) for t, r in records.items()}, fulls


def restore(vio, fulls):
    """The lines with each possibly-cut one replaced by the one cached full
    line it starts, or None when a cut line has no unique full line."""
    out = []
    for v in vio:
        t = str(v[2])
        if not maybe_cut(t):
            out.append(v)
            continue
        nt = jr.normalize_text(t)
        found = {f for f in fulls.get(nt[:PREFIX], ()) if f.startswith(nt)}
        longest = max(found, key=len) if found else None
        if longest and any(not longest.startswith(f) for f in found):
            return None          # two different lines start the same way
        if longest:
            # the same line read at an earlier cut (500, 600) and whole: the whole one
            out.append([v[0], v[1], longest])
        elif len(t) == OLD_CUT:
            return None
        else:
            out.append(v)        # a line of exactly the new cap: read as stored
    return out


# ─── ONE ROW ─────────────────────────────────────────────────────────────────

def reading(vio, source, judgments):
    """(text cap, chips, summaries) for one inspection's lines, the way
    write_d1_sql sets them after the weekly Jev pass."""
    rec = {'source': source, 'violations': copy.deepcopy(vio)}
    stats = {'decisions': {q: {'jev': 0, 'regex': 0} for q in jr.QUESTIONS},
             'f_vs_regex': Counter(), 'retiered_lines': 0, 'rescored_records': 0}
    jr._apply_to_record(rec, rec['violations'], judgments, set(USE), stats, dp)
    jev = rec.get('_jev') or {}
    cap = dp._text_cap(dp.build_violation_text(vio), jev)
    cited = dp.build_violation_text(vio, notes=False)
    chips = jev['chips'] if jev.get('chips') is not None else dp.detect_infractions(cited)
    sums = [dict(s) for s in jev['summaries']] if jev.get('summaries') is not None \
        else dp.summarize_violations(cited)
    for s in sums:
        s['verbatim'] = s['verbatim'][:200]
    return cap, list(chips), sums


def grade_for(ws, rs, cap):
    if dp.calculate_vetted_grade(rs or 0) == 'F':
        return 'F'
    return dp.cap_grade(dp.calculate_vetted_grade(ws or 0), cap)


def heal_row(row, vio, judgments):
    out = {'id': row['id'], 'source': row.get('source') or '', 'inspection_date': row.get('inspection_date'),
           'updated_at': row.get('updated_at'), 'skip': None, 'changed': False}
    old_inf = jg._json_or_empty(row.get('infractions'))
    old_sum = jg._json_or_empty(row.get('summaries'))
    if old_inf is None or old_sum is None:
        out['skip'] = 'unreadable_stored_json'
        return out
    with old_readers():
        cap0, inf0, sum0 = reading(vio, out['source'], judgments)
    cap1, inf1, sum1 = reading(vio, out['source'], judgments)
    ws, rs, vg = row.get('weighted_score'), row.get('risk_score'), row.get('vetted_grade')
    if (cap0, inf0, sum0) == (cap1, inf1, sum1):
        out['skip'] = 'nothing_moves'
        return out
    if inf0 != old_inf:
        out['skip'] = 'stored_chips_not_reproduced'
        return out
    if sum0 != old_sum:
        out['skip'] = 'stored_summaries_not_reproduced'
        return out
    grade_ok = vg == grade_for(ws, rs, cap0)
    new_vg = grade_for(ws, rs, cap1) if grade_ok else vg
    out.update({'old_vg': vg, 'new_vg': new_vg, 'grade_reproduced': grade_ok,
                'old_cap': cap0, 'new_cap': cap1,
                'old_inf': old_inf, 'new_inf': inf1, 'old_sum': old_sum, 'new_sum': sum1,
                # jev_regrade.regrade_data_js reads these two
                'old_text_f': cap0 == 'F', 'new_text_f': cap1 == 'F', 'kept': []})
    out['changed'] = new_vg != vg or inf1 != old_inf or sum1 != old_sum
    return out


# ─── DATA.JS ─────────────────────────────────────────────────────────────────

def heal_data_js(content, results_by_id):
    head, body = content.split('window.DATA = ', 1)
    recs = json.loads(body.rstrip(';\n'))
    stats = Counter()
    for rec in recs:
        r = results_by_id.get(rec.get('i'))
        if not r or not r.get('changed'):
            continue
        if rec.get('d') != r['inspection_date']:
            stats['other_inspection'] += 1
            continue
        if (rec.get('inf') or []) != r['old_inf']:
            stats['chips_differ_from_d1'] += 1
            continue
        stats['same_inspection'] += 1
        if rec.get('inf') != r['new_inf']:
            stats['chips_changed'] += 1
            rec['inf'] = list(r['new_inf'])
        if 'vs' in rec and rec['vs'] != r['new_sum']:
            stats['summaries_changed'] += 1
            rec['vs'] = [dict(s) for s in r['new_sum']]
        old_cap = r['old_cap']
        own = rec.get('vg') == grade_for(rec.get('ws'), rec.get('rs'), old_cap) \
            and bool(rec.get('tc')) == (old_cap == dp.TEXT_CAP_GRADE)
        if r['new_cap'] != old_cap and own:
            new_vg = grade_for(rec.get('ws'), rec.get('rs'), r['new_cap'])
            if new_vg != rec.get('vg'):
                stats[f"grade {rec.get('vg')}->{new_vg}"] += 1
                rec['vg'] = new_vg
            if r['new_cap'] == dp.TEXT_CAP_GRADE:
                rec['tc'] = 1
            else:
                rec.pop('tc', None)
    return head + 'window.DATA = ' + json.dumps(recs, separators=(',', ':'), default=str) + ';\n', stats


# ─── REPORT ──────────────────────────────────────────────────────────────────

def report(results, header, out_dir, considered):
    os.makedirs(out_dir, exist_ok=True)
    skips = Counter(r['skip'] for r in results if r.get('skip'))
    changed = [r for r in results if r.get('changed')]
    lost_pests = [r for r in changed if 'pests' in r['old_inf'] and 'pests' not in r['new_inf']]
    gained_pests = [r for r in changed if 'pests' not in r['old_inf'] and 'pests' in r['new_inf']]
    grades = Counter(f"{r['old_vg']}->{r['new_vg']}" for r in changed if r['old_vg'] != r['new_vg'])
    by_source = Counter(r['source'] for r in lost_pests)
    lines = [
        f"# Advice heal (export {header.get('exported_at')})",
        '',
        f'- restaurants whose latest stored inspection carries "Corrective Action(s):": {considered}',
        f'- rows that change: {len(changed)}',
        f'- Pests tile removed: {len(lost_pests)}; added: {len(gained_pests)}',
        f'- grade changes: ' + (', '.join(f'{k} {v}' for k, v in sorted(grades.items())) or 'none'),
        f'- left alone: ' + ', '.join(f'{k} {v}' for k, v in skips.most_common()),
        '',
        '## Pests tile removed, by source',
        '',
    ] + [f'- {s}: {n}' for s, n in by_source.most_common()]
    text = '\n'.join(lines) + '\n'
    with open(os.path.join(out_dir, 'report.md'), 'w', encoding='utf-8') as f:
        f.write(text)
    with gzip.open(os.path.join(out_dir, 'changes.jsonl.gz'), 'wt', encoding='utf-8') as f:
        for r in changed:
            f.write(json.dumps(r, ensure_ascii=False) + '\n')
    return text


def main(argv=None):
    ap = argparse.ArgumentParser(description=__doc__.split('\n\n')[0])
    ap.add_argument('--export', required=True)
    ap.add_argument('--report-dir', required=True)
    ap.add_argument('--cache-dir', default=jr.CACHE_DIR)
    ap.add_argument('--seed', default=None)
    ap.add_argument('--data-js', default=None)
    ap.add_argument('--write-data-js', action='store_true')
    args = ap.parse_args(argv)

    header, candidates = load_candidates(args.export)
    print(f'{len(candidates)} restaurants carry advice on their latest stored inspection', flush=True)
    wanted, cut_keys = set(), set()
    for _, vio in candidates:
        for v in vio:
            nt = jr.normalize_text(v[2])
            wanted.add(nt)
            if maybe_cut(str(v[2])):
                cut_keys.add(nt[:PREFIX])
    judgments, fulls = load_judgments(args.cache_dir, wanted, cut_keys)
    print(f'{len(judgments)} judged lines loaded; {len(cut_keys)} cut-line prefixes', flush=True)

    results = []
    for row, vio in candidates:
        whole = restore(vio, fulls)
        if whole is None:
            results.append({'id': row['id'], 'skip': 'cut_line_not_restored', 'changed': False})
            continue
        results.append(heal_row(row, whole, judgments))
    print(report(results, header, args.report_dir, len(candidates)), flush=True)

    if args.seed:
        sql, n = jg.seed_sql(results)
        with gzip.open(args.seed, 'wt', encoding='utf-8') as f:
            f.write(f"-- Standard advice is not a finding (advice_heal.py): export {header.get('exported_at')}, "
                    f'{n} rows.\n')
            f.write('-- Guarded by id + inspection_date + updated_at; safe to load twice.\n')
            f.write(sql)
        print(f'wrote {n} guarded row updates to {args.seed}', flush=True)
    if args.data_js:
        with open(args.data_js, encoding='utf-8') as f:
            content = f.read()
        new_content, stats = heal_data_js(content, {r['id']: r for r in results})
        print('data.js: ' + ', '.join(f'{k} {v}' for k, v in sorted(stats.items())), flush=True)
        print(f'data.js: {len(content):,} -> {len(new_content):,} bytes', flush=True)
        if len(new_content) > dp.DATA_JS_MAX_BYTES:
            raise SystemExit(f'data.js would be over {dp.DATA_JS_MAX_BYTES:,} bytes')
        if args.write_data_js:
            with open(args.data_js, 'w', encoding='utf-8') as f:
                f.write(new_content)
            print('data.js written', flush=True)


if __name__ == '__main__':
    sys.exit(main())
