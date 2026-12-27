#!/usr/bin/env python3
"""
pest_denial_regrade.py: bring the stored F's that rest on the words alone in
line with the rule that a live-evidence word the inspector DENIES is not
evidence (dp._pest_word_denied: "2 dead cockroaches on a glue board. No live
activity observed." is a dead-roach finding, a C). Stdlib only.

    python3 scripts/pest_denial_regrade.py --export d1_export.jsonl.gz --report-dir OUT \\
        [--seed data/d1_seed_<date>_pest_denials.sql.gz] \\
        [--data-js public/data.js --write-data-js]

--export is the grades export (export-d1.yml with `grades`): every restaurant
row with the lines of its newest day.

Why a seed at all: a refresh keeps a stored text F it does not re-read
(d1_reweight: "an F over a newest score and a blend both 70 or more is a text
F"), so the rule by itself grades only the visits read after it. This moves
the stored ones, and nothing else:

  - only a row whose F rests on the words: newest score and blend both 70 or
    more;
  - the newest day's stored lines are read twice, with the same cached Jev
    answers: under the rule as it was (`old_minor`, a copy of the code this
    change replaced) and under the pipeline's. A row moves only when the old
    reading reproduces the stored F and the new one is a C. The rule only
    ever reads a line as minor that it read as serious before, so nothing
    can move the other way;
  - only on whole text. Before 2026-12-09 D1 kept 20 lines of 400 characters:
    a report of exactly 20 lines, or one holding a line of exactly 400
    characters, may be hiding a finding, and so may a report at today's
    limits. Those rows keep their F until the place's next visit is read;
  - the letter becomes C, the minor pest cap. Scores, chips and summaries
    never move;
  - every UPDATE is guarded on id, inspection_date, updated_at, the stored
    blend and the stored letter (d1_reweight.seed_sql), so a row a refresh
    rewrote after the export is left alone and loading the seed twice
    changes nothing more; the seed ends with the city index rebuild;
  - the report directory gets moved.csv (every place that moves, with the
    grade it had: the list to put back), undo.sql.gz (the same guards the
    other way round: a C back to the F, only for these rows, only while the
    row is as the seed left it) and report.md;
  - a data.js record takes the C when it holds the same inspection and the
    same stored F.

A stored grade that moves e-mails the place's followers (send-alerts.yml), on
the way out and on the way back: load the seed once the rule is decided, not
to try it.
"""
import argparse
import csv
import gzip
import json
import os
import sys
from collections import Counter

HERE = os.path.dirname(os.path.abspath(__file__))
REPO = os.path.dirname(HERE)
sys.path.insert(0, REPO)
sys.path.insert(0, HERE)

import dinescores_pipeline as dp   # noqa: E402
import jev_reader as jr            # noqa: E402
import jev_regrade as jg           # noqa: E402
import d1_reweight as rw           # noqa: E402


def old_minor(line):
    """pest_finding_is_minor as it stood before the denial rule: any
    live-evidence word in the line, denied or not, kept the F."""
    t = dp.LISTED_PEST_TITLE_RE.sub(' ', dp.DEAD_PEST_TITLE_RE.sub(' ', dp.findings_only(line)))
    if dp.SEWAGE_ISSUE_RE.search(t):
        return False
    if not dp.PEST_OTHER_THAN_ANTS_RE.search(t):
        if dp.PEST_ANTS_RE.search(t):
            return True
        if not dp.PEST_GENERIC_RE.search(t):
            return False
    if dp.PEST_LIVE_EVIDENCE_RE.search(t) or dp._unnegated_activity(t):
        return False
    return bool(dp.PEST_DEAD_OR_TRAPPED_RE.search(t))


def text_f(row):
    """The row is an F its scores do not explain."""
    rs, ws = row.get('risk_score'), row.get('weighted_score')
    return (row.get('vetted_grade') == 'F' and rs is not None and ws is not None
            and not jg.score_f(ws, rs))


def whole(reports):
    """No stored line of the day's reports can be hiding text (see the
    module notes)."""
    for rep in reports:
        lines = rw._report_lines(rep)
        if lines is None:
            return False
        if len(lines) == jg.LINES_PER_INSPECTION or len(lines) >= dp.D1_VIOLATION_LINES:
            return False
        texts = [str(v[2]) for v in lines]
        if any(len(t) == jg.LINE_CHARS or len(t) >= dp.D1_LINE_CHARS for t in texts):
            return False
        if sum(len(json.dumps(t, ensure_ascii=True)) for t in texts) >= dp.D1_LINES_JSON_BUDGET:
            return False
    return True


def _cap_under(row, judgments, minor):
    """The day's text cap with `minor` as the pipeline's minor-finding test."""
    current = dp.pest_finding_is_minor
    dp.pest_finding_is_minor = minor
    try:
        return rw.day_cap(row, judgments)[0]
    finally:
        dp.pest_finding_is_minor = current


def regrade_row(row, judgments):
    """What happens to one text F: `changed` with the new letter, or `why`
    it stays as stored."""
    out = {'id': row['id'], 'name': row.get('name'), 'city': row.get('city'), 'state': row.get('state'),
           'source': row.get('source') or '', 'inspection_date': row.get('inspection_date'),
           'updated_at': row.get('updated_at'), 'risk_score': row.get('risk_score'),
           'old_ws': row.get('weighted_score'), 'new_ws': row.get('weighted_score'),
           'old_vg': row.get('vetted_grade'), 'new_vg': row.get('vetted_grade'), 'changed': False, 'why': None}
    reports = row.get('latest') or []
    if not reports or not row.get('inspection_date'):
        out['why'] = 'no_stored_lines'
        return out
    if _cap_under(row, judgments, old_minor) != 'F':
        out['why'] = 'stored_f_not_reproduced'
        return out
    if _cap_under(row, judgments, dp.pest_finding_is_minor) != dp.TEXT_CAP_GRADE:
        out['why'] = 'still_an_f'
        return out
    if not whole(reports):
        out['why'] = 'text_may_be_cut'
        return out
    out['new_vg'] = dp.cap_grade(dp.calculate_vetted_grade(row['weighted_score']), dp.TEXT_CAP_GRADE)
    out['changed'] = out['new_vg'] != out['old_vg']
    return out


def load_candidates(path):
    """(header, the text F rows) of a grades export, read as a stream: the
    whole export is over a million rows."""
    rows = []
    with gzip.open(path, 'rt', encoding='utf-8') as f:
        header = json.loads(f.readline())
        for line in f:
            if '"vetted_grade": "F"' not in line and '"vetted_grade":"F"' not in line:
                continue
            row = json.loads(line)
            if text_f(row):
                rows.append(row)
    return header, rows


def load_judgments(cache_dir, rows):
    """{normalized text: judgment} for the candidates' lines."""
    need = set()
    for row in rows:
        for rep in row.get('latest') or []:
            for v in rw._report_lines(rep) or []:
                need.add(jr.normalize_text(str(v[2])))
    cache = jr.JudgmentCache(cache_dir).load(only={jr.judgment_key(nt) for nt in need})
    out = {}
    for nt in need:
        rec = cache.get(jr.judgment_key(nt))
        j = jr.judgment_from_record(rec) if rec else None
        if j:
            out[nt] = j
    return out


def undo_results(results):
    """The moved rows the other way round, for d1_reweight.seed_sql."""
    return [dict(r, old_vg=r['new_vg'], new_vg=r['old_vg']) for r in results if r['changed']]


def regrade_data_js(content, results):
    """(new content, stats): an embedded record holding the same inspection
    and the same stored F takes the C."""
    head, body = content.split('window.DATA = ', 1)
    recs = json.loads(body.rstrip(';\n'))
    by_id = {r['id']: r for r in results if r['changed']}
    stats = Counter()
    for rec in recs:
        r = by_id.get(rec.get('i'))
        if not r:
            continue
        if rec.get('d') != r['inspection_date']:
            stats['other_inspection'] += 1
        elif rec.get('vg') != r['old_vg'] or jg.score_f(rec.get('ws'), rec.get('rs')):
            stats['not_the_same_f'] += 1
        else:
            rec['vg'] = dp.cap_grade(dp.calculate_vetted_grade(rec.get('ws') or 0), dp.TEXT_CAP_GRADE)
            rec['tc'] = 1
            stats[f"grade {r['old_vg']}->{rec['vg']}"] += 1
    return head + 'window.DATA = ' + json.dumps(recs, separators=(',', ':'), default=str) + ';\n', stats


def write_report(results, header, out_dir):
    os.makedirs(out_dir, exist_ok=True)
    moved = [r for r in results if r['changed']]
    with open(os.path.join(out_dir, 'moved.csv'), 'w', newline='', encoding='utf-8') as f:
        w = csv.writer(f)
        w.writerow(['id', 'name', 'city', 'state', 'source', 'inspection_date', 'department_score',
                    'blended_score', 'grade_before', 'grade_after'])
        for r in moved:
            w.writerow([r['id'], r['name'], r['city'], r['state'], r['source'], r['inspection_date'],
                        r['risk_score'], r['old_ws'], r['old_vg'], r['new_vg']])
    sql, _ = rw.seed_sql(undo_results(results))
    with gzip.open(os.path.join(out_dir, 'undo.sql.gz'), 'wt', encoding='utf-8') as f:
        f.write(f"-- Puts back the F's that data/d1_seed_*_pest_denials moved, export {header.get('exported_at')}.\n")
        f.write('-- Guarded; a row changed since the seed is left alone.\n')
        f.write(sql)
    why = Counter(r['why'] for r in results if r['why'])
    by_source = Counter(r['source'] for r in moved)
    lines = [f"# Stored text F's under the denial rule, export {header.get('exported_at')}", '',
             f"{len(results)} F's rest on the words alone; {len(moved)} become a "
             f"{dp.TEXT_CAP_GRADE}.", '', 'Left as stored:', '']
    lines += [f'- {k}: {v}' for k, v in sorted(why.items())] or ['- nothing']
    lines += ['', 'Moved, by source:', '']
    lines += [f'- {s}: {n}' for s, n in by_source.most_common()] or ['- none']
    with open(os.path.join(out_dir, 'report.md'), 'w', encoding='utf-8') as f:
        f.write('\n'.join(lines) + '\n')
    return moved, why, by_source


def main(argv=None):
    ap = argparse.ArgumentParser(description=__doc__.split('\n\n')[0])
    ap.add_argument('--export', required=True)
    ap.add_argument('--report-dir', required=True)
    ap.add_argument('--cache-dir', default=jr.CACHE_DIR)
    ap.add_argument('--seed', default=None, help='write the guarded UPDATE seed here (.sql.gz)')
    ap.add_argument('--data-js', default=None)
    ap.add_argument('--write-data-js', action='store_true')
    args = ap.parse_args(argv)

    header, rows = load_candidates(args.export)
    judgments = load_judgments(args.cache_dir, rows)
    results = [regrade_row(row, judgments) for row in rows]
    moved, why, by_source = write_report(results, header, args.report_dir)
    print(f"{len(rows)} F's rest on the words alone in the export taken {header.get('exported_at')}")
    print(f"{len(moved)} become a {dp.TEXT_CAP_GRADE}")
    print('left as stored: ' + (', '.join(f'{k} {v}' for k, v in sorted(why.items())) or 'nothing'))
    for s, n in by_source.most_common():
        print(f'  {n:5d}  {s}')
    if args.seed:
        sql, counts = rw.seed_sql(results)
        with gzip.open(args.seed, 'wt', encoding='utf-8') as f:
            f.write(f"-- A denied live-pest word is not evidence: export {header.get('exported_at')}, "
                    f"{counts['restaurants']} restaurant rows from F to {dp.TEXT_CAP_GRADE}.\n")
            f.write('-- Guarded; safe to load twice.\n')
            f.write(sql)
        print(f"wrote {counts['restaurants']} restaurant updates to {args.seed}")
    if args.data_js:
        with open(args.data_js, encoding='utf-8') as f:
            content = f.read()
        new_content, stats = regrade_data_js(content, results)
        print('data.js: ' + (', '.join(f'{k} {v}' for k, v in sorted(stats.items())) or 'no record holds one'))
        if len(new_content.encode('utf-8')) > dp.DATA_JS_MAX_BYTES:
            raise SystemExit(f'data.js would be over {dp.DATA_JS_MAX_BYTES:,} bytes')
        if args.write_data_js:
            with open(args.data_js, 'w', encoding='utf-8') as f:
                f.write(new_content)
            print('data.js written')


if __name__ == '__main__':
    sys.exit(main())
