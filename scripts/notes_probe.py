#!/usr/bin/env python3
"""Measure what the inspectors' notes change, on a run's own records.

Since 2026-12-09 an inspector's general notes ship as lines of their own
(tier 'note', dinescores_pipeline.note_lines): the text rules and Jev read
them, and a note Jev reads as a problem no cited line names counts like a
finding (jev_reader.count_problem_notes). This reads the records of a fetch
run (--output-records, Jev off) twice with Jev in decide mode, as a weekly
run does: once with the notes taken out, once with them in. The second read
asks Jev only the note lines (the cited ones are cached by the first), and
the report says, per source, how many notes there are, how many count, at
which tier, and how each inspection's letter moves, with examples.

    TYPESAFE_API_KEY=... JEV_MODE=decide JEV_DECIDE=hazard,summary \\
        python3 scripts/notes_probe.py /tmp/records.json.gz --summary "$GITHUB_STEP_SUMMARY"

Only the violation lines go to Jev, as in a weekly run. Nothing is written to
the repository: the committed cache is read, new answers are not saved.
"""
import argparse
import collections
import copy
import os
import sys

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

import dinescores_pipeline as dp  # noqa: E402
import jev_reader as jr  # noqa: E402


def letter(rec):
    """The letter of this one inspection: its score, then the text rule."""
    v = rec.get('violations') or []
    rs = rec.get('risk_score')
    rs = rs if isinstance(rs, (int, float)) else 0
    return dp.cap_grade(dp.calculate_vetted_grade(rs), dp._text_cap(dp.build_violation_text(v), rec.get('_jev')))


def main(argv=None):
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument('records', nargs='+', help='record files written by --output-records')
    ap.add_argument('--summary', default=None, help='append the Markdown report here (the run summary)')
    ap.add_argument('--examples', type=int, default=12)
    args = ap.parse_args(argv)

    records = dp.read_records_json(args.records)
    with_notes = [r for r in records if any(dp.is_note_line(v) for v in r.get('violations') or [])]
    reader = jr.JevReader.from_env()          # reads the committed cache; flush_cache is never called
    if not reader.active:
        print('Jev is not active (no key, or JEV_MODE off): nothing measured')
        return 1
    # the same records without their notes, then with them
    bare = copy.deepcopy(with_notes)
    for r in bare:
        r['violations'] = [v for v in r.get('violations') or [] if not dp.is_note_line(v)]
    full = copy.deepcopy(with_notes)
    s_bare = jr.apply_to_inspections(bare, reader, label='notes-probe')
    s_full = jr.apply_to_inspections(full, reader, label='notes-probe')

    per = collections.defaultdict(collections.Counter)
    moves = collections.defaultdict(collections.Counter)
    tiers = collections.defaultdict(collections.Counter)
    counted_ex, f_ex = [], []
    for b, f in zip(bare, full):
        src = f.get('source') or '?'
        notes = [v for v in f.get('violations') or [] if dp.is_note_line(v)]
        per[src]['inspections with notes'] += 1
        per[src]['note lines'] += len(notes)
        for v in notes:
            if v[1] in dp.NOTE_COUNTED_TIERS:
                per[src]['notes counted'] += 1
                tiers[src][v[1][5:]] += 1
                if len(counted_ex) < args.examples * 3:
                    counted_ex.append((src, v[1][5:], v[2]))
        if f.get('note_points'):
            per[src]['inspections losing points'] += 1
            per[src]['points lost'] += f['note_points']
        lb, lf = letter(b), letter(f)
        moves[src][f'{lb}->{lf}'] += 1
        if lf == 'F' and lb != 'F' and len(f_ex) < args.examples:
            text_f = dp._text_cap(dp.build_violation_text(f.get('violations')), f.get('_jev')) == 'F'
            f_ex.append((src, 'text rule' if text_f else 'points',
                         ' | '.join(v[2][:160] for v in notes)[:400]))

    out = ['## Inspectors\' notes: what they change', '',
           f'{len(records)} inspections read, {len(with_notes)} with notes. '
           f'lines with a Jev reading: {s_bare.get("lines_with_judgment", 0)} without notes, '
           f'{s_full.get("lines_with_judgment", 0)} with them; notes counted: {s_full.get("counted_notes", 0)}.', '',
           '| Source | Inspections with notes | Note lines | Counted | Tiers (P / PF / C) | Lost points | Letter moves |',
           '|---|---:|---:|---:|---|---:|---|']
    for src in sorted(per):
        c, t = per[src], tiers[src]
        mv = ', '.join(f'{k} {n}' for k, n in sorted(moves[src].items()) if k[0] != k[-1]) or 'none'
        out.append(f"| {src} | {c['inspections with notes']} | {c['note lines']} | {c['notes counted']} | "
                   f"{t['priority']} / {t['priority_foundation']} / {t['core']} | "
                   f"{c['inspections losing points']} ({c['points lost']} pts) | {mv} |")
    out += ['', '### Counted notes (examples)', '']
    seen = collections.Counter()
    for src, tier, text in counted_ex:
        if seen[src] >= max(2, args.examples // max(1, len(per))):
            continue
        seen[src] += 1
        out.append(f'- {src}, {tier}: "{text[:240]}"')
    if f_ex:
        out += ['', '### Inspections the notes make an F', '']
        out += [f'- {src} ({why}): "{text}"' for src, why, text in f_ex]
    report = '\n'.join(out) + '\n'
    print(report)
    if args.summary:
        with open(args.summary, 'a', encoding='utf-8') as fh:
            fh.write(report)
    return 0


if __name__ == '__main__':
    sys.exit(main())
