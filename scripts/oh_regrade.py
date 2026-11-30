#!/usr/bin/env python3
"""
oh_regrade.py: regrade the stored inspections of an Ohio health district on
the state form's items (dinescores_pipeline._oh_form_tier, _oh_form_score).
Stdlib only.

    python3 scripts/oh_regrade.py --export d1_export.jsonl.gz --report-dir OUT \\
        [--seed data/d1_seed_<date>_ohio_regrade.sql.gz] \\
        [--data-js public/data.js --write-data-js]

--export is the per-source history export (export-d1.yml with `sources`,
e.g. "Cuyahoga County Health Dept"). The report is written either way;
--seed and --write-data-js produce the change itself.

Why: Cuyahoga County shipped from 2026-11 with its lines tiered on keywords
and every line counted. Ohio's Standard Inspection Report files each line
under a form item (the 2017 FDA form renumbered), and the item gives the
tier; a report repeats an item for every paragraph of the rule it cites, so
an inspection counts each item once. Districts added from 2026-11-30 are
fetched that way ('tiers': 'ohio-form'); this brings rows stored before
into line.

Everything but the inspection rule is scripts/co_regrade.py's (the Colorado
regrade of 2026-11-25): the weighted score is rebuilt from as many of the
newest inspections as reproduce the stored one, the text-forced F is never
re-decided from cut text, chips and summaries do not move, every UPDATE is
guarded, and a data.js score moves only where it equals the stored score
of that inspection.

The inspection rule:
  - A line's tier moves to its form item's usual tier. A line with no item
    number, or an item the form table leaves to keywords (17, 27, 30-36),
    keeps its stored tier.
  - The risk score is recomputed as 100 - 5P - 2PF - C with each item once,
    at its most severe line, only when the stored score is exactly what the
    stored tiers give line by line (the score the old rule wrote).
  - An inspection at the 20-line cap moves by the difference its stored
    lines make: the lines D1 did not keep stay counted as they were.
"""
import argparse
import gzip
import os
import sys

HERE = os.path.dirname(os.path.abspath(__file__))
REPO = os.path.dirname(HERE)
sys.path.insert(0, REPO)
sys.path.insert(0, HERE)

import dinescores_pipeline as dp   # noqa: E402
import jev_reader as jr            # noqa: E402
import co_regrade as cr            # noqa: E402

POINTS = cr.POINTS
RANK = {'priority': 3, 'priority_foundation': 2, 'core': 1}


def item_once_points(lines):
    """Points of [[category, tier, text], ...] with each form item counted
    once, at its most severe tier; a line with no item number counts alone."""
    items, loose = {}, 0
    for _, tier, text in lines:
        m = dp._OH_FORM_ITEM_RE.match(text or '')
        if not m:
            loose += POINTS.get(tier, 1)
            continue
        n = int(m.group(1))
        if RANK.get(tier, 1) > RANK.get(items.get(n), 0):
            items[n] = tier
    return loose + sum(POINTS.get(t, 1) for t in items.values())


def regrade_inspection(insp):
    """New tiers and risk score for one stored inspection."""
    out = {'id': insp['id'], 'date': insp.get('inspection_date'), 'old_risk': insp.get('risk_score'),
           'new_risk': insp.get('risk_score'), 'lines': None, 'retiered': 0, 'stated': 0, 'item': 0, 'n': 0,
           'note': None, 'closed': False, 'changed': False}
    old = insp.get('risk_score')
    lines = cr._lines(insp)
    if lines is None or old is None:
        out['note'] = 'unreadable'
        return out
    out['n'] = len(lines)
    new_lines = []
    for cat, tier, text in lines:
        read, basis = dp._oh_form_tier(text)
        if read:
            out[basis] += 1
            if read != tier:
                out['retiered'] += 1
        new_lines.append([cat, read or tier, text])
    risk = old
    if lines:
        old_points = sum(POINTS.get(v[1], 1) for v in lines)
        new_points = item_once_points(new_lines)
        if len(lines) < cr.LINES_PER_INSPECTION and cr._risk(lines) == old:
            risk = max(0, 100 - new_points)
        elif len(lines) >= cr.LINES_PER_INSPECTION and old > 0:
            risk = max(0, min(100, old + old_points - new_points))
            out['note'] = 'at_line_cap'
        else:
            out['note'] = 'score_not_from_stored_tiers'
            new_lines = lines
            out['retiered'] = 0
    out['new_risk'] = risk
    if out['retiered']:
        out['lines'] = new_lines
    out['changed'] = risk != old or bool(out['retiered'])
    return out


def main(argv=None):
    ap = argparse.ArgumentParser(description=__doc__.split('\n\n')[0])
    ap.add_argument('--export', required=True)
    ap.add_argument('--report-dir', required=True)
    ap.add_argument('--cache-dir', default=jr.CACHE_DIR)
    ap.add_argument('--seed', default=None, help='write the guarded UPDATE seed here (.sql.gz)')
    ap.add_argument('--data-js', default=None)
    ap.add_argument('--write-data-js', action='store_true')
    args = ap.parse_args(argv)

    header, rows = cr.load_export(args.export)
    not_ohio = sorted({str(r.get('source')) for r in rows} - {
        f"{c['display_name']} Health Dept" for c in dp.MHD_METRO_JURISDICTIONS.values()
        if c.get('state') == 'OH'})
    if not_ohio:
        raise SystemExit(f'not Ohio portal sources: {not_ohio}')
    print(f"{len(rows)} restaurants in the export taken {header.get('exported_at')}", flush=True)
    judgments = cr.load_judgments(rows, args.cache_dir)
    print(f'{len(judgments)} cached judgments for their latest inspections', flush=True)
    cr.regrade_inspection = regrade_inspection          # the one rule that differs
    results = [cr.regrade_restaurant(row, judgments) for row in rows]
    text = cr.report(results, header, args.report_dir).replace(
        '# Colorado Front Range regrade', "# Ohio regrade on the state form's items", 1)
    with open(os.path.join(args.report_dir, 'report.md'), 'w', encoding='utf-8') as f:
        f.write(text)
    print(text, flush=True)

    if args.seed:
        sql, n = cr.seed_sql(results)
        with gzip.open(args.seed, 'wt', encoding='utf-8') as f:
            f.write(f"-- Ohio regrade on the state form's items: export {header.get('exported_at')}, "
                    f"{n['inspections']} inspections, {n['restaurants']} restaurants.\n")
            f.write('-- Guarded (restaurants: id + inspection_date + updated_at; inspections: id + stored '
                    'risk score); safe to load twice.\n')
            f.write(sql)
        print(f"wrote {n['inspections']} inspection and {n['restaurants']} restaurant updates "
              f"({n['statements']} statements) to {args.seed}", flush=True)
    if args.data_js:
        with open(args.data_js, encoding='utf-8') as f:
            content = f.read()
        new_content, stats = cr.regrade_data_js(content, {r['id']: r for r in results})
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
