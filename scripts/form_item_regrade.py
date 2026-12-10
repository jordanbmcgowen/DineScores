#!/usr/bin/env python3
"""
form_item_regrade.py: regrade the stored inspections of MyHealthDepartment
portals that moved from keyword tiers to their FDA form's items (2026-12-10:
the 33 Virginia VDH districts, Utah County, Montana, Casper-Natrona and
Hawaii on the 2017 form, Cheyenne-Laramie and Teton County WY on the 2013
form). Stdlib only.

    python3 scripts/form_item_regrade.py --export d1_export.jsonl.gz --report-dir OUT \\
        [--seed data/d1_seed_<date>_form_item_regrade.sql.gz] \\
        [--data-js public/data.js --write-data-js]

--export is the per-source history export (export-d1.yml with `sources`).
Every restaurant's source must be a portal whose config names a form reader
('tiers' in dinescores_pipeline.MHD_TIER_READERS). The report is written
either way; --seed and --write-data-js produce the change itself.

Why: these portals file each line under a form item ('NN: ...'). The item's
usual tier (CO_ITEM_TIERS through _wv_form_tier, or the 2013 item through
_fda13_item_tier), or the Food Code section's where a line cites one,
matched the Food Code tier of the cited section on 85-91% of lines; the
keyword tier these rows were written with matched on 30-37%, and read the
department's advice ("... to prevent contamination") as the finding. The
fetcher reads lines this way from 2026-12-10; this brings stored rows into
line.

The inspection rule (scripts/oh_regrade.py's, which regraded Cuyahoga):
  - A line's tier moves to what the source's form reader says. A line the
    reader does not settle (no item number, an item the table leaves to
    keywords, Virginia's smoking item 99) keeps its stored tier.
  - The risk score is recomputed as 100 - 5P - 2PF - C with each form item
    counted once, at its most severe line, only when the stored score is
    exactly what the stored tiers give line by line (the score the old rule
    wrote), or that score under the inspection's placard cap (Hawaii: yellow
    79, red 65), which then caps the new one too.
  - An inspection with exactly the old 20-line cap of lines moves by the
    difference its stored lines make: the lines D1 did not keep stay counted
    as they were.
Everything else (weighted score from the newest inspections that reproduce
the stored one, the text-forced F never re-decided from cut text, chips and
summaries unchanged, guarded UPDATEs, data.js moved only where it holds the
same scores) is scripts/co_regrade.py's.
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
OLD_LINE_CAP = 20          # D1 kept 20 lines an inspection before 2026-12-09


def _configs_by_label():
    out = {}
    for cfg in list(dp.DFW_JURISDICTIONS.values()) + list(dp.MHD_METRO_JURISDICTIONS.values()):
        if cfg.get('tiers') in dp.MHD_TIER_READERS:
            out[cfg['display_name'] + jr.MHD_SOURCE_SUFFIX] = cfg
    return out


CONFIGS = _configs_by_label()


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


def placard_cap(insp):
    """The cap a stored placard put on the inspection's score, or None."""
    res = str(insp.get('results') or '').lower()
    for word, cap in dp.MHD_PLACARD_CAPS.items():
        if res.startswith(word):
            return cap
    return None


def regrade_inspection(insp, reader):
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
        read, basis = reader(text)
        if read:
            out[basis] += 1
            if read != tier:
                out['retiered'] += 1
        new_lines.append([cat, read or tier, text])
    risk = old
    if lines:
        cap = placard_cap(insp)
        line_by_line = cr._risk(lines)
        new_points = item_once_points(new_lines)
        if len(lines) != OLD_LINE_CAP and (line_by_line == old or (cap is not None and min(cap, line_by_line) == old)):
            risk = max(0, 100 - new_points)
            if cap is not None:
                risk = min(risk, cap)
        elif len(lines) == OLD_LINE_CAP and old > 0:
            old_points = sum(POINTS.get(v[1], 1) for v in lines)
            risk = max(0, min(100, old + old_points - new_points))
            if cap is not None:
                risk = min(risk, cap)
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
    unknown = sorted({str(r.get('source')) for r in rows} - set(CONFIGS))
    if unknown:
        raise SystemExit(f'not portals with a form reader: {unknown}')
    os.makedirs(args.report_dir, exist_ok=True)
    print(f"{len(rows)} restaurants in the export taken {header.get('exported_at')}", flush=True)
    judgments = cr.load_judgments(rows, args.cache_dir)
    print(f'{len(judgments)} cached judgments for their latest inspections', flush=True)
    results = []
    for row in rows:
        reader = dp.MHD_TIER_READERS[CONFIGS[row['source']]['tiers']]
        cr.regrade_inspection = lambda insp, reader=reader: regrade_inspection(insp, reader)
        results.append(cr.regrade_restaurant(row, judgments))
    text = cr.report(results, header, args.report_dir).replace(
        '# Colorado Front Range regrade', "# Regrade on the FDA form's items", 1)
    with open(os.path.join(args.report_dir, 'report.md'), 'w', encoding='utf-8') as f:
        f.write(text)
    print(text, flush=True)

    if args.seed:
        sql, n = cr.seed_sql(results)
        with gzip.open(args.seed, 'wt', encoding='utf-8') as f:
            f.write(f"-- Regrade on the FDA form's items (Virginia, Utah County, Montana, Wyoming, Hawaii): "
                    f"export {header.get('exported_at')}, {n['inspections']} inspections, "
                    f"{n['restaurants']} restaurants.\n")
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
