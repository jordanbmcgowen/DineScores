#!/usr/bin/env python3
"""Write data/williamson_permits.json: each Williamson County food permit's
name, address, town and state as the district's old zip spelled them, for
the permits the zip held inspections for (the places stored since 2021).

Until 2026-11-23 the Williamson County and Cities Health District published a
zip (businesses.csv, inspections.csv, feed_info.xlsx) on Google Cloud
Storage. Its inspections now come from the district's Quickbase export, which
spells about a quarter of the places differently (no comma before a suite,
the town and ZIP glued to the street, '(OUT OF BUSINESS)' after a name). A
restaurant's id hashes its name, address and town, so fetch_williamson looks
a permit up here first and every place keeps the record it has had since 2021.

The zip stopped changing on 2026-11-23 and is still served, so this is run
once; a new permit is placed from the export instead. businesses.csv listed
issued permits only: 17 permits the 2026-10-29 copy listed (and the first
load, data/d1_seed_2026-11-03_williamson.sql.gz, stored) had dropped out of
it by 2026-11-23 while their inspections stayed (closed places, changes of
owner). Those take the spelling that seed stored, which the reader's
normalizing leaves as it is, so their visits land on the same records.

    python3 scripts/williamson_permit_table.py                 # download the zip
    python3 scripts/williamson_permit_table.py --zip FILE.zip  # a saved copy
"""
import argparse
import datetime
import gzip
import json
import os
import re
import sqlite3
import sys

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, ROOT)
import dinescores_pipeline as dp  # noqa: E402


SEED = os.path.join(ROOT, 'data', 'd1_seed_2026-11-03_williamson.sql.gz')


def stored_spellings(seed_path=SEED):
    """{permit: [name, address, city, state]} as the seed stored each permit's
    place (the restaurant its newest inspection is filed under)."""
    db = sqlite3.connect(':memory:')
    with gzip.open(seed_path, 'rt', encoding='utf-8') as f:
        db.executescript(f.read())
    out, newest = {}, {}
    for sid, day, n, a, c, st in db.execute(
            'SELECT i.source_id, i.inspection_date, r.name, r.address, r.city, r.state '
            'FROM inspections i JOIN restaurants r ON r.id = i.restaurant_id'):
        m = re.fullmatch(r'wcchd_(.+)_\d{8}(?:_\d+)?', sid or '')
        if m and day >= newest.get(m.group(1), ''):
            newest[m.group(1)] = day
            out[m.group(1)] = [n, a or '', c, st or 'TX']
    return out


def build(zip_bytes, seed_path=SEED):
    members = dp._wm_unzip(zip_bytes)
    businesses = dp._wm_rows(members['businesses.csv'], dp.WM_BUSINESS_FIELDS, 'businesses.csv')
    inspections = dp._wm_rows(members['inspections.csv'], dp.WM_INSPECTION_FIELDS, 'inspections.csv')
    permits = dp.wm_permit_table_rows(businesses, inspections)
    inspected = {r['business_id'] for r in inspections}
    added = 0
    for bid, row in stored_spellings(seed_path).items():
        if bid not in permits and bid in inspected and dp._wm_out_of_scope(bid) is None:
            permits[bid] = row
            added += 1
    return permits, added


def write(permits, path, built=None):
    """One permit a line, so a later change reads as a small diff."""
    head = {
        '_about': ("Williamson County and Cities Health District: the name, address, town and state of each "
                   "food permit the district's last zip (frozen 2026-11-23) held inspections for, as its "
                   "businesses.csv spelled them (or, for a permit it no longer listed, as "
                   "d1_seed_2026-11-03_williamson stored it), so fetch_williamson keeps every stored place's "
                   "restaurant id. Built by scripts/williamson_permit_table.py."),
        'built': built or datetime.date.today().isoformat(),
        'source': dp.WM_ZIP_URL,
    }
    with open(path, 'w', encoding='utf-8') as f:
        f.write('{\n')
        for k, v in head.items():
            f.write(f'  {json.dumps(k)}: {json.dumps(v, ensure_ascii=False)},\n')
        f.write('  "permits": {\n')
        items = sorted(permits.items())
        for n, (bid, row) in enumerate(items):
            comma = ',' if n < len(items) - 1 else ''
            f.write(f'    {json.dumps(bid)}: {json.dumps(row, ensure_ascii=False)}{comma}\n')
        f.write('  }\n}\n')


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument('--zip', help='a saved copy of the zip (default: download it)')
    ap.add_argument('--out', default=dp.WM_PERMITS_PATH)
    args = ap.parse_args()
    if args.zip:
        with open(args.zip, 'rb') as f:
            data = f.read()
    else:
        data, _ = dp._wm_download(dp.WM_ZIP_URL)
    permits, added = build(data)
    write(permits, args.out)
    print(f'{len(permits)} permits ({added} from the seed) -> {args.out}')


if __name__ == '__main__':
    main()
