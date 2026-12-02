#!/usr/bin/env python3
"""Rebuild public/data.js after a backfill that ran in CI.

A CI backfill (refresh-data.yml with `since_date`) keeps no record files, so
`rebuild_data_js.sh` has nothing to absorb. Each of its runs merged into
main's data.js and trimmed it, and the new towns' floors came out of the
established cities' records (2026-11-30, three runs: Atlanta 432 embedded
records to 175, Charlotte 261 to 106, Phoenix 194 to 79).

This puts back what those trims dropped and trims once: the union of the
file from before the backfill and the current one, by restaurant id (the
current record wins), written through `write_data_js` with the city sizes.

    python3 scripts/city_sizes.py           # the database's count per city
    git show <commit before the backfill>:public/data.js > /tmp/before.data.js
    python3 scripts/backfill/union_rebuild.py --before /tmp/before.data.js

Run it on a checkout of main's tip; a refresh or the map pins job that
lands on main afterwards means running it again from the new file.
"""
import argparse
import collections
import json
import logging
import os
import sys

ROOT = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
sys.path.insert(0, ROOT)


def union_records(before, current):
    """current plus every record of before whose restaurant it no longer holds."""
    held = {r.get('i') for r in current}
    return list(current) + [r for r in before if r.get('i') not in held]


def main():
    import dinescores_pipeline as dp
    ap = argparse.ArgumentParser(description=__doc__.split('\n')[0])
    ap.add_argument('--before', required=True, help='data.js from before the backfill')
    ap.add_argument('--current', default=os.path.join(ROOT, 'public', 'data.js'))
    ap.add_argument('--out', default=None, help='default: overwrite --current')
    args = ap.parse_args()
    logging.basicConfig(level=logging.INFO, format='%(message)s')
    before = dp._load_existing_data_js(args.before)
    current = dp._load_existing_data_js(args.current)
    if not before or not current:
        sys.exit('could not read one of the two files; nothing written')
    union = union_records(before, current)
    out = args.out or args.current
    scratch = out + '.union'
    with open(scratch, 'w') as f:
        f.write('window.DATA = ' + json.dumps(union, separators=(',', ':')) + ';\n')
    try:
        dp.write_data_js([], out + '.rebuilt', merge_from=scratch, city_sizes=dp.load_city_sizes())
    finally:
        os.remove(scratch)
    size = os.path.getsize(out + '.rebuilt')
    if size > dp.DATA_JS_MAX_BYTES:
        os.remove(out + '.rebuilt')
        sys.exit(f'over the cap: {size:,} bytes; nothing written')
    rebuilt = dp._load_existing_data_js(out + '.rebuilt')
    os.replace(out + '.rebuilt', out)

    def per_city(records):
        return collections.Counter((r['c'], r.get('s')) for r in records)
    was, now = per_city(current), per_city(rebuilt)
    up = sum(now[k] - was[k] for k in now if now[k] > was[k])
    down = sum(was[k] - now[k] for k in was if was[k] > now[k])
    print(f'{len(current)} records before, {len(union)} in the union '
          f'({len(union) - len(current)} put back), {len(rebuilt)} written, {size:,} bytes')
    print(f'{len(now)} cities; {up} records back in {sum(1 for k in now if now[k] > was[k])} cities, '
          f'{down} fewer in {sum(1 for k in was if was[k] > now[k])}')


if __name__ == '__main__':
    main()
