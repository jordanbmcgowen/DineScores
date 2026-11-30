#!/usr/bin/env python3
"""Write data/city_sizes.json: how many restaurants each city has in the database.

`write_data_js` sizes every city's share of the embedded file on these counts
(`_embed_trim`), so the file is a sample of each city's true density and a
new source's towns cannot take the established metros' share.

The counts come from the site's own city index (/api/cities: every city with
25 or more pinned restaurants). Cities below that are not listed and are
sized on the records data.js holds for them, which is their floor anyway.

    python3 scripts/city_sizes.py                      # refresh from the live site
    python3 scripts/city_sizes.py --add-records a.json.gz b.json.gz
        # a backfill whose seeds are not loaded yet: add its places per city
        # (run it once per backfill; after the merge a plain refresh has them)

Run it at the end of an expansion, before the one data.js rebuild. The file
only needs the proportions roughly right; a stale one misweights nothing by
much, and a missing one falls back to the file's own counts.
"""
import argparse
import datetime
import gzip
import json
import os
import sys
import urllib.request

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, ROOT)

DEFAULT_URL = 'https://dinescores.com/api/cities'
DEFAULT_OUT = os.path.join(ROOT, 'data', 'city_sizes.json')
MIN_CITIES = 1000        # the index held 2,162 cities on 2026-11-30
USER_AGENT = 'DineScores/1.0 (+https://dinescores.com)'


def index_sizes(payload):
    """{'City|ST': count} from an /api/cities answer."""
    sizes = {}
    for row in payload.get('cities') or []:
        city, state, count = row.get('city'), row.get('state'), row.get('restaurant_count')
        if city and state and isinstance(count, int) and count > 0:
            sizes[f'{city}|{state}'] = count
    return sizes


def record_sizes(paths):
    """Distinct restaurants per city in --output-records files."""
    import dinescores_pipeline as dp
    seen = {}
    for path in paths:
        opener = gzip.open if path.endswith('.gz') else open
        with opener(path, 'rt') as f:
            for rec in json.load(f):
                key = f"{rec['city']}|{dp.state_code(rec['state'])}"
                seen.setdefault(key, set()).add(
                    dp.make_restaurant_id(rec['name'], rec['address'], rec['city']))
    return {key: len(ids) for key, ids in seen.items()}


def main(argv=None):
    ap = argparse.ArgumentParser(description=__doc__.split('\n')[0])
    ap.add_argument('--url', default=DEFAULT_URL)
    ap.add_argument('--out', default=DEFAULT_OUT)
    ap.add_argument('--add-records', nargs='*', default=[],
                    help='record files of sources not in the database yet')
    args = ap.parse_args(argv)

    req = urllib.request.Request(args.url, headers={'User-Agent': USER_AGENT})
    with urllib.request.urlopen(req, timeout=60) as resp:
        payload = json.load(resp)
    sizes = index_sizes(payload)
    if len(sizes) < MIN_CITIES:
        sys.exit(f'only {len(sizes)} cities in the index (expected {MIN_CITIES}+): not written')
    added = record_sizes(args.add_records) if args.add_records else {}
    for key, count in added.items():
        sizes[key] = sizes.get(key, 0) + count
    out = {
        'updated': datetime.date.today().isoformat(),
        'source': args.url,
        'total': payload.get('total'),
        'sizes': dict(sorted(sizes.items(), key=lambda kv: (-kv[1], kv[0]))),
    }
    with open(args.out, 'w') as f:
        json.dump(out, f, indent=0, separators=(',', ':'))
        f.write('\n')
    print(f'{len(sizes)} cities ({len(added)} from record files) written to {args.out}')


if __name__ == '__main__':
    main()
