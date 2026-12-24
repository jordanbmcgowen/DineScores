#!/usr/bin/env python3
"""The table that keeps a source's places on their ids when the agency
changes where it publishes.

A restaurant id hashes name, address and city. When a department moves its
inspections to another site, the new site types some places another way
('739 S. SANDBAR RD.' where the old one printed '739 S SANDBAR RD', a suite
left off), and each such place would be filed a second time. This script
writes each stored place's own spelling under a key the new site's row also
makes (dinescores_pipeline._kkm_key: the name's letters and digits, the
house number, the town), and the new reader ships a row that finds its key
under the stored spelling.

    python3 scripts/place_table.py --source 'Kankakee County IL Health Department' \\
        --state IL --export d1_export.jsonl.gz --out data/kankakee_places.json --write

--export is an export-d1.yml artifact of the old source label (every stored
place and its id). The export carries no address, so each town's places are
read from the site's own /api/restaurants (the public API, a request a
town). A place is written only when its name, address and a spelling of its
city reproduce its id (the site shows one spelling per town,
data/city_aliases.json; the id hashed the spelling the source typed); two
places under one key are left out, and the reader ships the new site's own
spelling for them."""
import argparse
import collections
import gzip
import json
import os
import sys
import time
import urllib.parse
import urllib.request

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), '..'))
import dinescores_pipeline as dp  # noqa: E402

API = 'https://dinescores.com/api/restaurants?city={}&state={}&limit=30000'
UA = 'DineScores/1.0 (+https://dinescores.com)'


def stored_places(export_path, source):
    with gzip.open(export_path, 'rt', encoding='utf-8') as f:
        rows = [json.loads(line) for line in f if line.strip()]
    return {r['id']: r for r in rows if r.get('id') and r.get('source') == source}


def site_rows(cities, state, pause=1.0):
    out = {}
    for city in sorted(cities):
        req = urllib.request.Request(API.format(urllib.parse.quote(city), state), headers={'User-Agent': UA})
        with urllib.request.urlopen(req, timeout=120) as resp:
            for r in json.load(resp):
                out[r['i']] = r
        time.sleep(pause)
    return out


def city_spellings(city, state):
    """The spellings a stored city may have been hashed under: the one the
    site shows, then every spelling data/city_aliases.json folds into it."""
    folded = dp._city_aliases().get(dp.state_code(state), {})
    return [city] + sorted(k for k, v in folded.items() if v == city and k != city)


def build(export_path, source, state):
    stored = stored_places(export_path, source)
    shown = site_rows({p['city'] for p in stored.values() if p.get('city')}, state)
    by_key = collections.defaultdict(list)
    unread = 0
    for rid in stored:
        row = shown.get(rid)
        if not row:
            unread += 1
            continue
        name, address = row.get('n') or '', row.get('a') or ''
        for city in city_spellings(row.get('c') or '', state):
            if dp.make_restaurant_id(name, address, city) == rid:
                by_key[dp._kkm_key(name, address, city)].append([name, address, city])
                break
        else:
            unread += 1
    places = {k: v[0] for k, v in by_key.items() if len(v) == 1}
    doubled = sum(1 for v in by_key.values() if len(v) > 1)
    return places, {'stored': len(stored), 'written': len(places), 'two_places_one_key': doubled,
                    'not_reproduced': unread}


def write(places, source, out):
    about = (f"{source}: each stored place's own spelling (name, address, city), keyed as "
             f"dinescores_pipeline._kkm_key keys a row of the agency's new site. Built by "
             f"scripts/place_table.py from an export-d1.yml artifact and the site's public API.")
    with open(out, 'w', encoding='utf-8') as f:          # one place a line
        f.write('{' + f'"_about": {json.dumps(about)},\n"built": {json.dumps(time.strftime("%Y-%m-%d"))},\n'
                      f'"places": {{\n')
        f.write(',\n'.join(f'{json.dumps(k, ensure_ascii=False)}: {json.dumps(v, ensure_ascii=False)}'
                           for k, v in sorted(places.items())))
        f.write('\n}}\n')


def main(argv=None):
    ap = argparse.ArgumentParser(description=__doc__.split('\n\n')[0])
    ap.add_argument('--export', required=True)
    ap.add_argument('--source', required=True, help="the old source's label, as stored")
    ap.add_argument('--state', required=True, help='two-letter state of its places')
    ap.add_argument('--out', required=True)
    ap.add_argument('--write', action='store_true')
    args = ap.parse_args(argv)
    places, stats = build(args.export, args.source, args.state)
    print(json.dumps(stats))
    if args.write:
        write(places, args.source, args.out)
        print(f'wrote {args.out}: {len(places)} places')
    return 0


if __name__ == '__main__':
    sys.exit(main())
