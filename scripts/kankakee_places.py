#!/usr/bin/env python3
"""Kankakee County IL: the table that keeps a place on its id across the
county's move to the MyHealthDepartment portal (December 2026).

Until 2026-11-25 the county's inspections were read from its Tyler site
(fetch_kankakee); since December it posts on the portal (tenant
'il_kankakee'), which types some places another way ('739 S. SANDBAR RD.'
where the old site printed '739 S SANDBAR RD', a suite left off). A
restaurant id hashes name, address and city, so each stored place's own
spelling is kept in data/kankakee_places.json under a key the portal's row
also makes (the name's letters and digits, the house number, the town), and
the portal reader ships a row that finds its key under the stored spelling.

    python3 scripts/kankakee_places.py --export d1_export.jsonl.gz --write

--export is an export-d1.yml artifact of the source 'Kankakee County IL
Health Department' (every stored place and its id). The export carries no
address, so each town's places are read from the site's own
/api/restaurants (the public API, a dozen requests). A place is written
only when its name, address and a spelling of its city reproduce its id; two
places under one key are left out (the reader then ships the portal's own
spelling for them)."""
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

API = 'https://dinescores.com/api/restaurants?city={}&state=IL&limit=2000'
UA = 'DineScores/1.0 (+https://dinescores.com)'
# spellings a stored city may have been hashed under (the site shows one
# spelling per town: data/city_aliases.json)
CITY_SPELLINGS = {'St. Anne': ['St. Anne', 'Saint Anne', 'St Anne', 'St.Anne']}


def stored_places(export_path):
    with gzip.open(export_path, 'rt', encoding='utf-8') as f:
        rows = [json.loads(line) for line in f if line.strip()]
    return {r['id']: r for r in rows if r.get('id') and r.get('source') == dp.KK_SOURCE}


def site_rows(cities):
    out = {}
    for city in sorted(cities):
        req = urllib.request.Request(API.format(urllib.parse.quote(city)), headers={'User-Agent': UA})
        with urllib.request.urlopen(req, timeout=60) as resp:
            for r in json.load(resp):
                out[r['i']] = r
        time.sleep(1)
    return out


def build(export_path):
    stored = stored_places(export_path)
    shown = site_rows({p['city'] for p in stored.values()})
    by_key = collections.defaultdict(list)
    unread = 0
    for rid, place in stored.items():
        row = shown.get(rid)
        if not row:
            unread += 1
            continue
        name, address = row.get('n') or '', row.get('a') or ''
        for city in CITY_SPELLINGS.get(row.get('c') or '', [row.get('c') or '']):
            if dp.make_restaurant_id(name, address, city) == rid:
                by_key[dp._kkm_key(name, address, city)].append([name, address, city])
                break
        else:
            unread += 1
    places = {k: v[0] for k, v in by_key.items() if len(v) == 1}
    doubled = sum(1 for v in by_key.values() if len(v) > 1)
    return places, {'stored': len(stored), 'written': len(places), 'two_places_one_key': doubled,
                    'not_reproduced': unread}


def main(argv=None):
    ap = argparse.ArgumentParser(description=__doc__.split('\n\n')[0])
    ap.add_argument('--export', required=True)
    ap.add_argument('--write', action='store_true')
    ap.add_argument('--out', default=dp.KKM_PLACES_PATH)
    args = ap.parse_args(argv)
    places, stats = build(args.export)
    print(json.dumps(stats))
    if args.write:
        doc = {'_about': "Kankakee County IL: each stored place's own spelling (name, address, city), keyed "
                         "as dinescores_pipeline._kkm_key keys a portal row. Built by "
                         "scripts/kankakee_places.py from an export-d1.yml artifact and the site's public API.",
               'built': time.strftime('%Y-%m-%d'), 'places': dict(sorted(places.items()))}
        with open(args.out, 'w', encoding='utf-8') as f:      # one place a line
            f.write('{' + f'"_about": {json.dumps(doc["_about"])},\n"built": {json.dumps(doc["built"])},\n"places": {{\n')
            f.write(',\n'.join(f'{json.dumps(k, ensure_ascii=False)}: {json.dumps(v, ensure_ascii=False)}'
                                for k, v in doc['places'].items()))
            f.write('\n}}\n')
        print(f'wrote {args.out}: {len(places)} places')
    return 0


if __name__ == '__main__':
    sys.exit(main())
