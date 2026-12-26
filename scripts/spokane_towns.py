#!/usr/bin/env python3
"""Give each street address of Spokane's report file its postal town.

Spokane Regional Health District's "Food Inspection Violations" file names a
facility and its street and nothing else: no town, no ZIP. A restaurant id
hashes the town, so fetch_spokane ships a place only once
data/spokane_places.json says where its street is. This script builds that
table and adds to it when a new file brings new addresses:

    python3 scripts/spokane_towns.py                 # dry run: what would be asked
    python3 scripts/spokane_towns.py --write         # ask, and write the table
    python3 scripts/spokane_towns.py --pdf FILE --write
    python3 scripts/spokane_towns.py --write --retry-missing   # ask the nulls again

How an address is placed:
  1. The Census geocoder's batch service, town by town (it matches a street
     only inside the town or ZIP it is given): 'Spokane' first, which covers
     every 992xx ZIP, then each other town of the county for what is left.
     Exact matches only. An address two towns both match is left for step 2.
  2. OpenStreetMap's Nominatim for what the Census does not find, one request
     a second, asked for the street inside Spokane County; an answer counts
     only when it carries the same house number.
The town is the ZIP's postal town (ZIP_TOWNS; the Spokane Valley ZIPs read
'Spokane Valley'). An address neither service finds is stored as null: asked,
not found, never shipped. Geocoder answers are (c) OpenStreetMap contributors
(ODbL) and public-domain Census data; the README credits both.

Nothing here touches D1 or data.js: run it, commit the table, then load the
file (refresh-data.yml, cities=spokane, since_date=<the file's first day>).
"""
import argparse
import csv
import io
import json
import os
import re
import sys
import time
import urllib.error
import urllib.parse
import urllib.request
import uuid
from collections import Counter, defaultdict

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
import dinescores_pipeline as dp  # noqa: E402

CENSUS_URL = 'https://geocoding.geo.census.gov/geocoder/locations/addressbatch'
CENSUS_BENCHMARK = 'Public_AR_Current'
CENSUS_CHUNK = 250
NOMINATIM_URL = 'https://nominatim.openstreetmap.org/search'
NOMINATIM_PAUSE = 1.2
# The county's postal towns, Spokane first (the Census is asked town by town).
TOWNS = ('Spokane', 'Spokane Valley', 'Cheney', 'Airway Heights', 'Liberty Lake', 'Deer Park', 'Medical Lake',
         'Mead', 'Greenacres', 'Veradale', 'Otis Orchards', 'Newman Lake', 'Nine Mile Falls', 'Colbert',
         'Chattaroy', 'Elk', 'Fairfield', 'Rockford', 'Spangle', 'Valleyford', 'Fairchild AFB', 'Four Lakes',
         'Marshall', 'Mica', 'Latah', 'Waverly', 'Millwood')
ZIP_TOWNS = {
    '99001': 'Airway Heights', '99003': 'Chattaroy', '99004': 'Cheney', '99005': 'Colbert', '99006': 'Deer Park',
    '99009': 'Elk', '99011': 'Fairchild AFB', '99012': 'Fairfield', '99014': 'Four Lakes', '99016': 'Spokane Valley',
    '99018': 'Latah', '99019': 'Liberty Lake', '99020': 'Marshall', '99021': 'Mead', '99022': 'Medical Lake',
    '99023': 'Mica', '99025': 'Newman Lake', '99026': 'Nine Mile Falls', '99027': 'Otis Orchards',
    '99030': 'Rockford', '99031': 'Spangle', '99036': 'Valleyford', '99037': 'Spokane Valley', '99039': 'Waverly',
    '99206': 'Spokane Valley', '99212': 'Spokane Valley', '99216': 'Spokane Valley',
}
SPOKANE_ZIP_RE = re.compile(r'^992\d\d$')


def zip_town(zip5):
    """The postal town a ZIP ships under, or '' for a ZIP outside the county."""
    if zip5 in ZIP_TOWNS:
        return ZIP_TOWNS[zip5]
    return 'Spokane' if SPOKANE_ZIP_RE.match(zip5 or '') else ''


def census_call(rows, town, tries=3, timeout=180):
    """{key: (zip, lat, lng)} for the rows [(id, key)] the Census matches
    exactly in `town`; None when the service did not answer."""
    buf = io.StringIO()
    w = csv.writer(buf)
    for idx, key in rows:
        w.writerow([idx, key, town, 'WA', ''])
    boundary = uuid.uuid4().hex
    body = (f'--{boundary}\r\nContent-Disposition: form-data; name="benchmark"\r\n\r\n{CENSUS_BENCHMARK}\r\n'
            f'--{boundary}\r\nContent-Disposition: form-data; name="addressFile"; filename="a.csv"\r\n'
            f'Content-Type: text/csv\r\n\r\n{buf.getvalue()}\r\n--{boundary}--\r\n').encode('utf-8')
    by_id = dict(rows)
    for attempt in range(tries):
        req = urllib.request.Request(CENSUS_URL, data=body, method='POST', headers={
            'Content-Type': f'multipart/form-data; boundary={boundary}',
            'User-Agent': dp.NOMINATIM_USER_AGENT})
        try:
            with urllib.request.urlopen(req, timeout=timeout) as resp:
                text = resp.read().decode('utf-8', 'replace')
        except (urllib.error.URLError, TimeoutError, OSError) as e:
            print(f'  census {town}: chunk failed (try {attempt + 1}): {type(e).__name__}', flush=True)
            time.sleep(5 * (attempt + 1))
            continue
        found = {}
        for row in csv.reader(io.StringIO(text)):
            if len(row) < 6 or row[2] != 'Match' or row[3] != 'Exact' or ',' not in row[5]:
                continue
            try:
                lng, lat = (float(x) for x in row[5].split(','))
                key = by_id[int(row[0])]
            except (ValueError, KeyError):
                continue
            parts = [p.strip() for p in row[4].split(',')]
            zip5 = parts[-1][:5] if parts and re.fullmatch(r'\d{5}(?:-\d{4})?', parts[-1]) else ''
            if len(parts) >= 2 and parts[-2] == 'WA' and zip_town(zip5):
                found[key] = (zip5, round(lat, 6), round(lng, 6))
        return found
    return None


def census_pass(keys, town, stats):
    out = {}
    chunks = [keys[i:i + CENSUS_CHUNK] for i in range(0, len(keys), CENSUS_CHUNK)]
    for chunk in chunks:
        got = census_call(list(enumerate(chunk)), town)
        if got is None:
            stats['census chunks not answered'] += 1
            continue
        out.update(got)
    return out


TYPOS = {'DIVISON': 'DIVISION', 'PKY': 'PKWY', 'PARKWAY': 'PKWY', 'DISHMAN-MICA': 'DISHMAN MICA'}
HIGHWAY_RE = re.compile(r'^(\d+)\s+(?:([NSEW])\s+)?(?:US|SR|STATE|HIGHWAY|HWY)[\s-]*(?:RTE?|ROUTE)?[\s-]*(\d{1,3})\b')
# what the county's numbered highways are called along their addressed stretches
HIGHWAY_NAMES = {('2', 'W'): ('W SUNSET HWY',), ('2', ''): ('W SUNSET HWY',), ('2', 'N'): ('N NEWPORT HWY',),
                 ('395', 'N'): ('N DIVISION ST', 'N HIGHWAY 395'), ('902', 'E'): ('E STATE ROUTE 902', 'E LAKE ST'),
                 ('27', 'S'): ('S STATE ROUTE 27', 'S PINES RD')}


def variants(key):
    """Other spellings of an address to ask the Census for when it does not
    know the one typed: a typing slip put right, a unit typed into the
    street, a street with no type given one (streets run north-south and
    avenues east-west in the county's grid), a numbered highway by its
    name."""
    toks = [TYPOS.get(t, t) for t in key.split()]
    base = ' '.join(t for t in toks if not re.fullmatch(r'#\w+|\d/\d', t))
    base = re.sub(r'\s+VALLEY MALL\b.*$', ' AVE', base)
    base = re.sub(r'\bPKWY ST$', 'PKWY', base)
    out = [base] if base != key else []
    m = HIGHWAY_RE.match(base)
    if m:
        out += [f'{m.group(1)} {name}' for name in HIGHWAY_NAMES.get((m.group(3), m.group(2) or ''), ())]
        return out
    btoks = base.split()
    typed = [t for t in btoks[2:] if t in dp.SPK_STREET_TYPES]
    if len(btoks) >= 3 and btoks[1] in dp.SPK_DIRS:
        first, second = ('ST', 'AVE') if btoks[1] in ('N', 'S') else ('AVE', 'ST')
        if not typed:
            out += [f'{base} {first}', f'{base} {second}', f'{base} RD', f'{base} BLVD']
        elif btoks[-1] in ('ST', 'AVE'):
            out.append(' '.join(btoks[:-1] + ['AVE' if btoks[-1] == 'ST' else 'ST']))
    return out


def by_name(names, candidates):
    """The one of an address's candidate (zip, lat, lng) answers whose town a
    facility there is named for ('Deer Park Dairy Queen', an EWU hall), else
    None."""
    text = ' '.join(names).upper()
    if re.search(r'\bEWU\b|EASTERN WASHINGTON UNIV', text):
        text += ' CHENEY'
    picks = [c for c in candidates if zip_town(c[0]) != 'Spokane'
             and re.search(r'\b' + re.escape(zip_town(c[0]).upper()) + r'\b', text)]
    return picks[0] if len({c[0] for c in picks}) == 1 else None


def road_word(key):
    """The word of a street's name a geocoder's road must share: the first
    that is not the number, a direction or a type."""
    for tok in key.split()[1:]:
        t = tok.upper().strip('.,')
        if t in dp.SPK_DIRS or t in dp.SPK_STREET_TYPES or not re.search(r'[A-Z0-9]', t):
            continue
        return re.sub(r'(?<=\d)(?:ST|ND|RD|TH)$', '', t)
    return ''


def nominatim_one(key):
    """(zip, lat, lng) for a street OpenStreetMap places in Spokane County at
    that house number, else None."""
    params = {'street': key.title(), 'county': 'Spokane County', 'state': 'Washington', 'countrycodes': 'us',
              'format': 'jsonv2', 'addressdetails': 1, 'limit': 3}
    req = urllib.request.Request(NOMINATIM_URL + '?' + urllib.parse.urlencode(params),
                                 headers={'User-Agent': dp.NOMINATIM_USER_AGENT})
    try:
        with urllib.request.urlopen(req, timeout=30) as resp:
            res = json.loads(resp.read().decode('utf-8'))
    except (urllib.error.URLError, TimeoutError, OSError, ValueError):
        return 'unanswered'
    number = key.split()[0]
    word = road_word(key)
    for top in res or []:
        a = top.get('address') or {}
        if 'Spokane' not in str(a.get('county') or ''):
            continue
        if str(a.get('house_number') or '').upper() != number.upper():
            continue
        road = re.sub(r'[^A-Z0-9 ]', ' ', str(a.get('road') or '').upper())
        if word and word not in re.sub(r'(?<=\d)(?:ST|ND|RD|TH)\b', '', road).split():
            continue
        zip5 = re.sub(r'\D', '', str(a.get('postcode') or ''))[:5]
        if not zip_town(zip5):
            continue
        try:
            return zip5, round(float(top['lat']), 6), round(float(top['lon']), 6)
        except (KeyError, TypeError, ValueError):
            continue
    return None


def main(argv=None):
    ap = argparse.ArgumentParser(description=__doc__.split('\n')[0])
    ap.add_argument('--pdf', help='the report file (default: downloaded from the district)')
    ap.add_argument('--out', default=dp.SPK_PLACES_FILE)
    ap.add_argument('--write', action='store_true', help='ask the geocoders and write the table')
    ap.add_argument('--retry-missing', action='store_true', help='ask again for addresses stored as not found')
    ap.add_argument('--nominatim-max', type=int, default=900)
    args = ap.parse_args(argv)

    pdf = open(args.pdf, 'rb').read() if args.pdf else dp._spk_download()
    facs, meta = dp._spk_report(pdf)
    names_at = defaultdict(set)
    for f in facs:
        names_at[dp._spk_key(f['address'])].add(f['name'])
    keys = sorted(k for k in names_at if re.match(r'\d+[A-Za-z]?\s+\S', k))
    table = {}
    if os.path.exists(args.out):
        with open(args.out, encoding='utf-8') as fh:
            table = (json.load(fh) or {}).get('places') or {}
    todo = [k for k in keys if k not in table or (args.retry_missing and table[k] is None)]
    print(f"report {meta['from']}..{meta['to']} printed {meta['printed']}: {len(facs)} facilities, "
          f"{len(keys)} street addresses, {len(table)} in the table, {len(todo)} to ask", flush=True)
    if not args.write or not todo:
        return 0

    stats = Counter()
    found = census_pass(todo, TOWNS[0], stats)
    print(f"census {TOWNS[0]}: {len(found)} of {len(todo)} placed", flush=True)
    left = [k for k in todo if k not in found]
    hits = defaultdict(dict)
    for town in TOWNS[1:]:
        got = census_pass(left, town, stats)
        for k, v in got.items():
            hits[k][v[0]] = v
        print(f'census {town}: {len(got)} matched', flush=True)
    # other spellings of what the Census did not know as typed
    spelled = {}
    for k in left:
        if k not in hits:
            for v in variants(k):
                spelled.setdefault(v, k)
    for town in TOWNS:
        got = census_pass(sorted(spelled), town, stats)
        for v, hit in got.items():
            hits[spelled[v]][hit[0]] = hit
            stats['matched under another spelling'] += 1
    for k, by_zip in hits.items():
        if len(by_zip) == 1:
            found[k] = next(iter(by_zip.values()))
            continue
        pick = by_name(names_at[k], list(by_zip.values()))
        if pick:
            found[k] = pick
            stats['matched in two towns, settled by the facility\'s name'] += 1
        else:
            stats['matched in two towns, left to OpenStreetMap'] += 1
    left = [k for k in todo if k not in found]
    print(f'census: {len(found)} placed, {len(left)} left', flush=True)
    missing = []
    for n, k in enumerate(left):
        if n >= args.nominatim_max:
            stats['not asked of OpenStreetMap (cap)'] += 1
            continue
        got = nominatim_one(k)
        time.sleep(NOMINATIM_PAUSE)
        if got == 'unanswered':
            stats['OpenStreetMap did not answer'] += 1
        elif got:
            found[k] = got
            stats['placed by OpenStreetMap'] += 1
        else:
            missing.append(k)
        if n % 50 == 49:
            print(f'  openstreetmap: {n + 1}/{len(left)} asked, {stats["placed by OpenStreetMap"]} placed', flush=True)
    for k, (zip5, lat, lng) in found.items():
        table[k] = [zip_town(zip5), zip5, lat, lng]
    for k in missing:
        table[k] = None                      # asked, not found
    out = {
        'note': ("Spokane County street addresses from the Health District's report file, each with its postal "
                 'town, ZIP and point (scripts/spokane_towns.py: the Census geocoder, then OpenStreetMap, '
                 '(c) OpenStreetMap contributors, ODbL); null = asked and not found.'),
        'places': {k: table[k] for k in sorted(table)},
    }
    with open(args.out, 'w', encoding='utf-8') as fh:
        json.dump(out, fh, ensure_ascii=False, separators=(',', ':'), sort_keys=False)
        fh.write('\n')
    placed = sum(1 for k in keys if table.get(k))
    towns = Counter(table[k][0] for k in keys if table.get(k))
    print(f'{placed} of {len(keys)} addresses placed, {sum(1 for k in keys if k in table and table[k] is None)} '
          f'not found, {sum(1 for k in keys if k not in table)} not asked; {dict(stats)}', flush=True)
    print('towns:', dict(towns.most_common()), flush=True)
    return 0


if __name__ == '__main__':
    sys.exit(main())
