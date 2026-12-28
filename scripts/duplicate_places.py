#!/usr/bin/env python3
"""
duplicate_places.py: how many restaurants are stored under more than one
record, and which rule would tell. Read-only: it reads an export and writes a
report; it merges, labels and deletes nothing. Stdlib only.

    python3 scripts/duplicate_places.py --export d1_export.jsonl.gz \\
        [--csv pairs.csv] [--json summary.json]

--export is export-d1.yml run with `places` (every restaurant with its
address and inspection days).

Why records split: a restaurant id hashes name, address and city as the
department typed them. A department that adds a space ("633   Folsom St"),
writes "Street" for "St" or drops an apostrophe files the next visit under a
new id, and the old record stays on the site with its last grade. A new
permit under a changed name ("I Love Pho Noodle Soup Grill", then "I Luv
Pho") does the same.

Two records are compared only inside one department, one state and ZIP (the
town when there is no ZIP), one house number, street, street type and
suite, and one direction where both addresses have one ("200 2nd Ave" and
"200 E 2nd Ave" can be one place; "200 E" and "200 W" never). Then:

  respelled   the names have the same letters and digits once spaces,
              punctuation, accents, "&" / "and" and legal suffixes are set
              aside. By the site's own definition (one name at one address is
              one restaurant, several permits or not) they are one place.
  renamed     the names are close but not the same: one starts with the
              other, or 85% alike. Never when what differs is a word or a
              small number that names a part of a place (bar, kitchen, truck,
              "#2": PART_WORDS), nor when the two were ever inspected on the
              same day (two permits side by side).
  (nothing)   any other two names: different businesses share addresses.

A department that moved to another feed (Austin's open dataset to its
portal, Sacramento's open layer to its portal: `SUCCESSORS`) is one
department here. Its two feeds type a place their own way ("Pleasant Hill
Elementary School" and "Pleasant Hill Elementary" for one school), and a
place stored from both is one record from each. So a pair with one record
from each feed is also

  refiled     close names (as `renamed`) and an inspection day in common: one
              visit read from both feeds, which is the department saying they
              are one place. merge_places.py folds it once the stored rows
              agree (its `same_visit`: the same score that day where both feeds
              carry the department's score). Within one feed a shared day is
              two permits side by side, as before.

A `renamed` pair is only evidence. `finished` says when the older record can
be called an earlier one: its last visit came before the newer record's first,
and it has gone unvisited for `QUIET_DAYS`. The backtest replays that rule
over the history: of the older records it would have called finished, how many
were inspected again. On 2026-12-24: 29% the day the newer record appears, 24%
after six quiet months, 14% after twelve, 3.3% after eighteen (waiting for the
newer record's second visit instead: 14%).

Tests: python3 -m unittest tests.test_duplicate_places
"""
import argparse
import csv
import gzip
import json
import re
import sys
import unicodedata
from collections import Counter, defaultdict
from datetime import date, timedelta
from difflib import SequenceMatcher

DIRECTIONS = {'north': 'n', 'south': 's', 'east': 'e', 'west': 'w', 'n': 'n', 's': 's', 'e': 'e', 'w': 'w',
              'northeast': 'ne', 'northwest': 'nw', 'southeast': 'se', 'southwest': 'sw',
              'ne': 'ne', 'nw': 'nw', 'se': 'se', 'sw': 'sw'}
STREET_TYPES = {
    'ave': 'ave', 'avenue': 'ave', 'av': 'ave', 'st': 'st', 'street': 'st', 'str': 'st', 'rd': 'rd', 'road': 'rd',
    'dr': 'dr', 'drive': 'dr', 'blvd': 'blvd', 'boulevard': 'blvd', 'pike': 'pike', 'pk': 'pike', 'pkwy': 'pkwy',
    'parkway': 'pkwy', 'pky': 'pkwy', 'hwy': 'hwy', 'highway': 'hwy', 'ln': 'ln', 'lane': 'ln', 'ct': 'ct',
    'court': 'ct', 'cir': 'cir', 'circle': 'cir', 'pl': 'pl', 'place': 'pl', 'ter': 'ter', 'terrace': 'ter',
    'way': 'way', 'wy': 'way', 'sq': 'sq', 'square': 'sq', 'plz': 'plz', 'plaza': 'plz', 'trl': 'trl',
    'trail': 'trl', 'tpke': 'tpke', 'turnpike': 'tpke', 'fwy': 'fwy', 'freeway': 'fwy', 'expy': 'expy',
    'expressway': 'expy', 'loop': 'loop'}
TYPE_CODES = frozenset(STREET_TYPES.values())
UNIT_WORDS = frozenset('ste suite unit apt no number bldg building fl floor flr rm room space spc sp store shop '
                       'stall kiosk level lvl bay booth'.split())
LEGAL_WORDS = frozenset('llc inc incorporated corp corporation co company ltd lp llp pllc the dba and'.split())
ROMAN = frozenset('ii iii iv vi vii viii ix'.split())
# A word that names a part of a place, or one of several units of a business:
# two names that differ in one are two permits, not one place renamed.
PART_WORDS = frozenset(
    'bar bars pool mobile truck trailer cart kitchen prep banquet catering commissary deli bakery meat seafood '
    'produce snack concession concessions stand upper lower north south east west base floor cafeteria lounge '
    'beverage bev dessert patio rooftop roof market grocery sushi starbucks coffee temp temporary event events '
    'seasonal unit boo operation main second third first middle high elementary early employee team dining room '
    'service hut booth kiosk tent dishroom barista juice hall club suites suite building pantry storage warehouse '
    'annex cooler wine beer liquor tap tasting satellite buffet breakfast infant toddler preschool'.split())
ALIKE = 0.85                      # SequenceMatcher ratio of two names' letters
MIN_PREFIX = 5                    # "I Luv Pho" starts "I Luv Pho Noodle Soup & Grill"
UNIT_NUMBER_MAX = 99              # a name's '#2' is a unit; '#969' is a store number
QUIET_DAYS = 548                  # 18 months, the site's own line for a recent inspection
BUILDING_MAX = 150                # an airport or a stadium: too many permits to compare by name

HOUSE_RE = re.compile(r'\s*(\d[\w-]*)')

# A department's feed that another has replaced: the old feed's source label,
# then (the new feed's label, the source_id prefix of the old feed's stored
# visits, whether both feeds carry the department's own score for a visit).
# The prefixes are the config's 'supersedes' (write_d1_sql replaces the old
# copy of a visit under the SAME record; a place the feeds spell differently
# had a record of each until this). Sacramento's layer made its scores up from
# a result word, so a shared day is enough there.
SUCCESSORS = {
    'Austin Open Data': ('Austin-Travis County Health Dept', 'atx_', True),
    'Sacramento County Open Data': ('Sacramento County Health Dept', 'sac_', False),
    # Houston's Tyler search to its Hedgerow portal (2026-12-27): neither
    # publishes a score, each computed its own, so a shared day is enough.
    'Houston Health Dept': ('Houston Health Department', 'hou_', False),
}


def department(source):
    """The label a source's records are compared under: a replaced feed's
    successor, else the label itself."""
    return SUCCESSORS.get(source, (source,))[0]


def cross_feed(a, b):
    """(old record, new record) when the two come from a replaced feed and
    its successor, else None."""
    for old, new in ((a, b), (b, a)):
        if old.get('source') in SUCCESSORS and new.get('source') == department(old.get('source')):
            return old, new
    return None


# UTF-8 read as Latin-1 (Florida's extract from July 2026 on: "Cafã\x89",
# "JETâ\x80\x99S"; the pipeline's title case lowered the lead byte).
GARBLE_RE = re.compile('[\u00e2\u00c2]\u0080[\u0080-\u00bf]|[\u00e3\u00c3][\u0080-\u00bf]')


def ungarble(text):
    """The text with UTF-8 that was read as Latin-1 put right."""
    def fix(m):
        t = m.group()
        lead = b'\xe2' if len(t) == 3 else b'\xc3'
        try:
            return (lead + t[1:].encode('latin-1')).decode('utf-8')
        except UnicodeDecodeError:
            return t
    # an inverted question mark inside a word is the state's own apostrophe
    return re.sub('(?<=\\w)\u00bf(?=\\w)', "'", GARBLE_RE.sub(fix, text or ''))


def _plain(text):
    text = unicodedata.normalize('NFKD', ungarble(text))
    return ''.join(c for c in text if not unicodedata.combining(c)).lower()


def address_parts(address):
    """(house, street, type, direction, suite) of a street address, or None
    with no house number."""
    s = re.sub(r'(\d+)(?:st|nd|rd|th)\b', r'\1', _plain(address).replace('.', ' '))
    toks = re.findall(r'#|[a-z0-9]+(?:-[a-z0-9]+)*', s)
    if not toks or not toks[0][0].isdigit():
        return None
    words, direction, unit, in_unit = [], set(), [], False
    for t in toks[1:]:
        if t == '#' or (t in UNIT_WORDS and words):
            in_unit = True
        elif in_unit:
            unit.append(t)
        elif t in DIRECTIONS:
            direction.add(DIRECTIONS[t])
        elif re.fullmatch(r'\d{5}(?:-\d{4})?', t) and words:
            continue                               # a ZIP typed into the street
        else:
            words.append(STREET_TYPES.get(t, t))
    if not words:
        return None
    kinds = [k for k, w in enumerate(words) if w in TYPE_CODES and k]
    kind = ''
    if kinds:
        k = kinds[-1]
        kind = words[k]
        tail = words[k + 1:]
        if tail and not unit and all(re.fullmatch(r'[a-z]?\d+[a-z]?|[a-z]', w) for w in tail):
            unit, tail = tail, []                  # "8870 W Atlantic Ave D4"
        words = words[:k] + tail
    # "Ste D 4" is "Ste D4", but "Bldg 2 Ste 5" is not "Ste 25"
    suite = re.sub(r'(?<=\d) (?=\d)', '/', ' '.join(unit)).replace(' ', '').replace('-', '')
    return toks[0], ' '.join(words), kind, ''.join(sorted(direction)), suite


def name_parts(name):
    """(words, marks): the name's words without legal suffixes, and the
    numbers and single letters that tell two units of one business apart."""
    s = re.sub(r"['\u2018\u2019`]", '', _plain(name)).replace('&', ' and ')
    s = re.sub(r'(\d+)(?:st|nd|rd|th)\b', r'\1', s)
    words, marks = [], set()
    for t in re.findall(r'[a-z]+|\d+', s):
        if t.isdigit():
            marks.add(str(int(t)))
        elif len(t) == 1 or t in ROMAN:
            marks.add(t)
        elif t not in LEGAL_WORDS:
            words.append(t)
    return tuple(words), frozenset(marks)


def name_relation(a, b):
    """'respelled', 'renamed' or None for two name_parts."""
    (wa, ma), (wb, mb) = a, b
    ka, kb = ''.join(wa), ''.join(wb)
    if not ka or not kb:
        return None
    if ka == kb and ma == mb:
        return 'respelled'
    if ma - mb and mb - ma:
        return None
    if any(m.isdigit() and int(m) <= UNIT_NUMBER_MAX or not m.isdigit() for m in ma ^ mb):
        return None
    if ka == kb:
        return 'renamed'                           # 'Wingstop' and 'Wingstop #969'
    if (set(wa) ^ set(wb)) & PART_WORDS:
        return None
    short, full = sorted((ka, kb), key=len)
    if len(short) >= MIN_PREFIX and full.startswith(short):
        return 'renamed'
    m = SequenceMatcher(None, ka, kb, autojunk=False)
    return 'renamed' if m.quick_ratio() >= ALIKE and m.ratio() >= ALIKE else None


def _day(s):
    try:
        return date(int(s[:4]), int(s[5:7]), int(s[8:10]))
    except (TypeError, ValueError):
        return None


def finished(older_days, newer_days, today):
    """Whether, on `today`, the older record can be called an earlier one
    (both lists of ISO days). Never when the two overlap."""
    old = [d for d in older_days if d <= today]
    new = [d for d in newer_days if d <= today]
    if not old or not new or max(old) >= min(new):
        return False
    last, now = _day(max(old)), _day(today)
    return bool(last and now and (now - last).days >= QUIET_DAYS)


def read_places(path):
    with gzip.open(path, 'rt', encoding='utf-8') as f:
        for line in f:
            r = json.loads(line)
            if 'id' in r:
                yield r


def buildings(rows):
    """The records of one department at one street address, two or more."""
    rough = defaultdict(list)
    for r in rows:
        m = HOUSE_RE.match(r.get('address') or '')
        if m and r.get('name'):
            z = re.match(r'\s*(\d{5})', r.get('zip') or '')
            where = z.group(1) if z else _plain(r.get('city'))
            rough[(department(r.get('source')), r.get('state'), where, m.group(1).lower())].append(r)
    for key, group in rough.items():
        if len(group) < 2:
            continue
        exact = defaultdict(list)
        for r in group:
            a = address_parts(r['address'])
            if a:
                # the direction is compared pair by pair (`pairs`): a department
                # that types "200 E 2nd Ave" one visit and "200 2nd Ave" the
                # next stored one place twice (468 pairs on 2026-12-28)
                exact[(a[0], a[1], a[4])].append((a[2], a[3], r))
        for sub in exact.values():
            if 2 <= len(sub) <= BUILDING_MAX:
                yield sub


def pairs(rows):
    """(relation, older, newer) for every two records that look like one
    place; older / newer by first inspection. `side by side` is a renamed pair
    once inspected on the same day: two permits, kept for the backtest, which
    must not know on day one what a later visit showed. `refiled` is such a
    pair with one record from each feed of a department that moved (see the
    module docstring)."""
    for sub in buildings(rows):
        named = [(kind, way, r, name_parts(r['name'])) for kind, way, r in sub]
        for i, (ka, wa, a, na) in enumerate(named):
            for kb, wb, b, nb in named[i + 1:]:
                if ka and kb and ka != kb:
                    continue                       # 100 Main St is not 100 Main Ave
                if wa and wb and wa != wb:
                    continue                       # 100 N Main St is not 100 S Main St
                rel = name_relation(na, nb)
                if not rel:
                    continue
                if rel == 'renamed' and set(a['days']) & set(b['days']):
                    # one visit read from both feeds, or two permits inspected together
                    rel = 'refiled' if cross_feed(a, b) else 'side by side'
                first = lambda r: min(r['days'], default='9999')      # noqa: E731
                yield (rel, a, b) if first(a) <= first(b) else (rel, b, a)


def groups(pair_list):
    """Records joined by a relation, as lists (union-find by id). A list whose
    records do not all pair with one another is left out: "100 Main St" and
    "100 Main Ave" must not become one place through a bare "100 Main"."""
    parent = {}

    def find(x):
        parent.setdefault(x, x)
        while parent[x] != x:
            parent[x] = parent[parent[x]]
            x = parent[x]
        return x
    recs, linked = {}, set()
    for _, a, b in pair_list:
        recs[a['id']], recs[b['id']] = a, b
        linked.add(frozenset((a['id'], b['id'])))
        parent[find(a['id'])] = find(b['id'])
    out = defaultdict(list)
    for i, r in recs.items():
        out[find(i)].append(r)
    return [g for g in out.values()
            if len(g) == 2 or all(frozenset((a['id'], b['id'])) in linked
                                  for i, a in enumerate(g) for b in g[i + 1:])]


def calls(older_days, newer_days):
    """The days on which `finished` can turn true: a newer visit, or the day
    the older record's quiet spell reaches QUIET_DAYS."""
    out = {d for d in newer_days if _day(d)}
    for d in older_days:
        if _day(d):
            out.add((_day(d) + timedelta(days=QUIET_DAYS)).isoformat())
    return sorted(out)


def backtest(renamed, today, rule=None):
    """Replay `finished` over the history of the renamed pairs: on the first
    day it would have said so (a year or more before `today`), and whether the
    older record was inspected again after that day."""
    end = _day(today)
    rule = rule or finished
    c = Counter()
    for _, a, b in renamed:
        for d in calls(a['days'], b['days']):
            if rule(a['days'], b['days'], d):
                if (end - _day(d)).days >= 365:
                    c['called'] += 1
                    c['seen_again'] += any(x > d for x in a['days'])
                break
    return c


def summarize(rows, today):
    rows = list(rows)
    found = list(pairs(rows))
    same = [p for p in found if p[0] == 'respelled']
    near = [p for p in found if p[0] == 'renamed']
    beside = [p for p in found if p[0] == 'side by side']
    refiled = [p for p in found if p[0] == 'refiled']
    merged = groups(same)
    done = [p for p in near if finished(p[1]['days'], p[2]['days'], today)]
    out = {
        'records': len(rows),
        'respelled': {'places': len(merged), 'records': sum(map(len, merged)),
                      'extra_records': sum(len(g) - 1 for g in merged),
                      'by_source': Counter(g[0]['source'] for g in merged for _ in g[1:]).most_common(),
                      'across_feeds': sum(1 for p in same if cross_feed(p[1], p[2]))},
        'refiled': {'pairs': len(refiled), 'by_source': Counter(cross_feed(a, b)[0]['source']
                                                                  for _, a, b in refiled).most_common()},
        'renamed': {'pairs': len(near), 'older_finished': len({p[1]['id'] for p in done}),
                    'by_source': Counter(p[1]['source'] for p in done).most_common(),
                    'side_by_side': len(beside),
                    'backtest': dict(backtest(near + beside, today))},
    }
    return out, same + refiled, near, done


def main(argv=None):
    ap = argparse.ArgumentParser(description=__doc__.split('\n\n')[0])
    ap.add_argument('--export', required=True)
    ap.add_argument('--today', default=date.today().isoformat())
    ap.add_argument('--csv', default='', help='write every pair here')
    ap.add_argument('--json', default='', help='write the counts here')
    args = ap.parse_args(argv)
    out, same, near, done = summarize(read_places(args.export), args.today)
    ended = {(p[1]['id'], p[2]['id']) for p in done}
    if args.csv:
        with open(args.csv, 'w', newline='', encoding='utf-8') as f:
            w = csv.writer(f)
            w.writerow(['relation', 'older_finished', 'source', 'city', 'state', 'zip',
                        'older_name', 'older_address', 'older_grade', 'older_score', 'older_first', 'older_last',
                        'older_visits', 'newer_name', 'newer_address', 'newer_grade', 'newer_score', 'newer_first',
                        'newer_last', 'newer_visits', 'older_id', 'newer_id'])
            for rel, a, b in same + near:
                row = [rel, 'yes' if (a['id'], b['id']) in ended else '', a['source'], a['city'], a['state'], a['zip']]
                for r in (a, b):
                    row += [r['name'], r['address'], r['vetted_grade'], r['weighted_score'],
                            min(r['days'], default=''), max(r['days'], default=''), len(r['days'])]
                w.writerow(row + [a['id'], b['id']])
    if args.json:
        with open(args.json, 'w', encoding='utf-8') as f:
            json.dump(out, f, indent=1)
    print(json.dumps(out, indent=1))
    return 0


if __name__ == '__main__':
    sys.exit(main())
