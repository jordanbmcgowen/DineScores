#!/usr/bin/env python3
"""Montgomery County MD: one place, one record.

The county types a place's name, address and town again on every licence
record, and an inspection carries its licence's spelling ('SILVER SPRING' and
'Silver\\xa0Spring', '900 Ellsworth Dr' and '900 Ellsworth Drive', "PAPA JOHN'S
PIZZA #0668" and 'Papa Johns Pizza'). The id hashes name, address and town, so
one place was stored two or three times. The fetcher now cleans the town and
the address's punctuation (dinescores_pipeline._moco_place); this tool finds
the spellings that are one place, writes the one spelling each ships under
(data/moco_place_aliases.json) and moves the stored rows.

  read   the county's table (every spelling of every inspection, with the
         newest daily snapshot it is in) and the site's row of every stored
         Montgomery place (the D1 export carries no address), into a work
         folder. Needs an `export-d1.yml` artifact of the source
         'Montgomery County Open Data'.
  table  fold the spellings and write data/moco_place_aliases.json; --show
         prints every fold for review.
  apply  the seed (guarded statement by statement, safe to load twice) and
         the same move in public/data.js, data/storefront_pins.json and
         data/city_sizes.json. A dry run unless --write.

Which spellings are one place (never a guess on the name alone):
  1. the same letters and digits in name and address, in one ZIP;
  2. a spelling the county no longer uses, when every inspection once filed
     under it is now filed under one other spelling at the same street
     address (a rename) or under the same name in the same ZIP (an address
     corrected);
  3. the same name (legal words, accents and punctuation aside), ZIP, house
     number and street, when what is left of the address and the numbers in
     the name do not contradict each other: 'Ste 100' and nothing are one
     place, 'Ste 100' and 'Ste 2200' are two, and so are 'Tacos El Rey #3'
     and '#8' at one commissary. A small number or a roman numeral in a name
     ('#2', 'II') is a second truck or shop: it is never joined to the name
     without one. Spellings of which any two contradict each other are joined
     only where they are equal.

Run it again (read, table, apply) when doubles pile up: a spelling the table
does not know ships as typed, under an id of its own.
"""
import argparse
import datetime
import difflib
import gzip
import json
import os
import re
import sys
import time
import unicodedata
import urllib.parse
import urllib.request
from collections import Counter, defaultdict

REPO = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, REPO)
import dinescores_pipeline as dp  # noqa: E402

SITE = 'https://dinescores.com'
USER_AGENT = 'DineScores/1.0 (+https://dinescores.com)'
SOURCE = 'Montgomery County Open Data'
LITE_CAP = 30000
GRADE_ORDER = {'A': 0, 'B': 1, 'C': 2, 'F': 3}
ABOUT = ("Montgomery County MD places the county spells more than one way. "
         "aliases: the letters and digits of a spelling's name and address plus its ZIP "
         "(dinescores_pipeline._moco_spelling_key) -> the [name, address, town] the place ships "
         "under. Built by scripts/moco_places.py from the county's own table; a spelling not "
         "listed ships as typed.")

# ── telling spellings apart ──────────────────────────────────────────────────
STREET_TYPES = frozenset(
    'ave avenue av st street str rd road dr drive blvd boulevard pike pk pkwy parkway hwy highway '
    'ln lane ct court cir circle pl place ter terrace terr way sq square plz plaza ctr center '
    'centre mall row tpke turnpike trl trail cres crescent aly alley rte route'.split())
UNIT_WORDS = frozenset(
    'ste suite unit apt no num number bldg building fl floor flr rm room space spc store shop '
    'stall kiosk level lvl bay booth dept'.split())
DIRECTIONS = {'north': 'n', 'south': 's', 'east': 'e', 'west': 'w', 'n': 'n', 's': 's', 'e': 'e',
              'w': 'w', 'northeast': 'ne', 'northwest': 'nw', 'southeast': 'se',
              'southwest': 'sw', 'ne': 'ne', 'nw': 'nw', 'se': 'se', 'sw': 'sw'}
LEGAL_WORDS = frozenset(
    'llc inc incorporated corp corporation co company ltd lp llp pllc the dba ta of and'.split())
ROMAN = frozenset('ii iii iv vi vii viii ix'.split())
ORDINAL_RE = re.compile(r'^(\d+)(?:st|nd|rd|th)$')
TOKEN_RE = re.compile(r'\d+(?:st|nd|rd|th)?|[a-z]+')


def _plain(text):
    text = unicodedata.normalize('NFKD', text or '')
    return ''.join(ch for ch in text if not unicodedata.combining(ch)).lower()


def name_parts(name):
    """(core, marks) of a name: its words run together without legal words,
    accents or punctuation, and the tokens that tell two units of one
    business apart (numbers, single letters, roman numerals, directions)."""
    text = re.sub(r"['‘’`]", '', _plain(name)).replace('&', ' and ')
    core, marks = [], set()
    for tok in TOKEN_RE.findall(text):
        m = ORDINAL_RE.match(tok)
        if tok.isdigit() or m:
            marks.add(str(int(m.group(1) if m else tok)))
        elif len(tok) == 1 or tok in ROMAN or tok in DIRECTIONS:
            marks.add(DIRECTIONS.get(tok, tok))
        elif tok not in LEGAL_WORDS:
            core.append(tok)
    return ''.join(core), frozenset(marks)


def address_parts(address, town=''):
    """(house number, street word, what is left) of a street address, or None
    when it has no house number. What is left: directions, unit letters and
    numbers, a second street's words; never street types, unit words, the
    town, the state or a ZIP."""
    toks = TOKEN_RE.findall(_plain(address))
    if not toks or not toks[0].isdigit():
        return None
    house, rest = toks[0], toks[1:]
    town_words = set(TOKEN_RE.findall(_plain(town))) | {'md', 'maryland'}
    street, left = None, set()
    for tok in rest:
        if re.fullmatch(r'\d{5}', tok) and street:
            continue                                   # a ZIP typed into the address
        if street is None:
            if tok in DIRECTIONS or (len(tok) == 1 and tok.isalpha()):
                left.add(DIRECTIONS.get(tok, tok))
                continue
            street = tok
            continue
        if tok in STREET_TYPES or tok in UNIT_WORDS or tok in town_words:
            continue
        left.add(DIRECTIONS.get(tok, tok))
    if street is None:
        return None
    return house, street, frozenset(left)


class Spelling:
    """One alias key and what was seen under it."""
    __slots__ = ('key', 'places', 'where', 'newest', 'visits', 'stored', 'in_table', 'core',
                 'marks', 'addr')

    def __init__(self, key):
        self.key, self.places = key, Counter()         # places: (name, address, town) -> visits
        self.where = ''
        self.newest, self.visits = '', 0
        self.stored, self.in_table = [], False
        self.core, self.marks, self.addr = '', frozenset(), None

    def note(self, place, day, n=1):
        self.places[place] += n
        self.visits += n
        self.newest = max(self.newest, day or '')
        if not self.where:
            self.where = self.key.rsplit('|', 1)[1]
            self.core, self.marks = name_parts(place[0])
            self.addr = address_parts(place[1], place[2])

    @property
    def best(self):
        """The spelling's display form: its most seen, then the one with more
        lower-case letters (typed, not shouted)."""
        return max(self.places, key=lambda p: (self.places[p], sum(c.islower() for c in ''.join(p)), p))

    @property
    def ids(self):
        return {dp.make_restaurant_id(*p) for p in self.places}

    @property
    def bucket(self):
        return (self.where, self.addr[0], self.addr[1]) if self.addr else None

    @property
    def name_sig(self):
        return frozenset(f'n:{t}' for t in self.marks)

    @property
    def sig(self):
        return frozenset(f'a:{t}' for t in (self.addr[2] if self.addr else ())) | self.name_sig


class Folds:
    """Union-find over alias keys, with the reason of every join."""

    def __init__(self):
        self.parent, self.why = {}, []

    def find(self, k):
        self.parent.setdefault(k, k)
        while self.parent[k] != k:
            self.parent[k] = self.parent[self.parent[k]]
            k = self.parent[k]
        return k

    def join(self, a, b, why):
        ra, rb = self.find(a), self.find(b)
        if ra != rb:
            self.parent[rb] = ra
            self.why.append((a, b, why))
            return True
        return False


UNIT_MARK_MAX = 99                # a name's '#2' is a unit; '#21094' is a store number


def _unit_mark(tag):
    kind, _, tok = tag.partition(':')
    return kind == 'n' and (tok in ROMAN or (tok.isdigit() and int(tok) <= UNIT_MARK_MAX))


def _agree(a, b):
    """True when two signatures do not contradict each other: one holds the
    other, and what it adds is no unit number of the name."""
    small, big = (a, b) if len(a) <= len(b) else (b, a)
    return small <= big and not any(_unit_mark(t) for t in big - small)


def _agreeing_groups(members):
    """The members of one bucket split into groups that may be one place:
    spellings linked by agreement, each group either agreeing pair by pair
    (joined whole) or not (joined only where the signatures are equal).
    Yields (group, whole)."""
    left = list(members)
    while left:
        group, queue = [left.pop()], []
        queue.append(group[0])
        while queue:
            at = queue.pop()
            for m in [m for m in left if _agree(at.sig, m.sig)]:
                left.remove(m)
                group.append(m)
                queue.append(m)
        yield group, all(_agree(a.sig, b.sig) for i, a in enumerate(group) for b in group[i + 1:])


def _typed_town(city):
    """A stored town as the county typed it: the old fetcher filed a blank
    cell under MOCO_NO_TOWN, where the ZIP's town now applies."""
    return '' if (city or '').strip() == dp.MOCO_NO_TOWN else (city or '')


def read_spellings(variants, stored):
    """({key: Spelling}, {inspection number: its current key}, {key: the keys
    its inspections are filed under now}, the keys the county uses in its
    newest snapshot). variants: the county's table, a row per spelling of an
    inspection. stored: [{'id', 'name', 'address', 'city', 'zip',
    'inspections': [{'source_id', 'inspection_date', ...}]}] of D1."""
    spellings, by_insp = {}, defaultdict(list)

    def spelling(name, address, city, zip5):
        place, key = dp._moco_spelling(name, address, city, (zip5 or '').strip()[:5])
        return spellings.setdefault(key, Spelling(key)), place

    newest_snapshot = max((v.get('last_seen') or '') for v in variants) if variants else ''
    for v in variants:
        if not (v.get('business_name') or '').strip() or not v.get('inspection_number'):
            continue
        day = str(v.get('inspection_start_date') or '')[:10]
        sp, place = spelling(v.get('business_name'), v.get('address'), v.get('city'), v.get('zip'))
        sp.in_table = True
        by_insp[v['inspection_number']].append((v.get('last_seen') or '', sp, place, day))
    current, live, once = {}, set(), defaultdict(set)
    for num, rows in by_insp.items():
        seen, sp, place, day = max(rows, key=lambda r: (r[0], r[1].key))
        sp.note(place, day)
        current[num] = sp.key
        if seen[:10] >= newest_snapshot[:10]:
            live.add(sp.key)
        for _, other, other_place, other_day in rows:
            once[other.key].add(num)
            if other is not sp and not other.places:
                other.note(other_place, '', 0)
    for r in stored:
        sp, place = spelling(r.get('name'), r.get('address'), _typed_town(r.get('city')), r.get('zip'))
        sp.stored.append(r['id'])
        if not sp.places:
            sp.note(place, r.get('inspection_date') or '', 0)
        elif place not in sp.places:
            sp.places[place] += 0
        sp.newest = max(sp.newest, r.get('inspection_date') or '')
        for insp in r.get('inspections') or []:
            num = str(insp.get('source_id') or '')
            if num.startswith('moco_'):
                once[sp.key].add(num[5:])
    now = {k: {current[n] for n in nums if n in current} for k, nums in once.items()}
    return spellings, current, now, live


def fold(spellings, now, live):
    """The Folds of the three rules in the module's docstring."""
    folds = Folds()
    for k in spellings:
        folds.find(k)
    # 3. one name, ZIP, house number and street; nothing contradicts.
    buckets = defaultdict(list)
    for sp in spellings.values():
        if sp.bucket and sp.core:
            buckets[sp.bucket + (sp.core,)].append(sp)
    for members in buckets.values():
        if len(members) < 2:
            continue
        for group, whole in _agreeing_groups(sorted(members, key=lambda m: m.key)):
            if whole:
                for m in group[1:]:
                    folds.join(group[0].key, m.key, 'same name and street address')
                continue
            by_sig = defaultdict(list)
            for m in group:
                by_sig[m.sig].append(m)
            for same in by_sig.values():
                for m in same[1:]:
                    folds.join(same[0].key, m.key, 'same name, street address and unit')
    # 2. a spelling the county dropped, all of whose inspections moved to one other.
    for key, sp in spellings.items():
        if key in live:
            continue
        targets = {folds.find(t) for t in now.get(key) or () if t != key}
        targets.discard(folds.find(key))
        if len(targets) != 1:
            continue
        to = spellings[next(t for t in now[key] if folds.find(t) in targets)]
        if sp.bucket and sp.bucket == to.bucket:
            folds.join(to.key, key, 'renamed at the same street address')
        elif sp.core and sp.core == to.core and sp.where == to.where and _agree(sp.name_sig, to.name_sig):
            folds.join(to.key, key, 'address corrected')
    return folds


def places_of(spellings, folds, keep=None):
    """[(the (name, address, town) a place ships under, its Spellings)] for
    every place with two or more ids among its spellings. keep: the alias
    file as it stands, so a place keeps the spelling it already ships under."""
    groups = defaultdict(list)
    for k, sp in spellings.items():
        groups[folds.find(k)].append(sp)
    out = []
    for members in groups.values():
        ids = set().union(*(m.ids for m in members))
        if len(ids) < 2:
            continue
        kept = Counter(tuple(keep[m.key]) for m in members if keep and m.key in keep)
        if kept:
            canon = kept.most_common(1)[0][0]
        else:
            head = max(members, key=lambda m: (m.newest, m.visits, m.in_table, m.key))
            canon = head.best
        out.append((canon, sorted(members, key=lambda m: m.key)))
    return sorted(out, key=lambda pm: pm[0])


def alias_table(places):
    return {m.key: list(canon) for canon, members in places for m in members}


def write_aliases(path, aliases, places):
    """The alias file: a spelling a line, sorted, so a rebuild diffs by place."""
    def js(v):
        return json.dumps(v, ensure_ascii=False)
    head = {'_about': ABOUT, 'built': datetime.date.today().isoformat(), 'places': places}
    lines = [f'{js(k)}: {js(v)}' for k, v in head.items()]
    rows = [f'{js(k)}: {js(list(v))}' for k, v in sorted(aliases.items())]
    with open(path, 'w', encoding='utf-8') as f:
        f.write('{\n' + ',\n'.join(lines) + ',\n"aliases": {\n' + ',\n'.join(rows) + '\n}\n}\n')


# ── the plan ─────────────────────────────────────────────────────────────────
def _hist(inspections):
    """[[date, score], ...] newest first, a day once at its lowest score."""
    by_date = {}
    for i in inspections or []:
        d, s = i.get('inspection_date') or '', i.get('risk_score')
        if d and (d not in by_date or (s or 0) < (by_date[d] or 0)):
            by_date[d] = s
    return [[d, by_date[d]] for d in sorted(by_date, reverse=True)]


def _worse(a, b):
    return a if GRADE_ORDER.get(a, 0) >= GRADE_ORDER.get(b, 0) else b


def _regrade(keeper, others):
    """nyc_dedupe.py's rule for a record that gains other records' history:
    the weighted score is recomputed only when the stored one is the blend of
    the record's own inspections and the newest three change; a letter worse
    than its score (a text F, a cap) stays."""
    own = keeper.get('inspections') or []
    old_hist = _hist(own)
    new_hist = _hist(own + [i for r in others for i in r.get('inspections') or []])
    ws, vg = keeper.get('weighted_score'), keeper.get('vetted_grade')
    if not old_hist or ws != dp._weighted_from_history(old_hist) or old_hist[:3] == new_hist[:3]:
        return None
    new_ws = dp._weighted_from_history(new_hist)
    new_vg = dp.calculate_vetted_grade(new_ws)
    if vg and vg != dp.calculate_vetted_grade(ws or 0):
        new_vg = _worse(new_vg, vg)
    if dp.calculate_vetted_grade(keeper.get('risk_score') or 0) == 'F':
        new_vg = 'F'
    if (new_ws, new_vg) == (ws, vg):
        return None
    return {'weighted_score': new_ws, 'vetted_grade': new_vg,
            'inspection_date': keeper.get('inspection_date'),
            'was_weighted_score': ws, 'was_vetted_grade': vg}


def _newest_first(r):
    return (r.get('inspection_date') or '', len(r.get('inspections') or []), r['id'])


def plan(stored, aliases):
    """(moves, renames, stats). Every stored place is given the spelling it
    ships under now (dp._moco_place) and so its id.

    A move is one place of the new spelling whose stored rows are filed under
    other ids: {'new', 'place' (name, address, town), 'keeper' (the row with
    the newest inspection, which stays), 'at_new' (the row already under the
    new id, or None), 'members', 'movers': [{'old', 'same_day': [{'from',
    'to'}], 'duplicates'}], 'regrade', 'point', 'zip', 'history' (the joined
    rows' [[date, score], ...] newest first; empty for a place stored
    once)}. A rename is a place that keeps its id and changes only how it is
    written: (id, place)."""
    groups = defaultdict(list)
    for r in stored:
        zip5 = (r.get('zip') or '').strip()[:5]
        place, key = dp._moco_spelling(r.get('name'), r.get('address'), _typed_town(r.get('city')), zip5)
        hit = aliases.get(key)
        place = tuple(hit) if hit else place
        groups[dp.make_restaurant_id(*place)].append((r, place, bool(hit)))
    moves, renames, stats = [], [], Counter()
    for new, members in sorted(groups.items()):
        rows = [r for r, _, _ in members]
        at_new = next((r for r in rows if r['id'] == new), None)
        keeper = max(rows, key=lambda r: (r.get('inspection_date') or '', r is at_new,
                                         len(r.get('inspections') or []), r['id']))
        place = next((p for r, p, hit in members if hit), None) \
            or next(p for r, p, _ in members if r is keeper)
        if len(rows) == 1 and at_new:
            if (at_new.get('name'), at_new.get('address'), at_new.get('city')) != place:
                renames.append((new, place))
                stats['written another way, same id'] += 1
            else:
                stats['unchanged'] += 1
            continue
        held_src, held = set(), set()                  # what the new id holds, as it fills up
        if at_new:
            for i in at_new.get('inspections') or []:
                held_src.add(str(i.get('source_id') or '').strip())
                held.add(i['id'][len(new):])
        held_src.discard('')
        order = ([keeper] if keeper is not at_new else []) + sorted(
            (r for r in rows if r is not keeper and r is not at_new), key=_newest_first, reverse=True)
        movers = []
        for r in order:
            same_day, dupes, own_src = [], 0, set()
            for i in sorted(r.get('inspections') or [], key=lambda i: i['id']):
                src, suffix = str(i.get('source_id') or '').strip(), i['id'][len(r['id']):]
                if src and src in held_src:
                    dupes += 1                         # the same inspection, filed under both
                    continue
                if suffix in held:                     # another report of that day
                    to = dp._d1_report_identity(new, i)[0]
                    if to[len(new):] in held:
                        dupes += 1
                        continue
                    same_day.append({'from': i['id'], 'to': to})
                    suffix = to[len(new):]
                held.add(suffix)
                own_src.add(src)
            held_src |= own_src - {''}
            movers.append({'old': r['id'], 'same_day': same_day, 'duplicates': dupes})
            stats['same inspection stored under two spellings'] += dupes
            stats['second report of a day keeps a row of its own'] += len(same_day)
        others = [r for r in rows if r is not keeper]
        regrade = _regrade(keeper, others) if others else None
        point = None
        if not (keeper.get('lat') and keeper.get('lng')):
            donor = next((r for r in sorted(others, key=_newest_first, reverse=True)
                          if r.get('lat') and r.get('lng')), None)
            point = (donor['lat'], donor['lng']) if donor else None
        zip5 = ''
        if not re.fullmatch(r'\d{5}', (keeper.get('zip') or '').strip()[:5]):
            zip5 = next((z for z in ((r.get('zip') or '').strip()[:5] for r in others)
                         if re.fullmatch(r'\d{5}', z)), '')
        history = _hist([i for r in rows for i in r.get('inspections') or []]) if others else []
        moves.append({'new': new, 'place': place, 'keeper': keeper['id'],
                      'at_new': at_new['id'] if at_new else None,
                      'members': [r['id'] for r in rows], 'movers': movers,
                      'regrade': regrade, 'point': point, 'zip': zip5, 'history': history})
        stats['places filed under a new id'] += keeper is not at_new
        stats['stored rows joined into another'] += len(rows) - 1
        if len(rows) > 1:
            stats['places stored more than once'] += 1
        if regrade:
            stats['weighted scores recomputed'] += 1
            if regrade['vetted_grade'] != regrade['was_vetted_grade']:
                stats[f"  letter {regrade['was_vetted_grade']} -> {regrade['vetted_grade']}"] += 1
    return moves, renames, stats


# ── the seed ─────────────────────────────────────────────────────────────────
def _q(v):
    return dp._sql_quote(v) if v is not None else 'NULL'


def seed_sql(moves, renames):
    """Guarded SQL for the plan; loading it twice changes nothing more."""
    parts = [dp.D1_REDIRECTS_SCHEMA_SQL.strip()]
    src = f"source = {_q(SOURCE)}"
    for rid, (name, address, town) in renames:
        parts.append(f"UPDATE restaurants SET name = {_q(name)}, address = {_q(address)}, "
                     f"city = {_q(town)} WHERE id = {_q(rid)} AND {src};")
    for m in moves:
        new, keeper = _q(m['new']), _q(m['keeper'])
        name, address, town = m['place']
        written = f"name = {_q(name)}, address = {_q(address)}, city = {_q(town)}"
        alive = f"EXISTS (SELECT 1 FROM restaurants WHERE id = {new})"
        joined = len(m['members']) > 1
        if m['keeper'] != m['new']:
            if m['at_new']:
                # One place stored twice: the row with the newer inspection stays.
                parts.append(
                    f"DELETE FROM restaurants WHERE id = {new} AND {src} AND COALESCE(inspection_date, '') < "
                    f"COALESCE((SELECT inspection_date FROM restaurants WHERE id = {keeper} AND {src}), '');")
            parts.append(f"UPDATE restaurants SET id = {new}, {written} "
                         f"WHERE id = {keeper} AND {src} AND NOT {alive};")
            parts.append(f"DELETE FROM restaurants WHERE id = {keeper} AND {src} AND {alive};")
        if m['keeper'] == m['new'] or m['at_new']:
            parts.append(f"UPDATE restaurants SET {written} WHERE id = {new} AND {src};")
        for mv in m['movers']:
            old = _q(mv['old'])
            if joined:
                # The same inspection filed under both spellings is kept once.
                parts.append(
                    f"DELETE FROM inspections WHERE restaurant_id = {old} AND source_id <> '' AND source_id IN "
                    f"(SELECT source_id FROM inspections WHERE restaurant_id = {new}) AND {alive};")
            for sd in mv['same_day']:
                parts.append(f"UPDATE OR IGNORE inspections SET id = {_q(sd['to'])}, restaurant_id = {new} "
                             f"WHERE id = {_q(sd['from'])} AND restaurant_id = {old} AND {alive};")
            parts.append(f"UPDATE OR IGNORE inspections SET id = {new} || substr(id, {len(mv['old']) + 1}), "
                         f"restaurant_id = {new} WHERE restaurant_id = {old} AND {alive};")
            parts.append(f"DELETE FROM inspections WHERE restaurant_id = {old} AND {alive};")
            if mv['old'] != m['keeper']:
                parts.append(f"DELETE FROM restaurants WHERE id = {old} AND {src} AND {alive};")
            parts.append(dp.d1_redirect_sql(mv['old'], m['new'], 'moco_place'))
        g = m['regrade']
        if g:
            parts.append(
                f"UPDATE restaurants SET weighted_score = {_q(g['weighted_score'])}, "
                f"vetted_grade = {_q(g['vetted_grade'])} WHERE id = {new} "
                f"AND inspection_date IS {_q(g['inspection_date'])} "
                f"AND weighted_score IS {_q(g['was_weighted_score'])} "
                f"AND vetted_grade IS {_q(g['was_vetted_grade'])};")
        if m['point']:
            parts.append(f"UPDATE restaurants SET lat = {_q(float(m['point'][0]))}, "
                         f"lng = {_q(float(m['point'][1]))} WHERE id = {new} AND {src} AND lat IS NULL;")
        if m['zip']:
            parts.append(f"UPDATE restaurants SET zip = {_q(m['zip'])} WHERE id = {new} AND {src} "
                         "AND COALESCE(zip, '') = '';")
    joined = [m['new'] for m in moves if len(m['members']) > 1]
    for k in range(0, len(joined), dp.D1_RECOUNT_IDS):
        ids = ','.join(_q(x) for x in joined[k:k + dp.D1_RECOUNT_IDS])
        parts.append("UPDATE restaurants SET inspection_count = (SELECT COUNT(*) FROM inspections "
                     f"WHERE inspections.restaurant_id = restaurants.id) WHERE id IN ({ids});")
    parts.append(dp.D1_CITY_INDEX_SQL.strip())
    return '\n'.join(parts) + '\n'


# ── the id-keyed files ───────────────────────────────────────────────────────
def patch_data_js(content, moves, renames):
    """The same plan in data.js: an embedded place takes its new id and
    spelling; a place embedded under several ids keeps the record with the
    newest inspection, with the others' history; a place the database held
    more than once shows the joined history its new score was blended from."""
    head, body = content.split('window.DATA = ', 1)
    recs = json.loads(body.rstrip().rstrip(';'))
    to = {rid: m for m in moves for rid in m['members']}
    written = dict(renames)
    found, stats, drop = defaultdict(list), Counter(), set()
    for k, rec in enumerate(recs):
        rid = rec.get('i')
        if rid in to:
            found[to[rid]['new']].append(k)
        elif rid in written:
            rec['n'], rec['a'], rec['c'] = written[rid]
            stats['records written another way'] += 1
    by_new = {m['new']: m for m in moves}
    for new, at in found.items():
        m = by_new[new]
        keep_k = max(at, key=lambda k: (recs[k].get('d') or '', recs[k].get('i') == new, -k))
        keep = recs[keep_k]
        if len(at) > 1:
            h = {}
            for k in [keep_k] + [k for k in at if k != keep_k]:
                for e in recs[k].get('h') or []:
                    if e[0] not in h or (len(e) == 2 and len(h[e[0]]) == 2 and e[1] < h[e[0]][1]):
                        h[e[0]] = e                    # a day once, at its lowest score
            if h:
                keep['h'] = [h[d] for d in sorted(h, reverse=True)]
            counts = [recs[k].get('ic') or 0 for k in at]
            if any(counts):
                keep['ic'] = max(counts + [len(h)])
            if not (keep.get('lt') and keep.get('ln')):
                donor = next((recs[k] for k in at if recs[k].get('lt') and recs[k].get('ln')), None)
                if donor:
                    keep['lt'], keep['ln'] = donor['lt'], donor['ln']
            drop.update(k for k in at if k != keep_k)
            stats['records joined'] += len(at) - 1
        if keep.get('i') != new:
            stats['records moved'] += 1
        keep['i'] = new
        keep['n'], keep['a'], keep['c'] = m['place']
        g = m['regrade']
        if g and (keep.get('d'), keep.get('ws'), keep.get('vg')) == (
                g['inspection_date'], g['was_weighted_score'], g['was_vetted_grade']):
            keep['ws'], keep['vg'] = g['weighted_score'], g['vetted_grade']
        hist = m.get('history')
        if hist and keep.get('d') == hist[0][0]:       # the database's joined history, when in step
            marked = {e[0]: e for e in keep.get('h') or [] if len(e) > 2}
            before = keep.get('h')
            keep['h'] = [marked.get(d, [d, score]) for d, score in hist][:dp.MAX_HISTORY]
            keep['ic'] = max(keep.get('ic') or 0, len(hist))
            if keep['h'] != before:
                stats['records given their joined history'] += 1
    out = [rec for k, rec in enumerate(recs) if k not in drop]
    return head + 'window.DATA = ' + json.dumps(out, separators=(',', ':'), default=str) + ';\n', stats


def patch_pins(pins, moves):
    """data/storefront_pins.json is keyed by restaurant id: a moved place's
    storefront point follows it, or the next refresh stacks it again."""
    n = 0
    for m in moves:
        for mv in m['movers']:
            if mv['old'] in pins:
                pins.setdefault(m['new'], pins.pop(mv['old']))
                n += 1
    return n


def patch_sizes(doc, stored, moves, renames):
    """data/city_sizes.json: each town's count moves by the places that
    leave and reach it (a town the file does not list is added once it holds
    25 places, the city index's own line; one left with none is dropped)."""
    sizes = doc.get('sizes') or {}
    before = Counter((r.get('city') or '') for r in stored)
    after = Counter(before)
    town_of, by_id = {rid: place[2] for rid, place in renames}, {r['id']: r for r in stored}
    for rid, town in town_of.items():
        after[by_id[rid].get('city') or ''] -= 1
        after[town] += 1
    for m in moves:
        for rid in m['members']:
            after[by_id[rid].get('city') or ''] -= 1
        after[m['place'][2]] += 1
    changed = 0
    for town in sorted(set(before) | set(after)):
        delta, key = after[town] - before[town], f'{town}|MD'
        if not delta:
            continue
        changed += 1
        if key in sizes:
            sizes[key] += delta
            if sizes[key] <= 0:
                del sizes[key]
        elif after[town] >= 25:
            sizes[key] = after[town]
    if isinstance(doc.get('total'), int):
        doc['total'] -= sum(len(m['members']) - 1 for m in moves)
    doc['sizes'] = sizes
    return changed


# ── reading ──────────────────────────────────────────────────────────────────
def read_export(path):
    """The restaurants of an `export-d1.yml` artifact (sources input set, so
    each carries every stored inspection)."""
    rows = []
    with gzip.open(path, 'rt', encoding='utf-8') as f:
        for line in f:
            row = json.loads(line)
            if row.get('id') and row.get('source') == SOURCE:
                rows.append(row)
    return rows


def _get(url, tries=4):
    for attempt in range(1, tries + 1):
        try:
            req = urllib.request.Request(url, headers={'User-Agent': USER_AGENT,
                                                       'Accept': 'application/json'})
            with urllib.request.urlopen(req, timeout=120) as resp:
                return json.loads(resp.read().decode('utf-8'))
        except Exception as e:                               # noqa: BLE001
            if attempt == tries:
                raise RuntimeError(f'{url}: {e}') from e
            time.sleep(5 * attempt)


def read_site(export, delay=0.25):
    """{id: the site's compact row} of every exported place: its address and
    ZIP, which the export does not carry. Read city by city from the site's
    own API (a cache-busting query on every request)."""
    stamp = datetime.datetime.now(datetime.timezone.utc).strftime('moco%Y%m%d%H%M%S')
    want, site = {r['id'] for r in export}, {}
    for city in sorted({r.get('city') or '' for r in export}):
        rows = _get(f'{SITE}/api/restaurants?' + urllib.parse.urlencode(
            {'city': city, 'state': 'MD', 'fields': 'lite', 'limit': LITE_CAP, 'qa': stamp}))
        if len(rows) >= LITE_CAP:
            raise RuntimeError(f"{city}'s list is cut at {LITE_CAP} rows")
        site.update({r['i']: r for r in rows if r.get('i') in want})
        time.sleep(delay)
    for rid in sorted(want - set(site)):
        row = _get(f'{SITE}/api/restaurants/{rid}?qa={stamp}')
        if isinstance(row, dict) and row.get('i') == rid:
            site[rid] = row
        time.sleep(delay)
    return site


def read_variants():
    """The county's table: every (inspection, name, address, town, ZIP) it
    has published, with the first and newest daily snapshot holding it."""
    cols = ['inspection_number', 'business_name', 'address', 'city', 'zip', 'inspection_start_date']
    params = {'$select': ','.join(cols) + ',count(*) as n,min(:created_at) as first_seen,'
                         'max(:created_at) as last_seen',
              '$group': ','.join(cols), '$order': 'inspection_number', '$limit': 50000, '$offset': 0}
    return dp._socrata_fetch_pages(dp.MOCO_URL, params, None)


def stored_rows(export, site):
    """The export's restaurants with the site's address and ZIP; a place the
    site did not answer for, or whose id its stored spelling does not
    reproduce, is left alone."""
    rows, skipped = [], Counter()
    for r in export:
        s = site.get(r['id'])
        if not s:
            skipped['not on the site'] += 1
            continue
        name, address, city = s.get('n') or '', s.get('a') or '', s.get('c') or ''
        if dp.make_restaurant_id(name, address, city) != r['id']:
            skipped['id does not reproduce'] += 1
            continue
        rows.append(dict(r, name=name, address=address, city=city, zip=str(s.get('z') or ''),
                         lat=s.get('lt'), lng=s.get('ln')))
    return rows, skipped


def _load(work, name):
    with open(os.path.join(work, name), encoding='utf-8') as f:
        return json.load(f)


def _folded(work, keep=None):
    export = read_export(os.path.join(work, 'd1_export.jsonl.gz'))
    stored, skipped = stored_rows(export, _load(work, 'site.json'))
    spellings, current, now, live = read_spellings(_load(work, 'variants.json'), stored)
    folds = fold(spellings, now, live)
    return stored, skipped, spellings, folds, places_of(spellings, folds, keep)


# ── commands ─────────────────────────────────────────────────────────────────
def cmd_read(args):
    os.makedirs(args.work, exist_ok=True)
    export = read_export(args.export)
    print(f'{len(export)} stored places in the export')
    if os.path.abspath(args.export) != os.path.abspath(os.path.join(args.work, 'd1_export.jsonl.gz')):
        with open(args.export, 'rb') as src, open(os.path.join(args.work, 'd1_export.jsonl.gz'), 'wb') as dst:
            dst.write(src.read())
    site = read_site(export)
    with open(os.path.join(args.work, 'site.json'), 'w', encoding='utf-8') as f:
        json.dump(site, f)
    print(f'{len(site)} of them read from the site')
    variants = read_variants()
    with open(os.path.join(args.work, 'variants.json'), 'w', encoding='utf-8') as f:
        json.dump(variants, f)
    print(f"{len(variants)} spellings of {len({v.get('inspection_number') for v in variants})} inspections")


def cmd_table(args):
    keep = None
    if os.path.exists(args.out) and not args.fresh:
        with open(args.out, encoding='utf-8') as f:
            keep = json.load(f).get('aliases') or {}
    stored, skipped, spellings, folds, places = _folded(args.work, keep)
    aliases = alias_table(places)
    why = Counter(w for _, _, w in folds.why)
    print(f'{len(spellings)} spellings ({len(stored)} stored places read'
          + ''.join(f', {n} {k}' for k, n in skipped.items()) + ')')
    for k, n in why.most_common():
        print(f'  joined, {k}: {n}')
    print(f'{len(places)} places spelled more than one way, {len(aliases)} spellings listed')
    if args.show:
        reasons = defaultdict(set)
        for a, b, w in folds.why:
            reasons[folds.find(a)].add(w)
        for canon, members in places:
            if args.show != 'all' and reasons[folds.find(members[0].key)] <= {'same name and street address'} \
                    and len({m.core for m in members}) == 1 and len({m.sig for m in members}) == 1:
                continue
            print(' | '.join(canon) + '   <- ' + '; '.join(sorted(reasons[folds.find(members[0].key)])))
            for m in members:
                for p in sorted(m.places):
                    print(f"      {' | '.join(p)}  [{m.where}] {m.visits} visits, newest {m.newest or '-'}"
                          f"{', stored' if m.stored else ''}")
    if args.write:
        write_aliases(args.out, aliases, len(places))
        print(f'wrote {args.out}')


def cmd_apply(args):
    with open(args.aliases, encoding='utf-8') as f:
        aliases = json.load(f).get('aliases') or {}
    export = read_export(os.path.join(args.work, 'd1_export.jsonl.gz'))
    stored, skipped = stored_rows(export, _load(args.work, 'site.json'))
    moves, renames, stats = plan(stored, aliases)
    print(f'{len(stored)} stored places'
          + ''.join(f', {n} left alone ({k})' for k, n in skipped.items())
          + f' -> {len(stored) - sum(len(m["members"]) - 1 for m in moves)}')
    for k, v in stats.items():
        print(f'  {k}: {v}')
    touched = {rid for m in moves for rid in m['members']} | {rid for rid, _ in renames}
    after = Counter((r.get('city') or '') for r in stored if r['id'] not in touched)
    after.update(m['place'][2] for m in moves)
    after.update(place[2] for _, place in renames)
    print(f"  towns: {len({r.get('city') or '' for r in stored})} before, {len(after)} after")
    if args.seed:
        sql = seed_sql(moves, renames)
        if args.write:
            with gzip.open(args.seed, 'wt', encoding='utf-8') as f:
                f.write(f"-- Montgomery County MD: {sum(1 for m in moves if m['keeper'] != m['new'])} places "
                        "move to the id of the one spelling they ship under (the town cleaned, the "
                        f"address without its full stops, data/moco_place_aliases.json); "
                        f"{sum(len(m['members']) - 1 for m in moves)} rows of places stored more than "
                        "once are joined into them.\n")
                f.write('-- Old ids redirect to the new ones. Guarded statement by statement; safe to load twice.\n')
                f.write(sql)
            print(f'wrote {args.seed}')
        print(f'seed: {sql.count(chr(10)):,} lines, {len(sql.encode()):,} bytes')
    if args.data_js:
        with open(args.data_js, encoding='utf-8') as f:
            content = f.read()
        new, s = patch_data_js(content, moves, renames)
        print('data.js: ' + (', '.join(f'{k} {v}' for k, v in sorted(s.items())) or 'nothing to move')
              + f'; {len(content.encode()):,} -> {len(new.encode()):,} bytes')
        if len(new.encode('utf-8')) > dp.DATA_JS_MAX_BYTES:
            raise SystemExit('data.js would pass the size cap; nothing written')
        if args.write:
            with open(args.data_js, 'w', encoding='utf-8') as f:
                f.write(new)
    if args.pins:
        with open(args.pins, encoding='utf-8') as f:
            pins = json.load(f)
        n = patch_pins(pins, moves)
        print(f'storefront pins: {n} follow their place')
        if args.write and n:
            # scripts/storefront_pins.py's own format: a restaurant a line, sorted
            lines = [f'{json.dumps(k)}:[{v[0]:.6f},{v[1]:.6f}]' for k, v in sorted(pins.items())]
            with open(args.pins, 'w', encoding='utf-8') as f:
                f.write('{\n' + ',\n'.join(lines) + '\n}\n')
    if args.sizes:
        with open(args.sizes, encoding='utf-8') as f:
            doc = json.load(f)
        n = patch_sizes(doc, stored, moves, renames)
        print(f'city sizes: {n} towns recounted')
        if args.write:
            # scripts/city_sizes.py's own format: largest city first
            doc['sizes'] = dict(sorted(doc['sizes'].items(), key=lambda kv: (-kv[1], kv[0])))
            with open(args.sizes, 'w', encoding='utf-8') as f:
                json.dump(doc, f, indent=0, separators=(',', ':'))
                f.write('\n')


def main(argv=None):
    ap = argparse.ArgumentParser(description=__doc__.split('\n\n')[0])
    sub = ap.add_subparsers(dest='cmd', required=True)
    r = sub.add_parser('read', help="read the county's table and the site's rows into a work folder")
    r.add_argument('--work', required=True)
    r.add_argument('--export', required=True, help="d1_export.jsonl.gz of the source's restaurants")
    r.set_defaults(func=cmd_read)
    t = sub.add_parser('table', help='fold the spellings into data/moco_place_aliases.json')
    t.add_argument('--work', required=True)
    t.add_argument('--out', default=dp.MOCO_ALIASES_PATH)
    t.add_argument('--fresh', action='store_true', help='ignore the spellings the file already keeps')
    t.add_argument('--show', nargs='?', const='review', choices=['review', 'all'],
                   help='print the folds: those worth a look, or all')
    t.add_argument('--write', action='store_true')
    t.set_defaults(func=cmd_table)
    a = sub.add_parser('apply', help='write the seed and patch the id-keyed files')
    a.add_argument('--work', required=True)
    a.add_argument('--aliases', default=dp.MOCO_ALIASES_PATH)
    a.add_argument('--seed', help='path of the .sql.gz to write')
    a.add_argument('--data-js', help='public/data.js')
    a.add_argument('--pins', help='data/storefront_pins.json')
    a.add_argument('--sizes', help='data/city_sizes.json')
    a.add_argument('--write', action='store_true', help='write the files (default: a dry run)')
    a.set_defaults(func=cmd_apply)
    args = ap.parse_args(argv)
    return args.func(args)


if __name__ == '__main__':
    sys.exit(main())
