#!/usr/bin/env python3
"""Heal the Macomb County MI names that shipped with the county page's
introduction in front of them (2026-12-12 to 2026-12-29).

The facility header match ran from the page's title block ("Macomb County
Health Department", closed by an unmatched <P>) on through the introduction
("The following is a listing of the "priority" and ...") to the facility's
own block, so every stored name read "Macomb County Health Department The
following is a listing ... selecting the reference number. Little Caesars
Pizza" (all 2,395 places). The reader is fixed; this writes what heals the
stored rows without changing a single id, so page links, followers, pins
and each place's visits stay where they are:

  * a seed that renames each place in place (guarded on the stored name, so
    a re-run or a row already fixed is a no-op), and sets its kind where
    the real name now gives one (the name rules read the long text, and the
    ones anchored at the start never matched);
  * data/place_aliases.json entries from the id the fixed reader now makes
    (a hash of the real name) to the stored id, so the next refresh lands
    on the same place (scripts/merge_places.py garbled() does the same);
  * the embedded records' names in public/data.js.

The real name comes from the place's facility page read with the fixed
reader (the county's facility id is in every stored visit's source_id),
matched by the id the old reader made from the same page. A place whose
page no longer matches (renamed or gone since) takes the text after the
introduction, through the same name rules. Places the real name now leaves
out (not a restaurant by name) are renamed and listed, never deleted here.

    python3 scripts/macomb_names.py EXPORT.jsonl.gz --pages DIR [--fetch]
        [--seed data/d1_seed_....sql.gz] [--report out.json]

EXPORT is export-d1.yml's file for sources "Macomb County Health Department".
DIR caches each facility page as <facility id>.html; --fetch reads missing
ones from the county's site at the weekly run's pace.
"""
import argparse
import gzip
import hashlib
import json
import os
import re
import sys
from concurrent.futures import ThreadPoolExecutor

REPO = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, REPO)
sys.path.insert(0, os.path.join(REPO, 'scripts'))

import dinescores_pipeline as dp  # noqa: E402
import merge_places  # noqa: E402

# Where the introduction ends in every stored name.
INTRO_END = 'selecting the reference number.'
INTRO_START = 'Macomb County Health Department The following is a listing'
_OLD_HEAD_RE = re.compile(r'<p align="center"><b><font[^>]*>(.*?)</font></b></p>', re.S | re.I)
_GUID_RE = re.compile(r'^macomb_([0-9a-f-]{36})_\d{8}', re.I)


def raw_id(name, address, city):
    """make_restaurant_id before the alias table."""
    key = f"{name.lower().strip()}|{address.lower().strip()}|{city.lower().strip()}"
    return hashlib.md5(key.encode()).hexdigest()[:16]


def stripped(stored):
    """The text after the introduction, through the name rules: (name, kind, why)."""
    at = stored.rfind(INTRO_END)
    if not stored.startswith(INTRO_START) or at < 0:
        return None
    return dp._mcmb_name(stored[at + len(INTRO_END):])


def guid_of(row):
    for v in sorted(row.get('inspections') or [], key=lambda v: v.get('inspection_date') or '', reverse=True):
        m = _GUID_RE.match(v.get('source_id') or '')
        if m:
            return m.group(1).lower()
    return ''


def read_page(guid, pages, fetch):
    path = os.path.join(pages, f'{guid}.html')
    if os.path.exists(path):
        with open(path, encoding='utf-8') as f:
            return f.read()
    if not fetch:
        return ''
    try:
        page = dp._mcmb_get(dp.MCMB_REPORT_URL + guid)
    except Exception:  # noqa: BLE001 - a page that does not read falls back to the stored name
        return ''
    with open(path, 'w', encoding='utf-8') as f:
        f.write(page)
    return page


def both_readings(guid, raw):
    """{'new': record or None, 'new_why', 'old': record or None} for one page."""
    out = {'new': None, 'new_why': '', 'old': None}
    try:
        page = dp._mcmb_page(raw)
    except ValueError as e:
        out['new_why'] = str(e)
        return out
    out['new'], out['new_why'] = dp._mcmb_record(guid, page)
    m = _OLD_HEAD_RE.search(raw)
    parts = [dp._pa_text(x) for x in re.split(r'<br\s*/?>', m.group(1), flags=re.I)] if m else []
    if len(parts) > 3 and parts[3].lower().startswith('inspection date'):
        out['old'], _ = dp._mcmb_record(guid, {**page, 'name': parts[0]})
    return out


def plan(rows, pages, fetch=False):
    """One entry per stored place: id, old name, new name, kind, alias, how."""
    guids = {r['id']: guid_of(r) for r in rows}
    with ThreadPoolExecutor(max_workers=dp.MCMB_WORKERS) as pool:
        raws = dict(zip(guids, pool.map(lambda g: read_page(g, pages, fetch) if g else '', guids.values())))
    out = []
    for r in rows:
        rid, stored, g = r['id'], r['name'], guids[r['id']]
        e = {'id': rid, 'guid': g, 'old': stored, 'name': None, 'kind': '', 'why': '', 'alias': None,
             'how': ''}
        seen = both_readings(g, raws[rid]) if raws[rid] else None
        old = seen and seen['old']
        if old and raw_id(old['name'], old['address'], old['city']) == rid:
            new = seen['new']
            if new:
                e.update(name=new['name'], kind=new.get('facility_kind', ''), how='page')
                nid = raw_id(new['name'], new['address'], new['city'])
                if nid != rid:
                    e['alias'] = nid
            else:
                name, kind, why = dp._mcmb_name(dp._mcmb_page(raws[rid])['name'])
                e.update(name=name, kind=kind, why=why or seen['new_why'], how='page, left out')
        else:
            got = stripped(stored)
            if got:
                e.update(name=got[0], kind=got[1], why=got[2], how='stored name')
        out.append(e)
    return out


def check_aliases(entries, aliases, stored_ids):
    """Drop an alias that would fold another stored place or chain onto one."""
    bad = []
    for e in entries:
        a = e['alias']
        if not a:
            continue
        if a in stored_ids or a in aliases or e['id'] in aliases:
            bad.append((e['id'], a))
            e['alias'] = None
    return bad


def sql_text(s):
    return "'" + str(s).replace("'", "''") + "'"


def seed_sql(entries):
    lines = ['-- Macomb County MI names healed in place (scripts/macomb_names.py, 2026-12-29):',
             '-- the stored names began with the county page\'s introduction. Ids are kept.']
    for e in entries:
        if not e['name'] or e['name'] == e['old']:
            continue
        sets = f"name = {sql_text(e['name'])}"
        if e['kind']:
            sets += f", kind = {sql_text(e['kind'])}"
        lines.append(f"UPDATE restaurants SET {sets} WHERE id = {sql_text(e['id'])} "
                     f"AND name = {sql_text(e['old'])};")
    return '\n'.join(lines) + '\n'


def heal_data_js(path, entries):
    """Rename the embedded records in place; returns how many changed."""
    by_id = {e['id']: e for e in entries if e['name']}
    with open(path, encoding='utf-8') as f:
        text = f.read()
    start, end = text.index('['), text.rindex(']') + 1
    data = json.loads(text[start:end])
    n = 0
    for rec in data:
        e = by_id.get(rec.get('i'))
        if e and rec.get('n') == e['old']:
            rec['n'] = e['name']
            if e['kind'] and not rec.get('k'):
                rec['k'] = e['kind']
            n += 1
    if n:
        with open(path, 'w', encoding='utf-8') as f:
            f.write(text[:start] + json.dumps(data, separators=(',', ':'), default=str) + text[end:])
    return n


def main(argv=None):
    ap = argparse.ArgumentParser(description=__doc__.split('\n\n')[0])
    ap.add_argument('export')
    ap.add_argument('--pages', required=True)
    ap.add_argument('--fetch', action='store_true')
    ap.add_argument('--seed', default=os.path.join(REPO, 'data', 'd1_seed_2026-12-29_macomb_names.sql.gz'))
    ap.add_argument('--data-js', default=os.path.join(REPO, 'public', 'data.js'))
    ap.add_argument('--report', default='')
    a = ap.parse_args(argv)
    with gzip.open(a.export, 'rt', encoding='utf-8') as f:
        rows = [json.loads(line) for line in f if line.strip()]
    rows = [r for r in rows if r.get('id') and r.get('source') == dp.MCMB_SOURCE]
    os.makedirs(a.pages, exist_ok=True)
    entries = plan(rows, a.pages, a.fetch)
    with open(merge_places.ALIASES, encoding='utf-8') as f:
        aliases = dict(json.load(f).get('aliases') or {})
    bad = check_aliases(entries, aliases, {r['id'] for r in rows})
    for e in entries:
        if e['alias']:
            aliases[e['alias']] = e['id']
    merge_places.write_aliases(merge_places.ALIASES, aliases)
    with gzip.open(a.seed, 'wt', encoding='utf-8') as f:
        f.write(seed_sql(entries))
    embedded = heal_data_js(a.data_js, entries)
    summary = {
        'stored': len(entries),
        'renamed': sum(1 for e in entries if e['name'] and e['name'] != e['old']),
        'from_page': sum(1 for e in entries if e['how'] == 'page'),
        'from_stored_name': sum(1 for e in entries if e['how'] == 'stored name'),
        'unnamed': sum(1 for e in entries if not e['name']),
        'aliases': sum(1 for e in entries if e['alias']),
        'aliases_refused': bad,
        'kind_set': sum(1 for e in entries if e['kind']),
        'left_out_by_name': [{'id': e['id'], 'name': e['name'], 'why': e['why']} for e in entries if e['why']],
        'embedded_renamed': embedded,
    }
    if a.report:
        with open(a.report, 'w', encoding='utf-8') as f:
            json.dump({'summary': summary, 'entries': entries}, f, ensure_ascii=False, indent=1)
    print(json.dumps({k: (v if not isinstance(v, list) else len(v)) for k, v in summary.items()}))
    return 0


if __name__ == '__main__':
    sys.exit(main())
