#!/usr/bin/env python3
"""
source_qa.py: does dinescores.com show what the inspection file says?

The weekly refresh proves that a source answered; it cannot prove that the
site shows everything the agency recorded. Misses that reached the site:
Tennessee items marked OUT with no comment never shipped (2026-12-09),
North Carolina shipped scores with none of the cited items (2026-12-07),
South Carolina permit visits shipped as A's, and every inspector note was
cut at 400 characters in storage. Each was found by a person reading the
agency's page next to ours. This script does that reading on a rotating
sample, every week and before a source change merges.

For each unit audited (one fetch slug, or one MyHealthDepartment tenant):

1. Re-read a few days of the source with the pipeline itself
   (scripts/source_qa_capture.py), keeping every page, row and PDF it read.
   Nothing tracked is written: a scratch freshness file, no data.js, no D1.
2. Link each record the pipeline produced to the document it came from
   (its source_url, its id in the document, or its name and date).
3. Source vs record: every line the pipeline shipped must be grounded in
   the document; every sentence of the document that reads like a finding
   must be on a shipped line, or be boilerplate the source prints on every
   report, or be listed in data/qa/allowlist.json with the reason it is left
   out; items marked OUT and counts the document states must not exceed the
   lines; no line may be cut short.
4. Record vs site: the site's history for the restaurant
   (/api/restaurants/<id>/history, what the card shows) must hold the
   inspection, its score and every line in full.

Verdicts: fail (the site and the source disagree: a missing inspection,
line or score, a cut line), review (text a person must judge: finding-like
source text not on any line, a line not found in the source), pass.

    python3 scripts/source_qa.py inventory             # every unit the refresh reads
    python3 scripts/source_qa.py plan [--max-units 16]  # this week's rotation
    python3 scripts/source_qa.py audit --units dallas tennessee:rest --out /tmp/qa
    python3 scripts/source_qa.py affected --base origin/main   # PR gate

docs/source-qa.md is the playbook. Stdlib only.
"""
import argparse
import ast
import csv
import difflib
import gzip
import html as html_lib
import io
import json
import math
import os
import random
import re
import shutil
import subprocess
import sys
import time
import urllib.error
import urllib.parse
import urllib.request
from array import array
from collections import Counter, defaultdict
from datetime import date, datetime, timedelta, timezone
from html.parser import HTMLParser

HERE = os.path.dirname(os.path.abspath(__file__))
ROOT = os.path.dirname(HERE)
PIPELINE = os.path.join(ROOT, 'dinescores_pipeline.py')
REFRESH_WORKFLOW = os.path.join(ROOT, '.github', 'workflows', 'refresh-data.yml')
FRESHNESS = os.path.join(ROOT, 'data', 'source_freshness.json')
DATA_JS = os.path.join(ROOT, 'public', 'data.js')
AUDIT_LOG = os.path.join(ROOT, 'data', 'qa', 'audit_log.json')
ALLOWLIST = os.path.join(ROOT, 'data', 'qa', 'allowlist.json')
SIZES = os.path.join(ROOT, 'data', 'qa', 'source_sizes.json')
SITE = 'https://dinescores.com'
USER_AGENT = 'DineScores-QA/1.0 (+https://dinescores.com)'

# ─── rotation policy ─────────────────────────────────────────────────────────
# How often a unit is due, by restaurants on the site: big sources every
# four weeks, small towns every sixteen. Code changes and open flags jump
# the queue (see plan()).
DUE_DAYS = ((20000, 28), (3000, 56), (0, 112))
MAX_UNITS = 26          # a weekly run (305 units need about 23 a week at these intervals)
MAX_MHD_UNITS = 16      # MyHealthDepartment tenants run one after another (shared ban windows) ...
MHD_PAGE_BUDGET = 500   # ... and about this many detail pages a run: two ban windows at most
HEAVY_MINUTES_BUDGET = 150  # whole-list sources, summed (they run beside each other, WORKERS wide)
WORKERS = 4             # other sources re-read at once (different hosts)
# Sources that read their whole list every run whatever the window
# (minutes per run, measured from refresh logs).
HEAVY = {'maricopa': 60, 'oklahoma': 60, 'saltlake': 50, 'baltimore': 25,
         'kentucky': 20, 'alabama': 20, 'northcarolina': 30, 'louisiana': 40,
         'georgia': 30, 'healthspacewi': 45, 'kankakee': 10, 'houston': 30,
         'florida': 25, 'pennsylvania': 20, 'snohomish': 15, 'anchorage': 15,
         'ventura': 20, 'newhampshire': 10, 'michigan': 20, 'oregoncounties': 20,
         'allencounty': 15, 'boonein': 75,
         # ~900 facility pages whatever the window: 0.6 s each on a good day,
         # 10 s on 2026-12-27, when the 20-minute default read 448 of 890
         'fresno': 30}
WINDOW_DAYS = 3                 # fewest days read per unit, ending at its latest shipped day
MAX_WINDOW_DAYS = 28            # a small town is read back this far for a sample
INSPECTIONS_PER_PLACE_DAY = 0.005   # about two inspections a place a year
SITE_SAMPLE = 30                # records per unit checked against the site
WEEKLY_WINDOW_DAYS = 8          # the refresh's own default window (dinescores_pipeline main())
# A fetcher constant naming how far back every weekly run re-reads (late
# posting): a record newer than that can still arrive, so it is not a miss yet.
MARGIN_NAME_RE = re.compile(r'^[A-Z][A-Z0-9_]*_(?:REREAD(?:_MARGIN)?|MARGIN|POSTING_LAG|LISTING_MARGIN|'
                            r'STORED_MARGIN|REQUESTED_MARGIN|COMPLETED_MARGIN|LC_LAG)_DAYS$')
OLD_D1_LINES, OLD_D1_LINE_CHARS = 20, 400   # what D1 kept of an inspection until 2026-12-09
PACKETS_PER_UNIT = 8            # side-by-side files kept per unit (flagged first)

# ─── text rules ──────────────────────────────────────────────────────────────
STOP = frozenset('''the and for are was were with from that this not but has have had its
into onto over under than then them they their there these those which while when
where what who will would shall should could may might must been being per via
all any each other some such only also very more most item items area'''.split())
# Words an inspector uses when recording something wrong (or right): a
# document sentence with one of these and no shipped line covering it is
# shown to the reviewer.
FINDING_RE = re.compile(
    r"observ|\bfound\b|\bnot\b|\bno\b|\bwithout\b|\bmissing\b|\bmust\b|\bshall\b|"
    r"\brepair|\breplace|\bclean|\bsoil|\bdirt|debris|grease|\bmold|mildew|residue|"
    r"temperatur|°|degrees|\bhot hold|\bcold hold|\bhold(?:ing)?\b|stor(?:ed|age)|"
    r"\bcover|\blabel|\bdate[ds]?\b|sanitiz|chlorine|\bquat|\bppm\b|\bhand ?sink|\bsoap|"
    r"towel|glove|bare hand|\braw\b|\bthaw|reheat|\bcool(?:ing|ed)\b|\bpest|rodent|\bmice\b|"
    r"\bmouse\b|roach|insect|\bfl(?:y|ies)\b|dropping|\bleak|\bdrain|sewage|wastewater|"
    r"plumbing|backflow|\bthermometer|\btest strip|chemical|toxic|employee.{0,20}(?:eat|drink)|"
    r"\bhair ?restraint|certif|violation|corrected|\bcos\b|\brepeat\b|priority|critical|"
    r"\bout of compliance|\bimproper|\bdamaged|\bbroken|\bexpired|discard|voluntar|"
    r"educated|instructed|advised|discussed", re.I)
# Lines DineScores words itself (form titles reworded so a title alone never
# reads as a recorded pest or sewage finding; a citation with no words):
# not expected verbatim in the source.
OWN_WORDING_RE = re.compile(
    r"^(?:\d+[A-Za-z]?\s*:\s*)?(?:Food Code \S+|Form item \S+|CalCode \S+|N\.J\.A\.C\. \S+|"
    r"Wastewater properly disposed|Wastewater disposal|Insects, rodents,? and animals not present|"
    r"Pests and animals\b|Plumbing and wastewater|Corrected during inspection|Repeat violation|"
    r"Food protection manager certificate not available)", re.I)
# The marks DineScores writes at the end of a line for a source's own mark (a
# COS box, 'Corrected Onsite', an R column): its wording, not the source's.
# They are taken off a line before it is looked for in the document, or a
# short line plus a mark reads as words nobody published (Montgomery County
# MD, 2026-12-12: 'Toxic substances or pesticides not properly stored.
# Corrected on site.' against the county's 'Corrected Onsite').
SITE_MARK_RE = re.compile(
    r"\b(?:Corrected on site|Corrected during inspection|Repeat violation|Warning issued|Fine assessed)\.", re.I)
# A form grid's OUT mark, not the word in capitalised prose ('FOOD ITEMS OUT
# OF THE ORIGINAL CONTAINERS', 'TAKE OUT', 'WALK-IN COOLER OUT OF ORDER') nor
# the column legend ('IN OUT NA NO CV', 'OUT = Out of Compliance'), which
# South Carolina prints over every section and again after a page break.
OUT_MARK_RE = re.compile(
    r'(?<![A-Za-z/-])OUT(?![A-Za-z/-])(?!\s+(?:OF|TO|ON|AT|FOR|FROM|THE|AND|OR|BY|WITH|ALL|ANY|AN?|ITS|'
    r'THEIR|SIDE|DOORS?|BACK|DATED?|ORDER|THERE|HERE|UNTIL|WHEN|BEFORE|AFTER|INTO|THROUGH)\b)'
    r'(?!\s*=)(?!\s+N/?A\s+N/?O\b)')
# Words of the inspection form itself (tier names, field labels): a document
# sentence is a finding for what else it says.
FORM_WORDS = frozenset('''comments comment observation observations inspection inspector corrective action
actions violation violations code description basic intermediate high priority foundation core warning
initial follow notes note'''.split())
STATED_COUNT_RES = (
    # 'Violations: 3', not 'violations: 39. CONTAMINATION ...' (an item number),
    # nor 'VIOLATION 7-38-005' (Chicago's city code); '#' never counts:
    # 'SEE VIOLATION #29' is the item numbered 29; nor a date after the
    # colon: Pennsylvania's popup heads its list 'Inspection Violations:
    # 12/14/2026', which read as 12 violations (2026-12-26 run)
    re.compile(r'\b(?:total\s+)?violations?\s*(?:\(s\))?\s*:\s*(\d{1,2})\b(?!\.\s*[A-Za-z])(?!\s*[-/]\s*\d)(?!\.\d)', re.I),
    # '4 violations', on one line ('0\nViolation 46: 1' is a CSV's item columns)
    re.compile(r'\b(\d{1,2})[ \t]+(?:total[ \t]+)?violations?\b(?!\s*(?:of|in|at))', re.I),
)
DATE_FORMATS = ('%Y-%m-%d', '%m/%d/%Y', '%-m/%-d/%Y', '%m-%d-%Y', '%B %-d, %Y', '%b %-d, %Y',
                '%Y%m%d', '%d-%b-%Y', '%-m/%-d/%y', '%m/%d/%y', '%b %d, %Y', '%B %d, %Y')


# ─── small helpers ───────────────────────────────────────────────────────────

def norm(text):
    return ' '.join(re.findall(r'[a-z0-9]+', str(text or '').lower()))


def compact(text):
    """Letters and digits only: "LIBBEY'S MEAT MARKET" and "Libbeys Meat Market" agree."""
    return re.sub(r'[^a-z0-9]+', '', str(text or '').lower())


def masked(text):
    """Normalised with digits masked: 'Item 23 IN' and 'Item 24 IN' are one template."""
    return re.sub(r'\d+', '#', norm(text))


def tokens(text):
    """Words and numbers, split where letters meet digits (a feed that glues
    fields together prints '2026-10-05Possible rodent activity')."""
    return [t for t in re.findall(r'[a-z]+|[0-9]+', str(text or '').lower())
            if (len(t) >= 3 and t not in STOP and not t.isdigit()) or (t.isdigit() and len(t) >= 2)]


def date_variants(day):
    try:
        d = datetime.strptime(str(day)[:10], '%Y-%m-%d')
    except ValueError:
        return set()
    out = set()
    for fmt in DATE_FORMATS:
        try:
            out.add(d.strftime(fmt).lower())
        except ValueError:
            pass
    return out


def load_json(path, default):
    try:
        with open(path, encoding='utf-8') as f:
            return json.load(f)
    except (OSError, ValueError):
        return default


def load_pipeline():
    if ROOT not in sys.path:
        sys.path.insert(0, ROOT)
    import dinescores_pipeline as dp
    return dp


# ─── what the refresh reads: units ───────────────────────────────────────────

def active_slugs(workflow_path=REFRESH_WORKFLOW):
    """{'SUNDAY': [...], 'MIDWEEK': [...], 'THURSDAY': [...]} from the refresh
    workflow's source lists: what actually runs every week."""
    with open(workflow_path, encoding='utf-8') as f:
        text = f.read()
    return {day: m.split() for day, m in re.findall(r'^\s*(SUNDAY|MIDWEEK|THURSDAY)="([^"]*)"', text, re.M)}


def _cities_consts(test):
    """String constants a test compares `in args.cities`."""
    out = set()
    for node in ast.walk(test):
        if (isinstance(node, ast.Compare) and len(node.ops) == 1 and isinstance(node.ops[0], ast.In)
                and isinstance(node.left, ast.Constant) and isinstance(node.left.value, str)
                and isinstance(node.comparators[0], ast.Attribute) and node.comparators[0].attr == 'cities'):
            out.add(node.left.value)
    return out


FETCH_NAME_RE = re.compile(r'^_?fetch_\w+$')


def _names(nodes, pattern=FETCH_NAME_RE):
    out = set()
    for n in nodes if isinstance(nodes, list) else [nodes]:
        for sub in ast.walk(n):
            if isinstance(sub, ast.Name) and pattern.match(sub.id):
                out.add(sub.id)
    return out


def _string_consts(node):
    return [s.value for s in ast.walk(node) if isinstance(s, ast.Constant) and isinstance(s.value, str)]


def main_slug_map(tree, dp):
    """slug -> {'fetchers': set, 'groups': set, 'spans': [(a, b)]} from the
    dispatch in main(): `if 'x' in args.cities` blocks and the tuple lists
    the expansion loops walk."""
    main = next(n for n in tree.body if isinstance(n, ast.FunctionDef) and n.name == 'main')
    out = defaultdict(lambda: {'fetchers': set(), 'groups': set(), 'spans': []})
    key_fetch = {}
    for node in ast.walk(main):
        if isinstance(node, ast.Dict):
            for k, v in zip(node.keys, node.values):
                if isinstance(k, ast.Constant) and isinstance(k.value, str) and isinstance(v, ast.Name) \
                        and FETCH_NAME_RE.match(v.id):
                    key_fetch[k.value] = v.id
    for node in ast.walk(main):
        if isinstance(node, ast.If):
            slugs = _cities_consts(node.test)
            if not slugs:
                continue
            fetchers = _names(node.body)
            groups = set()
            for sub in ast.walk(node):
                if (isinstance(sub, ast.Subscript) and isinstance(sub.value, ast.Name)
                        and sub.value.id == 'socrata_jobs' and isinstance(sub.slice, ast.Constant)):
                    groups.add(sub.slice.value)
                if (isinstance(sub, ast.Call) and isinstance(sub.func, ast.Name) and sub.func.id == '_record_group'
                        and sub.args and isinstance(sub.args[0], ast.Constant)):
                    groups.add(sub.args[0].value)
            for s in slugs:
                out[s]['fetchers'] |= fetchers
                out[s]['groups'] |= groups
                out[s]['spans'].append((node.lineno, node.end_lineno))
        elif isinstance(node, ast.For) and isinstance(node.iter, ast.Tuple):
            for elt in node.iter.elts:
                if not isinstance(elt, ast.Tuple) or not elt.elts:
                    continue
                first = elt.elts[0]
                slugs = _string_consts(first) if isinstance(first, ast.Tuple) else (
                    [first.value] if isinstance(first, ast.Constant) and isinstance(first.value, str) else [])
                if not slugs:
                    continue
                fetchers = _names(elt)
                groups = set()
                rest = elt.elts[1:]
                for r in rest:
                    if isinstance(r, ast.Constant) and isinstance(r.value, str) and r.value in key_fetch:
                        fetchers.add(key_fetch[r.value])
                        portal = getattr(dp, 'IO_PORTALS', {}).get(r.value)
                        if portal and portal.get('group'):
                            groups.add(portal['group'])
                if len(rest) == 2 and not (isinstance(rest[0], ast.Constant) and rest[0].value in key_fetch):
                    try:
                        g = eval(compile(ast.Expression(rest[0]), '<group>', 'eval'), vars(dp))
                        if isinstance(g, str):
                            groups.add(g)
                    except Exception:
                        pass
                for s in slugs:
                    out[s]['fetchers'] |= fetchers
                    out[s]['groups'] |= groups
                    out[s]['spans'].append((elt.lineno, elt.end_lineno))
    return dict(out)


def _mhd_config(dp, key):
    return dp.MHD_METRO_JURISDICTIONS.get(key) or dp.DFW_JURISDICTIONS.get(key) or {}


def _mhd_table(dp, key):
    return 'DFW_JURISDICTIONS' if key in dp.DFW_JURISDICTIONS else 'MHD_METRO_JURISDICTIONS'


def label_stats(path=DATA_JS):
    """{source label: Counter(state)} from the embedded records (src, s).
    Only a few thousand embedded records keep their source label, so this is
    the fallback when data/qa/source_sizes.json does not name a label."""
    stats = defaultdict(Counter)
    try:
        with open(path, encoding='utf-8') as f:
            text = f.read()
        data = json.loads(text[text.index('['):text.rindex(']') + 1])
    except (OSError, ValueError):
        return stats
    for r in data:
        if r.get('src'):
            stats[r['src']][r.get('s', '')] += 1
    return stats


def load_sizes(path=SIZES):
    """{source label: Counter(state)}: restaurants per label and state in D1."""
    doc = load_json(path, {})
    out = defaultdict(Counter)
    for label, states in (doc.get('labels') or {}).items():
        for st, n in states.items():
            out[label][st] += int(n)
    return out


SIZES_SQL = 'SELECT source, state, COUNT(*) AS n FROM restaurants GROUP BY source, state HAVING n >= 3'


def refresh_sizes(path=SIZES, today=None):
    """Re-count D1 (CLOUDFLARE_API_TOKEN, CLOUDFLARE_ACCOUNT_ID): one GROUP BY,
    about 1.5M rows read. The plan only needs sizes to the nearest thousand,
    so the weekly audit refreshes it and a stale file does no harm."""
    sys.path.insert(0, HERE)
    import d1_export
    token = os.environ.get('CLOUDFLARE_API_TOKEN', '')
    account = os.environ.get('CLOUDFLARE_ACCOUNT_ID', '')
    if not (token and account):
        raise SystemExit('CLOUDFLARE_API_TOKEN and CLOUDFLARE_ACCOUNT_ID are required')
    url = d1_export.API.format(account=account, database=d1_export.database_id())
    rows = d1_export.query(url, token, SIZES_SQL, [])
    labels = defaultdict(dict)
    for r in rows:
        st = (r.get('state') or '').strip().upper()
        if len(st) != 2 or not r.get('source'):
            continue  # 'TEXAS', 'OREGON': a handful of rows spelled out before state_code()
        labels[r['source']][st] = labels[r['source']].get(st, 0) + int(r['n'])
    doc = {'note': 'Restaurants per source label and state in D1 (python3 scripts/source_qa.py sizes '
                   'refreshes it). Rows of a label under 3 in a state are left out.',
           'as_of': (today or date.today()).isoformat(), 'labels': dict(sorted(labels.items()))}
    with open(path, 'w', encoding='utf-8') as f:
        json.dump(doc, f, indent=0)
        f.write('\n')
    return doc


def inventory(dp=None, tree=None, freshness=None, stats=None):
    """Every unit the weekly refresh reads, smallest first-class piece each:
    a MyHealthDepartment tenant on its own (its table key works as a --cities
    slug), every other source by its fetch slug."""
    dp = dp or load_pipeline()
    if tree is None:
        with open(PIPELINE, encoding='utf-8') as f:
            tree = ast.parse(f.read())
    freshness = freshness if freshness is not None else load_json(FRESHNESS, {})
    if stats is None:
        stats = label_stats()
        for label, states in load_sizes().items():
            stats[label] = states  # D1's count wins over the embedded sample
    group_labels = defaultdict(set)
    for label, entry in (freshness.get('sources') or {}).items():
        if entry.get('group'):
            group_labels[entry['group']].add(label)
    slug_map = main_slug_map(tree, dp)
    units = {}
    for day, slugs in active_slugs().items():
        for slug in slugs:
            keys = list(dp._mhd_metro_keys([slug]))
            if slug in dp.DFW_JURISDICTIONS:
                keys.append(slug)
            if keys:
                for k in keys:
                    cfg = _mhd_config(dp, k)
                    label = f"{cfg.get('display_name', k)} Health Dept"
                    units.setdefault(k, {
                        'unit': k, 'kind': 'mhd', 'run': k, 'day': day, 'labels': [label],
                        'state': cfg.get('state', ''), 'fetchers': ['fetch_dfw'],
                        'group': cfg.get('group') or ('DFW' if k in dp.DFW_JURISDICTIONS else 'MHD metros')})
            else:
                info = slug_map.get(slug, {'fetchers': set(), 'groups': set()})
                if not info['groups'] and slug in group_labels:
                    # a loop over (slug, fetcher) pairs records the slug as its group
                    info = {'fetchers': info['fetchers'], 'groups': {slug}}
                labels = set()
                for g in info['groups']:
                    labels |= group_labels.get(g, set())
                units.setdefault(slug, {
                    'unit': slug, 'kind': 'other', 'run': slug, 'day': day, 'labels': sorted(labels),
                    'state': '', 'fetchers': sorted(info['fetchers']), 'group': sorted(info['groups'])[0]
                    if info['groups'] else '', 'spans': sorted(info.get('spans', []))})
    for u in units.values():
        states = Counter()
        for label in u['labels']:
            states.update(stats.get(label, {}))
        if not u['state'] and states:
            u['state'] = states.most_common(1)[0][0]
        u['states'] = sorted(s for s in states if s)
        u['size'] = sum(states.values())
        u['heavy'] = HEAVY.get(u['unit'], 0)
    return units


# ─── which units a change touches (the PR gate) ──────────────────────────────

# Config tables: one entry changing reaches only the units that name that
# entry, never every function that reads the table.
CUT_TABLES = frozenset({'DFW_JURISDICTIONS', 'MHD_METRO_JURISDICTIONS', 'MHD_LINE_REWRITERS',
                        'MHD_TIER_READERS', 'MHD_FORM_SCORERS', 'HH_PORTALS', 'IO_PORTALS', 'EC_SITES',
                        'SFI_SITES', 'HSP_CLIENTS', 'MHD_METRO_SLUG_GROUPS'})
FUNCTION_TABLES = ('MHD_LINE_REWRITERS', 'MHD_TIER_READERS', 'MHD_FORM_SCORERS')
# The output stage: a change here reaches every source's records on the
# site (storage, grades, data.js) though no fetcher calls it.
OUTPUT_STAGE = ('write_d1_sql', 'write_data_js', '_d1_violation_lines', 'calculate_vetted_grade',
                '_apply_grades', 'compute_weighted_score', 'build_violation_text', '_run_jev_pass',
                'apply_storefront_pins', 'drop_implausible_coords')


class _Refs(ast.NodeVisitor):
    def __init__(self):
        self.refs = set()

    def visit_Subscript(self, node):
        if isinstance(node.value, ast.Name) and isinstance(node.slice, ast.Constant) \
                and isinstance(node.slice.value, str):
            self.refs.add(f'{node.value.id}[{node.slice.value}]')
            self.visit(node.slice)
            return
        self.generic_visit(node)

    def visit_Name(self, node):
        self.refs.add(node.id)


def _refs(node):
    v = _Refs()
    v.visit(node)
    return v.refs


def symbol_graph(tree):
    """{symbol: {'spans': [(a, b)], 'refs': set}} for every top-level
    function, class and assignment; a dict-literal table is split into one
    symbol per key ('HH_PORTALS[kentmi]')."""
    syms = defaultdict(lambda: {'spans': [], 'refs': set()})

    def add(name, node, refs):
        syms[name]['spans'].append((node.lineno, node.end_lineno))
        syms[name]['refs'] |= refs

    def add_dict(table, d):
        for k, v in zip(d.keys, d.values):
            if isinstance(k, ast.Constant) and isinstance(k.value, str):
                syms[f'{table}[{k.value}]']['spans'].append((k.lineno, v.end_lineno))
                syms[f'{table}[{k.value}]']['refs'] |= _refs(v)
            elif k is None:           # **other
                syms[table]['refs'] |= _refs(v)

    for i, node in enumerate(tree.body):
        if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef, ast.ClassDef)):
            add(node.name, node, _refs(node))
        elif isinstance(node, (ast.Assign, ast.AnnAssign)):
            targets = node.targets if isinstance(node, ast.Assign) else [node.target]
            for t in targets:
                if isinstance(t, ast.Name):
                    if isinstance(node.value, ast.Dict) and node.value.keys and t.id.isupper():
                        add(t.id, node, set())
                        add_dict(t.id, node.value)
                    else:
                        add(t.id, node, _refs(node.value))
                elif isinstance(t, ast.Subscript):
                    base = t
                    while isinstance(base, ast.Subscript) and isinstance(base.value, ast.Subscript):
                        base = base.value
                    if isinstance(base.value, ast.Name) and isinstance(base.slice, ast.Constant):
                        add(f'{base.value.id}[{base.slice.value}]', node, _refs(node.value))
                elif isinstance(t, ast.Tuple):
                    for e in t.elts:
                        if isinstance(e, ast.Name):
                            add(e.id, node, _refs(node.value))
        elif (isinstance(node, ast.Expr) and isinstance(node.value, ast.Call)
              and isinstance(node.value.func, ast.Attribute) and node.value.func.attr == 'update'
              and isinstance(node.value.func.value, ast.Name) and node.value.args
              and isinstance(node.value.args[0], ast.Dict)):
            add_dict(node.value.func.value.id, node.value.args[0])
        else:
            add(f'<top {i}>', node, _refs(node))
    return dict(syms)


def changed_lines(base, head='HEAD', path='dinescores_pipeline.py', cwd=ROOT):
    """New-file line numbers a diff touches, comments and blank lines left
    out (a comment can change nothing a source ships)."""
    diff = subprocess.run(['git', 'diff', '-U0', f'{base}...{head}', '--', path], cwd=cwd,
                          capture_output=True, text=True, check=True).stdout
    return lines_from_diff(diff)


def lines_from_diff(diff):
    lines = set()
    new_line = None
    for raw in diff.splitlines():
        m = re.match(r'^@@ -\d+(?:,\d+)? \+(\d+)(?:,(\d+))? @@', raw)
        if m:
            new_line = int(m.group(1))
            continue
        if new_line is None or raw.startswith(('+++', '---')):
            continue
        body = raw[1:].strip()
        meaningful = bool(body) and not body.startswith('#')
        if raw.startswith('+'):
            if meaningful:
                lines.add(new_line)
            new_line += 1
        elif raw.startswith('-'):
            if meaningful:
                lines.add(max(new_line - 1, 1))
                lines.add(new_line)
    return lines


def affected(lines, dp=None, tree=None, units=None):
    """Which units a set of changed pipeline lines reaches.

    Returns {'direct': {unit: [why]}, 'shared': {symbol: [units]},
    'pipeline_wide': [why]}: direct = the unit's own fetcher, its config
    entry or its slug's dispatch; shared = a helper many units call (audit a
    sample); pipeline_wide = main() outside any source's block or the output
    stage (audit a cross-section)."""
    dp = dp or load_pipeline()
    if tree is None:
        with open(PIPELINE, encoding='utf-8') as f:
            tree = ast.parse(f.read())
    units = units or inventory(dp, tree)
    graph = symbol_graph(tree)
    result = {'direct': defaultdict(list), 'shared': defaultdict(list), 'pipeline_wide': []}
    if not lines:
        return result
    main_span = graph.get('main', {}).get('spans', [(0, -1)])[0]
    slug_map = main_slug_map(tree, dp)

    changed = set()
    for line in lines:
        if main_span[0] <= line <= main_span[1]:
            hits = [s for s, info in slug_map.items() if any(a <= line <= b for a, b in info['spans'])]
            if hits:
                for s in hits:
                    for u in units.values():
                        if u['run'] == s or u['unit'] in dp._mhd_metro_keys([s]):
                            result['direct'][u['unit']].append(f'main(): its dispatch (line {line})')
            else:
                if f'main() line {line}' not in result['pipeline_wide']:
                    result['pipeline_wide'].append(f'main() line {line}')
            continue
        best = None
        for sym, info in graph.items():
            for a, b in info['spans']:
                if a <= line <= b and (best is None or (b - a) < best[1]):
                    best = (sym, b - a)
        if best:
            changed.add(best[0])

    referrers = defaultdict(set)
    for sym, info in graph.items():
        for r in info['refs']:
            referrers[r].add(sym)
    for sym in graph:
        m = re.match(r'^(\w+)\[(.+)\]$', sym)
        if m and m.group(1) not in CUT_TABLES:
            for r in referrers.get(m.group(1), ()):      # bare use of an ordinary table
                referrers[sym].add(r)

    def reach(start):
        seen, todo = {start}, [start]
        while todo:
            s = todo.pop()
            for r in referrers.get(s, ()):
                if r not in seen and r != 'main':
                    seen.add(r)
                    todo.append(r)
        return seen

    for sym in sorted(changed):
        closure = reach(sym)
        if any(o in closure for o in OUTPUT_STAGE):
            result['pipeline_wide'].append(f'{sym} (output stage)')
        hit = []
        for u in units.values():
            deps = set(u['fetchers'])
            why = None
            if u['kind'] == 'mhd':
                cfg = _mhd_config(dp, u['unit'])
                own = {f"{_mhd_table(dp, u['unit'])}[{u['unit']}]"}
                for table in FUNCTION_TABLES:
                    reg = getattr(dp, table, {})
                    own |= {f'{table}[{v}]' for v in cfg.values() if isinstance(v, str) and v in reg}
                if own & closure:
                    why = f'{sym}: its config entry or the form reader it names'
                elif deps & closure:
                    hit.append(u['unit'])
            else:
                if sym in deps:
                    why = f'{sym}: its fetcher'
                elif deps & closure:
                    hit.append(u['unit'])
            if why:
                result['direct'][u['unit']].append(why)
        if hit:
            if len(hit) <= 3:
                for h in hit:
                    result['direct'][h].append(f'{sym}: called by its fetcher')
            else:
                result['shared'][sym] = sorted(hit)
    result['direct'] = dict(result['direct'])
    result['shared'] = dict(result['shared'])
    return result


def suggest_units(aff, units, max_units=8):
    """The units a pre-merge QA run should read for this change: every unit
    touched directly when they fit, else a spread of them across states
    (biggest first, whole-list sources last); then one or two from each
    shared helper; then, for pipeline-wide changes, the biggest unit of a
    few more states. Deterministic: the gate recomputes it on the PR head."""
    picked, states = [], set()

    def spread(candidates, n):
        out = []
        pool = [u for u in candidates if u in units]
        for u in sorted(pool, key=lambda u: (bool(units[u]['heavy']), units[u]['state'] in states,
                                              -units[u]['size'], u)):
            if len(out) >= n or len(picked) + len(out) >= max_units:
                break
            if u not in picked and u not in out:
                out.append(u)
                states.add(units[u]['state'])
        return out
    direct = sorted(aff['direct'])
    if len(direct) <= max_units:
        picked += direct
        states |= {units[u]['state'] for u in direct if u in units}
    else:
        picked += spread(direct, max_units - min(3, len(aff['shared'])))
    for sym, hit in sorted(aff['shared'].items(), key=lambda kv: -len(kv[1])):
        picked += spread([u for u in hit if not units.get(u, {}).get('heavy')], 2 if len(hit) > 20 else 1)
    if aff['pipeline_wide'] and len(picked) < max_units:
        picked += spread([u for u in units if not units[u]['heavy']], max(0, min(4, max_units - len(picked))))
    return picked[:max_units]


# ─── documents: what the agency published ────────────────────────────────────

class _Text(HTMLParser):
    BLOCK = {'p', 'div', 'br', 'tr', 'li', 'table', 'h1', 'h2', 'h3', 'h4', 'h5', 'h6', 'section',
             'article', 'header', 'footer', 'ul', 'ol', 'dt', 'dd', 'form', 'fieldset', 'legend', 'hr'}
    CELL = {'td', 'th', 'label', 'span', 'strong', 'b', 'em'}

    def __init__(self):
        super().__init__(convert_charrefs=True)
        self.parts = []
        self.skip = 0

    def handle_starttag(self, tag, attrs):
        if tag in ('script', 'style', 'noscript', 'svg', 'head'):
            self.skip += 1
        elif tag in self.BLOCK:
            self.parts.append('\n')
        elif tag in ('td', 'th'):
            self.parts.append(' | ')
        if tag == 'input':
            a = dict(attrs)
            if (a.get('type') or '').lower() in ('checkbox', 'radio') and 'checked' in a:
                self.parts.append(' [x] ')
        for _, value in attrs:
            if value and 'detailRolloverPopup(' in value:
                items = rollover_items(value)
                if items:
                    self.parts.append('\n' + '\n'.join(items) + '\n')

    def handle_endtag(self, tag):
        if tag in ('script', 'style', 'noscript', 'svg', 'head'):
            self.skip = max(0, self.skip - 1)
        elif tag in self.BLOCK:
            self.parts.append('\n')

    def handle_data(self, data):
        if not self.skip:
            self.parts.append(data)


_ROLLOVER_RE = re.compile(
    r"detailRolloverPopup\(\s*'(?:[^'\\]|\\.)*',\s*'(?:[^'\\]|\\.)*',\s*'((?:[^'\\]|\\.)*)'", re.S)


def rollover_items(value):
    """The items a CDP list page (Kentucky's county lists) shows only
    on hover: `onmouseover="detailRolloverPopup('NAME', '',
    '<ul><li>item</li>...</ul>', ...)"`. The page's text never holds them,
    so until 2026-12-28 every Kentucky line read as not in the source."""
    m = _ROLLOVER_RE.search(value)
    if not m:
        return []
    inner = re.sub(r"\\(.)", r'\1', m.group(1))
    out = []
    for item in re.split(r'(?i)<\s*/?\s*(?:li|br|p|div|ul|ol)\b[^>]*>', inner):
        item = ' '.join(html_lib.unescape(re.sub(r'<[^>]*>', ' ', item)).split())
        if item:
            out.append(item)
    return out


def html_text(raw):
    p = _Text()
    try:
        p.feed(raw)
        p.close()
    except Exception:
        pass
    text = ''.join(p.parts)
    return '\n'.join(' '.join(line.split()) for line in text.splitlines() if line.strip())


def pdf_text(body, dp):
    try:
        pages = dp._oc_pdf_text_rows(body)
    except Exception:
        pages = None
    def words(pp):
        return sum(len(re.findall(r'[A-Za-z]{4,}', str(run[-1]))) for page in pp or [] for row in page for run in row)
    # Spokane Regional Health District's report file has no ToUnicode map: its
    # text is glyph codes that only the pipeline's own reader turns into
    # characters (_spk_text answers '' for any other PDF). A facility's visits
    # come newest first, as day_slice expects.
    if hasattr(dp, '_spk_text') and words(pages) < 20:
        try:
            own = dp._spk_text(body)
        except Exception:
            own = ''
        if own:
            return own
    # Crystal Reports sets its subset fonts outside the text blocks that use
    # them (Tacoma-Pierce County WA's reports): read the way the pipeline's
    # reader does when that gives more words.
    if b'Crystal Reports' in body:
        try:
            alt = dp._oc_pdf_text_rows(body, simple_tounicode=True, carry_font=True)
        except Exception:
            alt = None
        if alt and words(alt) > words(pages):
            pages = alt
    out = []
    for page in pages or []:
        for row in page:
            out.append(' '.join(str(run[-1]) for run in row if str(run[-1]).strip()))
        out.append('')
    # What a fillable form holds is not in its pages' text (Monmouth County
    # NJ's report PDFs): the values typed or chosen are read from its fields,
    # only those a page shows (the pipeline's reader never gives the others).
    form = []
    if b'/AcroForm' in body and hasattr(dp, '_pdf_form_fields'):
        try:
            form = [f for f in dp._pdf_form_fields(body) if f.get('value')]
        except Exception:
            form = []
    form.sort(key=lambda f: (f.get('page') is None, f.get('page') or 0,
                             -((f.get('rect') or (0, 0, 0, 0))[1]), (f.get('rect') or (0, 0, 0, 0))[0]))
    for f in form:
        out.extend(' '.join(line.split()) for line in str(f['value']).splitlines() if line.strip())
    # A form flattened by iTextSharp keeps each entry as a small form XObject
    # placed on the page (McHenry County IL's PHIMS reports): the page text is
    # the blank form, and what was entered is read from the placed entries.
    placed = []
    # Acrobat flattens a filled form the same way (Lincoln County MO's reports
    # on InspectHub).
    flattened = (b'iTextSharp' in body and re.search(rb'/Xi\d+\s', body)) or (
        b'Adobe PDF Library' in body and body.count(b'/Subtype /Form') >= 20)
    if flattened and hasattr(dp, '_phm_placements'):
        try:
            for page in dp._phm_placements(body):
                for _x, _y, _w, _h, texts in sorted(page, key=lambda i: (-i[1], i[0])):
                    placed.extend(line for line in dp._phm_block_lines(texts) if line)
        except Exception:
            placed = []
    out.extend(placed)
    if pages is None and not form and not placed:
        return ''
    return '\n'.join(out)


def _looks_csv(body):
    """A file of comma-separated rows served as plain bytes (an ArcGIS item's
    /data): a header of three or more fields and rows that parse to as many."""
    head = body[:20000].decode('utf-8', 'replace').splitlines()[:30]
    if len(head) < 3 or head[0].count(',') < 2:
        return False
    try:
        rows = list(csv.reader(io.StringIO('\n'.join(head[:-1]))))
    except csv.Error:
        return False
    width = len(rows[0])
    same = sum(1 for r in rows[1:] if len(r) == width)
    return same >= max(1, int(0.8 * (len(rows) - 1)))


class Doc:
    def __init__(self, entry, body, dp):
        self.entry = entry
        self.url = entry.get('url', '')
        self.final_url = entry.get('final_url', '')
        self.size = len(body)
        self.body = body
        self.dp = dp
        self._text = None
        self._json = None
        self.kind = self._kind()

    def _kind(self):
        b = self.body.lstrip()[:200]
        ctype = (self.entry.get('ctype') or '').lower()
        if b.startswith(b'%PDF') or 'pdf' in ctype:
            return 'pdf'
        if 'json' in ctype or b[:1] in (b'{', b'['):
            try:
                self._json = json.loads(self.body.decode('utf-8', 'replace'))
                return 'json'
            except ValueError:
                pass
        if b'<' in b[:100] or 'html' in ctype or 'xml' in ctype:
            return 'html'
        if 'csv' in ctype or _looks_csv(self.body):
            return 'csv'
        return 'text'

    @property
    def raw(self):
        if getattr(self, '_raw', None) is None:
            self._raw = self.body.decode('utf-8', 'replace')
        return self._raw

    @property
    def text(self):
        if self._text is None:
            if self.kind == 'pdf':
                self._text = pdf_text(self.body, self.dp)
            elif self.kind == 'html':
                self._text = html_text(self.raw)
            elif self.kind == 'json':
                self._text = '\n'.join(f'{k}: {v}' for k, v in flatten(self._json))
            else:
                self._text = self.raw
        return self._text

    @property
    def json(self):
        return self._json

    @property
    def compact(self):
        if getattr(self, '_compact', None) is None:
            self._compact = compact(self.text)
        return self._compact

    @property
    def hay(self):
        """The document lowercased, as a name or a date is looked for in it
        (the raw page: a name can sit in an attribute; a PDF's text)."""
        if getattr(self, '_hay', None) is None:
            self._hay = self.text.lower() if self.kind == 'pdf' else self.raw.lower()
        return self._hay

    def prints_day(self, day, raw=False):
        """Whether the document prints this date in any of its forms (in its
        raw page when `raw`, a name or date can sit in an attribute)."""
        cache = self.__dict__.setdefault('_days', {})
        key = (day, raw)
        if key not in cache:
            hay = self.hay if raw else self.text.lower()
            cache[key] = any(v in hay for v in date_variants(day))
        return cache[key]

    @property
    def words(self):
        """The document's distinct words (tokens)."""
        if getattr(self, '_words', None) is None:
            self._words = set(tokens(self.text))
        return self._words


def load_capture(directory, dp):
    docs = []
    index = os.path.join(directory, 'index.jsonl')
    if not os.path.exists(index):
        return docs
    with open(index, encoding='utf-8') as f:
        for line in f:
            try:
                entry = json.loads(line)
            except ValueError:
                continue
            status = entry.get('status') or 0
            if not 200 <= int(status) < 300:
                continue
            try:
                with gzip.open(os.path.join(directory, 'bodies', entry['body']), 'rb') as b:
                    body = b.read()
            except OSError:
                continue
            if body:
                docs.append(Doc(entry, body, dp))
    return docs


def flatten(obj, prefix=''):
    """[(dotted key, scalar)] of a JSON value."""
    out = []
    if isinstance(obj, dict):
        for k, v in obj.items():
            out += flatten(v, f'{prefix}.{k}' if prefix else str(k))
    elif isinstance(obj, list):
        for i, v in enumerate(obj):
            out += flatten(v, f'{prefix}[{i}]')
    elif obj is not None and str(obj).strip() != '':
        out.append((prefix, obj))
    return out


_ID_RES = {}


def has_id(hay, needle):
    """The id in a text as a whole token: '3771524' is not in '13771524'."""
    hay = str(hay)
    if needle not in hay:
        return False
    rx = _ID_RES.get(needle)
    if rx is None:
        rx = _ID_RES[needle] = re.compile(r'(?<![0-9A-Za-z])' + re.escape(needle) + r'(?![0-9A-Za-z])')
    return bool(rx.search(hay))


def _json_nodes(obj, needle):
    """The smallest dicts holding `needle` as (or inside) a string value, and
    their siblings that hold it too (a row per violation)."""
    hits = []

    def walk(o):
        found = False
        if isinstance(o, dict):
            child_hit = False
            for v in o.values():
                if isinstance(v, (dict, list)) and walk(v):
                    child_hit = True
            direct = any(isinstance(v, (str, int, float)) and not isinstance(v, bool) and has_id(_scalar(v), needle)
                         for v in o.values())
            if direct and not child_hit:
                hits.append(o)
            return direct or child_hit
        if isinstance(o, list):
            for v in o:
                if walk(v):
                    found = True
            return found
        return isinstance(o, (str, int, float)) and not isinstance(o, bool) and has_id(_scalar(o), needle)
    walk(obj)
    return hits


_ALNUM_RE = re.compile(r'[0-9A-Za-z]+')


def doc_has_id(doc, needle):
    """has_id over a whole document, by its word index when the id is one
    word: a feed of 10,000 rows is not scanned once per record and id."""
    if not _ALNUM_RE.fullmatch(needle):
        return has_id(doc.raw, needle)
    if getattr(doc, '_raw_ids', None) is None:
        doc._raw_ids = set(_ALNUM_RE.findall(doc.raw))
    return needle in doc._raw_ids


def _json_holds(o, needle):
    if isinstance(o, dict):
        return any(_json_holds(v, needle) for v in o.values())
    if isinstance(o, list):
        return any(_json_holds(v, needle) for v in o)
    return isinstance(o, (str, int, float)) and not isinstance(o, bool) and has_id(_scalar(o), needle)


def json_nodes_of(doc, needle):
    """_json_nodes over a document's JSON through an index of the words each
    object holds directly, built once per document."""
    if not _ALNUM_RE.fullmatch(needle):
        return _json_nodes(doc.json, needle)
    idx = getattr(doc, '_json_idx', None)
    if idx is None:
        nodes, words = [], defaultdict(list)

        def walk(o):
            if isinstance(o, dict):
                i = len(nodes)
                nodes.append([o, False])
                seen = set()
                for v in o.values():
                    if isinstance(v, (dict, list)):
                        nodes[i][1] = True
                        walk(v)
                    elif isinstance(v, (str, int, float)) and not isinstance(v, bool):
                        for w in _ALNUM_RE.findall(_scalar(v)):
                            if w not in seen:
                                seen.add(w)
                                words[w].append(i)
            elif isinstance(o, list):
                for v in o:
                    walk(v)
        walk(doc.json)
        idx = doc._json_idx = (nodes, words)
    nodes, words = idx
    out = []
    for i in words.get(needle, ()):
        o, has_children = nodes[i]
        if has_children and any(isinstance(v, (dict, list)) and _json_holds(v, needle) for v in o.values()):
            continue
        out.append(o)
    return out


def _scalar(v):
    """A JSON scalar as text: 26001036.0 (ArcGIS numbers) reads as 26001036."""
    if isinstance(v, float) and v.is_integer():
        return str(int(v))
    return str(v)


def id_needles(source_id):
    """Ways a record's source_id may appear in its document: whole, without
    the fetcher's short prefix ('abl_'), and its longer numeric parts."""
    sid = str(source_id or '').strip()
    if not sid:
        return []
    out = []
    if len(sid) >= 4 and not re.fullmatch(r'\d{4}-\d{2}-\d{2}', sid):
        out.append(sid)
    bare = re.sub(r'^[a-z]{2,6}_', '', sid)
    if bare != sid and len(bare) >= 4:
        out.append(bare)
    for part in re.split(r'[_|:]', bare):
        if len(part) < 5 or not re.search(r'\d', part) or part in out:
            continue
        if re.fullmatch(r'(?:19|20)\d{2}-?\d{2}-?\d{2}(?:T[\d:.]+Z?)?', part):
            continue  # the inspection date: it is in every row of the day
        out.append(part)
    return out


_SESSION_SEG_RE = re.compile(r'/\((?:[A-Za-z]\([^()/]*\))+\)(?=/)')


def session_free(url):
    """An address without an ASP.NET cookieless session segment
    ('/KYEnvPBL/(S(abc123))/VW_...' -> '/KYEnvPBL/VW_...'): the pipeline
    stores the page's plain address, the capture the one it was served at."""
    return _SESSION_SEG_RE.sub('', str(url or ''))


def _url_parts(url):
    try:
        parts = urllib.parse.urlsplit(str(url or ''))
    except ValueError:
        return '', set()
    return parts.netloc.lower() + parts.path, set(urllib.parse.parse_qsl(parts.query, keep_blank_values=True))


def _grounding(lines, text, words=None):
    """Share of the record's line words found in a text (1.0 for no lines);
    `words` is the text's token set when the caller has it."""
    want = set()
    for t in lines:
        want |= set(tokens(t))
    if not want:
        return 1.0
    return len(want & (words if words is not None else set(tokens(text)))) / len(want)


def _day_part(doc, day):
    """(day_slice of the document's text, its words), kept on the document:
    every record of that day asks for the same slice."""
    cache = doc.__dict__.setdefault('_day_parts', {})
    if day not in cache:
        part = day_slice(doc.text, day)
        cache[day] = (part, set(tokens(part)) if part else set())
    return cache[day]


LINES_LINK_MAX_BYTES = 200_000     # an HTML page past this lists many records
URL_NEEDLE_MAX_DOCS = 3            # a URL value held by more documents is the site's, not the record's
LINES_LINK_MAX_TOKENS = 1500       # a document with more distinct words holds anyone's lines
JSON_WHOLE_MAX = 30000             # a JSON document named by the record's id in its URL


class NameIndex:
    """The run's place names, to tell where one place's row of a list page
    ends: a page that lists the day's inspections (and the panel of the one
    whose findings were asked for) is any listed place's by name and date,
    and the text after its row is the next place's."""

    def __init__(self, records, ends=(), street=False):
        # ends: patterns where a row stops though no run name follows (the
        # findings panel of a place the run left out: a school, a hospital)
        self.ends = list(ends)
        # street: every row prints its place's street, so a row found by a
        # name that does not hold the record's street is another place's (a
        # name that starts a longer one: "Mac Daddy's" in "Mac Daddy's Pub")
        self.street = bool(street)
        self.count = Counter(compact(r.get('name')) for r in records)
        self.by_prefix = defaultdict(list)
        for n in self.count:
            if len(n) >= 6:
                self.by_prefix[n[:6]].append(n)
        self._cache = {}

    def _scan(self, text):
        """(compact text, its char -> text position map, word starts, word
        ends) of a text, and the run's names found in it, cached."""
        if text in self._cache:
            return self._cache[text]
        chars, at, starts, ends = [], array('l'), [], set()
        n_chars = 0
        for m in re.finditer(r'[A-Za-z0-9]+', text):
            chars.append(m.group().lower())
            at.extend(range(m.start(), m.end()))
            starts.append(n_chars)          # a name starts where a word starts
            n_chars += m.end() - m.start()
            ends.add(n_chars)
        c = ''.join(chars)
        occ = []
        get = self.by_prefix.get
        for j in starts:
            for n in get(c[j:j + 6], ()):
                if c.startswith(n, j):
                    occ.append((at[j], at[j + len(n) - 1] + 1, n))
        if len(self._cache) > 5000:
            self._cache.clear()
        self._cache[text] = out = (c, at, starts, ends, occ)
        return out

    def occurrences(self, text):
        """[(start, end, compact name)] of the run's names in a text, by
        position in the text."""
        return self._scan(text)[4]

    def row(self, text, record, cap=12000):
        """The record's own part of a page that lists other places: from each
        place where its name is printed to where the next listed name starts.
        None when the page does not list three other places (a report, a
        facility page), '' when its name's rows are another namesake's."""
        own = compact(record.get('name'))
        if len(own) < 4:
            return None
        c, at, starts, word_ends, occ = self._scan(text)
        if len(own) >= 6:
            mine = [o for o in occ if o[2] == own]
        else:
            # a short name ('Gio's', 'R - Bar') only as whole words; it
            # starts its own row but never ends another's
            mine = [(at[j], at[j + len(own) - 1] + 1, own) for j in starts
                    if c.startswith(own, j) and j + len(own) in word_ends]
        if not mine:
            return None
        inside = lambda o: any(m[0] <= o[0] < m[1] for m in mine)
        others = {o[2] for o in occ if o[2] != own and not inside(o)}
        # a page of one or two rows is still a list when the unit's row end
        # (another place's findings panel) follows the name
        if len(others) < 3 and not any(rx.search(text, mine[0][1]) for rx in self.ends):
            return None
        street = compact(record.get('address'))
        pieces = []
        for st, en, _ in mine:
            nxt = min((o[0] for o in occ if o[0] >= en), default=len(text))
            for rx in self.ends:
                m = rx.search(text, en, nxt)
                if m:
                    nxt = m.start()
            piece = text[st:min(nxt, st + cap)]
            if (self.count[own] > 1 or self.street) and len(street) >= 8 and street not in compact(piece):
                continue                    # a namesake's row (two Sonics on one list)
            pieces.append(piece)
        return '\n'.join(pieces)


def link(record, docs, url_counts, max_docs=3, names=None, dates=None):
    """(doc, excerpt text, how, [(doc, its part of the text)]) for the
    document(s) this record came from, or (None, '', 'unlinked', []). Candidates, best first: the page at the record's
    own URL, a page whose URL is that URL with fewer parameters (a facility
    page for an inspection link), a page whose URL names the record's id, a
    page that holds the id, a page that holds its name and date. Among
    candidates of a kind the one holding most of the record's line words
    wins; a record spread over several documents (a site row in one layer,
    its violations in another) gets up to max_docs, each added only when it
    holds line words the others lack."""
    lines = [line_text(v) for v in record.get('violations') or []]
    needles = id_needles(record.get('source_id'))
    day = record.get('inspection_date')
    src = str(record.get('source_url') or '').split('#')[0]
    own_url = bool(src) and url_counts.get(src, 0) <= 2
    src_free = session_free(src)

    def at_src(d):
        """The document is at the record's own address (shared or not)."""
        return bool(src_free) and src_free in (session_free(d.url), session_free(d.final_url))
    src_path, src_q = _url_parts(src) if own_url else ('', set())
    # the ids in the record's own URL (a visit id, a permit number)
    url_vals = [v for _, v in sorted(src_q) if len(v) >= 5 and re.search(r'\d', v) and v not in needles]
    needles += url_vals

    def sibling(d):
        """A page at the record's own address, with the same parameters set
        to other values, is another record's (the first visit's page for a
        callback); a feed's bulk query at that address is not."""
        if not src_q:
            return False
        path, q = _url_parts(d.url)
        return path == src_path and {k for k, _ in q} == {k for k, _ in src_q} and q != src_q
    cands = []                         # (kind rank, doc, needles for the excerpt)
    if own_url:
        cands += [(0, d, needles) for d in docs if src in (d.url, d.final_url) or at_src(d)]
        if src_q:
            for d in docs:
                path, q = _url_parts(d.url)
                if path == src_path and q and q < src_q:
                    cands.append((1, d, needles))
    # The id scan reads every document: only when the record's own URL did
    # not already hold its lines.
    if not any(_grounding(lines, excerpt(d, nd, day=day, lines=lines, dates=dates)) >= 0.95 for _, d, nd in cands):
        for needle in needles:
            hits = []
            for d in docs:
                if sibling(d):
                    continue
                if has_id(d.url, needle):
                    hits.append((2, d, needles))
                elif doc_has_id(d, needle):
                    hits.append((3, d, needles))
            # a value of the record's URL that most documents hold is the
            # site's, not the record's: the report template or the database
            # in every inspection link ('rtype=food_2015', 'dsn=DHD_87'), on
            # which Georgia's clean visits all tied and the smallest facility
            # history won (2026-12-26 run)
            if needle in url_vals and len(hits) > max(URL_NEEDLE_MAX_DOCS, len(docs) // 10):
                continue
            cands += hits
    how_by_rank = {0: 'url', 1: 'url', 2: 'id', 3: 'id', 4: 'name+date', 5: 'address+date', 6: 'lines+date'}
    if not cands:
        # the place's name, else its street address (a report can print the
        # licence holder where the name should be, or leave it blank); an
        # address match is weaker: a store's counters share its address
        name = compact(record.get('name'))
        street = compact(record.get('address'))
        if len(name) >= 4 or len(street) >= 8:
            for d in docs:
                if sibling(d):
                    continue
                if not d.prints_day(day, raw=True):
                    continue
                if len(name) >= 4 and name in d.compact:
                    cands.append((4, d, []))
                elif len(street) >= 8 and street in d.compact:
                    cands.append((5, d, []))
    def by_lines():
        """The document that prints this day and holds the record's own line
        words, when nothing that names the record does: a report can leave
        the place's name and street out (Vermont prints the licence holder
        and the licence rows) while the search page that names it holds
        none of its findings. Only a report-sized document counts, and only
        lines with words enough to tell one report from another."""
        want = set().union(*(set(tokens(t)) for t in lines)) if lines else set()
        if len(want) < 8:
            return []
        found = []
        for d in docs:
            if sibling(d) or (d.kind != 'pdf' and d.size > LINES_LINK_MAX_BYTES):
                continue
            if not d.prints_day(day):
                continue
            toks = d.words
            if len(toks) > LINES_LINK_MAX_TOKENS:
                continue
            g = len(want & toks) / len(want)
            if g >= 0.9:
                found.append((g, d))
        if not found:
            return []
        g, d = max(found, key=lambda c: (c[0], -c[1].size))
        return [(6, d, [])]

    if not cands:
        cands = by_lines()
    if not cands:
        return None, '', 'unlinked', []
    seen, scored = set(), []
    for rank, d, nd in cands:
        if id(d) in seen:
            continue
        seen.add(id(d))
        text = excerpt(d, nd, name=record.get('name') if rank >= 4 else None, day=day, lines=lines,
                       row=(names, record) if rank >= 4 and names is not None else None, dates=dates)
        scored.append((rank, d, text, _grounding(lines, text)))
    # nothing that names the record holds its lines: look for the report
    if lines and max(c[3] for c in scored) < 0.5:
        for rank, d, nd in by_lines():
            if id(d) not in seen:
                seen.add(id(d))
                text = excerpt(d, nd, day=day, lines=lines, dates=dates)
                scored.append((rank, d, text, _grounding(lines, text)))
    # the best kind that holds the lines; else whatever holds most of them
    # Of a kind, the page at the record's own address first: a statewide
    # list's county page (Kentucky) prints another county's namesake too.
    good = [c for c in scored if c[3] >= 0.8]
    pool = good or scored
    best = min(pool, key=lambda c: (c[0], not at_src(c[1]), -c[3], c[1].size)) if good else \
        max(pool, key=lambda c: (c[3], -c[0], at_src(c[1]), -c[1].size))
    picked, texts = [best], [best[2]]
    while len(picked) < max_docs + PAGE_DOCS_EXTRA and lines:
        have = _grounding(lines, '\n'.join(texts))
        if have >= 0.999:
            break
        gain = max((c for c in scored if c not in picked),
                   key=lambda c: _grounding(lines, '\n'.join(texts + [c[2]])), default=None)
        if gain is None:
            break
        got = _grounding(lines, '\n'.join(texts + [gain[2]]))
        # another page of a document already picked (the same address, only
        # its page number differs) is added for any line it holds: a short
        # line on a report's last page is a small share of the record's words
        paged = best[0] <= 3 and any(_page_sibling(gain[1].url, p[1].url) for p in picked)
        if got <= have or (not paged and (have >= 0.95 or len(picked) >= max_docs or got < have + 0.1)):
            break
        picked.append(gain)
        texts.append(gain[2])
    return (best[1], '\n'.join(texts), how_by_rank[best[0]] + (f'+{len(picked) - 1}' if len(picked) > 1 else ''),
            [(c[1], c[2]) for c in picked])


PAGE_DOCS_EXTRA = 3               # pages of one report beyond max_docs
PAGE_PARAMS = frozenset({'p', 'page', 'pg', 'pagenum', 'pageno'})


def _page_sibling(a, b):
    """True when two addresses are pages of one document: the same path and
    parameters, only a page number apart."""
    pa, qa = _url_parts(a)
    pb, qb = _url_parts(b)
    if pa != pb or qa == qb:
        return False
    diff = {k for k, _ in qa ^ qb}
    return len(diff) == 1 and next(iter(diff)).lower() in PAGE_PARAMS


DATE_IN_TEXT_RE = re.compile(
    r'\b(?:(\d{1,2})/(\d{1,2})/(\d{4})|(\d{4})-(\d{2})-(\d{2})|'
    r'(Jan|Feb|Mar|Apr|May|Jun|Jul|Aug|Sep|Oct|Nov|Dec)[a-z]*\.? (\d{1,2}),? (\d{4}))\b|'
    # a table cell that is a date with a two-digit year and nothing else
    # ('12/22/26' on a line of its own: Thurston County's page)
    r'(?<=\n)(\d{1,2})/(\d{1,2})/(\d{2})(?=\n)')
_MONTHS = {m: i + 1 for i, m in enumerate('Jan Feb Mar Apr May Jun Jul Aug Sep Oct Nov Dec'.split())}


def _dates_in(text):
    """[(position, 'YYYY-MM-DD')] of the dates a page prints."""
    out = []
    for m in DATE_IN_TEXT_RE.finditer(text):
        try:
            if m.group(3):
                d = date(int(m.group(3)), int(m.group(1)), int(m.group(2)))
            elif m.group(4):
                d = date(int(m.group(4)), int(m.group(5)), int(m.group(6)))
            elif m.group(10):
                d = date(2000 + int(m.group(12)), int(m.group(10)), int(m.group(11)))
            else:
                d = date(int(m.group(9)), _MONTHS[m.group(7)], int(m.group(8)))
        except ValueError:
            continue
        out.append((m.start(), d.isoformat()))
    return out


def day_slice(text, day):
    """The part of a facility's page that is this day's inspection, when the
    page lists several (newest first, as the portals do): from each place the
    day is printed to the next earlier date printed after it. '' when the
    page prints one inspection date or none."""
    day = str(day or '')[:10]
    dates = _dates_in(text)
    if len({d for _, d in dates if d != day}) == 0 or not any(d == day for _, d in dates):
        return ''
    pieces, i = [], 0
    while i < len(dates):
        pos, d = dates[i]
        if d != day:
            i += 1
            continue
        j = i + 1
        while j < len(dates) and dates[j][1] >= day:
            j += 1
        end = dates[j][0] if j < len(dates) else len(text)
        pieces.append(text[pos:end])
        i = j
    return '\n'.join(pieces)


def _on_day(values, variants):
    return any(v in str(x).lower() for x in values for v in variants)


_ZONES = {}


def _zone(name):
    """An IANA zone by name; UTC when the machine has no zone data."""
    if name not in _ZONES:
        try:
            from zoneinfo import ZoneInfo
            _ZONES[name] = ZoneInfo(name)
        except Exception:
            _ZONES[name] = timezone.utc
    return _ZONES[name]


def _epoch_day(value, zone='UTC'):
    """'YYYY-MM-DD' of an epoch moment in a zone (seconds, or the
    milliseconds ArcGIS stores a date as; digits in a string too), else ''."""
    if isinstance(value, bool):
        return ''
    if isinstance(value, (int, float)):
        n = float(value)
    else:
        s = str(value or '').strip()
        if not re.fullmatch(r'\d{9,14}(?:\.0+)?', s):
            return ''
        n = float(s)
    if abs(n) >= 1e11:
        n /= 1000.0
    if not 6.3e8 <= n <= 4.2e9:     # 1990 to 2100: a count or a code is not a moment
        return ''
    try:
        return datetime.fromtimestamp(n, _zone(zone)).strftime('%Y-%m-%d')
    except (OverflowError, OSError, ValueError):
        return ''


def _node_days(node, dates):
    """The days a JSON row's allowlisted epoch date fields name ([] when the
    row carries none): `dates` is [(field regex, zone)]."""
    out = []
    for key, value in flatten(node):
        field = re.sub(r'\[\d+\]', '', key).split('.')[-1]
        for rx, zone in dates:
            if rx.search(field):
                d = _epoch_day(value, zone)
                if d:
                    out.append(d)
                break
    return out


def excerpt(doc, needles, name=None, day=None, lines=None, row=None, dates=None):
    """The part of a document that is this record's: its JSON rows, its CSV
    rows, or the whole page (a window around the id when the page is a long
    list). Rows that carry a date keep only those of the record's day: a
    feed with a row per violation lists a place's every inspection under one
    id. `dates` ([(field regex, zone)], the allowlist's `dates`) names JSON
    fields that hold the date as an epoch number: a row carrying one is the
    record's only when that moment is the record's day in the zone, and a
    document whose rows for the id are all another day's gives nothing (a
    feed with no visit id: the place's other visits are not this record)."""
    variants = [v.lower() for v in date_variants(day)] if day else []
    # Of the record's ids the one naming fewest rows is its own (a visit id
    # over the inspection number its callback shares).
    if doc.kind == 'json':
        found = []
        other_day = False
        for needle in needles:
            nodes = json_nodes_of(doc, needle)
            if variants:
                marked = [(n, _node_days(n, dates)) for n in nodes] if dates else []
                if any(days for _, days in marked):
                    want = str(day)[:10]
                    kept = [n for n, days in marked
                            if (want in days if days else _on_day([v for _, v in flatten(n)], variants))]
                    other_day = other_day or not kept
                    nodes = kept
                else:
                    dated = [n for n in nodes if _on_day([v for _, v in flatten(n)], variants)]
                    nodes = dated or nodes
            if nodes:
                found.append(nodes)
        if found:
            nodes = min(found, key=len)
            return '\n'.join(f'{k}: {v}' for n in nodes for k, v in flatten(n))
        if other_day:
            return ''
        # A document whose own address names the record and whose body never
        # repeats the id is all the record's: a Hedgerow checklist
        # (.../inspectionResults/<inspection id>) is a bare list of items.
        # Until 2026-12-28 it gave nothing, and every line of Alameda,
        # Lubbock and Kent County MI read as not in the source.
        if any(has_id(doc.url, n) or has_id(doc.final_url, n) for n in needles):
            return doc.text[:JSON_WHOLE_MAX]
    if doc.kind == 'csv' and needles:
        rows = doc.raw.splitlines()
        found = []
        for needle in needles:
            keep = [r for r in rows[1:] if has_id(r, needle)]
            if variants:
                keep = [r for r in keep if _on_day([r], variants)] or keep
            if keep:
                found.append(keep)
        keep = min(found, key=len) if found else []
        if keep:
            try:
                parsed = list(csv.reader(io.StringIO('\n'.join([rows[0]] + keep))))
                header = parsed[0]
                return '\n'.join(f'{h}: {v}' for row in parsed[1:] for h, v in zip(header, row) if v.strip())
            except csv.Error:
                return '\n'.join(keep)
    text = doc.text
    if row is not None and doc.kind not in ('json', 'csv'):
        # a list page found by the place's name: only its own row (before the
        # day's part, which starts at each date and leaves the names out),
        # then the day's part of that row
        mine = row[0].row(text, row[1])
        if mine is not None:
            part = day_slice(mine, day) if day else ''
            if part and (not lines or _grounding(lines, part) >= _grounding(lines, mine) - 0.02):
                return part
            return mine
    if day and doc.kind not in ('json', 'csv'):
        part, part_words = _day_part(doc, day)
        # only when the day's part still holds the record's lines (a report
        # that quotes an earlier visit's date must not lose its own text)
        if part and (not lines or _grounding(lines, part, part_words) >= _grounding(lines, text, doc.words) - 0.02):
            text = part
    if len(text) > 30000 or doc.kind in ('json', 'csv'):
        pos = -1
        for needle in needles:
            if has_id(text, needle):
                pos = _ID_RES[needle].search(text).start()
                break
        if pos < 0 and name:
            pos = text.lower().find(str(name).lower()[:30])
        if pos >= 0:
            return text[max(0, pos - 1500):pos + 4500]
        return text[:30000] if doc.kind not in ('json', 'csv') else ''
    return text


# ─── segments and coverage ───────────────────────────────────────────────────

def segments(text):
    """The document as sentences: lines, long lines split at sentence ends."""
    out = []
    for raw in str(text or '').splitlines():
        line = ' '.join(raw.split())
        if not line:
            continue
        if ':' in line and re.match(r'^[\w.\[\]][\w.\[\] ]{0,40}: ', line):   # 'field: value' from JSON/CSV
            line = line.partition(': ')[2]
        # '|' separates entries ('... PRIORITY FOUNDATION VIOLATION | 47. FOOD
        # ...' is the end of one Chicago violation and the start of the next)
        for piece in line.split('|'):
            piece = piece.strip()
            parts = [piece] if len(piece) <= 220 else re.split(r'(?<=[.;!?])\s+(?=[A-Z(*\d])', piece)
            out += [p.strip() for p in parts if p.strip()]
    return out


class Coverage:
    """Shipped lines as token sets, to ask whether a document sentence is on
    one of them."""

    def __init__(self, lines):
        self.sets = [set(tokens(t)) for t in lines if t]
        self.all = set().union(*self.sets) if self.sets else set()
        self.norms = [norm(t) for t in lines if t]

    def covers(self, segment):
        toks = set(tokens(segment))
        # the form's own words and bare numbers (an item number glued to the
        # sentence before it, a case number) do not make a sentence a finding
        words = toks - FORM_WORDS - {t for t in toks if t.isdigit()}
        if words:
            toks = words
        if not toks:
            return True
        n = norm(segment)
        if n and any(n in ln for ln in self.norms):
            return True
        # a field that strings other fields together ('<case><code><date><the words>')
        if any(len(ln) >= 25 and ln in n for ln in self.norms):
            return True
        for s in self.sets:
            if len(toks & s) >= 0.8 * len(toks):
                return True
        return len(toks & self.all) >= 0.9 * len(toks)


def grounded(line, doc_tokens):
    toks = set(tokens(SITE_MARK_RE.sub(' ', str(line or ''))))
    if len(toks) < 3:
        return True
    return len(toks & doc_tokens) >= 0.6 * len(toks)


def line_text(v):
    if isinstance(v, (list, tuple)):
        return str(v[2]) if len(v) > 2 else str(v[-1])
    if isinstance(v, dict):
        return str(v.get('text') or v.get('description') or '')
    return str(v)


def load_allowlist(path=ALLOWLIST):
    """The allowlist, by scope ('*', 'mhd:*', a unit, a source label):
    {scope: [(regex, reason, known)]} for sentences of the agency's document
    that are not findings (known: a finding the site leaves out on purpose,
    reported as info), {('field', scope): [...]} for JSON / CSV fields that
    are not findings (a provision's title beside the inspector's words) and
    {('strip', scope): [...]} for marks the site words differently, taken
    out of a sentence before it is matched ('**Corrected On-Site**' ships
    as 'Corrected during inspection.')."""
    data = load_json(path, {})
    out = defaultdict(list)
    for section, key, wrap in (('patterns', 'pattern', lambda s: s), ('fields', 'field', lambda s: ('field', s)),
                               ('strip', 'strip', lambda s: ('strip', s))):
        for scope, entries in (data.get(section) or {}).items():
            for e in entries:
                try:
                    out[wrap(scope)].append((re.compile(e[key], re.I), e.get('reason', ''), bool(e.get('known'))))
                except (re.error, KeyError):
                    pass
    # The inspector's general notes: text that is not a cited item (a remark
    # on what was in order, a reminder, the report's comments box) and that
    # the site does not show yet. Reported once per record, apart from text
    # that may be a missed finding.
    # Records whose cited lines the site leaves out on purpose (South
    # Carolina's follow-up at 100 reprints the routine visit's items):
    # {'where': {record field: regex, ...}, 'reason'}; their unshown text is
    # reported as known.
    for scope, entries in (data.get('records') or {}).items():
        for e in entries:
            try:
                out[('records', scope)].append(({k: re.compile(v, re.I) for k, v in e['where'].items()},
                                                e.get('reason', '')))
            except (re.error, KeyError, AttributeError):
                pass
    # Where a place's row of a list page ends when no listed name follows
    # it: {'end': regex, 'reason'} (Arkansas prints the findings panel of
    # the row asked for after the grid, under a heading naming the place,
    # which may be one the fetcher leaves out). 'street': true says every
    # row prints its place's street, so a row found by the name that does
    # not hold the record's street is another place's (Spokane's report: a
    # name that starts a longer one).
    for scope, entries in (data.get('rows') or {}).items():
        for e in entries:
            try:
                out[('rows', scope)].append((re.compile(e['end'], re.I | re.M), e.get('reason', '')))
                if e.get('street') is True:
                    out[('rows_street', scope)].append(True)
            except (re.error, KeyError, TypeError):
                pass
    # JSON fields that hold a date as an epoch number (ArcGIS: milliseconds
    # since 1970): {'field': regex, 'zone': IANA zone, 'reason'}. A row that
    # carries one is a record's only on that record's day in the zone (a
    # feed with a row per violation and no visit id: Suffolk County).
    for scope, entries in (data.get('dates') or {}).items():
        for e in entries:
            try:
                out[('dates', scope)].append((re.compile(e['field'], re.I), str(e.get('zone') or 'UTC'),
                                              e.get('reason', '')))
            except (re.error, KeyError, TypeError, AttributeError):
                pass
    for scope, entries in (data.get('notes') or {}).items():
        for e in entries:
            try:
                if 'field' in e:
                    out[('notes_field', scope)].append((re.compile(e['field'], re.I), e.get('reason', '')))
                elif 'section' in e:
                    out[('notes_section', scope)].append((re.compile(e['section']['start'], re.I),
                                                          re.compile(e['section']['end'], re.I), e.get('reason', '')))
                elif 'pattern' in e:
                    out[('notes_pattern', scope)].append((re.compile(e['pattern'], re.I), e.get('reason', '')))
            except (re.error, KeyError, TypeError):
                pass
    return out


def _scopes(unit):
    return ('*', unit.get('kind', '') + ':*', unit['unit']) + tuple(unit.get('labels', []))


def allowed(segment, unit, allow):
    """(reason, known) of the first entry matching the sentence, else None."""
    for scope in _scopes(unit):
        for entry in allow.get(scope, ()):
            if entry[0].search(segment):
                return entry[1], (entry[2] if len(entry) > 2 else False)
    return None


def strip_marks(segment, unit, allow):
    for scope in _scopes(unit):
        for entry in allow.get(('strip', scope), ()):
            segment = entry[0].sub(' ', segment)
    return ' '.join(segment.split())


FIELD_LINE_RE = re.compile(r'^([\w.\[\]]+): ')


def split_notes(text, unit, allow):
    """(the excerpt without the inspector's general notes, the notes): the
    'field: value' lines of a notes field and the lines of a notes section
    (from its start line up to its end line)."""
    fields = [e[0] for scope in _scopes(unit) for e in allow.get(('notes_field', scope), ())]
    sections = [e for scope in _scopes(unit) for e in allow.get(('notes_section', scope), ())]
    if not fields and not sections:
        return text, ''
    keep, notes, inside = [], [], None
    for line in str(text or '').splitlines():
        bare = line.strip()
        if inside is not None:
            if inside.search(bare):
                inside = None
            else:
                notes.append(line)
                continue
        hit = next(((start.search(bare), end) for start, end, _ in sections if start.search(bare)), None)
        if hit is not None:
            inside = hit[1]
            rest = bare[hit[0].end():].strip()       # 'Comments: <the note>' on one line
            if rest:
                notes.append(rest)
            continue
        m = FIELD_LINE_RE.match(line)
        if m and fields:
            field = re.sub(r'\[\d+\]', '', m.group(1)).split('.')[-1]
            if any(rx.search(field) for rx in fields):
                notes.append(line)
                continue
        keep.append(line)
    return '\n'.join(keep), '\n'.join(notes)


def record_known(record, unit, allow):
    """The reason the site leaves this record's cited text out, else None."""
    for scope in _scopes(unit):
        for where, reason in allow.get(('records', scope), ()):
            if all(rx.search(str(record.get(k) if record.get(k) is not None else '')) for k, rx in where.items()):
                return reason
    return None


def is_note(segment, unit, allow):
    return any(e[0].search(segment) for scope in _scopes(unit) for e in allow.get(('notes_pattern', scope), ()))


def drop_fields(text, unit, allow):
    """The excerpt without the 'field: value' lines of allowlisted fields."""
    rxs = [e[0] for scope in _scopes(unit) for e in allow.get(('field', scope), ())]
    if not rxs:
        return text
    keep = []
    for line in str(text or '').splitlines():
        m = FIELD_LINE_RE.match(line)
        if m:
            # the field's own name, or its path ('cannedComments.description':
            # a Hedgerow item's quoted Food Code paragraph, not its title)
            path = re.sub(r'\[\d+\]', '', m.group(1)).strip('.')
            field = path.split('.')[-1]
            if any(rx.search(field) or rx.search(path) for rx in rxs):
                continue
        keep.append(line)
    return '\n'.join(keep)


# ─── what the site shows ─────────────────────────────────────────────────────

def site_history(rid, site=SITE, stamp=None, tries=3):
    """The card's history for a restaurant, newest first (bypassing the edge
    cache with a query string, so the check reads D1 as it is now)."""
    url = f'{site}/api/restaurants/{rid}/history?qa={stamp or int(time.time())}'
    req = urllib.request.Request(url, headers={'User-Agent': USER_AGENT})
    for attempt in range(tries):
        try:
            with urllib.request.urlopen(req, timeout=30) as r:
                return json.loads(r.read().decode('utf-8'))
        except urllib.error.HTTPError as e:
            if e.code in (400, 404):
                return None
            if attempt == tries - 1:
                raise
        except (OSError, ValueError):
            if attempt == tries - 1:
                raise
        time.sleep(2 * (attempt + 1))
    return None


def site_search(name, site=SITE, stamp=None):
    """Restaurants the site files under this name (the search box's API)."""
    q = urllib.parse.urlencode({'q': str(name)[:80], 'limit': 50, 'qa': stamp or int(time.time())})
    req = urllib.request.Request(f'{site}/api/restaurants?{q}', headers={'User-Agent': USER_AGENT})
    try:
        with urllib.request.urlopen(req, timeout=30) as r:
            out = json.loads(r.read().decode('utf-8'))
    except (OSError, ValueError):
        return []
    return out if isinstance(out, list) else []


def namesakes(record, rid, found):
    """Site records of the same name and state as this record, other ids."""
    want, st = norm(record.get('name')), str(record.get('state') or '').upper()[:2]
    number = (str(record.get('address') or '').split() or [''])[0].lower()
    return [r for r in found or [] if r.get('i') != rid and norm(r.get('n')) == want
            and (not st or str(r.get('s') or '').upper() == st)
            and number and (str(r.get('a') or '').split() or [''])[0].lower() == number]


def expected_site_lines(record, dp):
    """The lines D1 stores for this record under the current code."""
    return [str(v[2]) if len(v) > 2 else '' for v in dp._d1_violation_lines(record.get('violations'))]


def _report_match(row, record):
    """How well a stored row holds this report: (same score, shared lines,
    -score gap), larger is better."""
    rs, site_rs = record.get('risk_score'), row.get('rs')
    gap = abs(float(rs or 0) - float(site_rs or 0))
    lines = Counter(line_text(v) for v in record.get('violations') or [])
    shared = sum((lines & Counter(line_text(v) for v in row.get('v') or [])).values())
    return (rs is not None and site_rs is not None and round(float(rs)) == round(float(site_rs)), shared, -gap)


def own_rows(record, rows, dp, rid, siblings=()):
    """The site's rows of a record's day that can hold this report, by D1's
    report identity (`_d1_report_identity`): its own row if stored, else the
    day's rows no other report of the day owns. A day stored before
    2026-12-08 has one row under the bare day id for every report of the day
    (D1 kept one report a place and day then): it holds the report it
    matches best, and the others are missing. Returns (rows, reason), reason
    set when the report is not on the site at all."""
    if not rid or not any(h.get('id') for h in rows):
        return rows, None
    own_id, day_id, _ = dp._d1_report_identity(rid, record)
    own = [h for h in rows if h.get('id') == own_id]
    if own:
        return own, None
    others = {}
    for s in siblings:
        sid = dp._d1_report_identity(rid, s)[0]
        if sid != own_id:
            others[sid] = s
    left = [h for h in rows if h.get('id') not in others]
    if not left:
        return [], (f'the site has {len(rows)} report(s) on this day, each another report of it; '
                    f'not this {record.get("inspection_type") or "visit"}')
    legacy = [h for h in left if h.get('id') == day_id]
    unstored = [s for sid, s in others.items() if not any(h.get('id') == sid for h in rows)]
    if legacy and len(left) == len(legacy) and unstored:
        row = legacy[0]
        best = max([record] + unstored, key=lambda s: _report_match(row, s))
        if best is not record and _report_match(row, best) > _report_match(row, record):
            return [], (f'the source has {len(unstored) + 1} reports this day and the site keeps one '
                        f'(score {row.get("rs")}), stored before 2026-12-08 when D1 kept one report a '
                        f'place and day; a re-read of the day adds this one')
    return left, None


def compare_site(record, history, dp, settled, rid=None, siblings=()):
    """Flags for one record against the site's rows of its day. `settled` is
    the first day the next refresh reads again: a record before it that the
    site lacks is missing for good. `rid` and the read's other reports of the
    place and day (`siblings`) let it pick this report's own row (own_rows)
    rather than compare it with another report's."""
    flags = []
    day = str(record.get('inspection_date', ''))[:10]
    rows = [h for h in (history or []) if str(h.get('date', ''))[:10] == day]
    if rows:
        rows, reason = own_rows(record, rows, dp, rid,
                                [s for s in siblings if s is not record
                                 and str(s.get('inspection_date', ''))[:10] == day])
        if reason:
            if settled and day < settled:
                flags.append(('fail', 'report_missing_on_site', f'{day}: {reason}'))
            else:
                flags.append(('info', 'not_shipped_yet', f'{day}: the next refresh reads this day again'))
            return flags, None
    if not rows:
        if settled and day < settled:
            flags.append(('fail', 'missing_on_site',
                          f'the source has a {record.get("inspection_type") or "visit"} on {day}; the site has none'))
        else:
            flags.append(('info', 'not_shipped_yet', f'{day}: the next refresh reads this day again'))
        return flags, None
    want_type = norm(record.get('inspection_type'))
    row = next((h for h in rows if record.get('source_url') and h.get('url') == record.get('source_url')
                and norm(h.get('type')) == want_type), None) \
        or next((h for h in rows if norm(h.get('type')) == want_type), None) \
        or next((h for h in rows if h.get('url') and h.get('url') == record.get('source_url')), None) \
        or min(rows, key=lambda h: abs((h.get('rs') or 0) - (record.get('risk_score') or 0)))
    rs, site_rs = record.get('risk_score'), row.get('rs')
    if rs is not None and site_rs is not None and round(float(rs)) != round(float(site_rs)):
        counted = counted_note_points(record, row, dp)
        if counted and round(max(0.0, float(rs) - counted[1])) == round(float(site_rs)):
            flags.append(('info', 'notes_counted',
                          f'source reads {rs}; the site counts {counted[0]} inspector\'s note(s) as findings '
                          f'(-{counted[1]}) and shows {site_rs}'))
        else:
            flags.append(('fail', 'score_differs', f'source reads {rs}, the site shows {site_rs}'
                          + (f' ({counted[0]} note(s) counted, -{counted[1]})' if counted else '')))
    os_, site_os = record.get('original_score'), row.get('os')
    if os_ not in (None, '') and site_os not in (None, '') and str(os_) != str(site_os):
        try:
            if abs(float(os_) - float(site_os)) > 0.01:
                flags.append(('fail', 'official_score_differs', f'source {os_}, site {site_os}'))
        except ValueError:
            flags.append(('fail', 'official_score_differs', f'source {os_}, site {site_os}'))
    full = [line_text(v) for v in record.get('violations') or []]
    site_lines = [line_text(v) for v in row.get('v') or []]
    expected = expected_site_lines(record, dp)
    if len(expected) < len(full):
        flags.append(('fail', 'lines_over_storage_cap',
                      f'{len(full)} lines, storage keeps {len(expected)}: {len(full) - len(expected)} never reach the site'))
    remaining = list(site_lines)
    # Rows written before 2026-12-09 hold 20 lines of 400 characters at most:
    # they heal when the source is read again, so they are counted, not failed.
    old_cap = len(site_lines) == OLD_D1_LINES and len(full) > OLD_D1_LINES
    old_missing = 0
    missing = []
    for text in full:
        if text in remaining:
            remaining.remove(text)
            continue
        cut = next((s for s in remaining if len(s) < len(text) and text.startswith(s) and len(s) >= 40), None)
        if cut is not None:
            remaining.remove(cut)
            if len(cut) == OLD_D1_LINE_CHARS:
                flags.append(('info', 'stored_before_full_text',
                              f'stored before 2026-12-09: {len(cut)} of {len(text)} characters on the site'))
            else:
                flags.append(('fail', 'line_cut_on_site',
                              f'the site shows {len(cut)} of {len(text)} characters: "...{text[len(cut):len(cut) + 60]}" is missing'))
            continue
        if old_cap:
            old_missing += 1
        elif text in expected or len(expected) == len(full):
            missing.append(text)
    # A line the agency edited after it shipped ('440 LBS' became '40 LBS'):
    # one review flag for the pair, not a missing line and an extra one.
    for text in list(missing):
        twin = max(remaining, key=lambda s: difflib.SequenceMatcher(None, s, text).ratio(), default=None)
        if twin is not None and difflib.SequenceMatcher(None, twin, text).ratio() >= 0.9:
            missing.remove(text)
            remaining.remove(twin)
            flags.append(('review', 'line_changed_at_source',
                          f'the source now reads "{text[:160]}"; the site shows "{twin[:160]}"'))
    for text in missing:
        flags.append(('fail', 'line_missing_on_site', f'not on the site: "{text[:120]}"'))
    if old_missing:
        flags.append(('info', 'stored_before_full_text',
                      f'stored before 2026-12-09 with {OLD_D1_LINES} lines: {old_missing} more lines are not on the site'))
    for extra in remaining:
        flags.append(('fail', 'line_not_in_source', f'the site shows a line this read does not produce: "{extra[:120]}"'))
    return flags, row


# Jev reads an inspector's note that records a problem no cited item names
# as a finding and takes its tier's points off the score
# (jev_reader.count_problem_notes): the site's row carries the note as
# 'note-<tier>' and a lower score. The audit re-reads with Jev off, so its
# note is a plain 'note' and its score is the department's.
NOTE_POINTS = {'priority': 5, 'priority_foundation': 2, 'core': 1}


def counted_note_points(record, row, dp):
    """(notes, points) the site counts against this report: its row's
    'note-<tier>' lines that this read ships as plain notes. None if none."""
    plain = Counter(line_text(v) for v in record.get('violations') or []
                    if isinstance(v, (list, tuple)) and len(v) > 2 and v[1] == dp.NOTE_TIER)
    n = points = 0
    for v in row.get('v') or []:
        tier = dp.note_tier_points(v[1]) if isinstance(v, (list, tuple)) and len(v) > 2 else None
        text = line_text(v)
        if tier and plain[text] > 0:
            plain[text] -= 1
            n, points = n + 1, points + NOTE_POINTS.get(tier, 1)
    return (n, points) if n else None


def merged_report_flags(record, kept, row, flags, dp, settled):
    """Flags for a report that shares its D1 identity with another report of
    the read (`kept`, the one write_d1_sql keeps: the worse of the day). The
    source gives the two one key (San Francisco's permit and day, Arlington's
    place and day), so D1 stores one row for both by design. Compared as
    `kept` against that row; a line only this report has is a review."""
    if row is None:
        return flags
    out, _ = compare_site(kept, [row], dp, settled)
    on_site = Counter(line_text(v) for v in row.get('v') or [])
    in_kept = Counter(line_text(v) for v in kept.get('violations') or [])
    out.append(('info', 'same_key_report',
                f'the source gives this report (score {record.get("risk_score")}) the key of another report of '
                f'the day (score {kept.get("risk_score")}); the site stores the worse under that key'))
    for text in (line_text(v) for v in record.get('violations') or []):
        if on_site[text] > 0 or in_kept[text] > 0:
            continue
        out.append(('review', 'same_key_line_dropped', f'only in the report the store merges away: "{text[:120]}"'))
    return out


def same_key_merges(by_rest, dp):
    """{id(record): the record write_d1_sql keeps in its place}, for the
    reports of a place that share one D1 report identity (the worst of them
    by _same_day_rank is stored)."""
    out = {}
    for rid, recs in by_rest.items():
        groups = defaultdict(list)
        for r in recs:
            if r.get('inspection_date') and not r.get('followup_status'):
                groups[dp._d1_report_identity(rid, r)[0]].append(r)
        for group in groups.values():
            if len(group) > 1:
                kept = max(group, key=dp._same_day_rank)
                out.update({id(r): kept for r in group if r is not kept})
    return out


# ─── the check ───────────────────────────────────────────────────────────────

def record_settled(record, settled):
    """The first day the next refresh reads again for this record's source:
    `settled` is that date, or {source label: date} with '*' the default."""
    if isinstance(settled, dict):
        return settled.get(record.get('source'), settled.get('*', ''))
    return settled or ''


# Linking a record reads every captured document, so a unit whose fetcher
# ships whole facility histories (Georgia: 5,813 records over 6,991 pages,
# about 18 s a record) would check for a day: the scheduled run of
# 2026-12-12 hit the job's 210-minute limit on Georgia and Louisiana and
# committed nothing. Past CHECK_LINK_SECONDS the records not yet linked are
# left out of the check (linked in a fixed random order, so what is checked
# is a sample) and the result says how many were checked.
CHECK_LINK_SECONDS = 25 * 60


def check_unit(unit, records, docs, dp, allow=None, site=SITE, mode='live', settled='',
               site_sample=SITE_SAMPLE, rng=None, fetch_history=site_history, fetch_search=site_search,
               link_seconds=CHECK_LINK_SECONDS, clock=time.monotonic):
    """Compare a unit's re-read records with their documents and the site.
    Returns {'verdict', 'counts', 'records': [...], 'flags': Counter}."""
    allow = allow if allow is not None else load_allowlist()
    rng = rng or random.Random(0)
    line_cap = getattr(dp, 'LINE_TEXT_MAX', 500)
    url_counts = Counter(str(r.get('source_url') or '').split('#')[0] for r in records)
    names = NameIndex(records, ends=[rx for scope in _scopes(unit) for rx, _ in allow.get(('rows', scope), ())],
                      street=any(allow.get(('rows_street', scope)) for scope in _scopes(unit)))
    linked = []
    parts = []
    dates = [(rx, zone) for scope in _scopes(unit) for rx, zone, _ in allow.get(('dates', scope), ())]
    order = list(range(len(records)))
    random.Random(len(records)).shuffle(order)
    done = {}
    started = clock()
    for i in order:
        if link_seconds is not None and clock() - started > link_seconds:
            break
        done[i] = link(records[i], docs, url_counts, names=names, dates=dates or None)
    total = len(records)
    records_by_index = records
    records = [r for i, r in enumerate(records) if i in done]
    for i in sorted(done):
        d, text, how, picked = done[i]
        linked.append((records_by_index[i], d, text, how))
        parts.append(picked)
    # A document found only by the record's street address is another
    # place's when another record names it more firmly (a store's deli and
    # its grocery licence, one address, one day, two reports).
    firm = {id(d) for r, d, t, how in linked if d is not None and not how.startswith('address')}
    for i, (r, d, t, how) in enumerate(linked):
        if d is not None and how.startswith('address') and id(d) in firm:
            linked[i], parts[i] = (r, None, '', 'unlinked'), []

    linked = [(r, d, drop_fields(text, unit, allow) if d is not None else text, how) for r, d, text, how in linked]

    # Boilerplate: a sentence the unit's documents print over and over is the
    # form, not this inspection. A page or report counts whole (the part of a
    # facility page that is one day's visit may or may not reach its
    # footer); a feed's rows count per record.
    seg_df = Counter()
    doc_ids = {}
    for picked in parts:
        for d, part in picked:
            whole = d.kind not in ('json', 'csv') and d.size <= 2_000_000
            key = id(d) if whole else (id(d), part[:200])
            if key in doc_ids:
                continue
            doc_ids[key] = set(masked(s) for s in segments(d.text if whole else part))
            seg_df.update(doc_ids[key])
    ndocs = len(doc_ids)
    threshold = max(3, math.ceil(0.3 * ndocs)) if ndocs >= 5 else None
    boiler = {s for s, n in seg_df.items() if threshold and n >= threshold}
    out_counts = [len(OUT_MARK_RE.findall(t)) for r, d, t, how in linked if d is not None]
    out_base = min(out_counts) if len(out_counts) >= 3 else None

    by_rest = defaultdict(list)
    for r in records:
        rid = r.get('_id') or dp.make_restaurant_id(r['name'], r['address'], r['city'])
        by_rest[rid].append(r)
    merged_into = same_key_merges(by_rest, dp)

    # Which records go to the site: the most lines, the clean ones, the
    # follow-ups, the longest lines, then a random few.
    # Only days the refresh will not read again go to the site: a feed that
    # ignores until_date answers newer rows too, and those may still arrive.
    def final(r):
        day_settled = record_settled(r, settled)
        return not day_settled or str(r.get('inspection_date', ''))[:10] < day_settled
    order = [i for i, (r, d, t, h) in enumerate(linked) if final(r)]
    picks = []

    def take(idx_list, n):
        for i in idx_list:
            if len([p for p in picks if p in idx_list]) >= n:
                break
            if i not in picks:
                picks.append(i)
    nlines = lambda i: len(linked[i][0].get('violations') or [])
    take(sorted(order, key=nlines, reverse=True), 8)
    take([i for i in order if nlines(i) == 0], 5)
    take([i for i in order if re.search(r'follow|re-?insp|revisit|recheck',
                                        str(linked[i][0].get('inspection_type') or ''), re.I)], 5)
    take(sorted(order, key=lambda i: max([len(line_text(v)) for v in linked[i][0].get('violations') or []] or [0]),
                reverse=True), 4)
    rest = [i for i in order if i not in picks]
    rng.shuffle(rest)
    picks += rest[:max(0, site_sample - len(picks))]
    picks = picks[:site_sample]

    results = []
    flag_counts = Counter()
    history_cache = {}
    for i, (r, d, text, how) in enumerate(linked):
        flags = []
        lines = [line_text(v) for v in r.get('violations') or []]
        cited_n = sum(1 for v in r.get('violations') or [] if not dp.is_note_line(v))   # notes are not citations
        rid = r.get('_id') or dp.make_restaurant_id(r['name'], r['address'], r['city'])
        site_lines = []
        site_row = None
        if i in picks and site and not r.get('followup_status'):
            if rid not in history_cache:
                try:
                    history_cache[rid] = fetch_history(rid, site)
                except Exception as e:
                    history_cache[rid] = e
            history = history_cache[rid]
            if isinstance(history, Exception):
                flags.append(('info', 'site_unreachable', str(history)[:120]))
            else:
                site_flags, site_row = compare_site(r, history, dp, record_settled(r, settled),
                                                    rid=rid, siblings=by_rest.get(rid, ()))
                if not history and fetch_search:
                    # the place may be on the site under another id: the agency
                    # re-spelled its name or address and the id hashes both
                    for other in namesakes(r, rid, fetch_search(r.get('name'), site)):
                        site_flags.append(('fail', 'filed_under_another_id',
                                           f"the site has {other.get('i')} \"{other.get('a')}\" (latest {other.get('d')}); "
                                           f"this read makes {rid} \"{r.get('address')}\": the next refresh adds a second place"))
                if id(r) in merged_into:
                    site_flags = merged_report_flags(r, merged_into[id(r)], site_row, site_flags, dp,
                                                     record_settled(r, settled))
                if mode == 'branch':
                    site_flags = [('info', f'changes_site:{k}', m) if lvl == 'fail' else (lvl, k, m)
                                  for lvl, k, m in site_flags]
                flags += site_flags
                site_lines = [line_text(v) for h in history or [] for v in h.get('v') or []]
        for t in lines:
            if len(t) >= line_cap - 2:
                flags.append(('fail', 'line_cut_by_fetcher',
                              f'a line is {len(t)} characters, the fetcher cap: "...{t[-60:]}"'))
        if d is None:
            flags.append(('info', 'unlinked', 'no captured document names this record'))
        else:
            doc_tok = set(tokens(text)) | set(tokens(d.text[:200000]))
            for t in lines:
                if not OWN_WORDING_RE.search(t) and not grounded(t, doc_tok):
                    flags.append(('review', 'line_not_in_source', f'"{t[:140]}"'))
            accounted = list(lines) + site_lines
            for other in by_rest.get(rid, []):
                accounted += [line_text(v) for v in other.get('violations') or []]
            cov = Coverage(accounted)
            header = set(tokens(' '.join(str(r.get(k) or '') for k in
                                         ('name', 'address', 'city', 'state', 'zip', 'inspection_type', 'results',
                                          'source', 'purpose'))))
            unshown, known, notes = [], [], []
            whole_known = record_known(r, unit, allow) is not None
            body, note_text = split_notes(text, unit, allow)
            for from_notes, seg in [(False, s) for s in segments(body)] + [(True, s) for s in segments(note_text)]:
                if masked(seg) in boiler:
                    continue
                seg = strip_marks(seg, unit, allow)
                toks = tokens(seg)
                if len(toks) < 4 or set(toks) <= header | {'am', 'pm'}:
                    continue
                if cov.covers(seg):
                    continue
                if from_notes or is_note(seg, unit, allow):
                    if not allowed(seg, unit, allow) and seg not in notes:
                        notes.append(seg)
                    continue
                if not FINDING_RE.search(seg):
                    continue
                hit = allowed(seg, unit, allow)
                if hit is None and whole_known:
                    hit = ('', True)
                if hit and hit[1]:
                    if seg not in known:
                        known.append(seg)
                elif not hit and seg not in unshown:
                    unshown.append(seg)
            for seg in unshown[:25]:
                flags.append(('review', 'source_text_not_shown', f'"{seg[:200]}"'))
            for seg in known[:10]:
                flags.append(('info', 'known_unshown', f'"{seg[:200]}"'))
            if notes:
                flags.append(('review', 'notes_not_shown',
                              f'{len(notes)} sentence(s) of the inspector\'s notes, e.g. "{notes[0][:160]}"'))
            if out_base is not None:
                excess = len(OUT_MARK_RE.findall(text)) - out_base
                if excess > cited_n:
                    flags.append(('review', 'out_marks_exceed_lines',
                                  f'{excess} items marked OUT, {cited_n} lines shipped'))
            stated = [int(m.group(1)) for rx in STATED_COUNT_RES for m in rx.finditer(text)]
            if stated and max(stated) > cited_n and max(stated) <= 60:
                flags.append(('review', 'stated_count_exceeds_lines',
                              f'the document states {max(stated)} violations, {cited_n} lines shipped'))
        for lvl, kind, _ in flags:
            flag_counts[f'{lvl}:{kind}'] += 1
        results.append({'record': r, 'doc': d, 'text': text, 'how': how, 'flags': flags,
                        'site_row': site_row, 'rid': rid, 'site_checked': i in picks})
    linked_n = sum(1 for x in results if x['doc'] is not None)
    counts = {'records': len(records), 'linked': linked_n, 'site_checked': sum(1 for x in results if x['site_checked']),
              'documents': len(docs), 'boilerplate_sentences': len(boiler)}
    if len(records) < total:
        counts['records_read'] = total
        flag_counts['info:check_time_cut'] += 1
    if records and linked_n < 0.5 * len(records):
        flag_counts['review:mostly_unlinked'] += 1
    verdict = 'pass'
    if any(k.startswith('review:') for k in flag_counts):
        verdict = 'review'
    if any(k.startswith('fail:') for k in flag_counts):
        verdict = 'fail'
    if not records:
        verdict = 'empty' if not total else 'review'
    out = {'unit': unit['unit'], 'verdict': verdict, 'counts': counts, 'flags': flag_counts, 'results': results}
    if len(records) < total:
        out['note'] = (f'checked a sample of {len(records)} of {total} records: '
                       f'linking stopped after {link_seconds / 60:g} minutes')
    return out


# ─── packets: the side-by-side a reviewer reads ──────────────────────────────

def write_packets(check, out_dir, n=PACKETS_PER_UNIT):
    os.makedirs(out_dir, exist_ok=True)
    ranked = sorted(check['results'], key=lambda x: (
        -sum(1 for f in x['flags'] if f[0] == 'fail'), -sum(1 for f in x['flags'] if f[0] == 'review'),
        -len(x['record'].get('violations') or [])))
    written = []
    for x in ranked[:n]:
        r = x['record']
        slug = re.sub(r'[^a-z0-9]+', '-', f"{r.get('inspection_date', '')[:10]}-{r.get('name', '')}".lower())[:70]
        # two reports of one place and day (a stadium's stands) are two packets
        base, k = slug, 2
        while os.path.join(out_dir, f'{slug}.md') in written:
            slug, k = f'{base}-{k}', k + 1
        lines = [line_text(v) for v in r.get('violations') or []]
        site = [line_text(v) for v in (x['site_row'] or {}).get('v') or []]
        md = [f"# {r.get('name')} ({r.get('city')}, {r.get('state')}), {str(r.get('inspection_date'))[:10]}",
              '',
              f"- Source: {r.get('source')}; type: {r.get('inspection_type') or '-'}; result: {r.get('results') or '-'}",
              f"- Official page: {r.get('source_url') or '-'}",
              f"- Site: {SITE}/#r/{x['rid']}  (history API /api/restaurants/{x['rid']}/history)",
              f"- Score read now: risk {r.get('risk_score')} / official {r.get('original_score')}; "
              f"site: {(x['site_row'] or {}).get('rs', '-')} / {(x['site_row'] or {}).get('os', '-')}",
              f"- Linked by: {x['how']}" + (f" ({x['doc'].url})" if x['doc'] else ''),
              '', '## Flags', '']
        md += [f'- **{lvl}** {kind}: {msg}' for lvl, kind, msg in x['flags']] or ['- none']
        md += ['', f'## Lines the pipeline ships ({len(lines)})', '']
        md += [f'{i + 1}. {t}' for i, t in enumerate(lines)] or ['(none)']
        md += ['', f'## Lines the site shows ({len(site)})', '']
        md += [f'{i + 1}. {t}' for i, t in enumerate(site)] or ['(none, or not checked)']
        md += ['', '## The source document (this record\'s part)', '', '```', x['text'][:15000], '```', '']
        path = os.path.join(out_dir, f'{slug}.md')
        with open(path, 'w', encoding='utf-8') as f:
            f.write('\n'.join(md))
        if x['doc'] is not None:
            ext = {'pdf': '.pdf', 'json': '.json', 'html': '.html', 'csv': '.csv'}.get(x['doc'].kind, '.txt')
            with open(os.path.join(out_dir, f'{slug}.source{ext}'), 'wb') as f:
                f.write(x['doc'].body[:5_000_000])
        written.append(path)
    return written


# ─── running a unit ──────────────────────────────────────────────────────────

_PIPELINE_CACHE = {}
CONFIG_TABLES = ('HH_PORTALS', 'EC_SITES', 'IO_PORTALS', 'SFI_SITES', 'HSP_CLIENTS')
CONFIG_MARGIN_KEYS = ('lag_days', 'reread_days', 'lag_margin_days')


def _pipeline_source():
    """(lines, symbol graph) of dinescores_pipeline.py, parsed once."""
    if 'syms' not in _PIPELINE_CACHE:
        with open(PIPELINE, encoding='utf-8') as f:
            text = f.read()
        _PIPELINE_CACHE['lines'] = text.splitlines()
        _PIPELINE_CACHE['syms'] = symbol_graph(ast.parse(text))
    return _PIPELINE_CACHE['lines'], _PIPELINE_CACHE['syms']


def unit_margin(unit, dp):
    """Days back every weekly run re-reads for this unit (late posting): the
    refresh's default window, a late-posting group's margin, or the largest
    *_REREAD_DAYS-like constant its fetchers (two calls deep) or its block in
    main() name. Larger is the safe side: it only moves the audit's window
    further back."""
    days = WEEKLY_WINDOW_DAYS
    if unit.get('group') in getattr(dp, 'LATE_POSTING_GROUPS', ()):
        days = max(days, int(getattr(dp, 'LATE_POSTING_REREAD_DAYS', 0)))
    lines, syms = _pipeline_source()
    names = set()
    for a, b in unit.get('spans') or []:
        names.update(re.findall(r'\b[A-Z][A-Z0-9_]+_DAYS\b', '\n'.join(lines[a - 1:b])))
    seen, frontier = set(), list(unit.get('fetchers') or [])
    for _ in range(2):
        nxt = []
        for name in frontier:
            if name in seen or name not in syms:
                continue
            seen.add(name)
            for ref in syms[name]['refs']:
                if ref.isupper() or ref[:1].isupper():
                    names.add(ref)
                elif ref in syms:
                    nxt.append(ref)
        frontier = nxt
    for name in names:
        value = getattr(dp, name, None) if MARGIN_NAME_RE.match(name) else None
        if isinstance(value, int) and not isinstance(value, bool):
            days = max(days, value)
    # a portal entry's own margin ('lag_days' on a MyHealthDepartment tenant,
    # 'reread_days' on an EnvisionConnect site, 'lag_margin_days' on Hedgerow)
    configs = [_mhd_config(dp, unit['run'])] if unit.get('kind') == 'mhd' else [
        (getattr(dp, table, None) or {}).get(unit['run']) for table in CONFIG_TABLES]
    for cfg in configs:
        for key in CONFIG_MARGIN_KEYS:
            value = (cfg or {}).get(key) if isinstance(cfg, dict) else None
            if isinstance(value, int) and not isinstance(value, bool):
                days = max(days, value)
    return days


def settled_days(unit, freshness, dp, today=None):
    """{source label: first day the next refresh reads again, '*': default}.
    The next run starts at the earlier of its default window (today minus
    the unit's margin) and the day before the label's latest shipped
    inspection, so anything before that is never read again."""
    today = today or date.today()
    floor = (today - timedelta(days=unit_margin(unit, dp))).isoformat()
    overlap = int(getattr(dp, 'FRESHNESS_OVERLAP_DAYS', 1))
    out = {'*': floor}

    def before(latest):
        try:
            d = (datetime.strptime(latest[:10], '%Y-%m-%d') - timedelta(days=overlap)).strftime('%Y-%m-%d')
        except ValueError:
            return floor
        return min(d, floor)
    sources = freshness.get('sources') or {}
    for label in unit['labels']:
        latest = (sources.get(label) or {}).get('latest', '')
        if latest:
            out[label] = before(latest)
    group_latest = ((freshness.get('groups') or {}).get(unit.get('group') or '') or {}).get('latest', '')
    if group_latest:
        out['*'] = before(group_latest)
    return out


def window_end(settled):
    """The last day to re-read: the day before most of the unit's sources
    stop re-reading (the latest settled day over its labels), so a record the
    site lacks is missing for good, not waiting for the next run."""
    days = [d for d in (settled or {}).values() if d]
    last = max(days) if days else date.today().isoformat()
    return (datetime.strptime(last, '%Y-%m-%d') - timedelta(days=1)).strftime('%Y-%m-%d')


def run_unit(unit, out_dir, days=WINDOW_DAYS, minutes=20, freshness=None, end=None, python=sys.executable):
    """Re-read the unit's window with the pipeline, capturing every response."""
    freshness = freshness if freshness is not None else load_json(FRESHNESS, {})
    if not end:
        end = (date.today() - timedelta(days=WEEKLY_WINDOW_DAYS + 1)).isoformat()
    start = (datetime.strptime(end, '%Y-%m-%d') - timedelta(days=days - 1)).strftime('%Y-%m-%d')
    os.makedirs(out_dir, exist_ok=True)
    capture = os.path.join(out_dir, 'capture')
    records = os.path.join(out_dir, 'records.json.gz')
    scratch_fresh = os.path.join(out_dir, 'freshness.json')
    with open(scratch_fresh, 'w') as f:
        json.dump(freshness, f)
    # a day early: several feeds read since_date as exclusive (NYC's '>')
    since = (datetime.strptime(start, '%Y-%m-%d') - timedelta(days=1)).strftime('%Y-%m-%d')
    cmd = [python, os.path.join(HERE, 'source_qa_capture.py'), capture, '--',
           '--mode', 'weekly', '--cities', unit['run'], '--since-date', since, '--until-date', end,
           '--output', os.path.join(out_dir, 'pipeline_out.json'), '--output-records', records,
           '--freshness-file', scratch_fresh, '--deadline-minutes', str(minutes)]
    env = dict(os.environ, BACKFILL_UNTIL_DATE=end, JEV_MODE='off')
    t0 = time.time()
    log_path = os.path.join(out_dir, 'pipeline.log')
    with open(log_path, 'w') as logf:
        try:
            proc = subprocess.run(cmd, cwd=ROOT, env=env, stdout=logf, stderr=subprocess.STDOUT,
                                  timeout=(minutes + 15) * 60)
            code = proc.returncode
        except subprocess.TimeoutExpired:
            code = 'timeout'
    recs = []
    if os.path.exists(records):
        with gzip.open(records, 'rt', encoding='utf-8') as f:
            recs = json.load(f)
    return {'start': start, 'end': end, 'exit': code, 'seconds': round(time.time() - t0),
            'records_path': records, 'capture': capture, 'records': recs, 'log': log_path}


FETCH_FAILED = ('error', 'skipped', 'blocked')


def fetch_outcome(unit, before, out_dir):
    """The outcome ({status, detail, ...}) the re-read recorded for the
    unit's fetch group in its scratch freshness file, or None when it
    recorded none of its own. A fetcher that fails returns no records and
    says why only there: until 2026-12-28 an unreachable site (Marion
    County's 502), a reader cut by the deadline (Fresno) or one that
    raised on a quiet week (Vermont) read as an empty window."""
    group = unit.get('group')
    if not group:
        return None
    after = load_json(os.path.join(out_dir, 'freshness.json'), {})
    got = ((after.get('groups') or {}).get(group) or {}).get('last_run')
    had = (((before or {}).get('groups') or {}).get(group) or {}).get('last_run')
    if not isinstance(got, dict) or got == had:
        return None
    return got


def audit_unit(unit, out_root, dp, freshness, allow, days=None, minutes=None, site=SITE, mode='live',
               keep_capture=False):
    out_dir = os.path.join(out_root, re.sub(r'[^A-Za-z0-9_.-]+', '_', unit['unit']))
    days = days or unit.get('days') or window_days(unit.get('size', 0))
    minutes = minutes or max(20, unit.get('heavy', 0) + 10)
    print(f"== {unit['unit']} ({unit['state']}): re-reading {days} days", flush=True)
    settled = settled_days(unit, freshness, dp)
    run = run_unit(unit, out_dir, days=days, minutes=minutes, freshness=freshness, end=window_end(settled))
    docs = load_capture(run['capture'], dp)
    check = check_unit(unit, run['records'], docs, dp, allow=allow, site=site, mode=mode, settled=settled)
    outcome = fetch_outcome(unit, freshness, out_dir) or {}
    failed = outcome.get('status') in FETCH_FAILED
    said = f"fetch {outcome.get('status')}: {outcome.get('detail') or '-'}" if failed else ''
    if not run['records'] and (run['exit'] not in (0, None) or failed):
        # nothing read because the reader failed is not an empty window
        check['verdict'] = 'error'
        why = [f"pipeline exit {run['exit']}" if run['exit'] not in (0, None) else '', said]
        check['note'] = '; '.join(w for w in why if w) + '; see pipeline.log'
    elif failed:
        check['note'] = '; '.join(w for w in (check.get('note'), f'partial read ({said})') if w)
    packets = write_packets(check, os.path.join(out_dir, 'packets'))
    if not keep_capture:
        shutil.rmtree(run['capture'], ignore_errors=True)
    summary = {'unit': unit['unit'], 'state': unit['state'], 'labels': unit['labels'],
               'window': f"{run['start']}..{run['end']}", 'seconds': run['seconds'],
               'verdict': check['verdict'], 'counts': check['counts'], 'flags': dict(check['flags']),
               'note': check.get('note', ''), 'packets': [os.path.relpath(p, out_root) for p in packets],
               'examples': _examples(check)}
    with open(os.path.join(out_dir, 'result.json'), 'w') as f:
        json.dump(summary, f, indent=1, default=str)
    print(f"   {unit['unit']} {check['verdict']}: {check['counts']} {dict(check['flags'])}", flush=True)
    return summary


def audit(units, out_root, dp=None, days=None, minutes=None, site=SITE, mode='live', budget_minutes=150,
          workers=WORKERS, keep_capture=False):
    """Re-read and check each unit. MyHealthDepartment tenants go one after
    another (they share the portal's ban windows); the other sources run
    `workers` at a time. A unit not started within budget_minutes is skipped."""
    import concurrent.futures
    import threading
    dp = dp or load_pipeline()
    freshness = load_json(FRESHNESS, {})
    allow = load_allowlist()
    started = time.time()
    results = {}
    lock = threading.Lock()

    def one(unit):
        if (time.time() - started) / 60 > budget_minutes:
            r = {'unit': unit['unit'], 'verdict': 'skipped', 'note': 'run budget spent',
                 'state': unit['state'], 'counts': {}, 'flags': {}}
        else:
            try:
                r = audit_unit(unit, out_root, dp, freshness, allow, days=days, minutes=minutes, site=site,
                               mode=mode, keep_capture=keep_capture)
            except Exception as e:  # one unit's crash must not lose the others
                r = {'unit': unit['unit'], 'verdict': 'error', 'note': f'audit crashed: {e!r}'[:300],
                     'state': unit['state'], 'counts': {}, 'flags': {}}
        with lock:
            results[unit['unit']] = r

    def mhd_chain(chain):
        for u in chain:
            one(u)
    mhd = [u for u in units if u.get('kind') == 'mhd']
    other = [u for u in units if u.get('kind') != 'mhd']
    # the slowest first, so a whole-list source never starts last
    other.sort(key=lambda u: -u.get('heavy', 0))
    with concurrent.futures.ThreadPoolExecutor(max_workers=max(1, workers) + 1) as pool:
        futs = [pool.submit(mhd_chain, mhd)] if mhd else []
        sem = threading.Semaphore(max(1, workers))

        def gated(u):
            with sem:
                one(u)
        futs += [pool.submit(gated, u) for u in other]
        for f in futs:
            f.result()
    return [results[u['unit']] for u in units if u['unit'] in results]


def _examples(check, n=6):
    out = []
    for x in check['results']:
        for lvl, kind, msg in x['flags']:
            if lvl in ('fail', 'review') and len(out) < n:
                r = x['record']
                out.append({'level': lvl, 'kind': kind, 'message': msg, 'name': r.get('name'),
                            'date': str(r.get('inspection_date'))[:10], 'rid': x['rid'],
                            'source_url': r.get('source_url')})
    return out


# ─── rotation ────────────────────────────────────────────────────────────────

def due_days(size):
    for floor, days in DUE_DAYS:
        if size >= floor:
            return days
    return DUE_DAYS[-1][1]


def window_days(size):
    """Days to read for about SITE_SAMPLE inspections: 3 for a big source,
    up to four weeks for a small town."""
    per_day = max(size * INSPECTIONS_PER_PLACE_DAY, 0.05)
    return max(WINDOW_DAYS, min(MAX_WINDOW_DAYS, math.ceil(SITE_SAMPLE / per_day)))


def mhd_pages(u):
    """MyHealthDepartment detail pages a unit's window costs (one an inspection)."""
    return math.ceil(max(u['size'], 1) * INSPECTIONS_PER_PLACE_DAY * window_days(u['size']))


def plan(units, log, today=None, max_units=MAX_UNITS, changed=None, force=()):
    """This run's units.

    1. Units named on the command line, then units whose code changed since
       their last audit (`changed`).
    2. Units whose last audit failed or needs review: re-checked until clean.
    3. The most overdue units (days since the last audit over the interval
       their size earns: big sources every 4 weeks, small every 16; never
       audited = most overdue), at most one per state until every state
       with an overdue unit has one, the bigger unit first.
    MyHealthDepartment tenants (shared ban windows: a unit count and an
    estimate of detail pages) and whole-list sources (minutes) are capped per
    run. Each chosen unit carries the days its window reads (window_days)."""
    today = today or date.today()
    entries = (log or {}).get('units', {})
    chosen, states = [], set()
    mhd = pages = heavy = 0

    def fits(u):
        if u['kind'] == 'mhd' and (mhd >= MAX_MHD_UNITS or (mhd and pages + mhd_pages(u) > MHD_PAGE_BUDGET)):
            return False
        return not u['heavy'] or not heavy or heavy + u['heavy'] <= HEAVY_MINUTES_BUDGET

    def add(u, why):
        nonlocal mhd, pages, heavy
        if u['unit'] in [c['unit'] for c in chosen] or len(chosen) >= max_units or not fits(u):
            return
        chosen.append(dict(u, why=why, days=window_days(u['size'])))
        states.add(u['state'])
        if u['kind'] == 'mhd':
            mhd += 1
            pages += mhd_pages(u)
        heavy += u['heavy']
    for name in force:
        if name in units:
            add(units[name], 'asked for')
    for name in sorted(changed or ()):
        if name in units:
            add(units[name], 'code changed since its last audit')
    for name, e in sorted(entries.items(), key=lambda kv: kv[1].get('audited', '')):
        if name in units and e.get('verdict') in ('fail', 'review', 'error'):
            add(units[name], f"last audit: {e.get('verdict')}")

    def overdue(u):
        e = entries.get(u['unit'])
        if not e or not e.get('audited'):
            return 10.0 + u['size'] / 1e6
        age = (today - date.fromisoformat(e['audited'][:10])).days
        return age / due_days(u['size'])
    ranked = sorted((u for u in units.values() if overdue(u) >= 1), key=lambda u: (-overdue(u), -u['size']))
    for u in ranked:
        if u['state'] not in states:
            add(u, 'due' if u['unit'] in entries else 'never audited')
    for u in ranked:
        add(u, 'due' if u['unit'] in entries else 'never audited')
    return chosen


def update_log(log, results, commit='', run_url='', today=None):
    log = dict(log or {})
    log.setdefault('units', {})
    stamp = (today or date.today()).isoformat()
    for r in results:
        if r.get('verdict') in ('skipped',):
            continue
        log['units'][r['unit']] = {'audited': stamp, 'verdict': r['verdict'], 'commit': commit,
                                   'window': r.get('window', ''), 'records': (r.get('counts') or {}).get('records', 0),
                                   'flags': {k: v for k, v in (r.get('flags') or {}).items() if not k.startswith('info:')},
                                   'run': run_url}
    log['updated'] = stamp
    return log


# ─── report ──────────────────────────────────────────────────────────────────

VERDICT_MARK = {'pass': 'PASS', 'review': 'REVIEW', 'fail': 'FAIL', 'error': 'ERROR', 'empty': 'EMPTY',
                'skipped': 'SKIPPED'}


def report(results, title='Source QA'):
    lines = [f'## {title}', '',
             'Each unit re-read a few days of its source and held every record up against the '
             "agency's document and the site's history. FAIL: the site and the source disagree. "
             'REVIEW: text a person must judge (see the packets in the run artifact). '
             'Playbook: docs/source-qa.md.', '',
             '| Unit | State | Window | Records | Linked | Site-checked | Verdict | Flags |',
             '|---|---|---|---|---|---|---|---|']
    for r in results:
        c = r.get('counts') or {}
        flags = ', '.join(f'{k} {v}' for k, v in sorted((r.get('flags') or {}).items()) if not k.startswith('info:'))
        lines.append(f"| {r['unit']} | {r.get('state', '')} | {r.get('window', '')} | {c.get('records', '-')} | "
                     f"{c.get('linked', '-')} | {c.get('site_checked', '-')} | {VERDICT_MARK.get(r['verdict'], r['verdict'])} | "
                     f"{flags or r.get('note', '') or '-'} |")
    ex = [(r['unit'], e) for r in results for e in r.get('examples') or []]
    if ex:
        lines += ['', '### Examples', '']
        for unit, e in ex[:40]:
            lines.append(f"- **{unit}** {e['level']} {e['kind']}: {e['name']} {e['date']}: {e['message'][:220]}")
    return '\n'.join(lines) + '\n'


# ─── CLI ─────────────────────────────────────────────────────────────────────

def _git(*args):
    try:
        return subprocess.run(['git', *args], cwd=ROOT, capture_output=True, text=True, check=True).stdout.strip()
    except (OSError, subprocess.CalledProcessError):
        return ''


def changed_since_last_audit(units, log, dp, tree):
    """Units whose code changed after the commit their last audit read."""
    out = set()
    by_commit = defaultdict(list)
    for name, e in (log or {}).get('units', {}).items():
        if e.get('commit') and name in units:
            by_commit[e['commit']].append(name)
    for commit, names in by_commit.items():
        try:
            lines = changed_lines(commit)
        except subprocess.CalledProcessError:
            continue
        if not lines:
            continue
        aff = affected(lines, dp, tree, units)
        hit = set(aff['direct'])
        for sym, us in aff['shared'].items():
            hit |= set(us)
        out |= hit & set(names)
    return out


def cmd_inventory(args):
    units = inventory()
    if args.json:
        print(json.dumps(units, indent=1, default=sorted))
        return
    for u in sorted(units.values(), key=lambda u: (u['state'], u['unit'])):
        print(f"{u['state'] or '??':3} {u['unit']:32} {u['kind']:5} size~{u['size']:<6} {', '.join(u['labels'])[:80]}")
    print(f'{len(units)} units')


def cmd_sizes(args):
    doc = refresh_sizes(args.out)
    print(f"{len(doc['labels'])} labels, {sum(sum(v.values()) for v in doc['labels'].values())} restaurants")


def cmd_plan(args):
    dp = load_pipeline()
    with open(PIPELINE, encoding='utf-8') as f:
        tree = ast.parse(f.read())
    units = inventory(dp, tree)
    log = load_json(args.log, {})
    changed = changed_since_last_audit(units, log, dp, tree) if not args.no_code_check else set()
    chosen = plan(units, log, max_units=args.max_units, changed=changed, force=args.units or ())
    if args.json:
        print(json.dumps([c['unit'] for c in chosen]))
    else:
        for c in chosen:
            print(f"{c['unit']:32} {c['state']:3} {c['why']}")


def uses_relay(dp, names):
    """True when any of these units reads a source the refresh reaches through
    the site's relay (the MyHealthDepartment portal, SNHD): such an audit
    shares the portal's ban windows with the refresh and must wait for it.
    Any other unit can run beside a refresh."""
    units = inventory(dp)
    runs = [units[n]['run'] if n in units else n for n in names]
    return bool(runs) and dp._wants_portal_sources(runs)


def cmd_relay(args):
    print('true' if uses_relay(load_pipeline(), args.units or []) else 'false')


def cmd_audit(args):
    dp = load_pipeline()
    units = inventory(dp)
    names = args.units
    if not names:
        log = load_json(args.log, {})
        with open(PIPELINE, encoding='utf-8') as f:
            tree = ast.parse(f.read())
        changed = changed_since_last_audit(units, log, dp, tree)
        names = [c['unit'] for c in plan(units, log, max_units=args.max_units, changed=changed)]
    chosen = []
    for n in names:
        if n in units:
            chosen.append(dict(units[n], days=window_days(units[n]['size'])))
        else:
            # a source not in the weekly lists yet (a PR adding it): audit by slug
            chosen.append({'unit': n, 'kind': 'mhd' if n in dp.MHD_METRO_JURISDICTIONS else 'other', 'run': n,
                           'labels': [], 'state': '', 'fetchers': [], 'group': '', 'size': 0, 'heavy': 0})
    os.makedirs(args.out, exist_ok=True)
    results = audit(chosen, args.out, dp, days=args.days, minutes=args.minutes_per_unit, workers=args.workers,
                    keep_capture=args.keep_capture,
                    site=None if args.no_site else args.site, mode=args.mode, budget_minutes=args.budget_minutes)
    with open(os.path.join(args.out, 'results.json'), 'w') as f:
        json.dump(results, f, indent=1, default=str)
    text = report(results, title=f'Source QA ({args.mode})')
    with open(os.path.join(args.out, 'report.md'), 'w') as f:
        f.write(text)
    if args.summary:
        with open(args.summary, 'a') as f:
            f.write(text)
    print(text)
    if args.update_log:
        log = update_log(load_json(args.update_log, {}), results, commit=_git('rev-parse', 'HEAD'),
                         run_url=os.environ.get('QA_RUN_URL', ''))
        os.makedirs(os.path.dirname(args.update_log), exist_ok=True)
        with open(args.update_log, 'w') as f:
            json.dump(log, f, indent=1, sort_keys=True)
            f.write('\n')
    bad = [r for r in results if r['verdict'] in ('fail', 'error')]
    if bad and args.fail_on_fail:
        sys.exit(f"{len(bad)} unit(s) failed: {', '.join(r['unit'] for r in bad)}")


def cmd_affected(args):
    dp = load_pipeline()
    with open(PIPELINE, encoding='utf-8') as f:
        tree = ast.parse(f.read())
    units = inventory(dp, tree)
    lines = changed_lines(args.base, args.head)
    aff = affected(lines, dp, tree, units)
    sample = suggest_units(aff, units)
    out = {'direct': aff['direct'], 'shared': {k: v[:12] + (['...'] if len(v) > 12 else []) for k, v in aff['shared'].items()},
           'shared_counts': {k: len(v) for k, v in aff['shared'].items()},
           'pipeline_wide': aff['pipeline_wide'], 'suggested': sample}
    if args.json:
        print(json.dumps(out, indent=1))
    else:
        if not (aff['direct'] or aff['shared'] or aff['pipeline_wide']):
            print('No source is affected by this change.')
        for u, why in aff['direct'].items():
            print(f'direct  {u}: {"; ".join(sorted(set(why)))[:200]}')
        for sym, us in aff['shared'].items():
            print(f'shared  {sym}: {len(us)} units')
        for w in aff['pipeline_wide']:
            print(f'wide    {w}')
        if sample:
            print('Audit before merging:  units=' + ' '.join(sample))


# ─── the pre-merge gate ──────────────────────────────────────────────────────

GATE_LINE_RE = re.compile(r'^[ \t>*_-]*Source QA\s*:\s*(.+)$', re.I | re.M)
RUN_URL_RE = re.compile(r'https://github\.com/([\w.-]+/[\w.-]+)/actions/runs/(\d+)')
SKIP_RE = re.compile(r'^skip\b\W*(.*)$', re.I)
GATE_WORKFLOW = '.github/workflows/source-qa.yml'


def github_api(path, token, base='https://api.github.com'):
    req = urllib.request.Request(f"{base}/{path.lstrip('/')}", headers={
        'Authorization': f'Bearer {token}', 'Accept': 'application/vnd.github+json', 'User-Agent': USER_AGENT})
    with urllib.request.urlopen(req, timeout=60) as resp:
        return json.loads(resp.read().decode('utf-8'))


def blob_at(sha, path='dinescores_pipeline.py'):
    """The file's blob id at a commit ('' when the commit is not here)."""
    out = _git('rev-parse', f'{sha}:{path}')
    if not out:
        _git('fetch', '--quiet', '--depth=1', 'origin', sha)
        out = _git('rev-parse', f'{sha}:{path}')
    return out


def gate(body, required, head_sha, head_ref, repo, token, api=github_api, blob=blob_at):
    """(ok, notes) for a pull request whose change reaches `required` units.

    The body must carry a line 'Source QA: <run URL> [<run URL> ...]' naming
    successful source-qa.yml runs on the PR's branch, made with the same
    dinescores_pipeline.py as the PR's head, whose units cover `required`
    (a run's title lists its units); or 'Source QA: skip (<why>)'."""
    notes = []
    if not required:
        return True, ['No source is affected by this change.']
    lines = GATE_LINE_RE.findall(body or '')
    for line in lines:
        m = SKIP_RE.match(line.strip())
        if m:
            why = m.group(1).strip(' ()')
            if len(why) >= 10:
                return True, [f'Source QA skipped: {why}']
            notes.append('"Source QA: skip" needs a reason of a few words, e.g. "Source QA: skip (comment-only change)".')
    runs = [(r, rid) for line in lines for r, rid in RUN_URL_RE.findall(line)]
    if not runs:
        return False, notes + ['No "Source QA:" line with a source-qa.yml run. Units to audit: ' + ' '.join(required)]
    covered = set()
    head_blob = blob(head_sha)
    for r, rid in runs:
        if r.lower() != repo.lower():
            notes.append(f'run {rid} is in {r}, not {repo}')
            continue
        try:
            run = api(f'repos/{repo}/actions/runs/{rid}', token)
        except (urllib.error.URLError, OSError, ValueError) as e:
            notes.append(f'run {rid}: could not read it ({e})')
            continue
        problems = []
        if not str(run.get('path', '')).startswith(GATE_WORKFLOW):
            problems.append(f"it is {run.get('path')}, not {GATE_WORKFLOW}")
        if run.get('conclusion') != 'success':
            problems.append(f"its conclusion is {run.get('conclusion') or run.get('status')}")
        if run.get('head_branch') != head_ref:
            problems.append(f"it ran on {run.get('head_branch')}, not {head_ref}")
        if head_blob and blob(run.get('head_sha', '')) != head_blob:
            problems.append('dinescores_pipeline.py changed after it ran (run it again on the new head)')
        if problems:
            notes.append(f'run {rid}: ' + '; '.join(problems))
            continue
        title = str(run.get('display_title') or run.get('name') or '')
        covered |= set(re.findall(r'[\w:.-]+', title))
        notes.append(f'run {rid}: ok ({title})')
    missing = [u for u in required if u not in covered]
    if missing:
        return False, notes + ['Not audited yet: ' + ' '.join(missing)]
    return True, notes


def cmd_gate(args):
    dp = load_pipeline()
    with open(PIPELINE, encoding='utf-8') as f:
        tree = ast.parse(f.read())
    units = inventory(dp, tree)
    aff = affected(changed_lines(args.base, args.head), dp, tree, units)
    required = suggest_units(aff, units)
    event = load_json(os.environ.get('GITHUB_EVENT_PATH', ''), {})
    pr = event.get('pull_request') or {}
    body = pr.get('body') or ''
    head_ref = (pr.get('head') or {}).get('ref') or os.environ.get('GITHUB_HEAD_REF', '')
    head_sha = (pr.get('head') or {}).get('sha') or args.head
    repo = os.environ.get('GITHUB_REPOSITORY', '')
    ok, notes = gate(body, required, head_sha, head_ref, repo, os.environ.get('GITHUB_TOKEN', ''))
    md = ['## Source QA gate', '']
    for u, why in aff['direct'].items():
        md.append(f'- `{u}`: ' + '; '.join(sorted(set(why)))[:300])
    for sym, us in aff['shared'].items():
        md.append(f'- shared `{sym}`: {len(us)} units (a sample is audited)')
    for w in aff['pipeline_wide']:
        md.append(f'- pipeline-wide: {w}')
    md += ['', *[f'> {n}' for n in notes], '']
    if not ok:
        md += ['Audit these on the branch, then add the run to the PR body as `Source QA: <run URL>`:', '',
               '```', f'gh api repos/{repo}/actions/workflows/source-qa.yml/dispatches -f ref={head_ref} '
               f'-f "inputs[units]={" ".join(required)}" -f "inputs[mode]=branch"', '```',
               '', 'Or, for a change that cannot alter what a source ships: `Source QA: skip (<why>)`.']
    text = '\n'.join(md) + '\n'
    print(text)
    if os.environ.get('GITHUB_STEP_SUMMARY'):
        with open(os.environ['GITHUB_STEP_SUMMARY'], 'a') as f:
            f.write(text)
    if not ok:
        sys.exit('Source QA gate: ' + notes[-1])


def main(argv=None):
    p = argparse.ArgumentParser(description=__doc__.split('\n\n')[0])
    sub = p.add_subparsers(dest='cmd', required=True)
    a = sub.add_parser('inventory')
    a.add_argument('--json', action='store_true')
    a.set_defaults(func=cmd_inventory)
    a = sub.add_parser('sizes', help='re-count restaurants per source label in D1')
    a.add_argument('--out', default=SIZES)
    a.set_defaults(func=cmd_sizes)
    a = sub.add_parser('plan')
    a.add_argument('--log', default=AUDIT_LOG)
    a.add_argument('--max-units', type=int, default=MAX_UNITS)
    a.add_argument('--units', nargs='*')
    a.add_argument('--no-code-check', action='store_true')
    a.add_argument('--json', action='store_true')
    a.set_defaults(func=cmd_plan)
    a = sub.add_parser('audit')
    a.add_argument('--units', nargs='*', help='units to audit (default: this week\'s plan)')
    a.add_argument('--out', default='qa-out')
    a.add_argument('--log', default=AUDIT_LOG)
    a.add_argument('--max-units', type=int, default=MAX_UNITS)
    a.add_argument('--days', type=int, help='days per unit (default: sized to the unit, window_days)')
    a.add_argument('--minutes-per-unit', type=float, help='pipeline deadline per unit (default 20, more for heavy ones)')
    a.add_argument('--workers', type=int, default=WORKERS)
    a.add_argument('--keep-capture', action='store_true', help='keep every captured response (debugging)')
    a.add_argument('--budget-minutes', type=float, default=150)
    a.add_argument('--site', default=SITE)
    a.add_argument('--no-site', action='store_true')
    a.add_argument('--mode', choices=('live', 'branch'), default='live',
                   help='branch: the code under test is not deployed; site differences are reported, not failed')
    a.add_argument('--summary', help='append the Markdown report here (GITHUB_STEP_SUMMARY)')
    a.add_argument('--update-log', help='write the audit log here (data/qa/audit_log.json)')
    a.add_argument('--fail-on-fail', action='store_true')
    a.set_defaults(func=cmd_audit)
    a = sub.add_parser('relay', help="print true when any unit reads through the portal relay")
    a.add_argument('--units', nargs='*')
    a.set_defaults(func=cmd_relay)
    a = sub.add_parser('affected')
    a.add_argument('--base', default='origin/main')
    a.add_argument('--head', default='HEAD')
    a.add_argument('--json', action='store_true')
    a.set_defaults(func=cmd_affected)
    a = sub.add_parser('gate', help='pre-merge check of a pull request (GitHub Actions)')
    a.add_argument('--base', default='origin/main')
    a.add_argument('--head', default='HEAD')
    a.set_defaults(func=cmd_gate)
    args = p.parse_args(argv)
    args.func(args)


if __name__ == '__main__':
    main()
