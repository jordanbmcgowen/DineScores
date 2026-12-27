#!/usr/bin/env python3
"""Sample MyHealthDepartment tenants before they are configured.

    python3 scripts/mhd_probe.py --slugs oh_hamilton,bfhd [--days 10]
        [--end-offset 4] [--details 4] [--lines 4] [--printables 0]
        [--cited-printables 0]
        [--out probe.json]

Read-only. For each portal slug it runs the production search (one-day
windows sorted on inspectionID, `_mhd_fetch_window`) over the last `--days`
days ending `--end-offset` days ago, counts the values of the fields a
config filters on (programName, inspectionType, purpose, permitType, score,
scoreDisplay, city, state) and reads `--details` food inspections' detail
pages through the production parser. That is what a new entry in
MHD_METRO_JURISDICTIONS is written from: which programs are food, whether
the score is a real 0-100, what the observation lines look like, how many
detail pages a week the jurisdiction costs. With `--printables N` it also
opens the printable PDF of up to N reports per slug that showed no
observations and counts the compliance grid's IN / OUT / N/A / N/O marks: a
real clean inspection prints the grid, a report the department never typed
in prints none (Montana's logged paper reports), and only the first may ship
as a clean visit. `--cited-printables N` opens the printable of up to N
reports per slug that DID show observations, and every sampled printable's
text is written with whatever is not the form itself masked
(mask_printables), so a form whose grid is not IN / OUT text can be read.

The portal refuses cloud and GitHub-runner addresses, so this runs in CI
through the site's relay (probe-sources.yml, input `mhd_slugs`), never while
a refresh is running: the two share the portal's detail-page ban window.
Only public fields are kept: no inspector names, no comments field.
"""
import argparse
import collections
import json
import os
import re
import sys
import time
from datetime import datetime, timedelta

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), '..'))
import dinescores_pipeline as dp  # noqa: E402

COUNTED = ('programName', 'program', 'inspectionType', 'permitType', 'status',
           'inspectionStatus', 'scoreDisplay', 'result', 'state')
KNOWN = set(COUNTED) | {'nick', 'inspectionID', 'inspectionDate', 'score', 'purpose', 'comments',
                        'permitID', 'establishmentName', 'addressLine1', 'addressLine2', 'city',
                        'zip', 'name'}
FOOD_RE = re.compile(r'food|restaurant|retail|rfe|fse', re.I)
SKIP_ROW_RE = re.compile(r'mobile|temporary|vending|school|pre-?op|pre-?licens|consult', re.I)


def score_bucket(value):
    if value is None or value == '':
        return 'none'
    try:
        v = float(value)
    except (TypeError, ValueError):
        return f'text:{str(value)[:20]}'
    if v == 0:
        return '0'
    if v == 100:
        return '100'
    if v > 100:
        return '>100'
    if v >= 90:
        return '90-99'
    if v >= 70:
        return '70-89'
    if v >= 30:
        return '30-69'
    return '1-29'


def top(counter, n=12):
    return [[k, v] for k, v in counter.most_common(n)]


def probe_slug(session, slug, days, end_offset, row_ids=False):
    out = {'slug': slug, 'days': {}, 'rows': 0, 'errors': []}
    if row_ids:
        # [inspectionID, date, purpose, programName, permitType] of every row:
        # no names, enough to tell a stored report's visit kind
        # (scripts/hawaii_followups.py) and its program (a county that files
        # its stormwater and pool reports beside its food ones: Sacramento)
        out['row_ids'] = []
    counts = {k: collections.Counter() for k in COUNTED}
    purposes, cities, scores, extra = (collections.Counter() for _ in range(4))
    food_scores = collections.Counter()
    extra_samples, food_rows = {}, []
    extra_values = collections.defaultdict(collections.Counter)
    raw_scores = collections.Counter()
    # Rows published with NO score (None or ''): what kind of visit they are.
    # On a scored tenant ('100', 'tx-demerit', 'points', 'neg-points') such a
    # row is a visit the department did not score (2026-12-25: the reader
    # shipped them at a placeholder 70, or at 100 when the page listed nothing).
    null_kinds = collections.Counter()
    null_rows = []
    today = datetime.utcnow().replace(hour=0, minute=0, second=0, microsecond=0)
    for back in range(end_offset + days - 1, end_offset - 1, -1):
        day = today - timedelta(days=back)
        key = day.strftime('%Y-%m-%d')
        if dp._MHD_PORTAL_BLOCKED:
            out['errors'].append(f'{key}: portal blocked')
            break
        try:
            rows = dp._mhd_fetch_window(session, slug, day, day, sort=dp.MHD_DEFAULT_SORT, label=slug)
        except Exception as e:  # a window that raises is itself a finding
            out['errors'].append(f'{key}: {type(e).__name__}: {str(e)[:160]}')
            continue
        if rows is None:
            out['errors'].append(f'{key}: no answer')
            continue
        seen, day_rows = set(), []
        for r in rows:
            if r.get('inspectionID') in seen:
                continue
            seen.add(r.get('inspectionID'))
            day_rows.append(r)
        out['days'][key] = len(day_rows)
        out['rows'] += len(day_rows)
        for r in day_rows:
            for k in COUNTED:
                counts[k][str(r.get(k) if r.get(k) is not None else '')[:60]] += 1
            purposes[dp._mhd_row_purpose(r)[:60]] += 1
            cities[str(r.get('city') or '')[:40].title()] += 1
            scores[score_bucket(r.get('score'))] += 1
            raw_scores[str(r.get('score'))[:12]] += 1
            for k, v in r.items():
                if k not in KNOWN and not k.lower().startswith('purpose') and v not in (None, ''):
                    extra[k] += 1
                    extra_samples.setdefault(k, str(v)[:80])
                    if len(extra_values[k]) <= 40:
                        extra_values[k][str(v)[:60]] += 1
            row_date = dp._mhd_row_date(r)
            if row_ids:
                out['row_ids'].append([str(r.get('inspectionID') or ''), row_date or key,
                                       dp._mhd_row_purpose(r)[:40], str(r.get('programName') or '')[:60],
                                       str(r.get('permitType') or '')[:60]])
            if row_date and row_date != key:
                out.setdefault('date_mismatch', 0)
                out['date_mismatch'] += 1
            label = ' '.join(str(r.get(k) or '') for k in ('programName', 'inspectionType', 'permitType'))
            if r.get('score') is None or str(r.get('score')).strip() == '':
                null_kinds[' | '.join(str(r.get(k) or '')[:50] for k in ('inspectionType', 'permitType'))
                           + ' | ' + dp._mhd_row_purpose(r)[:40]] += 1
                if FOOD_RE.search(label) and not SKIP_ROW_RE.search(label + ' ' + dp._mhd_row_purpose(r)):
                    null_rows.append(r)
            if FOOD_RE.search(label):
                food_scores[score_bucket(r.get('score'))] += 1
                if not SKIP_ROW_RE.search(label + ' ' + dp._mhd_row_purpose(r)):
                    food_rows.append(r)
    out['fields'] = {k: top(c, 40) for k, c in counts.items() if c and set(c) != {''}}
    # a field a config might filter on has a handful of values (histPurpose, ActionExecuted,
    # status); ids, names and times have one per row and are left to extra_fields' one sample
    out['extra_values'] = {k: top(c, 20) for k, c in extra_values.items() if 1 < len(c) <= 40}
    out['score_values'] = top(raw_scores, 30)
    out['purpose'] = top(purposes)
    out['cities'] = top(cities, 15)
    out['city_count'] = len(cities)
    out['score'] = top(scores)
    out['food_score'] = top(food_scores)
    out['food_rows'] = len(food_rows)
    out['null_score'] = top(null_kinds, 30)
    out['null_food_rows'] = len(null_rows)
    out['_null_rows'] = null_rows
    out['extra_fields'] = {k: [extra[k], extra_samples[k]] for k in extra}
    return out, food_rows


_PRINTABLE_ROWS = {}     # (slug, inspection id) -> the printable's text rows, masked before writing


def _read_printable(session, slug, inspection_id):
    t0 = time.time()
    pdf = dp._mhd_fetch_printable(session, slug, inspection_id)
    try:
        _PRINTABLE_ROWS[(slug, str(inspection_id))] = dp._oc_pdf_text_rows(pdf) if pdf else []
    except Exception:
        _PRINTABLE_ROWS[(slug, str(inspection_id))] = []
    return {'bytes': len(pdf or b''), 'seconds': round(time.time() - t0, 1),
            'grid_marks': dp._mhd_printable_grid_marks(pdf) if pdf else None,
            'images': len(re.findall(rb'/Subtype\s*/Image\b', pdf or b'')),
            'key': str(inspection_id)}


def mask_printables(results, min_slugs=3, max_rows=260):
    """Attach each sampled printable's text to its entry as rows of [x, text]
    with everything that is not the form itself masked: a run is kept when
    the printables of at least `min_slugs` different tenants print it (form
    labels and marks; a restaurant's, owner's or inspector's name is not on
    three counties' reports) or when it has no letters and under seven
    digits; anything else becomes '~<length>'."""
    seen = collections.defaultdict(set)
    for (slug, _), pages in _PRINTABLE_ROWS.items():
        for rows in pages:
            for row in rows:
                for run in row:
                    seen[str(run[3]).strip()].add(slug)
    vocab = {t for t, slugs in seen.items() if len(slugs) >= min_slugs}

    def shown(text):
        text = str(text).strip()
        if text in vocab:
            return text[:60]
        if not re.search(r'[A-Za-z]', text) and len(re.findall(r'\d', text)) < 7:
            return text[:20]
        return f'~{len(text)}'
    for res in results:
        for det in res.get('details') or []:
            pr = det.get('printable')
            if not pr:
                continue
            pages = _PRINTABLE_ROWS.get((res['slug'], pr.pop('key', '')), [])
            pr['pages'] = len(pages)
            rows = [[[round(run[1]), shown(run[3])] for run in row] for page in pages for row in page]
            pr['rows'] = rows[:max_rows]
            pr['row_count'] = len(rows)


VERDICT_FIELD_RE = re.compile(r'outcome|follow.?up|result|placard|grade|rating', re.I)


def probe_details(session, slug, food_rows, want, keep_lines=4, printables=0, cited_printables=0):
    """`want` detail pages spread over the sample (first, last, evenly between)."""
    picked, out = [], []
    if food_rows and want:
        step = max(1, len(food_rows) // want)
        picked = food_rows[::step][:want]
    for r in picked:
        if dp._MHD_DETAIL_BANNED or dp._MHD_PORTAL_BLOCKED:
            out.append({'banned': True})
            break
        lines = dp._mhd_fetch_inspection_detail(session, slug, r.get('inspectionID'))
        out.append({
            'inspectionID': str(r.get('inspectionID') or ''),
            'date': dp._mhd_row_date(r), 'purpose': dp._mhd_row_purpose(r)[:40],
            'permitType': str(r.get('permitType') or '')[:40],
            'inspectionType': str(r.get('inspectionType') or '')[:40],
            'score': r.get('score'), 'scoreDisplay': str(r.get('scoreDisplay') or '')[:40],
            # the agency's own verdict, where the row carries one (Taney County MO:
            # InspectionOutcome Pass / Fail ..., followUpRequired)
            'verdict': {k: str(v)[:40] for k, v in sorted(r.items())
                        if VERDICT_FIELD_RE.search(k) and v not in (None, '')},
            'lines': None if lines is None else len(lines),
            'sample': [] if not lines else [ln[:400] for ln in lines[:keep_lines]],
        })
        if dp._MHD_PORTAL_BLOCKED or lines is None:
            continue
        if lines == [] and printables > 0:
            # an empty report: does its printable show the compliance grid?
            printables -= 1
            out[-1]['printable'] = _read_printable(session, slug, r.get('inspectionID'))
        elif lines and cited_printables > 0:
            # ... and what does the printable of a report with findings look like?
            cited_printables -= 1
            out[-1]['printable'] = _read_printable(session, slug, r.get('inspectionID'))
    return out


DIRECTORY = '@directory'
DIRECTORY_HTML_BYTES = 900_000


def probe_directory(session):
    """The portal's root page lists every tenant (341 on 2026-11-22: that
    list, not a web search, is where most of the portal's jurisdictions were
    found). Returns the page's status, every path it links to and the page
    itself, cut at DIRECTORY_HTML_BYTES, so new tenants can be told from the
    ones already read or already sampled. `--slugs @directory`."""
    out = {'status': None, 'links': [], 'html': ''}
    try:
        r = session.get(dp.MHD_BASE_URL, timeout=90, headers={'Accept': 'text/html,*/*'})
    except Exception as e:
        out['error'] = f'{type(e).__name__}: {str(e)[:200]}'
        return out
    out['status'] = r.status_code
    r.encoding = 'utf-8'
    html = r.text or ''
    out['bytes'] = len(html)
    links = collections.OrderedDict()
    for m in re.finditer(r'href=["\'](?:https?://inspections\.myhealthdepartment\.com)?/([^"\'?#/][^"\'?#]*)["\']',
                         html, re.I):
        links.setdefault(m.group(1).strip('/'), None)
    out['links'] = list(links)
    out['html'] = html[:DIRECTORY_HTML_BYTES]
    return out


def probe_terms(session, slug, terms, purposes, days, end_offset):
    """Bucket-mode coverage: for each day and each search term x purpose, the
    rows the production bucket search answers (one row per permit), whether
    the query reached the cap, and the cities and ZIP prefixes of the rows.
    This is how a statewide portal that caps a plain date search (Tennessee)
    is split into buckets that each stay under the cap."""
    out = {'slug': slug, 'terms': {}, 'union_by_day': {}}
    end = datetime.now() - timedelta(days=end_offset)
    for i in range(days):
        day = end - timedelta(days=i)
        date_range = f"{day:%Y-%m-%d} to {day:%Y-%m-%d}"
        union = {}
        for term in terms:
            for purpose in purposes:
                rows = dp._mhd_search_all_pages(session, dp._mhd_path(slug, {}), date_range,
                                                search_str=term, purpose=purpose, label=slug)
                key = f'{term}|{purpose}'
                t = out['terms'].setdefault(key, {'rows': [], 'capped': 0, 'cities': collections.Counter(),
                                                  'zips': collections.Counter(), 'programs': collections.Counter()})
                if rows is None:
                    t['rows'].append(None)
                    continue
                t['rows'].append(len(rows))
                t['capped'] += len(rows) >= dp.MHD_QUERY_CAP
                for r in rows:
                    t['cities'][str(r.get('city') or '')] += 1
                    t['zips'][str(r.get('zip') or '')[:3]] += 1
                    t['programs'][str(r.get('programName') or '')] += 1
                    union[str(r.get('inspectionID'))] = r
                time.sleep(dp.MHD_DELAY)
                if dp._MHD_PORTAL_BLOCKED:
                    return out
        out['union_by_day'][f'{day:%Y-%m-%d}'] = len(union)
        print(f"{slug} {day:%Y-%m-%d}: {len(union)} distinct rows over {len(terms)} terms", flush=True)
    for key, t in out['terms'].items():
        t['cities'] = t['cities'].most_common(40)
        t['zips'] = t['zips'].most_common(20)
        t['programs'] = t['programs'].most_common(8)
        print(f"  '{key}': rows {t['rows']} capped {t['capped']} zips {t['zips'][:6]} "
              f"cities {t['cities'][:6]}", flush=True)
    return out


FIND_FIELDS = ('permitID', 'establishmentName', 'addressLine1', 'city', 'zip', 'inspectionDate', 'purpose',
               'programName', 'permitType', 'inspectionType', 'score', 'inspectionID')


def probe_find(session, slug, terms, since, purpose='', sort=None):
    """Which permits a name, street or ZIP search finds, a calendar year at a
    time from `since`. A window longer than a day answers one row per permit
    (its latest inspection in the window), so each year's rows are the
    permits inspected that year with their newest visit; a year at the cap
    is marked. Business names and addresses only."""
    out = {'slug': slug, 'find': {}}
    start = datetime.strptime(since, '%Y-%m-%d')
    today = datetime.now()
    for term in terms:
        years = {}
        y = start
        while y <= today:
            end = min(datetime(y.year, 12, 31), today)
            rng = f"{y:%Y-%m-%d} to {end:%Y-%m-%d}"
            rows = dp._mhd_search_all_pages(session, dp._mhd_path(slug, {}), rng,
                                            search_str='' if term == '*' else term,
                                            purpose=purpose, sort=sort, label=slug)
            if rows is None:
                years[str(y.year)] = None
            else:
                keep = [{k: r.get(k) for k in FIND_FIELDS} for r in rows]
                years[str(y.year)] = {'rows': keep, 'capped': len(rows) >= dp.MHD_QUERY_CAP}
                out.setdefault('_raw', {}).setdefault(term, []).extend(rows)
                print(f"{slug} '{term}' {y.year}: {len(rows)} rows"
                      + (' (CAPPED)' if len(rows) >= dp.MHD_QUERY_CAP else ''), flush=True)
                for r in keep[:60]:
                    print(f"    {r.get('inspectionDate')} | {r.get('establishmentName')} | "
                          f"{r.get('addressLine1')} | {r.get('city')} | {r.get('programName')} | "
                          f"{r.get('permitType')} | {r.get('purpose')}", flush=True)
            time.sleep(dp.MHD_DELAY)
            if dp._MHD_PORTAL_BLOCKED:
                out['find'][term] = years
                return out
            y = datetime(y.year + 1, 1, 1)
        out['find'][term] = years
    return out


def probe_find_details(session, res, want, keep_lines):
    """Detail pages of found rows: every row a named search found first, then
    rows spread over a '*' search, `want` in all; with the page's placard."""
    raw = res.pop('_raw', {})
    named = [r for t, rows in raw.items() if t != '*' for r in rows]
    spread = raw.get('*') or []
    rest = max(0, want - len(named))
    if spread and rest:
        step = max(1, len(spread) // rest)
        spread = spread[::step][:rest]
    else:
        spread = []
    picked = (named + spread)[:want]
    res['details'] = probe_details(session, res['slug'], picked, len(picked), keep_lines)
    for d, r in zip(res['details'], picked):
        d['name'] = str(r.get('establishmentName') or '')[:80]
        d['placard'] = dp._MHD_PAGE_PLACARDS.get(str(r.get('inspectionID')))
        print(f"  detail {d.get('date')} {d['name']} | {d.get('purpose')} | placard {d['placard']} | "
              f"lines {d.get('lines')}", flush=True)
        for line in d.get('sample') or []:
            print(f"      {line[:300]}", flush=True)
    return res


def probe_oc_sweep(session, zips, printables):
    """Orange County's permit sweep on a few ZIPs, shipping nothing: the
    permits each ZIP lists (fetch_orange_county_sweep's own enumeration), the
    month of each permit's latest inspection, and a sample of the printables
    of permits the daily poll never saw, read with the poll's reader. Counts
    only: no business is named."""
    out = {}
    for z in zips:
        stats = collections.defaultdict(int)
        started = time.time()
        try:
            rows, complete = dp._ocs_term_rows(session, z, stats)
        except dp._OcsUnread as e:
            print(f"oc-sweep {z}: unread ({e})", flush=True)
            out[z] = {'unread': str(e)}
            continue
        recs = [r for r in (dp._oc_build_record(row) for row in rows.values()) if r]
        months = collections.Counter(r['inspection_date'][:7] for r in recs)
        old = sorted((r for r in recs if r['inspection_date'] < dp.OCS_POLL_FIRST_DAY),
                     key=lambda r: r['inspection_date'])
        half = printables // 2
        sample = (old[:half] + old[len(old) - (printables - half):]) if printables and len(old) > printables else old[:printables]
        for r in sample:
            r['_pdf'] = 'pending'
        ok = failed = skipped = 0
        if sample:
            ok, failed, skipped = dp._oc_fetch_pdfs_bulk(sample)
        read = [{'date': r['inspection_date'], 'result': r.get('results'), 'lines': len(r.get('violations') or []),
                 'tiers': dict(collections.Counter(v[1] for v in (r.get('violations') or []))),
                 'read': r.get('_pdf') == 'ok'} for r in sample]
        out[z] = {'permits': len(rows), 'complete': complete, 'searches': stats['searches'],
                  'seconds': round(time.time() - started), 'months': sorted(months.items()),
                  'before_poll': len(old), 'no_plus4': sum(1 for r in rows.values() if '-' not in str(r.get('zip') or '')),
                  'printables': {'ok': ok, 'failed': failed, 'skipped': skipped}, 'sample': read}
        print(f"oc-sweep {z}: {len(rows)} permits (complete={complete}, {stats['searches']} searches, "
              f"{out[z]['seconds']}s), {len(old)} last inspected before {dp.OCS_POLL_FIRST_DAY}; "
              f"printables {ok} read, {failed} failed, {skipped} skipped; "
              f"lines {[x['lines'] for x in read]}", flush=True)
    return out


def probe_permit_list(session, slug, terms, check_terms=()):
    """A permit-listing tenant's whole list (dp._mhd_permit_rows, the
    'permit_list' config mode), shipping nothing: how many permits the terms
    list, which terms may be short, and the rows counted by program, permit
    type, purpose, town and the month of each permit's latest inspection.
    Counts only: no business is named."""
    started = time.time()
    listed = dp._mhd_permit_rows(session, slug, terms, label=slug)
    if listed is None:
        print(f"permit-list {slug}: unread", flush=True)
        return {'unread': True}
    rows, short = listed
    months = collections.Counter(dp._mhd_row_date(r)[:7] for r in rows)
    food = [r for r in rows if 'food' in str(r.get('programName') or '').lower()]
    out = {'permits': len(rows), 'short': short, 'seconds': round(time.time() - started),
           'programs': top(collections.Counter(str(r.get('programName') or '') for r in rows)),
           'food_permits': len(food),
           'food_months': sorted(collections.Counter(dp._mhd_row_date(r)[:7] for r in food).items()),
           'months': sorted(months.items()),
           'permit_types': top(collections.Counter(str(r.get('permitType') or '') for r in food), 25),
           'purposes': top(collections.Counter(str(r.get('purpose') or '') for r in food), 20),
           'inspection_types': top(collections.Counter(str(r.get('inspectionType') or '') for r in food)),
           'cities': top(collections.Counter(str(r.get('city') or '') for r in food), 30),
           'no_zip': sum(1 for r in food if not re.search(r'\d{5}', str(r.get('zip') or ''))),
           'plus4': sum(1 for r in food if '-' in str(r.get('zip') or '')),
           'scores': top(collections.Counter(score_bucket(r.get('score')) for r in food))}
    print(f"permit-list {slug}: {len(rows)} permits ({len(food)} food) in {out['seconds']}s; "
          f"short terms {short or 'none'}", flush=True)
    for key in ('programs', 'food_months', 'permit_types', 'purposes', 'inspection_types', 'cities', 'scores'):
        print(f"    {key}: {out[key]}", flush=True)
    print(f"    food rows with no ZIP {out['no_zip']}, with a ZIP+4 {out['plus4']}", flush=True)
    # Cross-check: the two ends of a few broad name searches. Every row they
    # show whose ZIP one of the listing's ZIP terms covers must be in the
    # listing, or the tenant's search does not match the ZIP of every permit.
    listed_ids = {str(r.get('inspectionID') or '') for r in rows}
    zip_terms = [t for t in terms if t.isdigit()]
    for term in check_terms:
        seen = {}
        try:
            for sort in (dp.MHD_PERMIT_SORT_ASC, dp.MHD_PERMIT_SORT_DESC):
                seen.update(dp._mhd_permit_query(session, slug, term, sort)[0])
        except dp._MhdPermitUnread as e:
            print(f"    check {term!r}: unread ({e})", flush=True)
            continue
        scope = {k: r for k, r in seen.items()
                 if not zip_terms or any(str(r.get('zip') or '').strip().startswith(t) for t in zip_terms)}
        missing = [r for k, r in scope.items() if k not in listed_ids]
        out.setdefault('checks', {})[term] = {
            'rows': len(seen), 'in_scope': len(scope), 'missing': len(missing),
            'missing_zips': top(collections.Counter(str(r.get('zip') or '')[:5] for r in missing)),
            'missing_months': sorted(collections.Counter(dp._mhd_row_date(r)[:7] for r in missing).items())[-6:]}
        print(f"    check {term!r}: {len(seen)} rows at its two ends, {len(scope)} in the listing's ZIPs, "
              f"{len(missing)} of them NOT in the listing {out['checks'][term]['missing_zips'][:8]}", flush=True)
    return out


# Words on a report that name a person (the inspector, whoever received the
# report, a signature): such a row is never printed by --keys.
PERSON_ROW_RE = re.compile(r'received|inspector|specialist|signature|signed|person in charge|\bREHS\b|\bPIC\b|'
                           r'owner|operator|manager|e-?mail|phone|consent|name/title|food cert|assisted|'
                           r'spoke|present|@', re.I)
# ... and the row under such a label holds the name itself (Sacramento's
# 'Est Name  Consent Name' header, its 'Name/Title' signature block).
PERSON_LABEL_RE = re.compile(r'consent|name/title|received by|signature|food cert|certified', re.I)


def probe_keys(session, slug, keys, keep_rows=14):
    """Named reports by inspection id (the pKey of a county's printable link,
    e.g. the open layer's Inspection_Report): how many lines the detail page
    lists and the head of the printable's first page (its form title and
    program), to tell what kind of report each is. Only the head is kept: a
    report's body names people (whoever received it, the certified food
    handler, the inspector), and this repository's logs are public. Rows that
    name a person are left out of the head too."""
    out = []
    for key in keys:
        entry = {'key': key}
        lines = dp._mhd_fetch_inspection_detail(session, slug, key)
        entry['lines'] = None if lines is None else len(lines)
        pdf = dp._mhd_fetch_printable(session, slug, key)
        if pdf is None:
            # the layer links the printable with the id once, the detail page twice
            try:
                r = session.get(f'{dp.MHD_BASE_URL}{slug}/print/',
                                params={'task': 'getPrintable', 'path': slug, 'pKey': key}, timeout=60)
                pdf = r.content if r.status_code == 200 and r.content.lstrip()[:5].startswith(b'%PDF') else None
                entry['single_key_status'] = r.status_code
            except Exception as e:  # noqa: BLE001 - diagnostic only
                entry['single_key_error'] = str(e)[:200]
        entry['printable_bytes'] = len(pdf or b'')
        rows, after_label = [], False
        for page in (dp._oc_pdf_text_rows(pdf) if pdf else []):
            for row in page:
                text = ' '.join(str(run[3]).strip() for run in row if str(run[3]).strip())
                if not text:
                    continue
                skip = after_label or PERSON_ROW_RE.search(text)
                after_label = bool(PERSON_LABEL_RE.search(text))
                if not skip:
                    rows.append(text[:200])
        entry['rows'] = rows[:keep_rows]
        entry['row_count'] = len(rows)
        print(f"{slug} {key}: detail lines {None if lines is None else len(lines)}, "
              f"printable {entry['printable_bytes']} bytes, {len(rows)} rows", flush=True)
        for t in entry['rows']:
            print(f"    {t}", flush=True)
        out.append(entry)
        time.sleep(dp.MHD_DELAY)
    return out


def main(argv=None):
    ap = argparse.ArgumentParser(description=__doc__.split('\n\n')[0])
    ap.add_argument('--slugs', required=True, help='comma or space separated portal slugs')
    ap.add_argument('--days', type=int, default=10)
    ap.add_argument('--end-offset', type=int, default=4)
    ap.add_argument('--details', type=int, default=4)
    ap.add_argument('--lines', type=int, default=4, help='observation lines kept per detail page')
    ap.add_argument('--printables', type=int, default=0,
                    help='printable PDFs to open per slug, of reports with no observations')
    ap.add_argument('--cited-printables', type=int, default=0,
                    help='printable PDFs to open per slug, of reports with observations (the '
                         'text of every sampled printable is then written with names masked)')
    ap.add_argument('--terms', default='',
                    help='bucket-mode search terms to measure instead of sampling (space separated)')
    ap.add_argument('--purposes', default='Routine,Follow-Up')
    ap.add_argument('--find', default='',
                    help="'|' separated name, street or ZIP searches: which permits each finds, "
                         "a year at a time from --find-from")
    ap.add_argument('--find-from', default='2024-01-01')
    ap.add_argument('--find-purpose', default='', help='the purpose filter of the --find searches')
    ap.add_argument('--find-sort', default='',
                    help="sort of the --find searches, 'field:asc|desc' (empty = the portal's own order)")
    ap.add_argument('--row-ids', action='store_true',
                    help="also write every row's [inspectionID, date, purpose] (no names)")
    ap.add_argument('--oc-sweep', default='',
                    help="Orange County ZIPs to run the permit sweep's enumeration on (space separated)")
    ap.add_argument('--oc-sweep-printables', type=int, default=6,
                    help='printables to read per --oc-sweep ZIP, of permits the poll never saw')
    ap.add_argument('--permit-list', default='',
                    help="search terms (ZIPs or ZIP prefixes, space separated) to list every permit "
                         "of each slug with, as the 'permit_list' config mode does; counts only")
    ap.add_argument('--permit-check', default='',
                    help='with --permit-list: broad name searches (space separated, e.g. "a e") whose '
                         'rows are looked for in the listing')
    ap.add_argument('--null-details', action='store_true',
                    help='read the --details pages from food rows published with no score')
    ap.add_argument('--keys', default='',
                    help='inspection ids (space separated) whose detail page and printable to read '
                         'on the first slug, to tell what kind of report each is')
    ap.add_argument('--out', default='mhd_probe.json')
    args = ap.parse_args(argv)
    slugs = [s for s in re.split(r'[,\s]+', args.slugs) if s]
    session = dp._mhd_session()
    if args.keys.strip():
        res = {'slug': slugs[0], 'keys': probe_keys(session, slugs[0], args.keys.split())}
        with open(args.out, 'w', encoding='utf-8') as f:
            json.dump(res, f, indent=1)
        return 0
    if args.permit_list.strip():
        terms = []
        for t in args.permit_list.split():
            terms.extend(dp.MHD_PERMIT_NAME_TERMS if t == '@names' else [t])
        res = {slug: probe_permit_list(session, slug, terms, args.permit_check.split()) for slug in slugs}
        with open(args.out, 'w', encoding='utf-8') as f:
            json.dump(res, f, indent=1)
        return 0
    if args.oc_sweep.strip():
        res = probe_oc_sweep(session, args.oc_sweep.split(), args.oc_sweep_printables)
        with open(args.out, 'w', encoding='utf-8') as f:
            json.dump({'oc_sweep': res}, f, separators=(",", ":"))
        return 0
    if args.find.strip():
        terms = [t.strip() for t in args.find.split('|') if t.strip()]
        sort = None
        if args.find_sort.strip():
            field, _, direction = args.find_sort.strip().partition(':')
            sort = {'field': field, 'direction': direction or 'asc'}
        res = [probe_find(session, slug, terms, args.find_from, args.find_purpose, sort) for slug in slugs]
        for r in res:
            if args.details:
                probe_find_details(session, r, args.details, args.lines)
            r.pop('_raw', None)
        with open(args.out, 'w', encoding='utf-8') as f:
            json.dump(res, f, separators=(",", ":"))
        return 0
    if args.terms.strip():
        terms = [t for t in args.terms.split() if t]
        purposes = [p for p in args.purposes.split(',')] or ['']
        res = [probe_terms(session, slug, terms, purposes, args.days, args.end_offset) for slug in slugs]
        with open(args.out, 'w', encoding='utf-8') as f:
            json.dump(res, f, separators=(",", ":"))
        return 0
    if slugs == [DIRECTORY]:
        listing = probe_directory(session)
        print(f"directory: HTTP {listing['status']}, {listing.get('bytes', 0)} bytes, "
              f"{len(listing['links'])} links" + (f"; {listing['error']}" if listing.get('error') else ''),
              flush=True)
        with open(args.out, 'w', encoding='utf-8') as f:
            json.dump({'directory': listing}, f, separators=(",", ":"))
        return 0
    results, food = [], {}
    for slug in slugs:
        res, food_rows = probe_slug(session, slug, args.days, args.end_offset, args.row_ids)
        null_rows = res.pop('_null_rows', [])
        results.append(res)
        food[slug] = null_rows if args.null_details else food_rows
        print(f"{slug}: {res['rows']} rows in {len(res['days'])} days, {res['food_rows']} food; "
              f"programs {res['fields'].get('programName', [])[:6]}; score {res['score']}; "
              f"food score {res['food_score']}; no score {res['null_food_rows']} food "
              f"{res['null_score'][:4]}; states {res['fields'].get('state', [])[:3]}; "
              f"cities {res['city_count']} {res['cities'][:5]}"
              + (f"; ERRORS {res['errors'][:2]}" if res['errors'] else ''), flush=True)
        if dp._MHD_PORTAL_BLOCKED:
            print('portal blocked: stopping the searches', flush=True)
            break
    for res in results:
        res['details'] = probe_details(session, res['slug'], food.get(res['slug']) or [], args.details,
                                       args.lines, args.printables, args.cited_printables)
        read = [d for d in res['details'] if d.get('lines') is not None]
        print(f"{res['slug']}: details {len(read)} of {len(res['details'])} read, "
              f"lines {[d['lines'] for d in read]}"
              + (f"; printables of empty reports (grid marks) "
                 f"{[d['printable']['grid_marks'] for d in read if d.get('printable')]}"
                 if any(d.get('printable') for d in read) else ''), flush=True)
        for d in read[:2]:
            for line in d['sample'][:2]:
                print(f"    {line}", flush=True)
    mask_printables(results)
    with open(args.out, 'w', encoding='utf-8') as f:
        json.dump(results, f, separators=(",", ":"))
    print(f'wrote {args.out}: {len(results)} slugs')
    return 0


if __name__ == '__main__':
    sys.exit(main())
