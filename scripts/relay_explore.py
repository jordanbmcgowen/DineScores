"""Temporary: read a few pages of hosts through the relay and keep them.

Runs in probe-sources.yml's relay-explore job (branch only, never merged).
Each response is saved under relay_explore/ with a summary line."""
import html
import os
import re
import sys
import time

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
import dinescores_pipeline as dp  # noqa: E402

OUT = 'relay_explore'
os.makedirs(OUT, exist_ok=True)
S = dp._PortalSession()
S.headers['User-Agent'] = 'Mozilla/5.0 (compatible; DineScores/1.0; +https://dinescores.com)'
SUMMARY = []


def keep(name, r, extra=''):
    with open(os.path.join(OUT, name), 'wb') as fh:
        fh.write(r.content)
    line = f'{name}: HTTP {r.status_code}, {len(r.content)} bytes, {r.headers.get("content-type", "")} {extra}'
    print(line, flush=True)
    SUMMARY.append(line)
    time.sleep(1)
    return r


def fields(html):
    out = {}
    for m in re.finditer(r'<input[^>]*name="([^"]+)"[^>]*>', html):
        tag = m.group(0)
        if 'type="hidden"' in tag or "type='hidden'" in tag:
            v = re.search(r'value="([^"]*)"', tag)
            out[m.group(1)] = (v.group(1) if v else '').replace('&amp;', '&')
    return out


BASE = 'https://foodpermit.fdacs.gov/Reports/SearchFoodEntity.aspx'
ROOT = 'https://foodpermit.fdacs.gov/'
HDR = {'Referer': BASE, 'Origin': 'https://foodpermit.fdacs.gov'}


def search(county_text, d1, d2, name):
    r = S.get(BASE, timeout=90)
    form = fields(r.text)
    opt = re.findall(r'<option[^>]*value="([^"]*)"[^>]*>\s*' + re.escape(county_text) + r'\s*<', r.text)
    form.update({'ctl00$cphMain$txtName': '', 'ctl00$cphMain$txtNumber': '', 'ctl00$cphMain$txtAddress': '',
                 'ctl00$cphMain$txtCity': '', 'ctl00$cphMain$ddlCounty': opt[0] if opt else '',
                 'ctl00$cphMain$txtZipCode': '', 'ctl00$cphMain$txtFromDate': d1, 'ctl00$cphMain$txtToDate': d2,
                 'ctl00$cphMain$btnSearch': 'Search'})
    return keep(name, S.post(BASE, data=form, timeout=180, headers=HDR), f'{county_text} {d1}-{d2}')


import collections
try:
    VR = ROOT + 'Visit/Default.aspx?id='
    r0 = S.get(BASE, timeout=90)
    form0 = fields(r0.text)
    counties = dict((html.unescape(t).strip(), v) for v, t in re.findall(r'<option[^>]*value="([^"]*)"[^>]*>([^<]+)<', r0.text))
    SUMMARY.append(f'counties {len(counties)}')
    entities = {}
    for county, day, day2 in (('Miami-Dade', '12/09/2026', '12/10/2026'), ('Broward', '12/09/2026', '12/10/2026'),
                              ('Orange', '12/10/2026', '12/11/2026'), ('Hillsborough', '12/08/2026', '12/09/2026'),
                              ('Palm Beach', '12/03/2026', '12/04/2026'), ('Duval', '12/02/2026', '12/03/2026'),
                              ('Pinellas', '11/18/2026', '11/19/2026'), ('Leon', '12/01/2026', '12/02/2026'),
                              ('Orange', '06/10/2026', '06/11/2026')):
        f = dict(form0)
        f.update({'ctl00$cphMain$txtName': '', 'ctl00$cphMain$txtNumber': '', 'ctl00$cphMain$txtAddress': '',
                  'ctl00$cphMain$txtCity': '', 'ctl00$cphMain$ddlCounty': counties.get(county, ''),
                  'ctl00$cphMain$txtZipCode': '', 'ctl00$cphMain$txtFromDate': day, 'ctl00$cphMain$txtToDate': day2,
                  'ctl00$cphMain$btnSearch': 'Search'})
        rr = keep(f'fdacs_s_{county}_{day[:2]}.html', S.post(BASE, data=f, timeout=180, headers=HDR), f'{county} {day}')
        rows = re.findall(r'VisitList\.aspx\?id=(\d+)">([^<]*)</a></td><td>(\d+)</td>.*?lblRating">([^<]*)<.*?lblinspectionDate">([^<]*)<', rr.text, re.S)
        pager = re.findall(r'Page[$](\w+)', rr.text)
        SUMMARY.append(f'{county} {day}: {len(rows)} rows, pager {pager[:4]}, dates {sorted(set(x[4] for x in rows))[:6]}')
        for x in rows:
            entities.setdefault(x[0], (county, day) + x)
    types = collections.Counter()
    picked = 0
    for eid, info in list(entities.items())[:40]:
        v = keep(f'fdacs_v_{eid}.html', S.get(ROOT + 'Visit/VisitList.aspx?id=' + eid, timeout=120, headers=HDR))
        t = re.search(r'FE Type[^:]*:\s*(?:</[^>]+>\s*)*(?:<[^>]+>\s*)*([^<]+)', v.text)
        types[t.group(1).strip() if t else '?'] += 1
        for vid, vday, summ in re.findall(r'Default\.aspx\?id=(\d+)"[^>]*>\d+</a></td><td>([^<]*)</td><td>([^<]*)<', v.text)[:2]:
            if 'Focused' in summ or picked >= 24:
                continue
            picked += 1
            keep(f'fdacs_r_{vid}.pdf', S.get(VR + vid, timeout=120, headers=HDR), f'{eid} {vday} {summ}')
    SUMMARY.append('types ' + repr(types.most_common()))
except Exception as e:
    SUMMARY.append(f'error {type(e).__name__} {str(e)[:200]}')
    print(SUMMARY[-1])

with open(os.path.join(OUT, 'summary.txt'), 'w') as fh:
    fh.write('\n'.join(SUMMARY) + '\n')
