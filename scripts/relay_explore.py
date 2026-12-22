"""Temporary: read a few pages of hosts through the relay and keep them.

Runs in probe-sources.yml's relay-explore job (branch only, never merged).
Each response is saved under relay_explore/ with a summary line."""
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


try:
    VR = ROOT + 'Visit/Default.aspx?id='
    for vid in ('99997182344451', '99997182332237', '99997182324622', '99997182344406'):
        keep(f'fdacs_report_{vid}.html', S.get(VR + vid, timeout=120, headers=HDR))
    r = search('Alachua', '10/01/2026', '12/15/2026', 'fdacs_alachua_q4.html')
    form = fields(r.text)
    form.update({'__EVENTTARGET': 'ctl00$cphMain$gvFoodEntity', '__EVENTARGUMENT': 'Page$2'})
    for k in list(form):
        if k.endswith('btnSearch'):
            form.pop(k)
    r2 = keep('fdacs_alachua_p2.html', S.post(BASE, data=form, timeout=180, headers=HDR), 'page 2')
    SUMMARY.append(f"page2 rows {len(re.findall(r'VisitList', r2.text))} first {re.findall(r'VisitList[^>]*>([^<]*)', r2.text)[:2]}")
    r = search('Orange', '12/01/2026', '12/15/2026', 'fdacs_orange.html')
    total = re.findall(r'VisitList', r.text)
    pages = re.findall(r'Page[$](\w+)', r.text)
    SUMMARY.append(f'orange 15 days rows {len(total)} pages {pages}')
    r = search('Orange', '', '', 'fdacs_orange_nodate.html')
    nd_rows = len(re.findall(r'VisitList', r.text))
    nd_pages = re.findall(r'Page[$](\w+)', r.text)[-3:]
    SUMMARY.append(f'orange no date rows {nd_rows} pages {nd_pages}')
except Exception as e:
    SUMMARY.append(f'error {type(e).__name__} {str(e)[:200]}')
    print(SUMMARY[-1])

with open(os.path.join(OUT, 'summary.txt'), 'w') as fh:
    fh.write('\n'.join(SUMMARY) + '\n')
