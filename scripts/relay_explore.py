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
try:
    r = keep('fdacs_get.html', S.get(BASE, timeout=90))
    form = fields(r.text)
    form.update({'ctl00$cphMain$txtName': '', 'ctl00$cphMain$txtNumber': '', 'ctl00$cphMain$txtAddress': '',
                 'ctl00$cphMain$txtCity': '', 'ctl00$cphMain$ddlCounty': 'Alachua', 'ctl00$cphMain$txtZipCode': '',
                 'ctl00$cphMain$txtFromDate': '12/01/2026', 'ctl00$cphMain$txtToDate': '12/15/2026',
                 'ctl00$cphMain$btnSearch': 'Search'})
    opts = re.findall(r'<option[^>]*value="([^"]*)"[^>]*>\s*Alachua', r.text)
    if opts:
        form['ctl00$cphMain$ddlCounty'] = opts[0]
    r2 = keep('fdacs_results.html', S.post(BASE, data=form, timeout=120,
                                           headers={'Referer': BASE, 'Origin': 'https://foodpermit.fdacs.gov'}),
              f'county={form["ctl00$cphMain$ddlCounty"]}')
    links = re.findall(r'href="([^"]+)"', r2.text)
    keep_links = [l for l in links if re.search(r'Report|Inspection|aspx\?', l, re.I)][:20]
    print('links', keep_links, flush=True)
    SUMMARY.append('links ' + ' | '.join(keep_links))
    for i, l in enumerate([l for l in keep_links if 'javascript' not in l][:3]):
        url = l.replace('&amp;', '&')
        if not url.startswith('http'):
            url = 'https://foodpermit.fdacs.gov/Reports/' + url.lstrip('./')
        keep(f'fdacs_detail_{i}.html', S.get(url, timeout=120))
    posts = re.findall(r"__doPostBack\(&#39;([^&]+)&#39;,&#39;([^&]*)&#39;\)", r2.text)[:6]
    SUMMARY.append('postbacks ' + repr(posts))
    if posts:
        form2 = fields(r2.text)
        form2.update({'__EVENTTARGET': posts[0][0], '__EVENTARGUMENT': posts[0][1]})
        keep('fdacs_postback0.html', S.post(BASE, data=form2, timeout=120,
                                            headers={'Referer': BASE, 'Origin': 'https://foodpermit.fdacs.gov'}),
             f'target={posts[0]}')
except Exception as e:
    SUMMARY.append(f'error {type(e).__name__} {str(e)[:200]}')
    print(SUMMARY[-1])

with open(os.path.join(OUT, 'summary.txt'), 'w') as fh:
    fh.write('\n'.join(SUMMARY) + '\n')
