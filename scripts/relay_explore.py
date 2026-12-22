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


def get(url, name, **kw):
    try:
        r = S.get(url, timeout=90, **kw)
        with open(os.path.join(OUT, name), 'wb') as fh:
            fh.write(r.content)
        line = f'{name}: HTTP {r.status_code}, {len(r.content)} bytes, {r.headers.get("content-type", "")}'
    except Exception as e:
        r, line = None, f'{name}: {type(e).__name__} {str(e)[:120]}'
    print(line, flush=True)
    SUMMARY.append(line)
    time.sleep(1)
    return r


for base, tag in (('https://econline.netchd.org/', 'netchd'),
                  ('https://www.decadeonline.com/', 'decade'),
                  ('https://buncombe-nc.healthinspections.us/', 'buncombe'),
                  ('https://foodpermit.fdacs.gov/', 'fdacs')):
    get(base + 'robots.txt', f'{tag}_robots.txt')
    r = get(base, f'{tag}_root.html')
    if tag == 'netchd' and r is not None and r.status_code == 200:
        for oid in sorted(set(re.findall(r'PressAgent/PressAgent/([0-9a-f-]{36})', r.text)))[:4]:
            get(f'{base}PressAgent/PressAgent/{oid}', f'netchd_pa_{oid}.html')
            get(f'{base}api/pressAgentClient/searchFacilities?PressAgentOid={oid}', f'netchd_search_{oid}.json')
get('https://www.decadeonline.com/main.phtml?agency=COL', 'decade_col.html')
get('https://buncombe-nc.healthinspections.us/buncombe/', 'buncombe_buncombe.html')
get('https://foodpermit.fdacs.gov/Reports/SearchFoodEntity.aspx', 'fdacs_search.html')

with open(os.path.join(OUT, 'summary.txt'), 'w') as fh:
    fh.write('\n'.join(SUMMARY) + '\n')
