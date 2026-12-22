"""Temporary: read a few pages of a host through the relay and keep them.

Runs in probe-sources.yml's relay-explore job (branch only, removed before
merge). Each response is saved under relay_explore/ with a summary line."""
import json
import os
import sys
import time

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
import dinescores_pipeline as dp  # noqa: E402

OUT = 'relay_explore'
os.makedirs(OUT, exist_ok=True)
S = dp._PortalSession()
S.headers['User-Agent'] = 'Mozilla/5.0 (compatible; DineScores/1.0; +https://dinescores.com)'
SUMMARY = []


def save(name, r):
    body = r.content
    with open(os.path.join(OUT, name), 'wb') as fh:
        fh.write(body)
    line = f'{name}: HTTP {r.status_code}, {len(body)} bytes, {r.headers.get("content-type", "")}'
    print(line, flush=True)
    SUMMARY.append(line)
    return r


def get(url, name, **kw):
    try:
        return save(name, S.get(url, timeout=90, **kw))
    except Exception as e:
        print(f'{name}: {type(e).__name__} {e}', flush=True)
        SUMMARY.append(f'{name}: {type(e).__name__}')


def post(url, data, name, **kw):
    try:
        return save(name, S.post(url, data=data, timeout=90, **kw))
    except Exception as e:
        print(f'{name}: {type(e).__name__} {e}', flush=True)
        SUMMARY.append(f'{name}: {type(e).__name__}')


COL = 'https://pressagent.envisionconnect.com/'
PH = 'https://inspections.phdmc.org/'

get(COL + 'robots.txt', 'col_robots.txt')
get(COL + 'main.phtml?agency=COL', 'col_main.html')
time.sleep(1)
get(COL + 'insp.phtml?agency=COL&record_id=PR0047969', 'col_insp_PR0047969.html')
time.sleep(1)
get(COL + 'insp.phtml?agency=COL&record_id=PR0001505', 'col_insp_PR0001505.html')
time.sleep(1)
get(COL + 'fac.phtml?agency=COL&facid=FA0020472', 'col_fac_FA0020472.html')
get(PH + 'robots.txt', 'ph_robots.txt')
get(PH, 'ph_root.html')
time.sleep(1)
get(PH + 'find/router/restaurant', 'ph_router.html')
time.sleep(1)
get(PH + 'find/do_find/1470', 'ph_do_find_1470.html')

with open(os.path.join(OUT, 'summary.txt'), 'w') as fh:
    fh.write('\n'.join(SUMMARY) + '\n')
