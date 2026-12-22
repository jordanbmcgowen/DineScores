"""Temporary: Shasta County's inspection search through the branch relay."""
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
U = 'https://co.shasta.ca.us/EHI/frmPubInspViol.aspx'
for name, url in (('shasta_page.html', U), ('shasta_robots.txt', 'https://co.shasta.ca.us/robots.txt')):
    try:
        r = S.get(url, timeout=90)
        with open(os.path.join(OUT, name), 'wb') as fh:
            fh.write(r.content)
        SUMMARY.append(f'{name}: HTTP {r.status_code}, {len(r.content)} bytes')
    except Exception as e:
        SUMMARY.append(f'{name}: {type(e).__name__} {str(e)[:200]}')
    time.sleep(1)
try:
    page = open(os.path.join(OUT, 'shasta_page.html'), encoding='utf-8', errors='replace').read()
    form = dp._pa_hidden(page)
    names = re.findall(r'<input[^>]*name="([^"]+)"[^>]*type="(?:text|submit)"|<input[^>]*type="(?:text|submit)"[^>]*name="([^"]+)"', page)
    SUMMARY.append('inputs ' + repr(names[:12]))
    selects = re.findall(r'<select[^>]*name="([^"]+)"', page)
    SUMMARY.append('selects ' + repr(selects))
except Exception as e:
    SUMMARY.append(f'parse {type(e).__name__}')
with open(os.path.join(OUT, 'summary.txt'), 'w') as fh:
    fh.write('\n'.join(SUMMARY) + '\n')
print('\n'.join(SUMMARY))
