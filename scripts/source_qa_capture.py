#!/usr/bin/env python3
"""
source_qa_capture.py: run the pipeline exactly as the refresh does, but keep a
copy of every response it reads, so scripts/source_qa.py can hold each
shipped record up against the agency's own page, row or PDF.

    python3 scripts/source_qa_capture.py CAPTURE_DIR -- <dinescores_pipeline.py args>

Every requests call goes through requests.Session.request, so one wrapper
sees the Socrata rows, the portal pages behind the relay, the ASP.NET
postbacks and the PDFs alike. Saved per response: the method, the URL the
pipeline asked for (the relay's `url=` target, not the relay), the final
URL, status, content type and the body. Never saved: request headers (the
relay's OIDC token travels there) and query parameters that look like keys.
Streamed responses are left alone (reading them here would consume them).

Nothing in the pipeline changes: the QA run passes --since-date, a scratch
--freshness-file and BACKFILL_UNTIL_DATE, so it writes nothing tracked.
"""
import gzip
import json
import os
import sys
import threading
from urllib.parse import parse_qsl, urlencode, urlsplit, urlunsplit

HERE = os.path.dirname(os.path.abspath(__file__))
ROOT = os.path.dirname(HERE)

SECRET_PARAM_WORDS = ('token', 'key', 'auth', 'secret', 'signature', 'password', 'sig')
MAX_BODY_BYTES = 40 * 1024 * 1024


def clean_params(params):
    """Query parameters as a list of pairs, without anything that looks like a
    credential (Socrata's $$app_token, a relay token)."""
    if not params:
        return []
    if isinstance(params, dict):
        items = list(params.items())
    elif isinstance(params, (list, tuple)):
        items = [tuple(p) for p in params if isinstance(p, (list, tuple)) and len(p) == 2]
    else:
        items = parse_qsl(str(params), keep_blank_values=True)
    out = []
    for k, v in items:
        if any(w in str(k).lower() for w in SECRET_PARAM_WORDS):
            continue
        out.append((str(k), '' if v is None else str(v)))
    return out


def clean_url(url):
    """The URL with credential-looking query parameters removed."""
    try:
        parts = urlsplit(str(url))
    except ValueError:
        return str(url)
    query = urlencode(clean_params(parse_qsl(parts.query, keep_blank_values=True)))
    return urlunsplit((parts.scheme, parts.netloc, parts.path, query, ''))


def logical_url(url, params, relay_url):
    """The page the pipeline meant to read: through the relay the target is
    its `url=` parameter; otherwise the URL plus its query parameters."""
    pairs = clean_params(params)
    if relay_url and str(url).startswith(relay_url):
        target = dict(pairs).get('url', '')
        rest = [(k, v) for k, v in pairs if k != 'url']
        if target:
            if rest:
                target += ('&' if '?' in target else '?') + urlencode(rest)
            return clean_url(target)
    if pairs:
        sep = '&' if '?' in str(url) else '?'
        return clean_url(f'{url}{sep}{urlencode(pairs)}')
    return clean_url(url)


class Capture:
    """Writes each response to CAPTURE_DIR/bodies/<n>.gz and a line to
    CAPTURE_DIR/index.jsonl. Thread-safe: the pipeline reads with pools."""

    def __init__(self, directory, relay_url=''):
        self.dir = directory
        self.relay_url = relay_url or ''
        os.makedirs(os.path.join(directory, 'bodies'), exist_ok=True)
        self.lock = threading.Lock()
        self.n = 0
        self.index = open(os.path.join(directory, 'index.jsonl'), 'a', encoding='utf-8')

    def save(self, method, url, params, resp):
        try:
            body = resp.content or b''
        except Exception:
            return
        if len(body) > MAX_BODY_BYTES:
            body = body[:MAX_BODY_BYTES]
        with self.lock:
            self.n += 1
            n = self.n
        name = f'{n:06d}.gz'
        with gzip.open(os.path.join(self.dir, 'bodies', name), 'wb') as f:
            f.write(body)
        entry = {
            'n': n,
            'method': str(method).upper(),
            'url': logical_url(url, params, self.relay_url),
            'final_url': clean_url(getattr(resp, 'url', '') or ''),
            'status': getattr(resp, 'status_code', None),
            'ctype': (getattr(resp, 'headers', {}) or {}).get('content-type', ''),
            'size': len(body),
            'body': name,
        }
        with self.lock:
            self.index.write(json.dumps(entry) + '\n')
            self.index.flush()


def install(capture):
    import requests
    original = requests.sessions.Session.request
    if getattr(original, '_qa_capture', False):
        return

    def request(self, method, url, *args, **kwargs):
        resp = original(self, method, url, *args, **kwargs)
        if not kwargs.get('stream'):
            try:
                capture.save(method, url, kwargs.get('params'), resp)
            except Exception:       # a capture problem must never change the run
                pass
        return resp
    request._qa_capture = True
    requests.sessions.Session.request = request


def main(argv):
    if '--' not in argv or argv.index('--') != 2:
        sys.exit('usage: source_qa_capture.py CAPTURE_DIR -- <pipeline args>')
    capture_dir = argv[1]
    pipeline_args = argv[3:]
    sys.path.insert(0, ROOT)
    capture = Capture(capture_dir, os.environ.get('PORTAL_RELAY_URL', ''))
    install(capture)
    import dinescores_pipeline as dp
    sys.argv = ['dinescores_pipeline.py'] + pipeline_args
    dp.main()


if __name__ == '__main__':
    main(sys.argv)
