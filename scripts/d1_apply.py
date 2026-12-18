#!/usr/bin/env python3
"""Apply one SQL file to the live D1 database in small requests.

A D1 file import (`wrangler d1 execute --file`) holds the database for the
whole file. On 2026-12-17 the weekly refresh's file held it for 26 seconds,
and every restaurant page, card and city list read in that time queued and
then failed ("D1 DB is overloaded. Requests queued for too long."): of the
704 restaurant pages that answered 503 from 2026-12-11 to 12-18, 411 fell
within a minute of a D1 write step, and 21 of 124 write steps left a burst.

This sends the same statements through D1's query API a few at a time,
about `TARGET_MS` of database time a request with a pause between, so a read
waits behind one short request instead of the whole file. The statements
that rebuild a whole table (the city, state and map-cell indexes, the site
totals) go in requests of their own, and a whole-table `DELETE FROM t;`
travels with the statements up to its rebuild `INSERT INTO t`, in one
request, so a reader never sees the table empty.

Every statement the pipeline and the seeds write can be run twice (upserts,
guarded updates, rebuilds), which is what makes this safe: a request that
times out is sent again, and when anything here fails, scripts/d1_import.sh
imports the whole file with wrangler as before. A file that must land whole
(it renames or drops a table, makes a trigger or a temporary table, or
controls a transaction) is left to that import: exit status 3.

Usage: scripts/d1_apply.py <database-name> <file.sql> [--dry-run]
Needs CLOUDFLARE_API_TOKEN and CLOUDFLARE_ACCOUNT_ID. The token is never
printed, and neither is a request body. Stdlib only.

Exit status: 0 applied; 3 import the file whole; 1 failed (nothing to undo:
whatever was applied can be applied again).
"""
import json
import os
import re
import sys
import time
import urllib.error
import urllib.parse
import urllib.request

API = 'https://api.cloudflare.com/client/v4/accounts/{account}/d1/database/{database}/query'
LIST_API = 'https://api.cloudflare.com/client/v4/accounts/{account}/d1/database?name={name}'

EXIT_IMPORT_WHOLE = 3

# Database time to aim for in one request, in milliseconds. A page read
# waits behind at most about this much (plus a rebuild statement, which runs
# alone and is a few seconds at most: the map cells, 5 s).
TARGET_MS = float(os.environ.get('D1_APPLY_TARGET_MS', '700'))
START_STATEMENTS = 20
MAX_STATEMENTS = 200
# Bytes of SQL in one request. D1 refuses a statement over 100 KB; whether a
# request of several statements is held to the same limit is not documented,
# so a request refused as too big halves this and is sent again in halves.
MAX_BYTES = int(os.environ.get('D1_APPLY_MAX_BYTES', '400000'))
# Pause between requests, so the reads that queued during one go first.
MIN_PAUSE = float(os.environ.get('D1_APPLY_PAUSE', '0.25'))
MAX_PAUSE = 2.0
TRIES = 6
TIMEOUT = 120
# A whole-table DELETE further than this from its rebuild is sent alone.
GLUE_MAX = 10

_TOKEN_RE = re.compile(r"""
    (?P<str>'[^']*(?:''[^']*)*')
  | (?P<ident>"[^"]*(?:""[^"]*)*"|`[^`]*`)
  | (?P<line>--[^\n]*)
  | (?P<block>/\*.*?\*/)
  | (?P<semi>;)
  | (?P<open>['"`]|/\*)
  | (?P<other>[^'"`;/\-]+|[/\-])
""", re.S | re.X)

# Statements that make a file land whole (read on its shape, strings emptied).
_WHOLE_FILE_RES = (
    (re.compile(r'^(?:BEGIN|COMMIT|END|ROLLBACK|SAVEPOINT|RELEASE)\b'), 'controls a transaction'),
    (re.compile(r'^ALTER TABLE \S+ RENAME\b'), 'renames a table or column'),
    (re.compile(r'^DROP TABLE (?!IF EXISTS\b)'), 'drops a table'),
    (re.compile(r'^CREATE (?:TEMP|TEMPORARY) '), 'makes a temporary table'),
    (re.compile(r'^CREATE (?:TEMP |TEMPORARY )?TRIGGER\b'), 'makes a trigger'),
)
# A statement that reads a whole table, or most of one: sent alone.
_HEAVY_RE = re.compile(r'\bNOT INDEXED\b|\bGROUP BY\b|\bCOUNT ?\( ?\* ?\)')
_WHOLE_DELETE_RE = re.compile(r'^DELETE FROM ("?)(\w+)\1$')

# Answers worth waiting out: D1 busy, a dropped connection, a reset.
_TRANSIENT_RE = re.compile(
    r'overloaded|queued for too long|network connection lost|internal error|'
    r'try again|temporarily|timed? ?out|timeout|reset|unavailable|D1_RESET_DO|'
    r'storage operation exceeded|too many requests|rate limit', re.I)
_TOO_BIG_RE = re.compile(r'too (?:big|long|large)|TOOBIG|payload|request entity', re.I)


class Statement:
    __slots__ = ('sql', 'shape', 'size')

    def __init__(self, sql, shape):
        self.sql = sql
        self.shape = shape
        self.size = len(sql.encode('utf-8')) + 2

    def __repr__(self):
        return f'Statement({self.shape[:60]!r})'


def split_statements(text):
    """The file's statements in order. Comments go; a ';' inside a string or
    a quoted name is not an end. Raises ValueError on a string or comment
    that never closes (a cut file must not be applied in part)."""
    out, parts, shape = [], [], []

    def flush():
        sql = ''.join(parts).strip()
        if sql:
            out.append(Statement(sql, ' '.join(''.join(shape).split()).upper()))
        parts.clear()
        shape.clear()

    pos, end = 0, len(text)
    while pos < end:
        m = _TOKEN_RE.match(text, pos)
        if not m or m.end() == pos:
            raise ValueError(f'cannot read the SQL at character {pos}')
        pos = m.end()
        kind = m.lastgroup
        if kind == 'open':
            raise ValueError(f'a string or comment opened at character {m.start()} never closes')
        if kind in ('line', 'block'):
            parts.append(' ')
            shape.append(' ')
        elif kind == 'semi':
            flush()
        else:
            parts.append(m.group())
            shape.append("''" if kind == 'str' else m.group())
    flush()
    return out


def whole_file_reason(statements):
    """Why the file must be imported whole, or None."""
    for st in statements:
        for regex, reason in _WHOLE_FILE_RES:
            if regex.search(st.shape):
                return f'it {reason} ({st.shape[:60]})'
    return None


def plan_units(statements):
    """[(statements, heavy)]: what may share a request, in file order."""
    units, i, n = [], 0, len(statements)
    while i < n:
        st = statements[i]
        m = _WHOLE_DELETE_RE.match(st.shape)
        if m:
            rebuild = re.compile(r'^INSERT (?:OR \w+ )?INTO "?%s"?\b' % re.escape(m.group(2)))
            j = next((k for k in range(i + 1, min(n, i + 1 + GLUE_MAX))
                      if rebuild.match(statements[k].shape)), None)
            if j is not None:
                units.append((statements[i:j + 1], True))
                i = j + 1
                continue
            units.append(([st], True))
        else:
            units.append(([st], bool(_HEAVY_RE.search(st.shape))))
        i += 1
    return units


class Refused(Exception):
    """D1 refused the statements (not busy): a SQL error, a size limit."""

    def __init__(self, status, message):
        super().__init__(f'HTTP {status}: {message}')
        self.too_big = status == 413 or bool(_TOO_BIG_RE.search(message))


class Failed(Exception):
    """No point going on: no access, or D1 stayed busy through every try."""


def _messages(payload):
    msgs = []
    for key in ('errors', 'messages'):
        for item in (payload.get(key) or []) if isinstance(payload, dict) else []:
            if isinstance(item, dict):
                text = item.get('message') or ''
                code = item.get('code')
                msgs.append(f'{code}: {text}' if code else text)
            elif item:
                msgs.append(str(item))
    for item in (payload.get('result') or []) if isinstance(payload, dict) else []:
        if isinstance(item, dict) and item.get('success') is False and item.get('error'):
            msgs.append(str(item['error']))
    return '; '.join(m for m in msgs if m)[:500] or 'no message'


def http_post(url, token, body):
    """(status, payload, retry_after). Status 0 = no answer."""
    req = urllib.request.Request(url, data=body, method='POST', headers={
        'Authorization': f'Bearer {token}', 'Content-Type': 'application/json'})
    try:
        with urllib.request.urlopen(req, timeout=TIMEOUT) as resp:
            return resp.status, json.loads(resp.read().decode('utf-8') or '{}'), None
    except urllib.error.HTTPError as exc:
        try:
            payload = json.loads(exc.read().decode('utf-8') or '{}')
        except (ValueError, OSError):
            payload = {}
        retry = exc.headers.get('Retry-After') if exc.headers else None
        try:
            retry = float(retry) if retry else None
        except ValueError:
            retry = None
        return exc.code, payload, retry
    except (urllib.error.URLError, TimeoutError, OSError, ValueError) as exc:
        # Never the request: only the kind of failure.
        return 0, {'errors': [{'message': f'no answer ({type(exc).__name__})'}]}, None


class Applier:
    def __init__(self, post, sleep=time.sleep, clock=time.monotonic, log=print):
        self.post = post          # post(body_bytes) -> (status, payload, retry_after)
        self.sleep = sleep
        self.clock = clock
        self.log = log
        self.n = START_STATEMENTS
        self.max_bytes = MAX_BYTES
        self.requests = 0
        self.heavy_requests = 0
        self.statements = 0
        self.d1_ms = 0.0
        self.longest = (0.0, '')
        self.rows_read = 0
        self.rows_written = 0
        self.retries = 0

    # One request, waited out while D1 is busy.
    def _request(self, stmts):
        body = json.dumps({'sql': ';\n'.join(s.sql for s in stmts) + ';'}).encode('utf-8')
        for attempt in range(TRIES):
            started = self.clock()
            status, payload, retry_after = self.post(body)
            wall_ms = (self.clock() - started) * 1000
            self.requests += 1
            ok = (status == 200 and isinstance(payload, dict) and payload.get('success')
                  and not any(isinstance(r, dict) and r.get('success') is False
                              for r in payload.get('result') or []))
            if ok:
                return self._account(stmts, payload.get('result') or [], wall_ms)
            message = _messages(payload)
            if status in (401, 403):
                raise Failed(f'HTTP {status}: {message}')
            if not (status == 0 or status == 429 or status >= 500 or _TRANSIENT_RE.search(message)):
                raise Refused(status, message)
            if attempt == TRIES - 1:
                raise Failed(f'D1 stayed busy through {TRIES} tries (HTTP {status}: {message})')
            wait = retry_after if retry_after else min(60, 2 ** attempt * 2)
            self.retries += 1
            self.log(f'  D1 busy (HTTP {status}: {message[:160]}); trying again in {wait:.0f} s')
            self.sleep(wait)
        raise Failed('unreachable')

    def _account(self, stmts, results, wall_ms):
        ms, read, written = 0.0, 0, 0
        for r in results:
            meta = r.get('meta') if isinstance(r, dict) else None
            if isinstance(meta, dict):
                ms += float(meta.get('duration') or 0)
                read += int(meta.get('rows_read') or 0)
                written += int(meta.get('rows_written') or 0)
        if not ms:
            ms = wall_ms
        self.statements += len(stmts)
        self.d1_ms += ms
        self.rows_read += read
        self.rows_written += written
        if ms > self.longest[0]:
            self.longest = (ms, stmts[0].shape[:70] + (f' (+{len(stmts) - 1})' if len(stmts) > 1 else ''))
        return ms

    def _apply(self, stmts, splittable):
        """Send statements; on a refusal, send each half on its own, down to
        the one statement D1 will not take (that one raises)."""
        try:
            return self._request(stmts)
        except Refused as exc:
            if not splittable or len(stmts) == 1:
                raise
            if exc.too_big:
                self.max_bytes = max(1, sum(s.size for s in stmts) // 2)
            mid = len(stmts) // 2
            self.log(f'  D1 refused {len(stmts)} statements ({exc}); sending them in halves')
            ms = self._apply(stmts[:mid], True)
            self.sleep(MIN_PAUSE)
            return ms + self._apply(stmts[mid:], True)

    def _pause(self, ms):
        self.sleep(max(MIN_PAUSE, min(MAX_PAUSE, ms / 2000.0)))

    def run(self, units):
        started = self.clock()
        total = sum(len(u) for u, _ in units)
        next_note = started + 30
        chunk, size = [], 0

        def send_chunk():
            nonlocal chunk, size
            if not chunk:
                return
            ms = self._apply(chunk, True)
            # Aim the next light request at TARGET_MS of database time.
            if ms > TARGET_MS * 1.5 and len(chunk) > 1:
                self.n = max(1, int(len(chunk) * TARGET_MS / ms))
            elif ms < TARGET_MS / 3 and len(chunk) >= self.n:
                self.n = min(MAX_STATEMENTS, self.n * 2)
            chunk, size = [], 0
            self._pause(ms)

        for stmts, heavy in units:
            if heavy:
                send_chunk()
                ms = self._apply(stmts, False)
                self.heavy_requests += 1
                self._pause(ms)
            else:
                st = stmts[0]
                if chunk and (len(chunk) >= self.n or size + st.size > self.max_bytes):
                    send_chunk()
                chunk.append(st)
                size += st.size
            if self.clock() >= next_note:
                next_note = self.clock() + 30
                self.log(f'  {self.statements + len(chunk):,} of {total:,} statements, '
                         f'{self.requests:,} requests, D1 time {self.d1_ms / 1000:.1f} s')
        send_chunk()
        return self.clock() - started

    def summary(self, wall_s):
        return (f'{self.statements:,} statements in {self.requests:,} requests '
                f'({self.heavy_requests} alone, {self.retries} retried); D1 time '
                f'{self.d1_ms / 1000:.1f} s, longest request {self.longest[0]:.0f} ms '
                f'({self.longest[1]}); {self.rows_read:,} rows read, '
                f'{self.rows_written:,} written; {wall_s:.0f} s in all')


def database_id(name, account, token):
    env = os.environ.get('D1_DATABASE_ID')
    if env:
        return env
    toml = os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))), 'wrangler.toml')
    try:
        with open(toml, encoding='utf-8') as fh:
            text = fh.read()
        for block in re.split(r'\n(?=\[\[)', text):
            if re.search(r'database_name\s*=\s*"%s"' % re.escape(name), block):
                m = re.search(r'database_id\s*=\s*"([0-9a-f-]{36})"', block)
                if m:
                    return m.group(1)
    except OSError:
        pass
    req = urllib.request.Request(
        LIST_API.format(account=account, name=urllib.parse.quote(name)),
        headers={'Authorization': f'Bearer {token}'})
    with urllib.request.urlopen(req, timeout=60) as resp:
        payload = json.loads(resp.read().decode('utf-8'))
    for db in payload.get('result') or []:
        if db.get('name') == name:
            return db['uuid']
    raise Failed(f'no D1 database named {name}')


def _step_summary(line):
    path = os.environ.get('GITHUB_STEP_SUMMARY')
    if path:
        try:
            with open(path, 'a', encoding='utf-8') as fh:
                fh.write(line + '\n')
        except OSError:
            pass


def main(argv=None):
    args = list(sys.argv[1:] if argv is None else argv)
    dry = '--dry-run' in args
    args = [a for a in args if a != '--dry-run']
    if len(args) != 2:
        print(__doc__.strip().split('\n\n')[-3], file=sys.stderr)
        return 1
    name, path = args
    label = os.path.basename(path)
    try:
        with open(path, encoding='utf-8') as fh:
            statements = split_statements(fh.read())
    except (OSError, UnicodeDecodeError, ValueError) as exc:
        print(f'd1_apply: {label}: {exc}; importing it whole instead')
        return EXIT_IMPORT_WHOLE
    reason = whole_file_reason(statements)
    if reason:
        print(f'd1_apply: {label} {reason}; importing it whole instead')
        return EXIT_IMPORT_WHOLE
    units = plan_units(statements)
    heavy = sum(1 for _, h in units if h)
    if dry:
        print(f'd1_apply: {label}: {len(statements):,} statements, {heavy} sent alone')
        for stmts, h in units:
            if h:
                print('  alone: ' + ' | '.join(s.shape[:50] for s in stmts))
        return 0
    token = os.environ.get('CLOUDFLARE_API_TOKEN', '')
    account = os.environ.get('CLOUDFLARE_ACCOUNT_ID', '')
    if not token or not account:
        print('d1_apply: CLOUDFLARE_API_TOKEN or CLOUDFLARE_ACCOUNT_ID is not set')
        return 1
    try:
        url = API.format(account=account, database=database_id(name, account, token))
    except (Failed, urllib.error.URLError, OSError, ValueError, KeyError) as exc:
        print(f'd1_apply: could not find the database ({type(exc).__name__})')
        return 1
    print(f'd1_apply: {label}: {len(statements):,} statements, {heavy} sent alone')
    applier = Applier(lambda body: http_post(url, token, body))
    try:
        wall = applier.run(units)
    except (Refused, Failed) as exc:
        print(f'd1_apply: stopped after {applier.statements:,} of {len(statements):,} '
              f'statements: {exc}')
        return 1
    line = applier.summary(wall)
    print(f'd1_apply: {label}: {line}')
    _step_summary(f'- D1 `{label}`: {line}')
    return 0


if __name__ == '__main__':
    sys.exit(main())
