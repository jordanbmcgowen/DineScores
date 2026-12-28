#!/usr/bin/env python3
"""unname_d1.py: take people's names out of the findings already in D1.

Since 2026-12-27 the pipeline takes people's names out of every finding
before it is stored (PEOPLE'S NAMES in dinescores_pipeline.py); the rows
stored before then keep them: 'PIC Maria stated', 'certificate for Robert
Coons expired', an inspector's e-mail address. This reads the live database
page by page (export-d1.yml with `unname`; read-only, paced, one query at a
time), runs the same unname_people over every inspection's lines and every
restaurant's summaries, and writes a seed of UPDATEs for the rows that
change.

Each UPDATE sets the new text only where the stored text is still the length
it was read at, so a row a refresh rewrote in the meantime is left as the
refresh wrote it, and the seed survives running twice. The seed holds the
new text alone, never the old: neither it nor the workflow's artifact names
anyone. No score, letter, result or date is written, so no grade moves and
no follower is e-mailed (the text rules that cap a grade read the same
before and after: CLAUDE.md "People's names").

    python3 scripts/unname_d1.py --out data/d1_seed_<date>_unname.sql.gz [--summary FILE]
"""
import argparse
import gzip
import json
import os
import queue
import sys
import threading
import time
from collections import Counter

HERE = os.path.dirname(os.path.abspath(__file__))
REPO = os.path.dirname(HERE)
sys.path.insert(0, HERE)
sys.path.insert(0, REPO)

from d1_export import API, database_id, query  # noqa: E402

INSPECTIONS_SQL = ("SELECT i.id, i.violations, r.source FROM "
                   "(SELECT id, restaurant_id, violations FROM inspections WHERE id > ?1 ORDER BY id LIMIT ?2) AS i "
                   "LEFT JOIN restaurants AS r ON r.id = i.restaurant_id ORDER BY i.id")
RESTAURANTS_SQL = "SELECT id, summaries, source FROM restaurants WHERE id > ?1 ORDER BY id LIMIT ?2"


def sql_quote(value):
    return "'" + str(value).replace('\x00', '').replace("'", "''") + "'"


def sql_json(value):
    return sql_quote(json.dumps(value, separators=(',', ':'), ensure_ascii=True, default=str))


def unname_lines(raw, unname):
    """The stored violations JSON with names taken out, or None if nothing
    changes (or it is not a list of lines). Returns (new list, lines changed)."""
    try:
        lines = json.loads(raw)
    except (TypeError, ValueError):
        return None, 0
    if not isinstance(lines, list):
        return None, 0
    changed = 0
    out = []
    for v in lines:
        if isinstance(v, list) and len(v) > 2 and isinstance(v[2], str):
            new = unname(v[2])
            if new != v[2]:
                v = v[:2] + [new] + v[3:]
                changed += 1
        elif isinstance(v, dict):
            for key in ('description', 'text'):
                if isinstance(v.get(key), str):
                    new = unname(v[key])
                    if new != v[key]:
                        v = dict(v, **{key: new})
                        changed += 1
        out.append(v)
    return (out, changed) if changed else (None, 0)


def unname_summary_json(raw, unname_summaries):
    try:
        items = json.loads(raw)
    except (TypeError, ValueError):
        return None, 0
    if not isinstance(items, list):
        return None, 0
    changed = unname_summaries(items)
    return (items, changed) if changed else (None, 0)


def pages(url, token, sql, page_size, pause, stop):
    """Pages of rows, read one query at a time a step ahead of the caller."""
    q = queue.Queue(maxsize=3)

    def reader():
        after = ''
        try:
            while not stop.is_set():
                rows = query(url, token, sql, [after, page_size])
                q.put(rows)
                if len(rows) < page_size:
                    break
                after = rows[-1]['id']
                time.sleep(pause)
        except Exception as e:          # handed to the caller, which stops
            q.put(e)
        q.put(None)

    t = threading.Thread(target=reader, daemon=True)
    t.start()
    while True:
        item = q.get()
        if item is None:
            return
        if isinstance(item, Exception):
            raise item
        yield item


def run(out, page_size=1000, pause=0.25, summary=None):
    token = os.environ.get('CLOUDFLARE_API_TOKEN', '')
    account = os.environ.get('CLOUDFLARE_ACCOUNT_ID', '')
    if not token or not account:
        raise SystemExit('CLOUDFLARE_API_TOKEN and CLOUDFLARE_ACCOUNT_ID are required')
    import dinescores_pipeline as dp
    url = API.format(account=account, database=database_id())
    stop = threading.Event()
    t0 = time.time()
    stats = Counter()
    by_source = Counter()
    tmp = out + '.part'
    try:
        with gzip.open(tmp, 'wt', encoding='utf-8') as f:
            f.write("-- People's names taken out of stored findings (scripts/unname_d1.py).\n"
                    "-- Each UPDATE applies only while the row is still the length it was read at.\n")
            for rows in pages(url, token, INSPECTIONS_SQL, page_size, pause, stop):
                for row in rows:
                    stats['inspections'] += 1
                    raw = row.get('violations')
                    if not raw:
                        continue
                    new, n = unname_lines(raw, dp.unname_people)
                    if new is None:
                        continue
                    stats['inspections_changed'] += 1
                    stats['lines_changed'] += n
                    by_source[row.get('source') or '?'] += n
                    f.write(f"UPDATE inspections SET violations = {sql_json(new)} "
                            f"WHERE id = {sql_quote(row['id'])} AND length(violations) = {len(raw)};\n")
                if stats['inspections'] % 100000 < page_size:
                    print(f"inspections read: {stats['inspections']:,}, changed: {stats['inspections_changed']:,} "
                          f"({time.time() - t0:.0f} s)", flush=True)
            for rows in pages(url, token, RESTAURANTS_SQL, page_size, pause, stop):
                for row in rows:
                    stats['restaurants'] += 1
                    raw = row.get('summaries')
                    if not raw:
                        continue
                    new, n = unname_summary_json(raw, dp.unname_summaries)
                    if new is None:
                        continue
                    stats['summaries_changed'] += 1
                    f.write(f"UPDATE restaurants SET summaries = {sql_json(new)} "
                            f"WHERE id = {sql_quote(row['id'])} AND length(summaries) = {len(raw)};\n")
                if stats['restaurants'] % 100000 < page_size:
                    print(f"restaurants read: {stats['restaurants']:,}, summaries changed: "
                          f"{stats['summaries_changed']:,} ({time.time() - t0:.0f} s)", flush=True)
    finally:
        stop.set()
    os.replace(tmp, out)
    lines = [
        "### People's names in stored findings",
        '',
        f"- inspections read: {stats['inspections']:,}; changed: {stats['inspections_changed']:,} "
        f"({stats['lines_changed']:,} lines)",
        f"- restaurants read: {stats['restaurants']:,}; summaries changed: {stats['summaries_changed']:,}",
        f"- {time.time() - t0:.0f} s; seed: {out} ({os.path.getsize(out):,} bytes)",
        '',
        '| source | lines changed |',
        '|---|---:|',
    ] + [f'| {s} | {n:,} |' for s, n in by_source.most_common(40)]
    text = '\n'.join(lines) + '\n'
    print(text)
    if summary:
        with open(summary, 'a', encoding='utf-8') as fh:
            fh.write(text)
    return stats


def main(argv=None):
    ap = argparse.ArgumentParser(description=__doc__.split('\n\n')[0])
    ap.add_argument('--out', default='unname_seed.sql.gz')
    ap.add_argument('--page-size', type=int, default=1000)
    ap.add_argument('--pause', type=float, default=0.25)
    ap.add_argument('--summary', default=None, help='append a markdown summary here (e.g. $GITHUB_STEP_SUMMARY)')
    args = ap.parse_args(argv)
    run(args.out, page_size=args.page_size, pause=args.pause, summary=args.summary)


if __name__ == '__main__':
    main()
