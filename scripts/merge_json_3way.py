#!/usr/bin/env python3
"""Three-way merge of a JSON object file, for a refresh commit rebased onto
a main that changed the same file while the run was going.

Every key only one side changed keeps that side's value; a key both sides
changed is merged key by key when both values are objects, and otherwise
keeps the run's value (the run wrote the freshness of the groups it fetched).
A key one side deleted and the other left alone is deleted.

Usage: merge_json_3way.py BASE MAIN RUN OUT
  BASE  the file as it was when the run started (the merge base)
  MAIN  main's file now
  RUN   the run's file
  OUT   where to write the merge (indent 1, sorted keys, like the pipeline)
"""
import json
import sys

_MISSING = object()


def merge(base, main, run):
    """The merged value, or _MISSING when the key should not be written."""
    if run == base:
        return main
    if main == base:
        return run
    if isinstance(main, dict) and isinstance(run, dict):
        base_d = base if isinstance(base, dict) else {}
        out = {}
        for key in sorted(set(main) | set(run) | set(base_d)):
            value = merge(base_d.get(key, _MISSING), main.get(key, _MISSING), run.get(key, _MISSING))
            if value is not _MISSING:
                out[key] = value
        return out
    return run


def _load(path):
    with open(path, encoding='utf-8') as f:
        text = f.read()
    return json.loads(text) if text.strip() else {}


def main(argv):
    if len(argv) != 5:
        sys.stderr.write(__doc__)
        return 2
    base, ours, run = (_load(p) for p in argv[1:4])
    merged = merge(base, ours, run)
    if merged is _MISSING:
        merged = {}
    with open(argv[4], 'w', encoding='utf-8') as f:
        json.dump(merged, f, indent=1, sort_keys=True)
        f.write('\n')
    return 0


if __name__ == '__main__':
    sys.exit(main(sys.argv))
