#!/usr/bin/env python3
"""Write data/plain_words.txt: the lower-case words inspectors use, counted
over the Jev cache's violation lines (20 uses or more). A fetcher that keeps
a sentence only when every capitalised word in it is one of these (Wyoming
Department of Agriculture, `_wda_named`) leaves out a sentence that may name
a person. Run from the repository root; stdlib only."""
import collections
import glob
import gzip
import json
import re

MIN_USES = 20


def main():
    counts = collections.Counter()
    tok = re.compile(r'[A-Za-z]+')
    for path in sorted(glob.glob('data/jev_judgments/*.jsonl.gz')):
        with gzip.open(path, 'rt') as fh:
            for line in fh:
                try:
                    text = json.loads(line).get('t') or ''
                except ValueError:
                    continue
                for w in tok.findall(text):
                    if w.islower():
                        counts[w] += 1
    words = sorted(w for w, n in counts.items() if n >= MIN_USES and len(w) > 1)
    with open('data/plain_words.txt', 'w', encoding='utf-8') as fh:
        fh.write('# Built by scripts/plain_words.py from the Jev cache; see its docstring.\n')
        fh.write('\n'.join(words) + '\n')
    print(len(words))


if __name__ == '__main__':
    main()
