"""The refresh workflow's "List the inspections already stored" step.

It reads public/data.js before any fetch. On 2026-12-12 the first counted
reopenings (an `h` entry `[date, 70, 'r']`) reached data.js with San Mateo
County's backfill, and the step's `for d, _ in h` failed every refresh run
after it. This runs the step's own Python on a small data.js.
"""
import json
import os
import re
import tempfile
import textwrap
import unittest

WORKFLOW = os.path.join(os.path.dirname(__file__), '..', '.github', 'workflows',
                        'refresh-data.yml')


def _step_code():
    text = open(WORKFLOW).read()
    m = re.search(r"name: List the inspections already stored with details"
                  r".*?python3 - <<'EOF'\n(.*?)\n\s*EOF\n", text, re.S)
    assert m, 'step not found in refresh-data.yml'
    return textwrap.dedent(m.group(1))


class KnownInspectionsStepTest(unittest.TestCase):
    def test_reopening_entries_do_not_break_the_step(self):
        from datetime import date, timedelta
        today = date.today()
        d1 = (today - timedelta(days=3)).isoformat()
        d2 = (today - timedelta(days=10)).isoformat()
        old = (today - timedelta(days=200)).isoformat()
        records = [
            {'i': 'aaa', 'd': d1, 'h': [[d1, 70, 'r'], [d2, 62], [old, 90]]},
            {'i': 'bbb', 'd': d2},
            {'i': 'ccc', 'd': d1, 'h': [[d1, 95]]},
        ]
        with tempfile.TemporaryDirectory() as tmp:
            os.makedirs(os.path.join(tmp, 'public'))
            with open(os.path.join(tmp, 'public', 'data.js'), 'w') as f:
                f.write('window.DATA = ' + json.dumps(records) + ';\n')
            out = os.path.join(tmp, 'known.tsv')
            code = _step_code().replace('/tmp/known_inspections.tsv', out)
            cwd = os.getcwd()
            os.chdir(tmp)
            try:
                exec(compile(code, 'refresh-data step', 'exec'), {})
            finally:
                os.chdir(cwd)
            rows = sorted(open(out).read().split('\n'))
        rows = [r for r in rows if r]
        # The reopening has no report of its own and is never "known"; the
        # 200-day-old visit is outside the 60-day list.
        self.assertEqual(rows, sorted([f'aaa\t{d2}', f'bbb\t{d2}', f'ccc\t{d1}']))


if __name__ == '__main__':
    unittest.main()
