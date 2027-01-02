#!/usr/bin/env python3
"""CLAUDE.md must load whole, and everything it points to must exist.

A session reads only the first part of an instruction file that is too long.
CLAUDE.md had grown to 849,000 characters, of which about 75,000 were read,
so most of its rules never reached anyone (split 2027-01-02). New knowledge
goes in docs/guide/; see "How this file works" in CLAUDE.md.

Run: python3 -m unittest tests.test_claude_md
"""
import re
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
GUIDE = ROOT / 'docs' / 'guide'
CLAUDE_MD_MAX = 40_000
GUIDE_FILE_MAX = 60_000


class ClaudeMdTests(unittest.TestCase):
    def setUp(self):
        self.text = (ROOT / 'CLAUDE.md').read_text(encoding='utf-8')

    def test_it_loads_whole(self):
        self.assertLessEqual(
            len(self.text), CLAUDE_MD_MAX,
            'CLAUDE.md is too long to load whole: move the detail to docs/guide/')

    def test_it_pulls_in_no_other_file(self):
        # '@path' makes Claude Code load that file too, which brings the size back.
        outside_code = re.sub(r'```.*?```|`[^`]*`', '', self.text, flags=re.S)
        self.assertEqual(re.findall(r'(?:^|\s)@[\w./~-]+', outside_code), [])

    def test_every_guide_file_is_named(self):
        for path in GUIDE.rglob('*.md'):
            self.assertIn(path.name, self.text, f'{path.name} is not in CLAUDE.md')

    def test_every_guide_file_reads_in_one_go(self):
        for path in GUIDE.rglob('*.md'):
            size = len(path.read_text(encoding='utf-8'))
            self.assertLessEqual(size, GUIDE_FILE_MAX, f'split {path.name}')

    def test_every_path_it_names_exists(self):
        for name in set(re.findall(r'`([\w./-]+\.(?:md|py|sh|mjs|jsx?|css|json))`', self.text)):
            found = (ROOT / name).exists() or any(
                (base / name).exists() for base in (GUIDE, GUIDE / 'sources', ROOT / 'src' / 'components', ROOT / 'src'))
            self.assertTrue(found, f'CLAUDE.md names {name}, which does not exist')

    def test_links_between_guide_files_work(self):
        for path in GUIDE.rglob('*.md'):
            paragraphs = path.read_text(encoding='utf-8').split('\n\n')
            head = paragraphs[1]  # under the title: where the neighbors' notes are
            for name in re.findall(r'`((?:\.\./)?[\w-]+\.md)`', head):
                self.assertTrue((path.parent / name).exists(), f'{path.name} points to {name}')


if __name__ == '__main__':
    unittest.main()
