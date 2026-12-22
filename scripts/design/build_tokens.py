#!/usr/bin/env python3
"""Write the site's copies of the design tokens from the brand book's.

    python3 scripts/design/build_tokens.py           # write
    python3 scripts/design/build_tokens.py --check   # fail if a copy is stale

docs/design-system/tokens.json is the book's token file (colors by theme,
type, spacing, radii, sizes, shadows). The site reads two copies of it:

  src/tokens.css        CSS variables, `html.dark` for the night theme
  src/designTokens.js   the same colors as a JS object, for the map's canvas
                        and the pages built in functions/ and scripts/seo/

Change a value in the book (the Claude Design System, then its copy in
docs/design-system/), run this, and every screen follows. Standard library
only.
"""
import json
import os
import re
import sys

ROOT = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
BOOK = os.path.join(ROOT, 'docs', 'design-system')

CSS_HEAD = """/* DineScores design tokens for the site.
 *
 * Generated from docs/design-system/tokens.json (the brand book's tokens) by
 * scripts/design/build_tokens.py: do not edit by hand, change the book and
 * run the script. Each color is given twice: as written (for CSS and the
 * map's canvas) and as its red, green and blue (for Tailwind's opacity
 * classes, tailwind.config.js). `html.dark` is the site's night mode (the
 * moon / sun toggle); data-theme on an element pins one theme inside the
 * other (the map's brand pill is always dark).
 */
"""

JS_HEAD = """// DineScores design tokens as data.
//
// Generated from docs/design-system/tokens.json by
// scripts/design/build_tokens.py: do not edit by hand. The map's canvas
// (pins, donuts) and the pages built in functions/ and scripts/seo/ read
// these; components use the CSS variables in src/tokens.css through
// Tailwind's names (tailwind.config.js).
"""


def _rgb(value):
    h = value.lstrip('#')
    if len(h) == 3:
        h = ''.join(c * 2 for c in h)
    return ' '.join(str(int(h[i:i + 2], 16)) for i in (0, 2, 4))


def _colors(tokens):
    """[(name, light, dark)]: dark is the light value when the book gives one."""
    out = []
    for tok in tokens['color']['tokens']:
        value = tok['value']
        if isinstance(value, str):
            light, dark = value, value
        else:
            light = value['light']
            dark = value.get('dark') or light
        out.append((tok['name'], light, dark))
    return out


def build():
    with open(os.path.join(BOOK, 'tokens.json'), encoding='utf-8') as fh:
        tokens = json.load(fh)
    with open(os.path.join(BOOK, 'tokens.css'), encoding='utf-8') as fh:
        book_css = fh.read()
    colors = _colors(tokens)

    light = ['  --%s: %s;\n  --%s-rgb: %s;' % (n, l, n, _rgb(l)) for n, l, _ in colors]
    dark = ['  --%s: %s;\n  --%s-rgb: %s;' % (n, d, n, _rgb(d)) for n, l, d in colors if d != l]
    shadows = [line for line in book_css.split('\n') if line.strip().startswith('--shadow-')]
    # The book's third block: spacing, radii, sizes and font stacks
    scale = re.search(r'\n:root \{\n(.*?)\n\}\n', book_css, re.S).group(1)
    css = (CSS_HEAD
           + ':root, [data-theme="light"] {\n' + '\n'.join(light + shadows) + '\n}\n'
           + 'html.dark, [data-theme="dark"] {\n' + '\n'.join(dark) + '\n}\n'
           + ':root {\n' + scale + '\n}\n')

    def obj(pairs):
        return '{\n' + ''.join("  '%s': '%s',\n" % p for p in pairs) + '}'
    js = (JS_HEAD
          + '\nexport const LIGHT = ' + obj([(n, l) for n, l, _ in colors]) + ';\n'
          + '\n// Only what differs at night; read a color with tokenColor(name, dark)\n'
          + 'export const DARK = ' + obj([(n, d) for n, l, d in colors if d != l]) + ';\n'
          + '\nexport function tokenColor(name, dark = false) {\n'
          + '  return (dark && DARK[name]) || LIGHT[name];\n}\n'
          + '\n// The fill and the text color of each grade (and of a place with no\n'
          + '// letter yet). B is the one fill that takes dark text.\n'
          + "export const GRADE_FILL = { A: LIGHT['grade-a'], B: LIGHT['grade-b'], C: LIGHT['grade-c'], F: LIGHT['grade-f'] };\n"
          + "export const GRADE_UNRATED_FILL = LIGHT['grade-unrated'];\n"
          + "export const GRADE_INK = { A: LIGHT['on-dark'], B: LIGHT['on-light'], C: LIGHT['on-dark'], F: LIGHT['on-dark'] };\n"
          + '\nexport function gradeFill(grade) {\n  return GRADE_FILL[grade] || GRADE_UNRATED_FILL;\n}\n'
          + "\nexport function gradeInk(grade) {\n  return GRADE_INK[grade] || LIGHT['on-dark'];\n}\n")
    return {'src/tokens.css': css, 'src/designTokens.js': js}


def main(argv):
    check = '--check' in argv
    stale = []
    for rel, text in build().items():
        path = os.path.join(ROOT, rel)
        old = None
        if os.path.exists(path):
            with open(path, encoding='utf-8') as fh:
                old = fh.read()
        if old == text:
            continue
        if check:
            stale.append(rel)
        else:
            with open(path, 'w', encoding='utf-8') as fh:
                fh.write(text)
            print('wrote', rel)
    if stale:
        print('stale: %s (run python3 scripts/design/build_tokens.py)' % ', '.join(stale))
        return 1
    return 0


if __name__ == '__main__':
    sys.exit(main(sys.argv[1:]))
