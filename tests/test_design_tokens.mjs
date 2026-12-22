// The design tokens the site is drawn from (src/tokens.css for the app's
// stylesheet, src/designTokens.js for the map's canvas and the built pages)
// are generated from the brand book's copy in docs/design-system/. This fails
// when they are edited by hand or fall behind the book, and when a surface
// goes back to a color of its own.
import assert from 'node:assert/strict';
import { execFileSync } from 'node:child_process';
import fs from 'node:fs';
import path from 'node:path';
import { fileURLToPath } from 'node:url';
import { LIGHT, DARK, GRADE_FILL, GRADE_INK, gradeFill, gradeInk, tokenColor } from '../src/designTokens.js';
import { renderPage, gradeBadge } from '../functions/_lib/seo.js';

const ROOT = path.resolve(path.dirname(fileURLToPath(import.meta.url)), '..');
const read = file => fs.readFileSync(path.join(ROOT, file), 'utf8');
let failed = 0;
function test(name, fn) {
  try { fn(); console.log(`ok - ${name}`); } catch (err) { failed += 1; console.error(`not ok - ${name}\n${err.stack}`); }
}

// WCAG relative luminance and contrast of two #rrggbb colors.
const lum = hex => {
  const [r, g, b] = [1, 3, 5].map(i => parseInt(hex.slice(i, i + 2), 16) / 255)
    .map(c => (c <= 0.03928 ? c / 12.92 : ((c + 0.055) / 1.055) ** 2.4));
  return 0.2126 * r + 0.7152 * g + 0.0722 * b;
};
const contrast = (a, b) => { const [hi, lo] = [lum(a), lum(b)].sort((x, y) => y - x); return (hi + 0.05) / (lo + 0.05); };

test('src/tokens.css and src/designTokens.js are what the book generates', () => {
  execFileSync('python3', ['scripts/design/build_tokens.py', '--check'], { cwd: ROOT, stdio: 'pipe' });
});

test('the tokens module carries the book\'s values', () => {
  const book = JSON.parse(read('docs/design-system/tokens.json'));
  const flat = JSON.stringify(book).toLowerCase();
  for (const value of [...Object.values(LIGHT), ...Object.values(DARK)]) {
    assert.ok(flat.includes(value.toLowerCase()), `${value} is not a color of the book`);
  }
  assert.equal(tokenColor('ink', true), DARK.ink);
  assert.equal(tokenColor('brand', true), LIGHT.brand, 'one teal, day and night');
});

test('grade fills: white text held to 3:1, B the one fill with dark text, fills clearly apart', () => {
  for (const g of ['A', 'C', 'F']) {
    assert.equal(GRADE_INK[g], LIGHT['on-dark']);
    assert.ok(contrast(GRADE_FILL[g], GRADE_INK[g]) >= 3, `white on ${g} is under 3:1`);
  }
  assert.equal(GRADE_INK.B, LIGHT['on-light']);
  assert.ok(contrast(GRADE_FILL.B, GRADE_INK.B) >= 4.5);
  assert.equal(gradeFill('?'), LIGHT['grade-unrated']);
  assert.equal(gradeInk('?'), LIGHT['on-dark']);
  // Orange must not read as the red (owner, 2026-12-22): a darker orange
  // that reached 4.5:1 with white did.
  assert.ok(contrast(GRADE_FILL.C, GRADE_FILL.F) >= 1.3, 'C and F fills are too close');
});

test('the built pages take their palette from the tokens, with the app\'s light and dark choice', () => {
  const page = renderPage({ title: 't', description: 'd', path: '/x/', body: gradeBadge('C', 74) });
  const css = page.match(/<style>([\s\S]*?)<\/style>/)[1];
  for (const [name, value] of Object.entries(LIGHT)) assert.ok(css.includes(`--${name}:${value}`), `--${name} missing`);
  assert.ok(css.includes(`html.dark{color-scheme:dark;--page:${DARK.page}`));
  assert.ok(!/prefers-color-scheme/.test(css), 'the theme is the html.dark class, as on the map');
  assert.ok(page.indexOf("localStorage.getItem('ds-theme')") < page.indexOf('<style>'), 'the theme is set before the styles');
  assert.ok(css.includes('.g-C{background:var(--grade-c)}') && css.includes('.g-B{background:var(--grade-b);color:var(--on-light)}'));
  // No color of the page's own: every hex in the stylesheet is a token's
  // (the variable block) and nothing else.
  const own = css.replace(/:root\{[^}]*\}/, '').replace(/html\.dark\{[^}]*\}/, '').match(/#[0-9a-f]{3,8}\b/gi) || [];
  assert.deepEqual(own, [], `colors outside the tokens: ${own.join(', ')}`);
  assert.ok(css.includes('font-family:"Inter Variable"') && css.includes('url(/fonts/inter-latin-wght-normal.woff2)'));
  for (const font of ['inter-latin-wght-normal.woff2', 'bricolage-grotesque-latin-wght-normal.woff2']) {
    assert.ok(fs.existsSync(path.join(ROOT, 'static/fonts', font)), `static/fonts/${font} is missing`);
  }
});

test('components use the token names, never a palette color of their own', () => {
  const dir = path.join(ROOT, 'src');
  const files = [];
  (function walk(d) {
    for (const entry of fs.readdirSync(d, { withFileTypes: true })) {
      const p = path.join(d, entry.name);
      if (entry.isDirectory()) { if (entry.name !== 'basemap') walk(p); } else if (/\.jsx$/.test(entry.name)) files.push(p);
    }
  }(dir));
  const palette = /\b(?:bg|text|border|ring|fill|stroke|from|to|via|divide|outline|decoration|shadow)-(?:slate|gray|zinc|neutral|stone|red|orange|amber|yellow|lime|green|emerald|teal|cyan|sky|blue|indigo|violet|purple|fuchsia|pink|rose)-\d{2,3}\b/g;
  const found = [];
  for (const file of files) {
    for (const m of fs.readFileSync(file, 'utf8').match(palette) || []) found.push(`${path.relative(ROOT, file)}: ${m}`);
  }
  assert.deepEqual(found, [], `Tailwind palette classes in components:\n${found.join('\n')}`);
});

if (failed) { console.error(`${failed} failed`); process.exit(1); }
console.log('all passed');
