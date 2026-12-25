#!/usr/bin/env node
/**
 * UI check: opens the restaurant card and the map in the states that change
 * their layout, in light and dark, on a phone and on a computer, and fails on
 * the faults a unit test cannot see.
 *
 * Written 2026-12-22, after the late-posting note ("This area's health
 * department has published nothing newer than ...") sat half over the card's
 * grade header in dark mode for 25 days: the card's first box is pulled up
 * over the header (design B, 2026-11-27), the note's dark background was
 * see-through, and the green showed through its top half. Every test until
 * then read logic only, the note shows only for an area whose department
 * posts late, and no screenshot of design B had that note in dark mode.
 *
 * Rules (each finding names the state, theme, screen and element):
 *   overlap   a see-through box that sits over two different surfaces
 *             (the 2026-12-22 bug)
 *   spill     text that runs outside the screen or the card, or is cut off
 *             sideways by a box that does not end it with an ellipsis
 *   collide   text under other text, or under a button it is not part of
 *   contrast  text under WCAG AA against what is behind it (4.5:1, 3:1
 *             for large text): listed as a warning, never failed, since
 *             the grade colors' white text is under AA by design for now
 *
 * The card is opened through its #r/ link against made-up API answers
 * (FIXTURES below), with the clock set ahead so every big area reads as
 * posting late; the map runs on the committed public/data.js. Basemap tiles
 * are blocked: the check is about our own boxes and text.
 *
 *   node scripts/ux/ui_check.mjs [--out dir] [--only name] [--strict]
 *
 * --strict fails on warnings too. Screenshots of every state go to --out
 * (default /tmp/ui-check). Needs Playwright with Chromium; starts its own
 * Vite dev server. CI: .github/workflows/ui-check.yml.
 */
import { createRequire } from 'node:module';
import { spawn } from 'node:child_process';
import fs from 'node:fs';
import path from 'node:path';
import net from 'node:net';
import { fileURLToPath } from 'node:url';

const require = createRequire(import.meta.url);
const { chromium } = require('playwright');

const ROOT = path.resolve(path.dirname(fileURLToPath(import.meta.url)), '..', '..');
const args = process.argv.slice(2);
const arg = (name, fallback) => {
  const i = args.indexOf(name);
  return i >= 0 && args[i + 1] ? args[i + 1] : fallback;
};
const OUT = arg('--out', '/tmp/ui-check');
const ONLY = arg('--only', null);
const STRICT = args.includes('--strict');

// Every big area reads as posting late on this day (src/sourceLag.js)
const CLOCK = '2027-04-01T15:00:00Z';

const SCREENS = [
  { name: 'phone', viewport: { width: 390, height: 844 }, isMobile: true, hasTouch: true },
  { name: 'desktop', viewport: { width: 1280, height: 860 }, isMobile: false, hasTouch: false },
];
const THEMES = ['light', 'dark'];

// ---- Made-up records (no real place; ids are 16 hex digits like the real ones) ----

const line = (cat, tier, text) => [cat, tier, text];
const visit = (id, date, rs, v, extra = {}) => ({
  id, date, rs, os: rs, type: 'Routine Inspection', result: '', url: 'https://example.org/report', v, ...extra,
});

const base = {
  a: '100 Example St', c: 'Los Angeles', s: 'CA', z: '90012', m: 'Los Angeles',
  lt: 34.0522, ln: -118.2437, d: '2026-09-30', url: 'https://example.org/report',
  src: 'LA County Open Data',
};

const FIXTURES = {
  // A, the late-posting note first over the header, issue tiles
  'late-note': {
    rec: { ...base, i: 'fe00000000000001', n: 'Example Bakery', os: 96, rs: 96, ws: 96, vg: 'A',
      inf: ['equipment'], vs: [['Equipment needs repair', 'INFO']], ic: 3 },
    history: [
      visit('fe00000000000001_20260930', '2026-09-30', 96, [
        line('equipment_utensils', 'core', 'Reach-in cooler door gasket torn.'),
        line('general_cleanliness', 'core', 'Floor under the fryer has grease build-up.'),
      ]),
      visit('fe00000000000001_20260312', '2026-03-12', 98, [line('food_handling', 'core', 'Bulk bins not labeled.')]),
      visit('fe00000000000001_20250910', '2025-09-10', 100, []),
    ],
  },
  // A source note and the late-posting note together, follow-ups panel
  'source-note': {
    rec: { ...base, i: 'fe00000000000002', n: 'Example Deli', c: 'Riverhead', s: 'NY', z: '11901', m: '',
      lt: 40.9168, ln: -72.6620, os: 88, rs: 88, ws: 88, vg: 'B', inf: ['temperature', 'pests'],
      vs: [['Food held at unsafe temperature', 'CRITICAL']], ic: 2,
      src: 'Suffolk County Department of Health Services' },
    history: [
      visit('fe00000000000002_20260930', '2026-09-30', 88, [
        line('temperature_control', 'priority', 'Cooked rice held at 112 F on the steam table, discarded.'),
        line('pest_control', 'priority_foundation', 'Gap under the back door about half an inch wide.'),
        line('note', 'note', 'Discussed cooling methods with the person in charge.'),
      ]),
      visit('fe00000000000002_20250501', '2025-05-01', 92, [line('food_handling', 'core', 'Wiping cloths stored on the counter.')]),
    ],
    followups: [{ id: 'f1', date: '2026-10-08', status: 'violations_corrected', label: 'Violations corrected',
      report_url: 'https://example.org/followup', path: '/restaurant/example-deli-fe00000000000002' }],
  },
  // A school kitchen with a long name and address, a Corrected tag, no late note
  'long-name': {
    rec: { ...base, i: 'fe00000000000003', n: 'Example Unified School District Central Kitchen and Nutrition Services Annex Building', a: '12345 North Exampleton Boulevard Suite 1200 Building C', c: 'Exampleville', s: 'ZZ', z: '00000', m: '', lt: 34.2, ln: -118.4, os: 82, rs: 82, ws: 82, vg: 'B', k: 'school',
      fx: '2026-10-02', inf: ['hygiene', 'cleanliness', 'equipment', 'temperature'],
      vs: [['Handwashing sink blocked', 'WARNING'], ['Food contact surfaces dirty', 'WARNING']], ic: 1 },
    history: [visit('fe00000000000003_20260930', '2026-09-30', 82, [
      line('handwashing', 'priority_foundation', 'Handwashing sink in the prep area blocked by a cart of trays.'),
      line('food_handling', 'priority_foundation', 'Slicer not cleaned after use.'),
      line('temperature_control', 'priority', 'Milk cooler at 45 F.'),
    ])],
  },
  // C, no tiles: "What they found" is the first box over the header
  'no-tiles': {
    rec: { ...base, i: 'fe00000000000004', n: 'Example Grill', c: 'Exampleville', s: 'ZZ', m: '', lt: 34.1, ln: -118.3,
      os: 74, rs: 74, ws: 74, vg: 'C', inf: [], vs: [], ic: 2 },
    history: [
      visit('fe00000000000004_20260930', '2026-09-30', 74, [
        line('temperature_control', 'priority', 'Raw chicken at 50 F in the reach-in cooler.'),
        line('temperature_control', 'priority', 'Soup cooled overnight in a deep stock pot.'),
        line('food_handling', 'priority_foundation', 'No sanitizer test strips.'),
        line('general_cleanliness', 'core', 'Walk-in floor dirty.'),
      ]),
      visit('fe00000000000004_20250601', '2025-06-01', 90, []),
    ],
  },
  // F after a closure, then reopened; long findings and notes
  'closure': {
    rec: { ...base, i: 'fe00000000000005', n: 'Example Noodle House', os: 60, rs: 60, ws: 62, vg: 'F',
      inf: ['pests', 'sewage', 'temperature'], vs: [['Rodents or droppings found', 'CRITICAL'], ['Sewage backup', 'CRITICAL']],
      ro: '2026-10-03', ic: 4 },
    history: [
      visit('fe00000000000005_20260930', '2026-09-30', 60, [
        line('pest_control', 'priority', 'Approximately thirty mouse droppings on the dry storage shelving and under the three-compartment sink, a dead mouse in a glue trap behind the ice machine, and gnawed rice bags. Facility closed until pest control service is documented and the area is cleaned and sanitized.'),
        line('plumbing', 'priority', 'Floor drain backing up with sewage into the dish area.'),
        line('note', 'note', 'Operator voluntarily closed. Re-inspection scheduled once a pest control report is provided.'),
      ], { result: 'Closed' }),
      visit('fe00000000000005_20260415', '2026-04-15', 84, [line('food_handling', 'core', 'Scoop stored in the flour bin.')]),
    ],
    followups: [{ id: 'f2', date: '2026-10-03', status: 'cleared_to_reopen', label: 'Cleared to reopen',
      report_url: 'https://example.org/reopen', path: '/restaurant/example-noodle-house-fe00000000000005' }],
  },
  // An earlier record of a place that came back under another name: the
  // label is the first box over the header, a second linked record under it
  'earlier-record': {
    rec: { ...base, i: 'fe00000000000007', n: 'Example Pho Noodle Soup Grill', c: 'Exampleville', s: 'ZZ', m: '', lt: 34.3, ln: -118.5,
      d: '2025-01-22', os: 82, rs: 82, ws: 82, vg: 'B', inf: [], vs: [], ic: 1 },
    history: [visit('fe00000000000007_20250122', '2025-01-22', 82, [line('food_handling', 'core', 'Wiping cloths stored on the counter.')])],
    links: [
      { id: 'fe00000000000008', name: 'Example Pho Noodle Soup & Grill of Exampleville Heights', grade: 'F', date: '2026-09-29',
        first: '2025-01-22', otherFirst: '2025-09-19', path: '/restaurant/example-pho-fe00000000000008' },
      { id: 'fe00000000000009', name: 'Example Pho Noodles', grade: 'A', date: '2024-05-01',
        first: '2025-01-22', otherFirst: '2024-05-01', path: '/restaurant/example-pho-noodles-fe00000000000009' },
    ],
  },
  // The history read fails: "Couldn't load" boxes and Try again
  'history-failed': {
    rec: { ...base, i: 'fe00000000000006', n: 'Example Cafe', os: 93, rs: 93, ws: 93, vg: 'A', inf: [], vs: [], ic: 5,
      h: [['2026-09-30', 93], ['2026-02-02', 95]] },
    history: null,
  },
};

const STATES = [
  ...Object.keys(FIXTURES).map(key => ({ name: `card-${key}`, card: key })),
  { name: 'card-alert-popover', card: 'late-note', click: 'Alert' },
  { name: 'map-start', map: true },
  { name: 'map-located', map: true, geo: { latitude: 34.0478, longitude: -118.2551, accuracy: 20 } },
  // A restaurant page's "See nearby on the map": street level on the place,
  // its pin marked, the card closed, the link gone from the address bar
  { name: 'map-near', map: true, hash: `#near/${FIXTURES['late-note'].rec.i}/34.0522,-118.2437` },
];

// ---- In-page checks -----------------------------------------------------

/* Runs inside the page. Returns { findings, warnings }. */
function pageChecks({ rootSel, scroller, floatSel, skipSel, fixedToo = true }) {
  const root = document.querySelector(rootSel);
  if (!root) return { findings: [`no ${rootSel}`], warnings: [] };
  const findings = new Set();
  const warnings = new Set();
  const skip = el => !!(el.closest('[aria-hidden="true"]') || (skipSel && el.closest(skipSel)));
  const parse = c => {
    const m = /rgba?\(([^)]+)\)/.exec(c || '');
    if (!m) return null;
    const p = m[1].split(/[\s,/]+/).filter(Boolean).map(Number);
    return { r: p[0], g: p[1], b: p[2], a: p.length > 3 ? p[3] : 1 };
  };
  const bgOf = el => {
    const cs = getComputedStyle(el);
    if (cs.backgroundImage && cs.backgroundImage !== 'none') return { image: true };
    return parse(cs.backgroundColor) || { r: 0, g: 0, b: 0, a: 0 };
  };
  const name = el => {
    const t = (el.innerText || el.getAttribute('aria-label') || '').trim().replace(/\s+/g, ' ');
    return `<${el.tagName.toLowerCase()}> "${t.slice(0, 48)}${t.length > 48 ? '...' : ''}"`;
  };
  const clipRect = el => {
    // The part of el's box that can be seen: inside every clipping ancestor
    let r = el.getBoundingClientRect();
    let box = { l: r.left, t: r.top, r: r.right, b: r.bottom };
    for (let a = el.parentElement; a; a = a.parentElement) {
      const cs = getComputedStyle(a);
      if (/(hidden|clip|auto|scroll)/.test(cs.overflow + cs.overflowX + cs.overflowY)) {
        const ar = a.getBoundingClientRect();
        box = { l: Math.max(box.l, ar.left), t: Math.max(box.t, ar.top), r: Math.min(box.r, ar.right), b: Math.min(box.b, ar.bottom) };
      }
    }
    box = { l: Math.max(box.l, 0), t: Math.max(box.t, 0), r: Math.min(box.r, innerWidth), b: Math.min(box.b, innerHeight) };
    return box.r - box.l > 1 && box.b - box.t > 1 ? box : null;
  };
  const visible = el => {
    const cs = getComputedStyle(el);
    if (cs.visibility === 'hidden' || cs.display === 'none') return false;
    for (let a = el; a && a !== document.body; a = a.parentElement) {
      if (Number(getComputedStyle(a).opacity) === 0) return false;
    }
    const r = el.getBoundingClientRect();
    return r.width > 1 && r.height > 1;
  };
  const surfaceBelow = (el, x, y) => {
    const stack = document.elementsFromPoint(x, y);
    const i = stack.indexOf(el);
    if (i < 0) return null; // not hit there (pointer-events: none, a corner)
    for (const s of stack.slice(i + 1)) {
      if (el.contains(s)) continue;
      const bg = bgOf(s);
      if (bg.image || bg.a >= 0.999) return s;
    }
    return document.documentElement;
  };

  // overlap: a see-through box over two surfaces
  for (const el of root.querySelectorAll('*')) {
    if (skip(el) || !visible(el)) continue;
    // Scrolled, a button that floats over the content sits over whatever
    // passes under it: by design. Only the content that scrolls is checked.
    if (!fixedToo && scroller && !el.closest(scroller)) continue;
    const bg = bgOf(el);
    if (bg.image || !(bg.a > 0.001 && bg.a < 0.999)) continue;
    const box = clipRect(el);
    if (!box) continue;
    const inset = Math.min(10, (box.b - box.t) / 4, (box.r - box.l) / 4);
    const cx = (box.l + box.r) / 2;
    const cy = (box.t + box.b) / 2;
    const pts = [[cx, box.t + inset], [cx, box.b - inset], [box.l + inset, cy], [box.r - inset, cy]];
    const surfaces = new Set(pts.map(([x, y]) => surfaceBelow(el, x, y)).filter(Boolean));
    if (surfaces.size > 1) {
      const tag = s => (s === document.documentElement ? 'the page'
        : `<${s.tagName.toLowerCase()}${s.className && typeof s.className === 'string' ? ` .${s.className.split(/\s+/).slice(0, 3).join('.')}` : ''}>`);
      findings.add(`overlap: see-through ${name(el)} sits over ${[...surfaces].map(tag).join(' and ')}`);
    }
  }

  // Text boxes, one per line of each text node
  const texts = [];
  const walker = document.createTreeWalker(root, NodeFilter.SHOW_TEXT);
  for (let n = walker.nextNode(); n; n = walker.nextNode()) {
    if (!n.textContent.trim()) continue;
    const el = n.parentElement;
    if (!el || skip(el) || !visible(el)) continue;
    const range = document.createRange();
    range.selectNodeContents(n);
    for (const r of range.getClientRects()) {
      if (r.width < 2 || r.height < 2) continue;
      texts.push({ el, node: n, r });
    }
  }
  const rootRect = root.getBoundingClientRect();

  for (const t of texts) {
    // spill: off the screen or the root, or cut off sideways
    if (t.r.right > Math.min(rootRect.right, innerWidth) + 1.5 || t.r.left < Math.max(rootRect.left, 0) - 1.5) {
      let scrolls = false;
      for (let a = t.el; a && a !== root; a = a.parentElement) {
        const cs = getComputedStyle(a);
        if (/(auto|scroll)/.test(cs.overflowX) || cs.textOverflow === 'ellipsis') { scrolls = true; break; }
      }
      if (!scrolls) findings.add(`spill: ${name(t.el)} runs outside the ${rootSel === 'body' ? 'screen' : 'card'}`);
    }
    for (let a = t.el; a && a !== root.parentElement; a = a.parentElement) {
      const cs = getComputedStyle(a);
      if (/(auto|scroll)/.test(cs.overflowX)) break; // a rail that scrolls sideways
      if (!/(hidden|clip)/.test(cs.overflowX)) continue;
      const ar = a.getBoundingClientRect();
      if (t.r.right > ar.right + 1.5 || t.r.left < ar.left - 1.5) {
        if (cs.textOverflow !== 'ellipsis') findings.add(`spill: ${name(t.el)} is cut off sideways by ${name(a)}`);
      }
      break;
    }
  }

  // Visible part of each text line (inside scroll boxes and the screen)
  const seen = texts.map(t => {
    const box = clipRect(t.el);
    if (!box) return null;
    const l = Math.max(t.r.left, box.l), r = Math.min(t.r.right, box.r);
    const tp = Math.max(t.r.top, box.t), b = Math.min(t.r.bottom, box.b);
    return r - l > 2 && b - tp > 2 ? { ...t, v: { l, r, t: tp, b } } : null;
  }).filter(Boolean);
  const hit = (a, b, pad = 2) => a.l < b.r - pad && b.l < a.r - pad && a.t < b.b - pad && b.t < a.b - pad;

  // collide: text over text, or under a button it is not part of. Text that
  // an opaque box above it hides (an open popover) is covered, not collided.
  const covered = (a, b) => {
    const x = (Math.max(a.v.l, b.v.l) + Math.min(a.v.r, b.v.r)) / 2;
    const y = (Math.max(a.v.t, b.v.t) + Math.min(a.v.b, b.v.b)) / 2;
    const stack = document.elementsFromPoint(x, y);
    const at = el => stack.findIndex(s => s === el || s.contains(el));
    const ia = at(a.el), ib = at(b.el);
    if (ia < 0 || ib < 0) return false;
    const [top, bottom] = ia < ib ? [a.el, b.el] : [b.el, a.el];
    for (const s of stack.slice(Math.min(ia, ib), Math.max(ia, ib))) {
      if (s.contains(bottom)) continue;
      if (s === top || s.contains(top) || top.contains(s)) {
        const bg = bgOf(s);
        if (bg.image || bg.a >= 0.999) return true;
      }
    }
    return false;
  };
  for (let i = 0; i < seen.length; i++) {
    for (let j = i + 1; j < seen.length; j++) {
      const a = seen[i], b = seen[j];
      if (a.node === b.node || a.el.contains(b.el) || b.el.contains(a.el)) continue;
      // Scrolled, content passes under the floating buttons by design
      if (!fixedToo && scroller && (!a.el.closest(scroller) || !b.el.closest(scroller))) continue;
      if (hit(a.v, b.v) && !covered(a, b)) findings.add(`collide: ${name(a.el)} overlaps ${name(b.el)}`);
    }
  }
  const floats = floatSel ? [...document.querySelectorAll(floatSel)] : [];
  for (const f of floats) {
    if (!visible(f)) continue;
    const fr = f.getBoundingClientRect();
    const fb = { l: fr.left, r: fr.right, t: fr.top, b: fr.bottom };
    for (const t of seen) {
      if (f.contains(t.el)) continue;
      if (hit(t.v, fb)) findings.add(`collide: ${name(t.el)} sits under ${name(f)}`);
    }
  }

  // contrast: text against what is behind it
  const lum = c => {
    const ch = v => { v /= 255; return v <= 0.03928 ? v / 12.92 : ((v + 0.055) / 1.055) ** 2.4; };
    return 0.2126 * ch(c.r) + 0.7152 * ch(c.g) + 0.0722 * ch(c.b);
  };
  const over = (top, bottom) => ({
    r: top.r * top.a + bottom.r * (1 - top.a),
    g: top.g * top.a + bottom.g * (1 - top.a),
    b: top.b * top.a + bottom.b * (1 - top.a),
    a: 1,
  });
  const checked = new Set();
  for (const t of seen) {
    if (checked.has(t.el)) continue;
    checked.add(t.el);
    const cs = getComputedStyle(t.el);
    let fg = parse(cs.color);
    if (!fg) continue;
    let alpha = fg.a;
    for (let a = t.el; a && a !== document.documentElement; a = a.parentElement) alpha *= Number(getComputedStyle(a).opacity);
    const x = (t.v.l + t.v.r) / 2, y = (t.v.t + t.v.b) / 2;
    const stack = document.elementsFromPoint(x, y);
    let i = stack.indexOf(t.el);
    if (i < 0) i = stack.findIndex(s => s.contains(t.el));
    if (i < 0) continue;
    const layers = [];
    let baseColor = null;
    let unknown = false;
    for (const s of stack.slice(i)) {
      const bg = bgOf(s);
      if (bg.image) { unknown = true; break; }
      if (bg.a >= 0.999) { baseColor = bg; break; }
      if (bg.a > 0.001) layers.push(bg);
    }
    if (unknown) continue;
    let back = baseColor || { r: 255, g: 255, b: 255, a: 1 };
    for (const l of layers.reverse()) back = over(l, back);
    const text = over({ ...fg, a: alpha }, back);
    const L1 = lum(text), L2 = lum(back);
    const ratio = (Math.max(L1, L2) + 0.05) / (Math.min(L1, L2) + 0.05);
    const size = parseFloat(cs.fontSize);
    const bold = Number(cs.fontWeight) >= 700;
    const large = size >= 24 || (size >= 18.66 && bold);
    const need = large ? 3 : 4.5;
    const where = `${name(t.el)} (${size}px${bold ? ' bold' : ''})`;
    // Listed, never failed: the grade colors' white text (A green, C orange)
    // sits under AA by design for now, and a change to them is the owner's.
    if (ratio < need) warnings.add(`contrast: ${where} is ${ratio.toFixed(2)}:1 (WCAG AA wants ${need}:1)`);
  }
  return { findings: [...findings], warnings: [...warnings] };
}

// ---- Runner ---------------------------------------------------------------

function freePort() {
  return new Promise((resolve, reject) => {
    const s = net.createServer();
    s.listen(0, () => { const { port } = s.address(); s.close(() => resolve(port)); });
    s.on('error', reject);
  });
}

async function startVite() {
  const port = await freePort();
  const vite = spawn(path.join(ROOT, 'node_modules', '.bin', 'vite'), ['--port', String(port), '--strictPort'], {
    cwd: ROOT, stdio: ['ignore', 'ignore', 'inherit'], env: { ...process.env, NO_COLOR: '1' },
  });
  let exited = null;
  vite.on('exit', code => { exited = code; });
  const url = `http://localhost:${port}`;
  // Ready when it answers (its log line is colored on CI, so not read)
  for (let waited = 0; ; waited += 500) {
    if (exited !== null) throw new Error(`Vite exited ${exited}`);
    try {
      const res = await fetch(url);
      if (res.ok) break;
    } catch { /* not listening yet */ }
    if (waited > 60000) { vite.kill(); throw new Error('Vite did not start in 60 s'); }
    await new Promise(r => setTimeout(r, 500));
  }
  return { url, stop: () => vite.kill() };
}

async function mockApi(page) {
  await page.route('**/api/**', route => {
    const url = new URL(route.request().url());
    const m = /^\/api\/restaurants\/([^/]+)(\/history|\/followups|\/links)?$/.exec(url.pathname);
    const fx = m && Object.values(FIXTURES).find(f => f.rec.i === m[1]);
    const json = body => route.fulfill({ status: 200, contentType: 'application/json', body: JSON.stringify(body) });
    if (fx && !m[2]) return json(fx.rec);
    if (fx && m[2] === '/history') {
      return fx.history ? json(fx.history) : route.fulfill({ status: 503, body: 'busy' });
    }
    if (fx && m[2] === '/followups') return json(fx.followups || []);
    if (fx && m[2] === '/links') return json(fx.links || []);
    return route.fulfill({ status: 503, body: 'offline in the UI check' });
  });
  await page.route('https://tiles.openfreemap.org/**', route => route.abort());
  await page.route(/googletagmanager|google-analytics/, route => route.abort());
}

async function runState(browser, url, state, screen, theme) {
  const ctx = await browser.newContext({
    viewport: screen.viewport, isMobile: screen.isMobile, hasTouch: screen.hasTouch,
    deviceScaleFactor: 1, reducedMotion: 'reduce',
    ...(state.geo ? { geolocation: state.geo, permissions: ['geolocation'] } : {}),
  });
  await ctx.addInitScript(t => { try { localStorage.setItem('ds-theme', t); } catch { /* */ } }, theme);
  const page = await ctx.newPage();
  await page.clock.setFixedTime(new Date(CLOCK));
  await mockApi(page);
  const label = `${state.name} / ${theme} / ${screen.name}`;
  const out = { label, findings: [], warnings: [] };
  try {
    if (state.card) {
      const fx = FIXTURES[state.card];
      await page.goto(`${url}/#r/${fx.rec.i}`, { waitUntil: 'domcontentloaded' });
      await page.waitForSelector('[role=dialog]', { timeout: 30000 });
      // History and follow-ups (a failed read waits out its retries)
      await page.waitForTimeout(fx.history ? 1500 : 4500);
      if (state.click) {
        await page.locator('[role=dialog] button', { hasText: state.click }).first().click();
        await page.waitForTimeout(500);
      }
      const scroller = '[role=dialog] .overflow-y-auto';
      const steps = await page.evaluate(sel => {
        const s = document.querySelector(sel);
        return s ? Math.max(1, Math.ceil(s.scrollHeight / Math.max(1, s.clientHeight * 0.8))) : 1;
      }, scroller);
      for (let i = 0; i < Math.min(steps, 6); i++) {
        await page.evaluate(([sel, k]) => {
          const s = document.querySelector(sel);
          if (s) s.scrollTop = k * s.clientHeight * 0.8;
        }, [scroller, i]);
        await page.waitForTimeout(150);
        const shot = path.join(OUT, `${state.name}-${theme}-${screen.name}${i ? `-${i}` : ''}.png`);
        await page.screenshot({ path: shot });
        const res = await page.evaluate(pageChecks, {
          rootSel: '[role=dialog]',
          scroller,
          fixedToo: i === 0,
          // The Alert, Share and close row (not an open popover's buttons)
          floatSel: i === 0 && !state.click ? '[role=dialog] > div.absolute button' : null,
        });
        out.findings.push(...res.findings);
        out.warnings.push(...res.warnings);
      }
    } else {
      await page.goto(`${url}/${state.hash || ''}`, { waitUntil: 'domcontentloaded' });
      await page.waitForTimeout(state.geo ? 6000 : 4000);
      if (state.hash) {
        const left = await page.evaluate(() => ({ hash: location.hash, dialog: !!document.querySelector('[role=dialog]') }));
        if (left.hash) out.findings.push(`the link stayed in the address bar: ${left.hash}`);
        if (left.dialog) out.findings.push('a card opened; "See nearby" leaves the map in view');
      }
      await page.screenshot({ path: path.join(OUT, `${state.name}-${theme}-${screen.name}.png`) });
      const res = await page.evaluate(pageChecks, {
        rootSel: 'body',
        // The map's own canvas, markers and controls are MapLibre's drawing
        skipSel: '.maplibregl-canvas-container, .maplibregl-marker, .maplibregl-control-container, canvas',
      });
      out.findings.push(...res.findings);
      out.warnings.push(...res.warnings);
    }
  } catch (err) {
    out.findings.push(`error: ${err.message.split('\n')[0]}`);
  }
  out.findings = [...new Set(out.findings)];
  out.warnings = [...new Set(out.warnings)];
  await ctx.close();
  return out;
}

async function main() {
  fs.mkdirSync(OUT, { recursive: true });
  const server = await startVite();
  const browser = await chromium.launch();
  const results = [];
  try {
    for (const state of STATES) {
      if (ONLY && !state.name.includes(ONLY)) continue;
      for (const screen of SCREENS) {
        for (const theme of THEMES) {
          const r = await runState(browser, server.url, state, screen, theme);
          results.push(r);
          const mark = r.findings.length ? 'FAIL' : r.warnings.length ? 'warn' : 'ok';
          console.log(`${mark.padEnd(4)} ${r.label}`);
          for (const f of r.findings) console.log(`       ${f}`);
        }
      }
    }
  } finally {
    await browser.close();
    server.stop();
  }
  const warned = results.filter(r => r.warnings.length);
  if (warned.length) {
    console.log('\nWarnings (WCAG AA contrast, not failed):');
    const all = new Map();
    for (const r of warned) for (const w of r.warnings) all.set(w, (all.get(w) || []).concat(r.label));
    for (const [w, where] of all) console.log(`  ${w}  [${where.length} state(s), e.g. ${where[0]}]`);
  }
  const failed = results.filter(r => r.findings.length || (STRICT && r.warnings.length));
  fs.writeFileSync(path.join(OUT, 'results.json'), JSON.stringify(results, null, 2));
  console.log(`\n${results.length - failed.length} of ${results.length} states pass. Screenshots: ${OUT}`);
  if (process.env.GITHUB_STEP_SUMMARY) {
    const rows = results.map(r => `| ${r.label} | ${r.findings.length ? r.findings.map(f => f.replace(/\|/g, '/')).join('<br>') : 'ok'} | ${r.warnings.length} |`);
    fs.appendFileSync(process.env.GITHUB_STEP_SUMMARY,
      `## UI check\n\n| State | Findings | AA warnings |\n|---|---|---|\n${rows.join('\n')}\n`);
  }
  process.exit(failed.length ? 1 : 0);
}

main().catch(err => { console.error(err); process.exit(1); });
