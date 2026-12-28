// The closures pages (/closures/, functions/_lib/closures.js) on the real
// SQL, in node:sqlite: node tests/test_closures.mjs (no network, no D1).
import assert from 'node:assert/strict';
import { d1, pipelineSql } from './d1_sqlite.mjs';
import {
  buildEntries, visitLetter, isClosureVisit, closuresSitemap, MIN_INDEXED, readCityLows, visitReasonHtml,
} from '../functions/_lib/closures.js';
import { handleGet } from '../functions/closures/[[path]].js';
import { handleGet as sitemapGet } from '../functions/sitemaps/[file].js';
import { renderRestaurant } from '../functions/restaurant/[slug].js';

let passed = 0;
async function test(name, fn) {
  try { await fn(); passed += 1; } catch (e) { console.error(`FAIL ${name}`); throw e; }
}

const ago = n => new Date(Date.now() - n * 86400000).toISOString().slice(0, 10);
const agoIso = n => new Date(Date.now() - n * 86400000).toISOString();

function setup() {
  const db = d1();
  db.exec(pipelineSql('D1_SCHEMA_SQL'));
  db.exec(pipelineSql('D1_FOLLOWUP_SCHEMA_SQL'));
  db.exec(pipelineSql('D1_RECENT_LOWS_SCHEMA_SQL'));
  const place = (id, name, { city = 'Dallas', state = 'TX', rd, rs, ws, vg, summaries = '[]' }) => db.sqlite.prepare(
    `INSERT INTO restaurants (id, name, address, city, state, inspection_date, risk_score, weighted_score,
       vetted_grade, summaries, infractions, source) VALUES (?, ?, '1 Main St', ?, ?, ?, ?, ?, ?, ?, '[]', 'Dallas Code Compliance')`
  ).run(id, name, city, state, rd, rs, ws, vg, summaries);
  const visit = (iid, rid, d, score, { type = 'Routine', results = '', lines = [], added = agoIso(0), low = true, city = 'Dallas', state = 'TX' } = {}) => {
    db.sqlite.prepare(`INSERT INTO inspections (id, restaurant_id, inspection_date, risk_score, inspection_type, results, violations, source_url)
      VALUES (?, ?, ?, ?, ?, ?, ?, '')`).run(iid, rid, d, score, type, results, JSON.stringify(lines));
    if (low) db.sqlite.prepare('INSERT INTO recent_lows VALUES (?, ?, ?, ?, ?, ?)').run(iid, rid, city, state, d, added);
  };
  place('a000000000000001', 'Taco Spot', { rd: ago(5), rs: 60, ws: 66, vg: 'F' });
  visit('i1', 'a000000000000001', ago(5), 60, { results: 'Closed', lines: [['pest_control', 'priority', 'Live roaches observed under the prep sink.']] });
  db.sqlite.prepare("INSERT INTO inspection_followups VALUES ('f000000000000000000000001', 'a000000000000001', ?, 'cleared_to_reopen', 'https://x.test')").run(ago(3));
  place('a000000000000002', 'Burger Barn', { rd: ago(2), rs: 95, ws: 85, vg: 'B' });
  visit('i2', 'a000000000000002', ago(20), 62, { added: agoIso(20), lines: [['temperature', 'priority', 'Chicken held at 50 F in the walk-in cooler.']] });
  visit('i2b', 'a000000000000002', ago(2), 95, { low: false });
  place('a000000000000003', 'Noodle House', { rd: ago(1), rs: 74, ws: 74, vg: 'C' });
  visit('i3', 'a000000000000003', ago(1), 74);
  place('a000000000000004', 'Roach Cafe', { rd: ago(6), rs: 92, ws: 90, vg: 'F' });
  visit('i4', 'a000000000000004', ago(6), 92, { added: agoIso(6), lines: [['pest_control', 'priority', 'Live cockroach seen on the dish rack.']] });
  place('a000000000000005', 'Old Diner', { rd: ago(40), rs: 40, ws: 40, vg: 'F' });
  visit('i5', 'a000000000000005', ago(40), 40, { added: agoIso(40) });
  place('a000000000000006', 'Peach Grill', { city: 'Dallas', state: 'GA', rd: ago(4), rs: 50, ws: 50, vg: 'F' });
  visit('i6', 'a000000000000006', ago(4), 50, { state: 'GA' });
  place('a000000000000007', 'Fine Grill', { rd: ago(8), rs: 65, ws: 65, vg: 'F' });
  visit('i7', 'a000000000000007', ago(8), 65, { results: 'Fail without Closure', added: agoIso(8) });
  place('a000000000000008', 'Lone Diner', { city: 'Plano', rd: ago(3), rs: 72, ws: 72, vg: 'C' });
  visit('i8', 'a000000000000008', ago(3), 72, { city: 'Plano' });
  return db;
}

const CITIES = { TX: { dallas: 'Dallas', plano: 'Plano' }, GA: { dallas: 'Dallas' } };
const ASSETS = {
  async fetch(url) {
    const m = String(url).match(/\/inspections\/([a-z]{2})\/cities\.json$/);
    const body = m && CITIES[m[1].toUpperCase()];
    return body
      ? new Response(JSON.stringify(body), { headers: { 'Content-Type': 'application/json' } })
      : new Response('no', { status: 404, headers: { 'Content-Type': 'text/html' } });
  },
};

async function get(path, db = setup()) {
  const request = new Request(`https://dinescores.com${path}`, { headers: { Accept: 'text/html' } });
  const segs = path.replace(/^\/closures\/?/, '').split('/').filter(Boolean);
  const res = await handleGet({ request, params: segs.length ? { path: segs } : {}, env: { DB: db, ASSETS } });
  return { res, html: res.status === 200 ? await res.text() : '' };
}

await test("a visit's letter: its score, and the record's text cap for the graded visit", () => {
  const base = { d: ago(2), rd: ago(2), vs: 92, rs: 92, ws: 90, vg: 'F' };
  assert.equal(visitLetter(base), 'F', 'live pests make the 92 an F');
  assert.equal(visitLetter({ ...base, d: ago(9) }), 'A', 'an older visit keeps its score');
  assert.equal(visitLetter({ ...base, vg: 'F', ws: 65 }), 'A', 'an F from the blend is not a cap on the visit');
  assert.equal(visitLetter({ d: ago(9), rd: ago(2), vs: 74 }), 'C');
  assert.ok(isClosureVisit({ vres: 'Closed by COA', vs: 60 }));
  assert.ok(isClosureVisit({ vres: 'Fail with Closure', vs: 60 }));
  assert.ok(!isClosureVisit({ vres: 'Fail without Closure', vs: 60 }));
  assert.ok(!isClosureVisit({ vres: 'Closed', vs: 85 }), 'never on a visit that is not an F');
  assert.ok(!isClosureVisit({ vres: 'Reopened', vtype: 'Reopening', vs: 60 }));
});

await test('entries: one per place and day, the worst report, newest first', () => {
  const rows = [
    { id: 'b000000000000001', name: 'X', d: ago(3), vs: 75, rd: ago(3), rs: 75 },
    { id: 'b000000000000001', name: 'X', d: ago(3), vs: 66, rd: ago(3), rs: 66, vres: 'Closed' },
    { id: 'b000000000000002', name: 'Y', d: ago(1), vs: 85, rd: ago(1), rs: 85 },
    { id: 'b000000000000003', name: 'Z', d: ago(2), vs: 70, vtype: 'Reopening', rd: ago(2), rs: 70 },
  ];
  const e = buildEntries(rows);
  assert.deepEqual(e.map(x => [x.row.name, x.kind]), [['Z', 'reopened'], ['X', 'closed']]);
});

await test('the city page lists closures, F and C visits of the last 30 days, with findings', async () => {
  const { res, html } = await get('/closures/tx/dallas/');
  assert.equal(res.status, 200);
  assert.match(res.headers.get('Cache-Control'), /max-age=\d+/);
  assert.ok(html.includes('<link rel="canonical" href="https://dinescores.com/closures/tx/dallas/">'));
  assert.ok(!html.includes('noindex'), 'enough on it to be indexed');
  for (const name of ['Taco Spot', 'Burger Barn', 'Noodle House', 'Roach Cafe', 'Fine Grill']) assert.ok(html.includes(name), name);
  assert.ok(!html.includes('Old Diner'), 'older than 30 days');
  assert.ok(!html.includes('Peach Grill'), "Dallas GA is another city");
  assert.ok(!html.includes('Lone Diner'), 'Plano is another city');
  assert.ok(html.includes('Closed by the health department <span class="mut">(1)</span>'));
  assert.ok(html.includes('Failing grades (F, Avoid) <span class="mut">(3)</span>'));
  assert.ok(html.includes('Warning grades (C, Warning) <span class="mut">(1)</span>'));
  assert.ok(html.includes('Live roaches observed under the prep sink'));
  assert.ok(html.includes('Cleared to reopen'), 'the reopening after the closure');
  assert.ok(/Inspected again [^<]*: now graded B/.test(html), 'Burger Barn has been inspected since');
  assert.equal((html.match(/class="tag tag-new"/g) || []).length, 3, 'three came in this week');
  assert.ok(html.includes('/restaurant/taco-spot-a000000000000001'));
  assert.ok(html.includes('/inspections/tx/dallas/'), 'links the city page');
  assert.ok(html.includes('"@type":"CollectionPage"'));
});

await test('a city with little on it is noindex; an unknown city is a 404', async () => {
  const { html } = await get('/closures/tx/plano/');
  assert.ok(html.includes('Lone Diner'));
  assert.ok(html.includes('noindex'), `under ${MIN_INDEXED} visits`);
  assert.equal((await get('/closures/tx/nowhere/')).res.status, 404);
  assert.equal((await get('/closures/zz/')).res.status, 404);
  assert.equal((await get('/closures/tx/dallas/extra/')).res.status, 404);
});

await test('addresses are lower case with a trailing slash', async () => {
  for (const path of ['/closures/TX/Dallas', '/closures/tx/dallas', '/closures/TX/']) {
    const { res } = await get(path);
    assert.equal(res.status, 301, path);
    assert.match(res.headers.get('Location'), /^\/closures\/tx\/(dallas\/)?$/);
  }
});

await test('the state and country pages link the cities', async () => {
  const state = await get('/closures/tx/');
  assert.equal(state.res.status, 200);
  assert.ok(state.html.includes('href="/closures/tx/dallas/"'));
  assert.ok(state.html.includes('href="/closures/tx/plano/"'));
  const hub = await get('/closures/');
  assert.equal(hub.res.status, 200);
  assert.ok(hub.html.includes('Latest closures') && hub.html.includes('Taco Spot'));
  assert.ok(!hub.html.includes('Fine Grill'), 'a failed visit with no closure is not a closure');
  assert.ok(hub.html.includes('href="/closures/tx/dallas/"') && hub.html.includes('href="/closures/ga/dallas/"'));
  assert.ok(hub.html.includes('href="/closures/tx/"'));
});

await test('the sitemap lists the pages with enough on them', async () => {
  const db = setup();
  const res = await sitemapGet({ params: { file: 'closures.xml' }, env: { DB: db, ASSETS }, request: new Request('https://dinescores.com/sitemaps/closures.xml') });
  const xml = await res.text();
  assert.ok(xml.includes('<loc>https://dinescores.com/closures/</loc>'));
  assert.ok(xml.includes('<loc>https://dinescores.com/closures/tx/</loc>'));
  assert.ok(xml.includes('<loc>https://dinescores.com/closures/tx/dallas/</loc>'));
  assert.ok(!xml.includes('/closures/tx/plano/'), 'one visit: noindex, so not in the sitemap');
  const none = closuresSitemap([{ state: 'TX', city: 'Waco', n: 9, latest: ago(1) }], { TX: {} }, ago(0));
  assert.ok(!none.includes('/waco/'), 'no city page, no closures page');
});

await test('reads go through recent_lows indexes and primary keys, never a scan', () => {
  const db = setup();
  let sql = '';
  const spy = { prepare: s => { sql = s; return { bind: () => ({ all: async () => ({ results: [] }) }) }; } };
  readCityLows(spy, 'TX', 'Dallas', ago(30));
  const plan = db.sqlite.prepare(`EXPLAIN QUERY PLAN ${sql}`).all('TX', 'Dallas', ago(30)).map(p => p.detail);
  assert.ok(plan.some(p => /idx_recent_lows_place/.test(p)), plan.join(' | '));
  assert.ok(!plan.some(p => /^SCAN (i|r)\b/.test(p)), plan.join(' | '));
});

await test('a restaurant page with a recent C or F links its closures page, and carries the follow form', () => {
  const row = {
    id: 'a000000000000003', name: 'Noodle House', address: '1 Main St', city: 'Dallas', state: 'TX',
    inspection_date: ago(1), risk_score: 74, weighted_score: 74, vetted_grade: 'C', summaries: '[]', source: 'Dallas',
  };
  const page = renderRestaurant(row, [], { dallas: 'Dallas' });
  assert.ok(page.includes('href="/closures/tx/dallas/"'));
  assert.ok(page.includes('id="follow-form"') && page.includes('data-restaurant="a000000000000003"'));
  const clean = renderRestaurant({ ...row, risk_score: 96, weighted_score: 96, vetted_grade: 'A' }, [], { dallas: 'Dallas' });
  assert.ok(!clean.includes('/closures/'), 'an A does not');
  const old = renderRestaurant({ ...row, inspection_date: ago(60) }, [], { dallas: 'Dallas' });
  assert.ok(!old.includes('/closures/'), 'nor an old C');
});

await test('an F visit at 70 or more says why, from its own record', () => {
  const row = { d: '2026-12-22', rd: '2026-12-22', vs: 89, rs: 89, ws: 89, vg: 'F', vres: '', vlines: '[]',
    summaries: JSON.stringify([{ text: 'Roaches found' }]) };
  assert.equal(visitReasonHtml({ letter: 'F', row }), '<span class="why">Why F: Live pests or droppings recorded</span>');
  // an older visit does not borrow the record's summaries
  assert.equal(visitReasonHtml({ letter: 'F', row: { ...row, d: '2026-11-01' } }), '');
  assert.ok(visitReasonHtml({ letter: 'F', row: { ...row, summaries: '[]', vres: 'Fail' } }).includes('Failed inspection'));
  assert.equal(visitReasonHtml({ letter: 'F', row: { ...row, vs: 62 } }), '', 'the score says it');
  assert.equal(visitReasonHtml({ letter: 'C', row: { ...row, vs: 74 } }), '');
});

console.log(`test_closures: ${passed} passed`);
