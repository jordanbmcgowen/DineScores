// Records at one address under close names, and folded ids:
// node tests/test_place_links.mjs. No network; node:sqlite stands in for D1.
import assert from 'node:assert/strict';
import { DatabaseSync } from 'node:sqlite';
import { describeLinks, isEarlier, EARLIER_AFTER_DAYS } from '../src/placeLinks.js';
import { readPlaceLinks, placeLinksHtml, mergedInto } from '../functions/_lib/place_links.js';
import { handleGet as linksGet } from '../functions/api/restaurants/[id]/links.js';
import { onRequestGet as detailGet } from '../functions/api/restaurants/[id].js';
import { getRestaurant } from '../functions/_lib/public_api.js';
import { handleGet as pageGet, renderRestaurant } from '../functions/restaurant/[slug].js';

let passed = 0;
async function test(name, fn) {
  try { await fn(); passed += 1; } catch (e) { console.error(`FAIL ${name}`); throw e; }
}
const NOW = Date.parse('2026-12-25T00:00:00Z');
const [A, B, C, OLD] = ['a', 'b', 'c', 'd'].map(x => x.repeat(16));

function makeDb({ links = true } = {}) {
  const sqlite = new DatabaseSync(':memory:');
  sqlite.exec(`
CREATE TABLE restaurants (id TEXT PRIMARY KEY, name TEXT, address TEXT, city TEXT, state TEXT, zip TEXT, lat REAL, lng REAL,
  metro TEXT, inspection_date TEXT, original_score INTEGER, risk_score INTEGER, weighted_score INTEGER, vetted_grade TEXT,
  infractions TEXT, summaries TEXT, inspection_count INTEGER, source TEXT, source_url TEXT, updated_at TEXT, kind TEXT);
CREATE TABLE inspections (id TEXT PRIMARY KEY, restaurant_id TEXT, inspection_date TEXT, risk_score INTEGER, original_score INTEGER,
  inspection_type TEXT, results TEXT, violations TEXT, source_id TEXT, source_url TEXT);
CREATE INDEX idx_inspections_restaurant ON inspections(restaurant_id, inspection_date DESC);
CREATE TABLE restaurant_redirects (old_id TEXT PRIMARY KEY, new_id TEXT, reason TEXT, created_at TEXT);
INSERT INTO restaurant_redirects VALUES ('${OLD}', '${B}', 'respelled', '');`);
  const add = sqlite.prepare(`INSERT INTO restaurants (id,name,address,city,state,zip,inspection_date,risk_score,weighted_score,
    vetted_grade,infractions,summaries,inspection_count,source,source_url) VALUES (?,?,'7927 Forest Ln Ste B','Dallas','TX','75230',?,?,?,?,'[]','[]',1,'Dallas Health Dept','')`);
  add.run(A, 'I Love Pho Noodle Soup Grill', '2025-01-22', 60, 60, 'F');
  add.run(B, 'I Luv Pho Noodle Soup & Grill', '2026-09-29', 74, 73, 'F');
  add.run(C, 'I Luv Pho', '2026-12-04', 84, 84, 'F');
  if (links) {
    sqlite.exec(`CREATE TABLE place_links (restaurant_id TEXT, other_id TEXT, first_day TEXT, other_first_day TEXT, updated_at TEXT,
      PRIMARY KEY (restaurant_id, other_id));
INSERT INTO place_links VALUES ('${A}','${B}','2025-01-22','2025-09-19',''), ('${B}','${A}','2025-09-19','2025-01-22',''),
  ('${B}','${C}','2025-09-19','2026-12-04',''), ('${C}','${B}','2026-12-04','2025-09-19','');`);
  }
  return {
    async batch(list) { return Promise.all(list.map(s => s.all())); },
    prepare(sql) {
      const st = sqlite.prepare(sql);
      let args = [];
      const api = {
        bind(...a) { args = a; return api; },
        async all() { return { results: st.all(...args).map(r => ({ ...r })) }; },
        async first() { const r = st.get(...args); return r ? { ...r } : null; },
      };
      return api;
    },
  };
}
const ctx = (path, params, env) => ({ request: new Request(`https://dinescores.com${path}`), params, env, waitUntil() {} });

await test('an earlier record: 18 quiet months, before the other began', () => {
  assert.equal(EARLIER_AFTER_DAYS, 548);
  assert.ok(isEarlier('2025-01-22', '2025-09-19', NOW));
  assert.ok(!isEarlier('2025-01-22', '2025-01-10', NOW), 'the two overlap');
  assert.ok(!isEarlier('2026-09-29', '2026-12-04', NOW), 'inspected in September');
  assert.ok(!isEarlier('2025-01-22', '2025-09-19', Date.parse('2026-06-01T00:00:00Z')), 'sixteen months');
  assert.ok(!isEarlier('', '2025-09-19', NOW));
  assert.deepEqual(describeLinks('2025-01-22', null, NOW), { newer: null, others: [] });
});

await test('Forest Lane: the first record is labeled, the other two link to each other', async () => {
  const db = makeDb();
  const row = async id => db.prepare('SELECT * FROM restaurants WHERE id = ?').bind(id).first();
  const html = async id => placeLinksHtml(await row(id), await readPlaceLinks(db, id), () => '', NOW);
  const first = await html(A);
  assert.match(first, /<strong>Earlier record at this address\.<\/strong>/);
  assert.match(first, /I Luv Pho Noodle Soup &amp; Grill<\/a>, last inspected Sep 29, 2026 \(grade F\)/);
  assert.match(first, new RegExp(`href="/restaurant/i-luv-pho-noodle-soup-and-grill-${B}"`));
  const second = await html(B);
  assert.ok(!/Earlier record at this address/.test(second));
  assert.match(second, /I Love Pho Noodle Soup Grill<\/a>, an earlier record with a similar name, last inspected Jan 22, 2025/);
  assert.match(second, /I Luv Pho<\/a>, a separate record with a similar name/);
  assert.ok(!/same (restaurant|owner|business)/i.test(first + second), 'the department does not say they are one business');
  // inspected again: the label comes off by itself
  const back = { ...(await row(A)), inspection_date: '2026-12-20' };
  assert.ok(!/Earlier record at/.test(placeLinksHtml(back, await readPlaceLinks(db, A), () => '', NOW)));
});

await test('the page shows the note, and nothing without a link or the table', async () => {
  const db = makeDb();
  const row = await db.prepare('SELECT * FROM restaurants WHERE id = ?').bind(A).first();
  const page = renderRestaurant(row, [], null, [], [], [], null, await readPlaceLinks(db, A));
  assert.match(page, /Earlier record at this address/);
  assert.ok(!/Earlier record|Also at this address/.test(renderRestaurant(row, [], null)));
  assert.deepEqual(await readPlaceLinks(makeDb({ links: false }), A), []);
  assert.equal(placeLinksHtml({ ...row, name: 'x' }, [{ id: B, name: '<script>', date: '2026-01-01', first: '', otherFirst: '', path: '/r' }]).includes('<script>'), false);
});

await test('the card reads the links; a bad id is refused', async () => {
  const env = { DB: makeDb() };
  const res = await linksGet(ctx(`/api/restaurants/${A}/links`, { id: A }, env));
  const body = await res.json();
  assert.deepEqual(body.map(l => [l.id, l.name, l.grade, l.date, l.first, l.otherFirst]),
    [[B, 'I Luv Pho Noodle Soup & Grill', 'F', '2026-09-29', '2025-01-22', '2025-09-19']]);
  assert.equal((await linksGet(ctx('/x', { id: 'nope' }, env))).status, 400);
});

await test('a folded id answers with the record it went into, everywhere', async () => {
  const env = { DB: makeDb() };
  assert.equal((await mergedInto(env.DB, OLD)).id, B);
  assert.equal(await mergedInto(env.DB, 'e'.repeat(16)), null);
  const card = await (await detailGet(ctx(`/api/restaurants/${OLD}`, { id: OLD }, env))).json();
  assert.equal(card.i, B);
  assert.equal((await detailGet(ctx(`/api/restaurants/${'e'.repeat(16)}`, { id: 'e'.repeat(16) }, env))).status, 404);
  assert.equal((await getRestaurant(env.DB, OLD)).restaurant.id, B);
  const page = await pageGet(ctx(`/restaurant/x-${OLD}`, { slug: `x-${OLD}` }, env));
  assert.equal(page.status, 301);
  assert.match(page.headers.get('Location'), new RegExp(`${B}$`));
});

console.log(`test_place_links: ${passed} passed`);
