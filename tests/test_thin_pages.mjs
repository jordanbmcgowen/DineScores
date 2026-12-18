// node tests/test_thin_pages.mjs
// Thin restaurant pages (one score, nothing else) carry noindex and stay out
// of the sitemap shards: functions/_lib/thin_pages.js.
import assert from 'node:assert/strict';
import { DatabaseSync } from 'node:sqlite';
import { isThinPage, thinSql, thinCutoff, THIN_NOINDEX } from '../functions/_lib/thin_pages.js';
import { renderRestaurant } from '../functions/restaurant/[slug].js';
import { handleGet as sitemapGet } from '../functions/sitemaps/[file].js';

let passed = 0;
async function test(name, fn) {
  try { await fn(); passed += 1; } catch (e) { console.error(`FAIL ${name}`); throw e; }
}

const TODAY = new Date('2026-12-18T15:00:00Z');
const THIN = {
  id: 'a000000000000001', name: 'Corner Cafe', address: '1 Main St', city: 'Dallas', state: 'TX',
  inspection_date: '2026-11-02', risk_score: 100, weighted_score: 100, vetted_grade: 'A',
  inspection_count: 1, summaries: null, infractions: null, source: 'Test Source',
};
const ONE_VISIT = [{ id: 'x', inspection_date: '2026-11-02', risk_score: 100, violations: null }];

await test('the switch ships off: no page hidden, every shard whole', async () => {
  assert.equal(THIN_NOINDEX.minAgeDays, null);
  assert.equal(isThinPage(THIN, ONE_VISIT, [], { today: TODAY }), false);
  assert.equal(thinSql(), null);
  assert.ok(!renderRestaurant(THIN, ONE_VISIT, null, [], []).includes('noindex'));
});

// Every test below runs with the switch on, hiding every thin page.
THIN_NOINDEX.minAgeDays = 0;

await test('one score and nothing else is thin', () => {
  assert.equal(isThinPage(THIN, ONE_VISIT, [], { today: TODAY }), true);
  assert.equal(isThinPage(THIN, [], [], { today: TODAY }), true, 'the row alone');
  assert.equal(isThinPage({ ...THIN, summaries: '[]', infractions: '' }, ONE_VISIT, [], { today: TODAY }), true);
  assert.equal(isThinPage({ ...THIN, inspection_count: 0 }, [], [], { today: TODAY }), true);
});

await test('anything more keeps the page in the index', () => {
  assert.equal(isThinPage({ ...THIN, inspection_count: 2 }, ONE_VISIT, [], { today: TODAY }), false, 'a second visit');
  assert.equal(isThinPage(THIN, [...ONE_VISIT, { ...ONE_VISIT[0], id: 'y', inspection_date: '2026-05-01' }], [], { today: TODAY }), false,
    'two stored visits, whatever the count says');
  assert.equal(isThinPage({ ...THIN, summaries: JSON.stringify([{ text: 'Hand sink blocked' }]) }, ONE_VISIT, [], { today: TODAY }), false);
  assert.equal(isThinPage({ ...THIN, infractions: '["temp"]' }, ONE_VISIT, [], { today: TODAY }), false);
  assert.equal(isThinPage(THIN, [{ ...ONE_VISIT[0], violations: JSON.stringify([['note', 'note', 'Walk-in at 45F']]) }], [], { today: TODAY }), false,
    'an inspector note or a cited line is content');
  assert.equal(isThinPage(THIN, ONE_VISIT, [{ id: 'f', status: 'violations_corrected' }], { today: TODAY }), false, 'a follow-up');
  assert.equal(isThinPage(null), false);
});

await test('the switch: an age limit, or off', () => {
  assert.equal(thinCutoff(0, TODAY), null);
  assert.equal(thinCutoff(365, TODAY), '2025-12-18');
  assert.equal(isThinPage(THIN, ONE_VISIT, [], { minAgeDays: 365, today: TODAY }), false, 'inspected this year');
  assert.equal(isThinPage({ ...THIN, inspection_date: '2025-06-01' }, ONE_VISIT, [], { minAgeDays: 365, today: TODAY }), true);
  assert.equal(isThinPage({ ...THIN, inspection_date: null }, [], [], { minAgeDays: 365, today: TODAY }), true, 'no date counts as old');
  assert.equal(isThinPage(THIN, ONE_VISIT, [], { minAgeDays: null, today: TODAY }), false, 'switched off');
  assert.equal(thinSql({ minAgeDays: null }), null);
});

await test('the restaurant page carries noindex, follow only when thin', () => {
  const thin = renderRestaurant(THIN, ONE_VISIT, null, [], []);
  assert.ok(thin.includes('<meta name="robots" content="noindex, follow">'));
  assert.ok(thin.includes('<link rel="canonical"'), 'still canonical to itself');
  assert.ok(thin.includes('A clean report'), 'people still see the page as before');
  const rich = renderRestaurant({ ...THIN, inspection_count: 3 }, ONE_VISIT, null, [], []);
  assert.ok(!rich.includes('noindex'));
});

// D1's prepare/bind/all over node's SQLite, with the production schema's
// tables and the index the NOT EXISTS reads.
function sqliteDb() {
  const db = new DatabaseSync(':memory:');
  db.exec(`
    CREATE TABLE restaurants (id TEXT PRIMARY KEY, name TEXT, inspection_date TEXT, inspection_count INTEGER,
      summaries TEXT, infractions TEXT);
    CREATE TABLE inspections (id TEXT PRIMARY KEY, restaurant_id TEXT NOT NULL, inspection_date TEXT, violations TEXT);
    CREATE INDEX idx_inspections_restaurant ON inspections(restaurant_id, inspection_date DESC);`);
  return {
    raw: db,
    prepare(sql) {
      return { bind: (...args) => ({ all: async () => ({ results: db.prepare(sql).all(...args) }) }) };
    },
    withSession() { return this; },
  };
}

await test('sitemap shards leave thin pages out, read on the real SQL', async () => {
  const db = sqliteDb();
  const add = db.raw.prepare('INSERT INTO restaurants VALUES (?, ?, ?, ?, ?, ?)');
  const visit = db.raw.prepare('INSERT INTO inspections VALUES (?, ?, ?, ?)');
  add.run('a000000000000001', 'Thin Cafe', '2026-11-02', 1, null, null);
  visit.run('i1', 'a000000000000001', '2026-11-02', null);
  add.run('a000000000000002', 'Two Visits', '2026-11-02', 2, null, null);
  add.run('a000000000000003', 'Has Summary', '2026-11-02', 1, '[{"text":"Hand sink"}]', '["hygiene"]');
  add.run('a000000000000004', 'Has Lines', '2026-11-02', 1, '[]', '[]');
  visit.run('i4', 'a000000000000004', '2026-11-02', '[["note","note","Walk-in at 45F"]]');
  add.run('a000000000000005', 'Thin Empty Json', '2025-01-02', 1, '[]', '');
  visit.run('i5', 'a000000000000005', '2025-01-02', '[]');
  add.run('b000000000000001', 'Other Shard', '2026-11-02', 1, null, null);

  const res = await sitemapGet({ params: { file: 'restaurants-a.xml' }, env: { DB: db } });
  assert.equal(res.status, 200);
  const xml = await res.text();
  const listed = [...xml.matchAll(/<loc>[^<]*-([0-9a-f]{16})<\/loc>/g)].map(m => m[1]);
  assert.deepEqual(listed, ['a000000000000002', 'a000000000000003', 'a000000000000004']);

  const yearOld = thinSql({ minAgeDays: 365, today: TODAY });
  const rows = db.raw.prepare(`SELECT r.id FROM restaurants r WHERE NOT (${yearOld.sql}) ORDER BY r.id`).all(...yearOld.args);
  assert.deepEqual(rows.map(r => r.id),
    ['a000000000000001', 'a000000000000002', 'a000000000000003', 'a000000000000004', 'b000000000000001'],
    'with a year limit only the old thin page goes');

  const plan = db.raw.prepare(`EXPLAIN QUERY PLAN SELECT r.id FROM restaurants r WHERE r.id >= ? AND r.id < ? AND NOT (${thinSql().sql})`)
    .all('a', 'b').map(p => p.detail).join(' | ');
  assert.match(plan, /idx_inspections_restaurant/, 'the NOT EXISTS is an index lookup');
});

console.log(`test_thin_pages: ${passed} passed`);
