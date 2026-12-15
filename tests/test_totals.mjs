// /api/totals (functions/api/totals.js): the running tally of inspections on
// How grades work. It reads the precomputed site_totals tables only, never a
// live COUNT of the inspections table (docs/traffic-spike-runbook.md).
import assert from 'node:assert/strict';
import { readSiteTotals, handleGet, TOTALS_MAX_AGE } from '../functions/api/totals.js';

let passed = 0;
async function test(name, fn) {
  try { await fn(); passed++; } catch (e) { console.error(`FAIL ${name}`); throw e; }
}

// A stand-in for D1: answers by table name, records every statement asked.
function fakeDb({ current = [], past = [], fail = null } = {}) {
  const asked = [];
  return {
    asked,
    prepare(sql) {
      asked.push(sql);
      return {
        async all() {
          if (fail) throw new Error(fail);
          if (/FROM site_totals_daily/.test(sql)) return { results: past };
          if (/FROM site_totals\b/.test(sql)) return { results: current };
          throw new Error(`unexpected query: ${sql}`);
        },
      };
    },
  };
}

await test('the totals and the week before', async () => {
  const db = fakeDb({
    current: [{ restaurants: 842117, inspections: 3120456, built_at: '2026-12-15 09:40:12' }],
    past: [{ day: '2026-12-08', inspections: 3101000 }],
  });
  assert.deepEqual(await readSiteTotals(db), {
    inspections: 3120456, restaurants: 842117, built_at: '2026-12-15 09:40:12',
    added_7d: 19456, since: '2026-12-08',
  });
  for (const sql of db.asked) {
    assert.ok(!/FROM inspections\b/i.test(sql) && !/COUNT\(/i.test(sql), 'never counts the live table');
  }
});

await test('no week-old row yet: no weekly number', async () => {
  const totals = await readSiteTotals(fakeDb({
    current: [{ restaurants: 10, inspections: 25, built_at: '2026-12-15 09:40:12' }],
  }));
  assert.equal(totals.added_7d, null);
  assert.equal(totals.since, null);
});

await test('a total that went down (rows deleted) shows no weekly number', async () => {
  const totals = await readSiteTotals(fakeDb({
    current: [{ restaurants: 10, inspections: 25, built_at: null }],
    past: [{ day: '2026-12-01', inspections: 30 }],
  }));
  assert.equal(totals.added_7d, null);
});

await test('missing or empty tables read as nothing, other errors throw', async () => {
  assert.equal(await readSiteTotals(fakeDb({ fail: 'D1_ERROR: no such table: site_totals' })), null);
  assert.equal(await readSiteTotals(fakeDb({})), null);
  assert.equal(await readSiteTotals(fakeDb({ current: [{ restaurants: 0, inspections: 0 }] })), null);
  await assert.rejects(readSiteTotals(fakeDb({ fail: 'D1_ERROR: no such column: built_at' })));
});

await test('the answer is cached fifteen minutes; no table is a 503 nobody caches', async () => {
  const ok = await handleGet({ env: { DB: fakeDb({
    current: [{ restaurants: 5, inspections: 9, built_at: '2026-12-15 09:40:12' }],
  }) } });
  assert.equal(ok.status, 200);
  assert.equal(ok.headers.get('Cache-Control'), `public, max-age=${TOTALS_MAX_AGE}`);
  assert.equal((await ok.json()).inspections, 9);
  const down = await handleGet({ env: { DB: fakeDb({ fail: 'no such table: site_totals' }) } });
  assert.equal(down.status, 503);
  assert.equal(down.headers.get('Cache-Control'), 'no-store');
  assert.equal((await handleGet({ env: {} })).status, 503);
});

console.log(`test_totals: ${passed} passed`);
