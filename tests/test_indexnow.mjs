// IndexNow submitter: node tests/test_indexnow.mjs (no network).
import assert from 'node:assert/strict';
import fs from 'node:fs';
import path from 'node:path';
import { fileURLToPath } from 'node:url';
import {
  INDEXNOW_KEY, INDEXNOW_ENDPOINT, BATCH, restaurantUrls, sitemapUrls, plan, payload, submit,
} from '../scripts/indexnow.mjs';
import { restaurantPath } from '../functions/_lib/seo.js';

const root = path.join(path.dirname(fileURLToPath(import.meta.url)), '..');
let passed = 0;
async function test(name, fn) {
  try { await fn(); passed += 1; } catch (e) { console.error(`FAIL ${name}`); throw e; }
}

await test('the key file the site serves holds the key, and nothing else', () => {
  assert.match(INDEXNOW_KEY, /^[a-f0-9]{32}$/);
  const file = path.join(root, 'static', `${INDEXNOW_KEY}.txt`);
  assert.equal(fs.readFileSync(file, 'utf8'), INDEXNOW_KEY);
  const p = payload(['https://dinescores.com/']);
  assert.deepEqual(p, {
    host: 'dinescores.com', key: INDEXNOW_KEY,
    keyLocation: `https://dinescores.com/${INDEXNOW_KEY}.txt`, urlList: ['https://dinescores.com/'],
  });
});

await test('restaurant URLs are the canonical ones, newest inspection first, deduped, junk skipped', () => {
  const recs = [
    { _id: '0123456789abcdef', name: "Joe'S Grill", inspection_date: '2026-11-01' },
    { _id: 'fedcba9876543210', name: 'Taco & Co', inspection_date: '2026-12-01' },
    { _id: '0123456789abcdef', name: "Joe'S Grill", inspection_date: '2026-11-01' },
    { _id: 'not-an-id', name: 'Bad' },
    { _id: 'aaaaaaaaaaaaaaaa', name: '' },
    null,
  ];
  assert.deepEqual(restaurantUrls(recs), [
    `https://dinescores.com${restaurantPath('fedcba9876543210', 'Taco & Co')}`,
    `https://dinescores.com${restaurantPath('0123456789abcdef', "Joe'S Grill")}`,
  ]);
  assert.equal(restaurantUrls(recs)[0], 'https://dinescores.com/restaurant/taco-and-co-fedcba9876543210');
  assert.deepEqual(restaurantUrls(null), []);
});

await test('sitemap URLs: this site only', () => {
  const xml = `<urlset><url><loc>https://dinescores.com/inspections/tx/</loc></url>
    <url><loc> https://dinescores.com/inspections/tx/plano/ </loc></url>
    <url><loc>https://evil.example/x</loc></url></urlset>`;
  assert.deepEqual(sitemapUrls(xml), ['https://dinescores.com/inspections/tx/', 'https://dinescores.com/inspections/tx/plano/']);
});

await test('plan: hub pages first, deduped, capped, split into batches of 10,000', () => {
  const hubs = ['https://dinescores.com/inspections/', 'https://dinescores.com/inspections/tx/'];
  const rest = Array.from({ length: 25000 }, (_, i) => `https://dinescores.com/restaurant/x-${String(i).padStart(16, '0')}`);
  const p = plan(hubs, [hubs[1], ...rest], 22000);
  assert.equal(p.total, 25002);
  assert.equal(p.sent, 22000);
  assert.deepEqual(p.batches.map(b => b.length), [BATCH, BATCH, 2000]);
  assert.equal(p.batches[0][0], hubs[0]);
  assert.equal(p.batches[0][1], hubs[1]);
  assert.deepEqual(plan([], [], 10).batches, []);
});

await test('submit: 200 and 202 succeed; refusals and network errors are reported, never thrown', async () => {
  const seen = [];
  const statuses = [200, 202, 422];
  const fake = async (url, init) => {
    seen.push({ url, body: JSON.parse(init.body) });
    const s = statuses.shift();
    if (s === undefined) throw new Error('offline');
    return { status: s };
  };
  const out = await submit([['a'], ['b', 'c'], ['d'], ['e']], { fetchImpl: fake });
  assert.deepEqual(out.map(r => [r.size, r.status, r.ok]), [[1, 200, true], [2, 202, true], [1, 422, false], [1, 0, false]]);
  assert.ok(seen.every(s => s.url === INDEXNOW_ENDPOINT && s.body.key === INDEXNOW_KEY));
});

console.log(`test_indexnow: ${passed} passed`);
