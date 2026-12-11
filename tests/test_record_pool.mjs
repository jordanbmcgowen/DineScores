// The on-demand part of the record pool is capped (src/recordPool.js), so a
// long session of panning from city to city cannot grow the page until the
// phone kills it. Run: node tests/test_record_pool.mjs
import assert from 'node:assert/strict';
import {
  LAZY_LIMIT, LAZY_KEEP, LAZY_HARD_LIMIT, trimLazy, makeProtector, viewLoadBox, boxAround,
  fillMissingCoords,
} from '../src/recordPool.js';
import { snapBbox } from '../src/areaGrid.js';

let tests = 0;
const test = (name, fn) => { fn(); tests++; };
const rec = (i, extra = {}) => ({ i: `r${i}`, lt: 10, ln: 10, ...extra });
const pool = (embedded, lazy, extra = () => ({})) => [
  ...Array.from({ length: embedded }, (_, k) => rec(`e${k}`)),
  ...Array.from({ length: lazy }, (_, k) => rec(`l${k}`, extra(k))),
];

test('the limits leave room for the biggest single load', () => {
  assert.ok(LAZY_KEEP < LAZY_LIMIT && LAZY_LIMIT < LAZY_HARD_LIMIT);
  assert.ok(LAZY_HARD_LIMIT >= 30000 + 5000, 'a metro roster plus one viewport load');
  assert.ok(LAZY_HARD_LIMIT <= 60000, 'the page must stay small enough for a phone');
});

test('at or under the limit nothing changes', () => {
  const p = pool(50, 100);
  const out = trimLazy(p, 50, { limit: 100, keep: 60, hardLimit: 200 });
  assert.equal(out.pool, p);
  assert.equal(out.evicted.length, 0);
});

test('over the limit the oldest-loaded go and the embedded records never do', () => {
  const p = pool(50, 101);
  const out = trimLazy(p, 50, { limit: 100, keep: 60, hardLimit: 200 });
  assert.equal(out.pool.length, 50 + 60);
  assert.equal(out.evicted.length, 41);
  assert.deepEqual(out.pool.slice(0, 50), p.slice(0, 50));
  assert.equal(out.evicted[0].i, 'rl0');
  assert.equal(out.evicted[40].i, 'rl40');
  assert.equal(out.pool[50].i, 'rl41'); // load order is kept
  assert.equal(out.pool.at(-1).i, 'rl100');
});

test('records in use are kept even when they are the oldest', () => {
  const p = pool(10, 101, k => (k < 20 ? { c: 'Napa' } : {}));
  const out = trimLazy(p, 10, {
    limit: 100, keep: 60, hardLimit: 200, protect: makeProtector({ city: 'Napa' }),
  });
  assert.equal(out.pool.length, 10 + 60);
  assert.equal(out.pool.filter(r => r.c === 'Napa').length, 20);
  assert.equal(out.evicted.filter(r => r.c === 'Napa').length, 0);
  // the other 40 kept are the newest
  assert.equal(out.pool.at(-40).i, 'rl61');
});

test('protected records can hold the pool above keep, never above the hard limit', () => {
  const p = pool(10, 150, () => ({ m: 'New York' }));
  const whole = trimLazy(p, 10, {
    limit: 100, keep: 60, hardLimit: 200, protect: makeProtector({ metro: 'New York' }),
  });
  assert.equal(whole.pool, p, 'a selected metro is kept whole');
  const capped = trimLazy(p, 10, {
    limit: 100, keep: 60, hardLimit: 120, protect: makeProtector({ metro: 'New York' }),
  });
  assert.equal(capped.pool.length, 10 + 120);
  assert.equal(capped.evicted[0].i, 'rl0'); // oldest first, protected or not
  assert.equal(capped.pool.at(-1).i, 'rl149');
});

test('repeated loads never push the pool past the limit plus one load', () => {
  let p = pool(100, 0);
  let next = 0, peak = 0;
  for (let round = 0; round < 200; round++) {
    p = [...p, ...Array.from({ length: 5000 }, () => rec(`n${next++}`))];
    if (p.length - 100 > LAZY_LIMIT) p = trimLazy(p, 100).pool;
    peak = Math.max(peak, p.length - 100);
  }
  assert.ok(peak <= LAZY_LIMIT, `peak ${peak}`);
  assert.equal(new Set(p.map(r => r.i)).size, p.length, 'no duplicates');
});

test('the protector knows boxes, a place test, ids and the selected area', () => {
  const protect = makeProtector({
    boxes: [null, { w: -1, s: -1, e: 1, n: 1 }],
    inPlace: (lat, lng) => lat > 50 && lng > 50,
    ids: new Set(['keep-me']),
    city: 'Napa', metro: 'DFW',
  });
  assert.ok(protect({ i: 'a', lt: 0.5, ln: -0.5 }));
  assert.ok(!protect({ i: 'b', lt: 2, ln: 0 }));
  assert.ok(protect({ i: 'c', lt: 60, ln: 60 }));
  assert.ok(protect({ i: 'keep-me', lt: 2, ln: 2 }));
  assert.ok(protect({ i: 'd', c: 'Napa' }));
  assert.ok(protect({ i: 'e', m: 'DFW' }));
  assert.ok(!protect({ i: 'f', c: 'Sonoma', m: '' }));
  assert.ok(!protect({ i: 'g' }), 'no coordinates, no area: not in use');
  assert.ok(!makeProtector()({ i: 'h', lt: 0, ln: 0 }));
});

test("a city picked with its state protects that state's records only", () => {
  const protect = makeProtector({ city: 'Arlington', state: 'TX' });
  assert.ok(protect({ i: 'a', c: 'Arlington', s: 'TX' }));
  assert.ok(!protect({ i: 'b', c: 'Arlington', s: 'VA' }));
});

test('the protected view is the box a viewport load asks for', () => {
  const bounds = { w: -122.42, s: 38.38, e: -122.33, n: 38.43 };
  const padX = (bounds.e - bounds.w) * 0.18, padY = (bounds.n - bounds.s) * 0.18;
  assert.deepEqual(viewLoadBox(bounds), snapBbox({
    w: bounds.w - padX, s: bounds.s - padY, e: bounds.e + padX, n: bounds.n + padY,
  }));
  const b = viewLoadBox(bounds);
  assert.ok(b.w <= bounds.w && b.s <= bounds.s && b.e >= bounds.e && b.n >= bounds.n);
  assert.equal(viewLoadBox(null), null);
});

test('the box around the user covers the given radius', () => {
  const b = boxAround({ lat: 38.4, lng: -122.36 }, 1100);
  assert.ok(Math.abs((b.n - b.s) / 2 * 111320 - 1100) < 1);
  assert.ok((b.e - b.w) > (b.n - b.s), 'wider in degrees of longitude away from the equator');
  assert.equal(boxAround(null, 1100), null);
});

test('a held record with no pin takes a later load\'s coordinates, nothing else', () => {
  const p = [rec('a', { lt: 0, ln: 0, vg: 'B' }), rec('b'), rec('c', { lt: 0, ln: 0 })];
  const out = fillMissingCoords(p, [
    { i: 'ra', lt: 33.1, ln: -96.8, vg: 'F' },
    { i: 'rb', lt: 44, ln: -100 },        // already pinned: left alone
    { i: 'rz', lt: 33, ln: -96 },         // not held: not added
  ]);
  assert.notEqual(out, p);
  assert.equal(out.length, 3);
  assert.deepEqual(out[0], { i: 'ra', lt: 33.1, ln: -96.8, vg: 'B' });
  assert.equal(out[1], p[1]);
  assert.equal(out[2], p[2]);
  assert.equal(p[0].lt, 0, 'the old pool is not changed');
});

test('nothing to fill returns null', () => {
  const p = [rec('a', { lt: 0, ln: 0 }), rec('b')];
  assert.equal(fillMissingCoords(p, [{ i: 'rb', lt: 1, ln: 2 }]), null);
  assert.equal(fillMissingCoords(p, [{ i: 'ra', lt: 0, ln: 0 }]), null);
  assert.equal(fillMissingCoords(p, []), null);
});

console.log(`test_record_pool: ${tests} tests passed`);
