// node tests/test_area_grid.mjs
// The map's area requests must never be a box around the user's position.
import assert from 'node:assert/strict';
import { snapBbox, bboxParam, gridStep, cropBox, GRID_MIN_STEP, GRID_MAX_STEP, MAP_BOX_MAX_WIDTH, MAP_BOX_MAX_HEIGHT } from '../src/areaGrid.js';
import { BBOX_MAX_WIDTH, BBOX_MAX_HEIGHT } from '../functions/api/restaurants.js';
import { nearbyBbox } from '../src/searchRank.js';

let tests = 0;
const test = (name, fn) => { fn(); tests++; };
const onGrid = (v, step) => Math.abs(v / step - Math.round(v / step)) < 1e-6;
const contains = (a, b) => a.w <= b.w && a.s <= b.s && a.e >= b.e && a.n >= b.n;
const around = (lat, lng, d) => ({ w: lng - d, s: lat - d, e: lng + d, n: lat + d });

test('a small box snaps outward to the minimum grid and still contains it', () => {
  const box = around(32.7876, -96.7994, 0.012);
  const s = snapBbox(box);
  assert.ok(contains(s, box));
  for (const v of [s.w, s.s, s.e, s.n]) assert.ok(onGrid(v, GRID_MIN_STEP), String(v));
  assert.ok(s.e - s.w >= GRID_MIN_STEP - 1e-9 && s.n - s.s >= GRID_MIN_STEP - 1e-9);
});

test('two positions in the same cell send the identical request', () => {
  const a = bboxParam(around(32.7710, -96.7910, 0.008));
  const b = bboxParam(around(32.7790, -96.7830, 0.008));
  assert.equal(a, b);
});

test('the request does not move with the user inside a cell', () => {
  // Walk ~1.5 km in 50 m steps; the request changes only at cell edges
  const seen = new Set();
  for (let i = 0; i <= 30; i++) seen.add(bboxParam(around(32.76 + i * 0.00045, -96.79, 0.008)));
  assert.ok(seen.size <= 3, `${seen.size} distinct requests`);
});

test('a larger box snaps to larger cells', () => {
  const box = nearbyBbox({ lat: 32.7876, lng: -96.7994 }); // ~30 mi
  const step = gridStep(box);
  assert.ok(step >= 0.2, String(step));
  const s = snapBbox(box);
  assert.ok(contains(s, box));
  for (const v of [s.w, s.s, s.e, s.n]) assert.ok(onGrid(v, step), String(v));
});

test('the parameter carries two decimals only', () => {
  const p = bboxParam(around(40.712776, -74.005974, 0.01));
  assert.match(p, /^-?\d+\.\d{2}(,-?\d+\.\d{2}){3}$/);
  assert.ok(!p.includes('40.71'), p); // not the position, rounded or otherwise
});

test('a box on a grid line keeps a cell of width, and the poles clamp', () => {
  const s = snapBbox({ w: -96.8, s: 32.75, e: -96.8, n: 32.75 });
  assert.ok(s.e > s.w && s.n > s.s);
  const p = snapBbox({ w: -10, s: 89.99, e: 10, n: 90 });
  assert.ok(p.n <= 90 && p.s < 90);
});

test('the widest box the map sends stays inside what the server takes', () => {
  // A 4K screen at zoom 9 asks about 7 x 4 degrees; cells stop at 0.8
  const fourK = { w: -101.6, s: 30.9, e: -94.4, n: 35.1 };
  assert.equal(gridStep(fourK), GRID_MAX_STEP);
  assert.deepEqual(cropBox(fourK), fourK, 'not cropped');
  // A browser zoomed far out: cropped around its centre, then snapped
  const huge = { w: -110, s: 25, e: -80, n: 45 };
  const c = cropBox(huge);
  assert.ok(Math.abs((c.w + c.e) / 2 + 95) < 1e-9 && Math.abs((c.s + c.n) / 2 - 35) < 1e-9);
  assert.ok(c.e - c.w <= MAP_BOX_MAX_WIDTH + 1e-9 && c.n - c.s <= MAP_BOX_MAX_HEIGHT + 1e-9);
  for (let lng = -125; lng < -66; lng += 3.7) {
    for (let lat = 25; lat < 49; lat += 2.9) {
      const s = snapBbox(cropBox({ w: lng, s: lat, e: lng + 30, n: lat + 20 }));
      assert.ok(s.e - s.w <= BBOX_MAX_WIDTH && s.n - s.s <= BBOX_MAX_HEIGHT, JSON.stringify(s));
    }
  }
  assert.equal(cropBox(null), null);
});

test('a bad box is passed through', () => {
  assert.equal(snapBbox(null), null);
});

console.log(`${tests} area grid tests passed`);
