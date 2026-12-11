// node tests/test_map_cells.mjs — the zoomed-out map's true totals (src/mapCells.js)
import assert from 'node:assert/strict';
import {
  showCells, filterCells, countInBounds, boxCovered, cellsGeojson, cellDonutProps, AGGREGATE_MAX_ZOOM,
  FINE_ONLY_ZOOM, CELL_LEVELS, cellLevelForZoom, tilesForBounds, tilesCover, composeCells, trimTiles,
  tileKey, cellDonutCenter, MAX_TILES_PER_LEVEL, donutPosKey, mergeOverlapping,
} from '../src/mapCells.js';
import { CELL_LEVELS as API_LEVELS, parseCellRequest } from '../functions/api/map-cells.js';

const cells = [
  [32.78, -96.80, 1000, 800, 120, 50, 30], // Dallas
  [40.75, -73.99, 5000, 4000, 600, 300, 100], // Manhattan
  [21.30, -157.85, 200, 190, 10, 0, 0], // Honolulu
];

// The map opens on the whole country with cells; any narrowing question or
// street level goes back to the records
assert.equal(showCells({ cells, zoom: null, viewComplete: false, narrowed: false }), true);
assert.equal(showCells({ cells, zoom: 4, viewComplete: false, narrowed: false }), true);
assert.equal(showCells({ cells, zoom: 4, viewComplete: true, narrowed: false }), true,
  'below the viewport-load zoom the records are a sample, whatever was covered');
assert.equal(showCells({ cells, zoom: 9.5, viewComplete: false, narrowed: false }), true,
  'a dense area whose load was cut at its row limit keeps the true totals');
assert.equal(showCells({ cells, zoom: 9.5, viewComplete: true, narrowed: false }), false,
  'every record in view loaded: show them');
assert.equal(showCells({ cells, zoom: AGGREGATE_MAX_ZOOM, viewComplete: false, narrowed: false, fineCovered: true }), false);
assert.equal(showCells({ cells, zoom: 11.5, viewComplete: false, narrowed: false, fineCovered: true }), true,
  'z11-12 keeps the true totals once the finest cells cover the view');
assert.equal(showCells({ cells, zoom: 11.5, viewComplete: false, narrowed: false }), false,
  'z11-12 without the finest cells shows the records, never 20 km cells over a few streets');
assert.equal(showCells({ cells, zoom: FINE_ONLY_ZOOM - 0.1, viewComplete: false, narrowed: false }), true);
assert.equal(showCells({ cells, zoom: 12.5, viewComplete: false, narrowed: false }), false,
  'the on-open GPS zoom shows pins');
assert.equal(showCells({ cells, zoom: 4, viewComplete: false, narrowed: true }), false);
assert.equal(showCells({ cells: null, zoom: 4, viewComplete: false, narrowed: false }), false,
  'API down or local dev: records as before');
assert.equal(showCells({ cells: [], zoom: 4, viewComplete: false, narrowed: false }), false);

// The grade filter keeps only the picked grades' counts
assert.equal(filterCells(cells, []), cells, 'no filter is the same array (the map skips a setData)');
const fOnly = filterCells(cells, ['F']);
assert.deepEqual(fOnly, [
  [32.78, -96.80, 30, 0, 0, 0, 30],
  [40.75, -73.99, 100, 0, 0, 0, 100],
], 'a cell with no F drops out');
assert.deepEqual(filterCells(cells, ['C', 'F'])[0], [32.78, -96.80, 80, 0, 0, 50, 30]);
assert.deepEqual(filterCells(null, ['A']), []);

// Counting what is in view
assert.equal(countInBounds(cells, null), 6200);
assert.equal(countInBounds(cells, { w: -125, s: 24, e: -66, n: 50 }), 6000, 'the lower 48 leave Honolulu out');
assert.equal(countInBounds(cells, { w: -97.5, s: 32, e: -96, n: 33.5 }), 1000);
assert.equal(countInBounds(fOnly, { w: -125, s: 24, e: -66, n: 50 }), 130);

// Covered boxes
const view = { w: -96.9, s: 32.7, e: -96.7, n: 32.9 };
assert.equal(boxCovered([{ w: -97, s: 32.6, e: -96.6, n: 33 }], view), true);
assert.equal(boxCovered([{ w: -96.85, s: 32.6, e: -96.6, n: 33 }], view), false);
assert.equal(boxCovered([], view), false);
assert.equal(boxCovered([{ w: -97, s: 32.6, e: -96.6, n: 33 }], null), false);

// GeoJSON and donut counts
const gj = cellsGeojson(cells);
assert.equal(gj.features.length, 3);
assert.deepEqual(gj.features[0].geometry.coordinates, [-96.80, 32.78]);
assert.deepEqual(gj.features[1].properties,
  { k: 1, n: 5000, a: 4000, b: 600, c: 300, f: 100, wy: 40.75 * 5000, wx: -73.99 * 5000 });
assert.deepEqual(cellDonutProps(gj.features[0].properties),
  { point_count: 1000, safe: 800, good: 120, caution: 50, avoid: 30 });
assert.deepEqual(
  cellDonutProps({ cluster: true, cluster_id: 7, point_count: 2, total: 6000, safe: 4800, good: 720, caution: 350, avoid: 130 }),
  { point_count: 6000, safe: 4800, good: 720, caution: 350, avoid: 130 },
  'a cluster of cells counts restaurants, not cells');


// A cluster of cells sits at its restaurants' mean position
assert.deepEqual(cellDonutCenter({ cluster: true, total: 4, wx: -96 * 3 + -97, wy: 32 * 3 + 33 }, [0, 0]),
  [-96.25, 32.25]);
assert.deepEqual(cellDonutCenter({ n: 4, wx: 1, wy: 1 }, [-96, 32]), [-96, 32], 'a lone cell stays put');
assert.deepEqual(cellDonutCenter({ cluster: true, total: 0 }, [-96, 32]), [-96, 32]);

// Levels: each cell a quarter of the one above, tiles whole numbers of every
// coarser cell, and the same table as the API's and the pipeline's
assert.deepEqual(CELL_LEVELS.map(l => [l.cell, l.tile]), API_LEVELS.map(l => [l.cell, l.tile]));
for (let i = 1; i < CELL_LEVELS.length; i++) {
  assert.equal(CELL_LEVELS[i - 1].cell / CELL_LEVELS[i].cell, 4);
  for (let j = 0; j < i; j++) {
    const k = CELL_LEVELS[i].tile / CELL_LEVELS[j].cell;
    assert.ok(Math.abs(k - Math.round(k)) < 1e-9, `level ${i}'s tile holds whole level-${j} cells`);
  }
}
assert.equal(cellLevelForZoom(null), 0);
assert.equal(cellLevelForZoom(4), 0);
assert.equal(cellLevelForZoom(7.9), 0);
assert.equal(cellLevelForZoom(8), 1);
assert.equal(cellLevelForZoom(10.4), 1);
assert.equal(cellLevelForZoom(10.5), 2);
assert.equal(cellLevelForZoom(11.9), 2);

// Tiles over a view: floored indexes, an edge on a tile line takes no extra row
assert.deepEqual(tilesForBounds({ w: -84.6, s: 33.5, e: -84.2, n: 33.9 }, 2).map(t => t.key), ['2:33:-85']);
assert.deepEqual(tilesForBounds({ w: -85.2, s: 33.5, e: -84.2, n: 34 }, 2).map(t => t.key),
  ['2:33:-86', '2:33:-85']);
assert.deepEqual(tilesForBounds({ w: -85.2, s: 33.5, e: -84.2, n: 34 }, 1).map(t => t.key), ['1:16:-43']);
assert.deepEqual(tilesForBounds({ w: -85, s: 33, e: -84, n: 34 }, 0), [], 'level 0 has no tiles');
assert.deepEqual(tilesForBounds({ w: -125, s: 24, e: -66, n: 50 }, 2), [], 'too wide for this level');
assert.deepEqual(tilesForBounds(null, 2), []);
// A request names a 1- or 2-degree square by its index, nothing finer
for (const t of tilesForBounds({ w: -97.3, s: 32.6, e: -96.4, n: 33.2 }, 2)) {
  assert.ok(Number.isInteger(t.ty) && Number.isInteger(t.tx));
}

// Composition: a loaded tile replaces exactly the coarser cells inside it
const base = [
  [33.75, -84.39, 100, 90, 5, 3, 2, 168, -422], // Atlanta's level-0 cell, inside tile 1:16:-43 and 2:33:-85
  [32.55, -84.39, 10, 10, 0, 0, 0, 162, -422], // same 2-degree tile, outside 2:33:-85
  [32.78, -96.80, 1000, 800, 120, 50, 30, 163, -484], // Dallas
];
const l1 = [
  [33.76, -84.38, 60, 55, 3, 1, 1, 675, -1688], // 1-degree tile 33, -85
  [33.74, -84.41, 40, 35, 2, 2, 1, 674, -1689], // 1-degree tile 33, -85
  [32.56, -84.38, 10, 10, 0, 0, 0, 651, -1688], // 1-degree tile 32, -85
];
const l2 = [
  [33.761, -84.381, 50, 46, 2, 1, 1, 2700, -6751],
  [33.741, -84.409, 50, 44, 3, 2, 1, 2699, -6753],
];
const tiles = new Map();
const sum = cs => cs.reduce((t, c) => t + c[2], 0);
assert.equal(composeCells(base, tiles), base, 'nothing loaded: level 0 as it is');
assert.equal(composeCells(null, tiles), null);
tiles.set(tileKey(1, 16, -43), { level: 1, ty: 16, tx: -43, cells: l1, used: 1 });
let shown = composeCells(base, tiles);
assert.equal(sum(shown), 1110, 'every restaurant once');
assert.equal(shown.length, 4, "the 2-degree tile's three cells and Dallas");
tiles.set(tileKey(2, 33, -85), { level: 2, ty: 33, tx: -85, cells: l2, used: 2 });
shown = composeCells(base, tiles);
assert.equal(sum(shown), 1110);
assert.deepEqual(shown.map(c => c[2]).sort((a, b) => a - b), [10, 50, 50, 1000],
  'the 1-degree tile stands in for the level-1 cells inside it');
tiles.delete(tileKey(1, 16, -43));
shown = composeCells(base, tiles);
assert.deepEqual(shown.map(c => c[2]).sort((a, b) => a - b), [10, 50, 50, 1000],
  'a 1-degree tile alone replaces the level-0 cells inside it, not its neighbours');
// A level-0 answer cached from before the indexes were added
const legacy = base.map(c => c.slice(0, 7));
assert.deepEqual(composeCells(legacy, tiles).map(c => c[2]).sort((a, b) => a - b), [10, 50, 50, 1000]);
// Coverage of the view by the finest level
assert.equal(tilesCover(tiles, { w: -84.6, s: 33.5, e: -84.2, n: 33.9 }, 2), true);
assert.equal(tilesCover(tiles, { w: -85.2, s: 33.5, e: -84.2, n: 33.9 }, 2), false);
assert.equal(tilesCover(new Map(), { w: -84.6, s: 33.5, e: -84.2, n: 33.9 }, 2), false);

// Least recently used tiles go past the cap, never the view's
const many = new Map();
for (let i = 0; i < MAX_TILES_PER_LEVEL + 5; i++) {
  many.set(tileKey(2, 30, -100 + i), { level: 2, ty: 30, tx: -100 + i, cells: [], used: i });
}
many.set(tileKey(1, 15, -50), { level: 1, ty: 15, tx: -50, cells: [], used: 0 });
assert.equal(trimTiles(many, new Set([tileKey(2, 30, -100)])), 5);
assert.ok(many.has(tileKey(2, 30, -100)), 'the oldest stays when it is in view');
assert.ok(!many.has(tileKey(2, 30, -99)));
assert.ok(many.has(tileKey(1, 15, -50)), 'each level has its own cap');
assert.equal([...many.values()].filter(t => t.level === 2).length, MAX_TILES_PER_LEVEL);

// The API's request parsing: integer tile indexes in range, nothing else
const q = qs => parseCellRequest(new URLSearchParams(qs));
assert.deepEqual(q(''), { level: 0, ty: 0, tx: 0 });
assert.deepEqual(q('level=2&tile=33,-85'), { level: 2, ty: 33, tx: -85 });
assert.deepEqual(q('level=1&tile=16,-43'), { level: 1, ty: 16, tx: -43 });
assert.ok(q('level=3&tile=1,1').error);
assert.ok(q('level=2').error);
assert.ok(q('level=2&tile=33.7,-84.3').error, 'never a point');
assert.ok(q('level=2&tile=95,0').error);
assert.ok(q('level=1&tile=0,90').error, 'level 1 tiles are 2 degrees: 90 is past 180');
assert.deepEqual(q('level=1&tile=-45,-90'), { level: 1, ty: -45, tx: -90 });

console.log('map cells: ok');

// Two donuts in one 64px square get two keys, with the mode prefix in the key
{
  const used = {};
  const k1 = donutPosKey([-84.39, 33.75], 10, used, 'g');
  used[k1] = true;
  const k2 = donutPosKey([-84.391, 33.751], 10, used, 'g');
  assert.ok(k1.startsWith('g10:'));
  assert.notEqual(k1, k2, 'the second donut in a square is not dropped');
  used[k2] = true;
  assert.notEqual(donutPosKey([-84.3905, 33.7505], 10, used, 'g'), k2);
  assert.notEqual(donutPosKey([-84.39, 33.75], 10, {}, 'r'), k1, 'records and cells keys differ');
  console.log('donut keys: ok');
}

// Overlapping donuts merge; apart, they stay
{
  const r = t => (t >= 500 ? 32 : t >= 100 ? 26 : t >= 25 ? 21 : 16);
  const it = (id, x, y, total, safe = total) => ({ id, x, y, lng: x / 100, lat: y / 100, total, safe, good: 0, caution: 0, avoid: 0 });
  assert.deepEqual(mergeOverlapping([], r), []);
  let g = mergeOverlapping([it('a', 0, 0, 10), it('b', 100, 0, 10)], r);
  assert.equal(g.length, 2, '100px apart, two 16px donuts stay apart');
  g = mergeOverlapping([it('a', 0, 0, 10), it('b', 30, 0, 30)], r);
  assert.equal(g.length, 1, '30px apart they would overlap');
  assert.equal(g[0].total, 40);
  assert.equal(g[0].safe, 40);
  assert.deepEqual(g[0].ids.sort(), ['a', 'b']);
  assert.ok(Math.abs(g[0].x - 22.5) < 1e-9, 'count-weighted position');
  assert.ok(Math.abs(g[0].lng - 0.225) < 1e-9);
  assert.equal(g[0].r, 21);
  // A merge that grows the donut a size can reach a third one: a second pass
  g = mergeOverlapping([it('a', 0, 0, 90), it('b', 36, 0, 20), it('c', 0, 42, 21)], r);
  assert.equal(g.length, 1, '110 restaurants is a 26px donut, which now touches c');
  assert.equal(g[0].total, 131);
  // Nothing is lost
  const many = [];
  for (let i = 0; i < 60; i++) many.push(it(String(i), (i * 37) % 300, (i * 53) % 500, 1 + (i * 7) % 700));
  const sumIn = many.reduce((t, x) => t + x.total, 0);
  const out = mergeOverlapping(many, r);
  assert.equal(out.reduce((t, x) => t + x.total, 0), sumIn);
  assert.equal(out.reduce((t, x) => t + x.ids.length, 0), 60);
  let overlaps = 0;
  for (let i = 0; i < out.length; i++) {
    for (let j = i + 1; j < out.length; j++) {
      const lim = out[i].r + out[j].r + 2;
      if ((out[i].x - out[j].x) ** 2 + (out[i].y - out[j].y) ** 2 < lim * lim) overlaps++;
    }
  }
  assert.equal(overlaps, 0, 'no two donuts left touching');
  console.log('donut merge: ok');
}
