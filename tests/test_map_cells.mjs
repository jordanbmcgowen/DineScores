// node tests/test_map_cells.mjs — the zoomed-out map's true totals (src/mapCells.js)
import assert from 'node:assert/strict';
import {
  showCells, filterCells, countInBounds, boxCovered, cellsGeojson, cellDonutProps, AGGREGATE_MAX_ZOOM,
} from '../src/mapCells.js';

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
assert.equal(showCells({ cells, zoom: AGGREGATE_MAX_ZOOM, viewComplete: false, narrowed: false }), false);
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
assert.deepEqual(gj.features[1].properties, { k: 1, n: 5000, a: 4000, b: 600, c: 300, f: 100 });
assert.deepEqual(cellDonutProps(gj.features[0].properties),
  { point_count: 1000, safe: 800, good: 120, caution: 50, avoid: 30 });
assert.deepEqual(
  cellDonutProps({ cluster: true, cluster_id: 7, point_count: 2, total: 6000, safe: 4800, good: 720, caution: 350, avoid: 130 }),
  { point_count: 6000, safe: 4800, good: 720, caution: 350, avoid: 130 },
  'a cluster of cells counts restaurants, not cells');

console.log('map cells: ok');
