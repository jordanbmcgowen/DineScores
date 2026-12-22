// Area requests never reveal where the user is.
//
// Every box the map sends to /api/restaurants (viewport loads, the boxes
// around a GPS fix, the search box's "nearby" scope) is first grown outward
// to a coarse grid, so the server only ever sees a grid-aligned area of at
// least GRID_MIN_STEP degrees (~5 km / 3 miles), never a box centred on a
// device's position. Exact distances, sorting and the "near me" alert are
// all worked out in the browser from the records that come back.
//
// The cell size grows with the box (a power of two times the minimum, at
// least a quarter of the box's longer side), so a large box snaps to large
// cells and nearby visitors send the same boxes, which the edge cache can
// then answer.

export const GRID_MIN_STEP = 0.05;
// The cells stop growing here: at 3.2 degrees a 4K screen's box at zoom 9
// (about 7 x 4 degrees) snapped out to 12.8 x 9.6, and the server refuses a
// box past 12 x 8 since 2026-12-22 (functions/api/restaurants.js).
export const GRID_MAX_STEP = 0.8;

export function gridStep(box) {
  const span = Math.max(box.e - box.w, box.n - box.s, 0);
  let step = GRID_MIN_STEP;
  while (step < span / 4 && step < GRID_MAX_STEP) step *= 2;
  return step;
}

// The largest box the map asks for, before snapping: about a 5K screen's
// view at zoom 9. A larger one keeps its centre (a browser zoomed far out;
// the edges show the cell donuts until the user zooms in). Snapped out by at
// most a cell a side, it stays inside the server's 12 x 8.
export const MAP_BOX_MAX_WIDTH = 10;
export const MAP_BOX_MAX_HEIGHT = 6;

/** `box` cut down to MAP_BOX_MAX_* around its centre, else as it is. */
export function cropBox(box) {
  if (!box || ![box.w, box.s, box.e, box.n].every(Number.isFinite)) return box;
  let { w, s, e, n } = box;
  if (e - w > MAP_BOX_MAX_WIDTH) {
    const c = (w + e) / 2;
    w = c - MAP_BOX_MAX_WIDTH / 2;
    e = c + MAP_BOX_MAX_WIDTH / 2;
  }
  if (n - s > MAP_BOX_MAX_HEIGHT) {
    const c = (s + n) / 2;
    s = c - MAP_BOX_MAX_HEIGHT / 2;
    n = c + MAP_BOX_MAX_HEIGHT / 2;
  }
  return { w, s, e, n };
}

const round2 = v => Math.round(v * 100) / 100;
const clamp = (v, lo, hi) => Math.min(hi, Math.max(lo, v));

/** The smallest grid-aligned box containing `box` ({ w, s, e, n }). */
export function snapBbox(box) {
  if (!box || ![box.w, box.s, box.e, box.n].every(Number.isFinite)) return box;
  const step = gridStep(box);
  const down = v => round2(Math.floor(round2(v / step * 1e6) / 1e6) * step);
  const up = v => round2(Math.ceil(round2(v / step * 1e6) / 1e6) * step);
  let w = down(box.w), s = down(box.s), e = up(box.e), n = up(box.n);
  // A box exactly on a grid line still gets a cell's width
  if (e <= w) e = round2(w + step);
  if (n <= s) n = round2(s + step);
  return {
    w: clamp(w, -180, 180), s: clamp(s, -90, 90),
    e: clamp(e, -180, 180), n: clamp(n, -90, 90),
  };
}

/** The bbox= value for a snapped box: "w,s,e,n", two decimals. */
export function bboxParam(box) {
  const b = snapBbox(box);
  return [b.w, b.s, b.e, b.n].map(v => v.toFixed(2)).join(',');
}
