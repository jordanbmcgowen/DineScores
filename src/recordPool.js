/**
 * The pool of restaurant records the page holds, kept to a size a phone can
 * carry. Pure functions (no DOM, no React) so tests/test_record_pool.mjs can
 * check them under node.
 *
 * The pool is the embedded data.js records (always kept, always first) plus
 * the records loaded on demand as the user moves: the area in view, the
 * cells around a GPS fix, a selected city, metro or place, a picked search
 * result. Each record on the map costs the page about 6 MB per thousand
 * (the cluster index keeps one tree per zoom level down to z19), so an
 * afternoon of panning from city to city used to add up without limit:
 * 170k records measured 1.2 GB in an iPhone-sized browser, and iOS kills a
 * tab somewhere past that. The whole-database sync that crashed every
 * iPhone on 2026-11-28 was the same cost paid all at once.
 *
 * So the on-demand part is capped. Past LAZY_LIMIT the oldest-loaded records
 * are dropped down to LAZY_KEEP, except those the user is using right now
 * (see makeProtector). Even those give way at LAZY_HARD_LIMIT, oldest-loaded
 * first: nothing the user does may grow the page without bound. A dropped
 * area simply loads again when the user comes back to it; the caller forgets
 * its "already loaded" marks for that.
 */

import { snapBbox } from './areaGrid.js';

export const LAZY_LIMIT = 20000;
export const LAZY_KEEP = 12000;
// Room for the largest single load (a metro roster, 30,000) plus the view
export const LAZY_HARD_LIMIT = 40000;

const inBox = (b, lat, lng) => lng >= b.w && lng <= b.e && lat >= b.s && lat <= b.n;

/**
 * The area a viewport load asks the API for: the visible bounds padded 18%
 * and snapped outward to the request grid. Protecting this same box means a
 * trim never drops a record the very next viewport load would bring back.
 */
export function viewLoadBox(bounds) {
  if (!bounds) return null;
  const padX = (bounds.e - bounds.w) * 0.18;
  const padY = (bounds.n - bounds.s) * 0.18;
  return snapBbox({
    w: bounds.w - padX, s: bounds.s - padY,
    e: bounds.e + padX, n: bounds.n + padY,
  });
}

/** A box of `meters` around a { lat, lng } position, or null. */
export function boxAround(pos, meters) {
  if (!pos || !Number.isFinite(pos.lat) || !Number.isFinite(pos.lng)) return null;
  const dLat = meters / 111320;
  const dLng = dLat / Math.max(0.2, Math.cos((pos.lat * Math.PI) / 180));
  return { w: pos.lng - dLng, s: pos.lat - dLat, e: pos.lng + dLng, n: pos.lat + dLat };
}

/**
 * Builds the test for "the user is using this record now":
 * - it sits in one of `boxes` (the area in view, the area around the user),
 * - it belongs to the selected `city` (in `state`, when given) or `metro`,
 *   or passes `inPlace`
 *   (the selected place's own test),
 * - its id is in `ids` (the open preview, the open report, the records that
 *   just arrived).
 */
export function makeProtector({
  boxes = [], city = null, state = null, metro = null, inPlace = null, ids = null,
} = {}) {
  const live = boxes.filter(Boolean);
  return r => {
    if (ids && ids.has(r.i)) return true;
    if (city && r.c === city && (!state || r.s === state)) return true;
    if (metro && r.m === metro) return true;
    if (r.lt && r.ln) {
      for (const b of live) if (inBox(b, r.lt, r.ln)) return true;
      if (inPlace && inPlace(r.lt, r.ln)) return true;
    }
    return false;
  };
}

/**
 * Trim the on-demand part of `pool` (everything after the first
 * `embeddedCount` records, oldest-loaded first) when it is over `limit`:
 * protected records stay, then the newest-loaded ones until `keep` are kept.
 * Protected records can hold the result above `keep` (a selected metro of
 * 30,000 is kept whole) but never above `hardLimit`: past it the
 * oldest-loaded records go, protected or not.
 * Returns { pool, evicted }; `pool` is the same array when nothing is dropped.
 */
export function trimLazy(pool, embeddedCount, {
  limit = LAZY_LIMIT, keep = LAZY_KEEP, hardLimit = LAZY_HARD_LIMIT, protect = null,
} = {}) {
  const lazyCount = pool.length - embeddedCount;
  if (lazyCount <= limit) return { pool, evicted: [] };
  const keepFlag = new Uint8Array(lazyCount);
  let kept = 0;
  if (protect) {
    for (let k = 0; k < lazyCount; k++) {
      if (protect(pool[embeddedCount + k])) { keepFlag[k] = 1; kept++; }
    }
  }
  for (let k = lazyCount - 1; k >= 0 && kept < keep; k--) {
    if (!keepFlag[k]) { keepFlag[k] = 1; kept++; }
  }
  for (let k = 0; k < lazyCount && kept > hardLimit; k++) {
    if (keepFlag[k]) { keepFlag[k] = 0; kept--; }
  }
  if (kept === lazyCount) return { pool, evicted: [] };
  const next = pool.slice(0, embeddedCount);
  const evicted = [];
  for (let k = 0; k < lazyCount; k++) {
    const r = pool[embeddedCount + k];
    if (keepFlag[k]) next.push(r); else evicted.push(r);
  }
  return { pool: next, evicted };
}

/**
 * Gives a record already in the pool the coordinates a later load carries
 * when it has none. An embedded data.js record can lack a pin that D1 has
 * since gained (the map-pins job fills D1 first, and data.js only while it
 * has room under the 24 MB cap), and a load skips every id it already holds,
 * so without this the place would stay off the map. Coordinates only: the
 * pool's record is otherwise kept as it is. Returns the new pool, or null
 * when nothing changed. Run: node tests/test_record_pool.mjs
 */
export function fillMissingCoords(pool, records) {
  const want = new Map();
  for (const r of records) {
    if (r && r.i && r.lt && r.ln) want.set(r.i, r);
  }
  if (!want.size) return null;
  let next = null;
  for (let k = 0; k < pool.length; k++) {
    const p = pool[k];
    if (p.lt && p.ln) continue;
    const r = want.get(p.i);
    if (!r) continue;
    if (!next) next = pool.slice();
    next[k] = { ...p, lt: r.lt, ln: r.ln };
  }
  return next;
}
