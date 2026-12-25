/**
 * DineScores API client (Cloudflare Pages Functions backed by D1).
 * All helpers fail soft (empty results, or null where "could not load" must
 * differ from "none") so callers can fall back
 * to other data sources.
 */

import { bboxParam, snapBbox, cropBox } from './areaGrid.js';

async function getJson(path) {
  const res = await fetch(path, { headers: { Accept: 'application/json' } });
  if (!res.ok) {
    const error = new Error(`API ${path} -> ${res.status}`);
    error.status = res.status;
    throw error;
  }
  return res.json();
}

// Waits before the second and third try of a read the restaurant card needs
// (its record, its inspections). A busy D1 answers 503 and usually reads a
// second later: on 2026-12-18 one card showed an A with "No history
// available" and no findings after a single 503 on each read.
export const CARD_RETRY_WAITS_MS = [700, 2000];

const sleep = ms => new Promise(resolve => setTimeout(resolve, ms));

/**
 * getJson, tried again after a network error, a 5xx or a 429. A 4xx answer
 * (not found, a bad id) is final.
 */
export async function getJsonRetry(path, waits = CARD_RETRY_WAITS_MS) {
  for (let attempt = 0; ; attempt++) {
    try {
      return await getJson(path);
    } catch (error) {
      const final = error.status && error.status < 500 && error.status !== 429;
      if (final || attempt >= waits.length) throw error;
      await sleep(waits[attempt]);
    }
  }
}

/**
 * Full inspection history for a restaurant, newest first: [] when it has
 * none, null when it could not be read (the card then says so and offers to
 * try again, rather than "No history available").
 */
export async function fetchHistoryFromApi(restaurantId) {
  try {
    const rows = await getJsonRetry(`/api/restaurants/${restaurantId}/history`);
    return Array.isArray(rows) ? rows : [];
  } catch {
    return null;
  }
}

/**
 * Every restaurant in a city or metro, in lite form (no violation summaries —
 * those load per-restaurant when a detail panel opens). Lite records omit the
 * `vs` key entirely so callers can distinguish "not loaded" from "none".
 * A city's `state` keeps Arlington TX apart from Arlington VA.
 */
export async function fetchAreaFromApi({ city, state = null, metro }, limit = 30000) {
  const param = metro
    ? `metro=${encodeURIComponent(metro)}`
    : `city=${encodeURIComponent(city)}${state ? `&state=${encodeURIComponent(state)}` : ''}`;
  try {
    const rows = await getJson(`/api/restaurants?${param}&fields=lite&limit=${limit}`);
    return Array.isArray(rows) ? rows : [];
  } catch {
    return [];
  }
}

/**
 * Name search across the ENTIRE database (not just loaded records), lite
 * records. Used by the search box's suggestion dropdown. With a `bbox`
 * ({ w, s, e, n }) only matches inside it come back: the server orders by
 * inspection date, not distance, so a nationwide "pizza" never includes the
 * one down the street unless the search is scoped.
 */
export async function fetchSearchFromApi(q, limit = 10, bbox = null) {
  if (!q || q.length < 2) return [];
  const box = bbox
    ? `&bbox=${bboxParam(bbox)}`
    : '';
  try {
    const rows = await getJson(
      `/api/restaurants?q=${encodeURIComponent(q)}${box}&fields=lite&limit=${limit}`
    );
    return Array.isArray(rows) ? rows : [];
  } catch {
    return [];
  }
}

/** One restaurant's full record (including violation summaries). */
export async function fetchRestaurantDetail(id) {
  try {
    const rec = await getJsonRetry(`/api/restaurants/${id}`);
    return rec && rec.i ? rec : null;
  } catch {
    return null;
  }
}

/**
 * Restaurants within a map bounding box (compact data.js-shaped records).
 * bbox = { w, s, e, n }. Returns { records, truncated } — truncated is true
 * when the result hit the row limit (the viewport is denser than one page,
 * so it should be re-queried at a tighter zoom rather than cached as complete),
 * and box is the grid-snapped area actually requested.
 */
export async function fetchBboxFromApi(bbox, limit = 5000) {
  // At most MAP_BOX_MAX_* around the view's centre (the server refuses a
  // wider box), then snapped to a coarse grid (areaGrid.js): never a box
  // around the user. `box` is what was asked for, so a cropped view is not
  // marked covered past its crop.
  const asked = cropBox(bbox);
  try {
    const rows = await getJson(
      `/api/restaurants?bbox=${bboxParam(asked)}&fields=lite&limit=${limit}`
    );
    const records = Array.isArray(rows) ? rows : [];
    return { records, truncated: records.length >= limit, box: snapBbox(asked) };
  } catch {
    return { records: [], truncated: false, box: snapBbox(asked) };
  }
}

/**
 * One-time probe: is the D1-backed API reachable? Returns { total, cities }:
 * the database's TRUE restaurant total and its city index (every city with
 * 25+ pinned places, with state, count and bounding box; what the search box
 * offers as cities), or null in environments (local dev, offline) where only
 * the embedded data.js exists. Tolerates both response shapes ({ total,
 * cities } and the legacy bare array) so a stale cached response can't break
 * the probe.
 */
export async function probeApi() {
  try {
    const body = await getJson('/api/cities');
    const rows = Array.isArray(body) ? body : body?.cities;
    const cities = Array.isArray(rows) ? rows : [];
    const total = body && typeof body.total === 'number' && body.total > 0
      ? body.total
      : cities.reduce((sum, c) => sum + (c.restaurant_count || 0), 0);
    return total > 0 ? { total, cities } : null;
  } catch {
    return null;
  }
}

/**
 * The zoomed-out map's true totals: ~7,600 grid cells 0.2 degrees square
 * with each one's restaurant count and grade mix (src/mapCells.js). Null when
 * the API or the table is not there, so the map keeps counting its loaded
 * records.
 */
export async function fetchMapCells() {
  try {
    const body = await getJson('/api/map-cells');
    return body && Array.isArray(body.cells) && body.cells.length ? body.cells : null;
  } catch {
    return null;
  }
}

/**
 * One tile of finer cells (level 1: a 2-degree tile of 0.05-degree cells;
 * level 2: a 1-degree tile of 0.0125-degree cells). Asked by the tile's
 * integer index, never a point (areaGrid.js's rule). An empty list is a tile
 * with no restaurant; null is a failed request.
 */
export async function fetchMapCellTile(level, ty, tx) {
  try {
    const body = await getJson(`/api/map-cells?level=${level}&tile=${ty},${tx}`);
    return body && Array.isArray(body.cells) ? body.cells : null;
  } catch {
    return null;
  }
}

/** Other records at the restaurant's address under a close name
 * (src/placeLinks.js); [] when there are none or the read fails. */
export async function fetchPlaceLinksFromApi(restaurantId) {
  try {
    const rows = await getJson(`/api/restaurants/${encodeURIComponent(restaurantId)}/links`);
    return Array.isArray(rows) ? rows : [];
  } catch {
    return [];
  }
}

/** Official ungraded follow-ups, separate from scored inspection history. */
export async function fetchFollowupsFromApi(restaurantId) {
  try {
    const rows = await getJsonRetry(`/api/restaurants/${encodeURIComponent(restaurantId)}/followups`);
    return Array.isArray(rows) ? rows : [];
  } catch {
    return [];
  }
}
