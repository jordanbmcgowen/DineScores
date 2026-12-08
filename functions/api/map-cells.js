/**
 * GET /api/map-cells — the zoomed-out map's true totals.
 *
 * Returns { cell, cells: [[lat, lng, n, a, b, c, f], ...] }: every pinned
 * restaurant counted into a grid cell `cell` degrees square, with the cell's
 * grade mix (A, B, C, F) and the mean position of its restaurants. Below
 * street level the browser holds only data.js's sample (about 65k of 750k)
 * plus what it loads for the area in view, so it draws its donuts and the
 * list header's count from these instead (src/mapCells.js).
 *
 * Reads the precomputed `map_cells` table that every SQL file the pipeline
 * writes rebuilds (D1_MAP_CELLS_SQL, ~7,500 rows); the request takes no
 * parameters, so nothing about the visitor reaches the database. Edge-cached
 * for an hour like the rest of the API. A 503 (no table yet, D1 down) leaves
 * the map on its loaded records, as before these existed.
 */
import { jsonResponse, dbUnavailable, edgeCached, retryOnce } from './_utils.js';

// Must match MAP_CELL_DEG in dinescores_pipeline.py
export const MAP_CELL_DEG = 0.2;

export const onRequestGet = context => edgeCached(context, handleGet);

export async function readMapCells(db) {
  const { results } = await retryOnce(() =>
    db.prepare('SELECT lat, lng, n, a, b, c, f FROM map_cells').all());
  return (results || [])
    .filter(r => r.n > 0 && Number.isFinite(r.lat) && Number.isFinite(r.lng))
    .map(r => [r.lat, r.lng, r.n, r.a || 0, r.b || 0, r.c || 0, r.f || 0]);
}

async function handleGet({ env }) {
  if (!env.DB) return dbUnavailable();
  try {
    const cells = await readMapCells(env.DB);
    if (!cells.length) return dbUnavailable();
    return jsonResponse({ cell: MAP_CELL_DEG, cells });
  } catch {
    return dbUnavailable();
  }
}
