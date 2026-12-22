/**
 * GET /api/map-cells — the zoomed-out map's true totals.
 *
 * Every pinned restaurant counted into a grid cell, with the cell's grade
 * mix (A, B, C, F) and the mean position of its restaurants. Below street
 * level the browser holds only data.js's sample (about 65k of 780k) plus what
 * it loads for the area in view, so it draws its donuts and the list header's
 * count from these instead (src/mapCells.js).
 *
 * Three levels (MAP_CELL_LEVELS in dinescores_pipeline.py):
 *   GET /api/map-cells                     level 0: the whole country,
 *                                          0.2-degree cells (~7,600)
 *   GET /api/map-cells?level=1&tile=ty,tx  0.05-degree cells of one 2-degree tile
 *   GET /api/map-cells?level=2&tile=ty,tx  0.0125-degree cells of one 1-degree tile
 * Each answers { level, cell, tile, cells: [[lat, lng, n, a, b, c, f, gy, gx],
 * ...] }; a tile with no restaurant answers an empty list. A tile is asked
 * for by its integer index (floor(lat / tile degrees)), never by a point, so
 * a request names a 1- or 2-degree square and nothing about the visitor.
 *
 * Reads the precomputed `map_cell_tiles` table that every SQL file the
 * pipeline writes rebuilds (D1_MAP_CELLS_SQL): one primary-key row a request,
 * served as stored without parsing. Edge-cached for an hour like the rest of
 * the API. A 503 (no table yet, D1 down) leaves the map on its loaded
 * records, as before these existed.
 */
import { jsonResponse, dbUnavailable, edgeCached, retryRead, readDb } from './_utils.js';

// Must match MAP_CELL_LEVELS in dinescores_pipeline.py and src/mapCells.js
export const CELL_LEVELS = [
  { cell: 0.2, tile: null },
  { cell: 0.05, tile: 2 },
  { cell: 0.0125, tile: 1 },
];
export const MAP_CELL_DEG = CELL_LEVELS[0].cell;

export const onRequestGet = context => edgeCached(context, handleGet, { params: ['level', 'tile'] });

/**
 * The request's level and tile, or an error string. No parameters is level
 * 0, the whole country.
 */
export function parseCellRequest(searchParams) {
  const levelParam = searchParams.get('level');
  const tileParam = searchParams.get('tile');
  if (levelParam == null && tileParam == null) return { level: 0, ty: 0, tx: 0 };
  if (levelParam === '0' && tileParam == null) return { level: 0, ty: 0, tx: 0 };
  if (!/^[12]$/.test(levelParam || '')) return { error: 'level must be 0, 1 or 2' };
  const m = /^(-?\d{1,3}),(-?\d{1,3})$/.exec(tileParam || '');
  if (!m) return { error: 'tile must be ty,tx' };
  const level = Number(levelParam);
  const ty = Number(m[1]), tx = Number(m[2]);
  const deg = CELL_LEVELS[level].tile;
  if (ty < Math.floor(-90 / deg) || ty >= Math.ceil(90 / deg)
    || tx < Math.floor(-180 / deg) || tx >= Math.ceil(180 / deg)) {
    return { error: 'tile out of range' };
  }
  return { level, ty, tx };
}

function cellsResponse(level, ty, tx, cellsJson) {
  const head = { level, cell: CELL_LEVELS[level].cell, tile: [ty, tx] };
  // The stored text is the JSON array as SQLite's json_group_array wrote it
  const body = `${JSON.stringify(head).slice(0, -1)},"cells":${cellsJson || '[]'}}`;
  return new Response(body, {
    status: 200,
    headers: {
      'Content-Type': 'application/json; charset=utf-8',
      'Cache-Control': 'public, max-age=3600',
      'Access-Control-Allow-Origin': '*',
    },
  });
}

export async function readCellTile(db, level, ty, tx) {
  const row = await retryRead(() =>
    db.prepare('SELECT cells FROM map_cell_tiles WHERE level = ? AND ty = ? AND tx = ?')
      .bind(level, ty, tx).first());
  return row ? row.cells : null;
}

// The single-level table the map read until 2026-12-11, while a deploy
// waits for map_cell_tiles; the pipeline drops it once the tiles exist
export async function readMapCells(db) {
  const { results } = await retryRead(() =>
    db.prepare('SELECT lat, lng, n, a, b, c, f, gy, gx FROM map_cells').all());
  return (results || [])
    .filter(r => r.n > 0 && Number.isFinite(r.lat) && Number.isFinite(r.lng))
    .map(r => [r.lat, r.lng, r.n, r.a || 0, r.b || 0, r.c || 0, r.f || 0, r.gy, r.gx]);
}

async function handleGet({ env, request }) {
  const asked = parseCellRequest(new URL(request.url).searchParams);
  if (asked.error) return jsonResponse({ error: asked.error }, { status: 400, maxAge: 0 });
  if (!env.DB) return dbUnavailable();
  const { level, ty, tx } = asked;
  const db = readDb(env);
  let text = null;
  try {
    text = await readCellTile(db, level, ty, tx);
  } catch {
    if (level !== 0) return dbUnavailable();
    try {
      const cells = await readMapCells(db);
      if (!cells.length) return dbUnavailable();
      return cellsResponse(0, 0, 0, JSON.stringify(cells));
    } catch {
      return dbUnavailable();
    }
  }
  // Level 0 always has its row; a missing one means the table is being built
  if (level === 0 && !text) return dbUnavailable();
  return cellsResponse(level, ty, tx, text);
}

export { handleGet };
