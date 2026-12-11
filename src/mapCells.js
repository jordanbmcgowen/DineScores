/**
 * The zoomed-out map's true totals (pure; `node tests/test_map_cells.mjs`).
 *
 * The browser holds only data.js's sample (about 65k of the database's
 * 780k restaurants, each city's newest) plus whatever it loads for the area
 * in view, and it must never hold the whole database (CLAUDE.md, the
 * iPhone-crash invariant). So until 2026-12-08 the zoomed-out donuts and the
 * list header counted that sample: "60,347 restaurants" for the whole
 * country, "5.9k" for Texas. /api/map-cells sends grid cells instead (each
 * one's restaurant count, grade mix and the mean position of its
 * restaurants), and while the records in view are not complete the map draws
 * its donuts from those cells and the header counts them. A cell is [lat,
 * lng, n, a, b, c, f, gy, gx]: gy and gx are its floored index at its size.
 *
 * Until 2026-12-11 every cell was 0.2 degrees (~20 km) at every zoom: a
 * little way out from a city the map lumped each suburb into one circle and
 * left the white space between them empty (owner, Atlanta at z10 on a phone:
 * three donuts of 3.0k, 1.8k and 1.7k, where z11's records had shown a
 * dozen). Now the area on screen loads finer cells as the map zooms in, in
 * tiles, and the map's clustering merges them back up at whatever zoom it
 * is at, so a donut covers about the same few dozen pixels at every zoom.
 */

// Level 0 is the whole country in one response; finer levels come in tiles
// (degrees) for the area on screen from the zoom `from` on. Each cell is a
// quarter of the one above, and every tile is a whole number of every
// coarser cell, so a tile stands in for exactly the coarser cells inside it.
// Must match MAP_CELL_LEVELS in dinescores_pipeline.py.
export const CELL_LEVELS = [
  { cell: 0.2, tile: null, from: 0 },
  { cell: 0.05, tile: 2, from: 8 },
  { cell: 0.0125, tile: 1, from: 10.5 },
];

// How many tiles of each finer level the page keeps (the least recently
// used beyond it are dropped, never one in view): about 2,000 cells at most
// per tile, so the cells source stays far below the records' cap.
export const MAX_TILES_PER_LEVEL = 24;

/** The finest level the map wants at this zoom (0, 1 or 2). */
export function cellLevelForZoom(zoom) {
  const z = zoom == null ? 0 : zoom;
  let level = 0;
  CELL_LEVELS.forEach((l, i) => { if (z >= l.from) level = i; });
  return level;
}

export const tileKey = (level, ty, tx) => `${level}:${ty}:${tx}`;

/**
 * Drop the least recently used tiles past `max` per level, never one whose
 * key is in `keep` (the view's). `tiles` is a Map of key to { level, used };
 * returns how many went.
 */
export function trimTiles(tiles, keep = new Set(), max = MAX_TILES_PER_LEVEL) {
  let dropped = 0;
  for (let level = 1; level < CELL_LEVELS.length; level++) {
    const old = [...tiles.entries()]
      .filter(([key, t]) => t.level === level && !keep.has(key))
      .sort((a, b) => (a[1].used || 0) - (b[1].used || 0));
    let inLevel = [...tiles.values()].filter(t => t.level === level).length;
    for (let i = 0; i < old.length && inLevel > max; i++) {
      tiles.delete(old[i][0]);
      inLevel--;
      dropped++;
    }
  }
  return dropped;
}

/**
 * The tiles of `level` that cover bounds ({w,s,e,n}), as { level, ty, tx,
 * key }; none for level 0 or more than `maxTiles` (a view that wide does not
 * want this level).
 */
export function tilesForBounds(bounds, level, maxTiles = 40) {
  const deg = CELL_LEVELS[level] && CELL_LEVELS[level].tile;
  if (!deg || !bounds) return [];
  const clamp = (v, lo, hi) => Math.min(hi, Math.max(lo, v));
  const s = clamp(bounds.s, -90, 90), n = clamp(bounds.n, -90, 90);
  const w = clamp(bounds.w, -180, 180), e = clamp(bounds.e, -180, 180);
  if (!(n > s) || !(e > w)) return [];
  const y0 = Math.floor(s / deg), y1 = Math.max(y0, Math.ceil(n / deg) - 1);
  const x0 = Math.floor(w / deg), x1 = Math.max(x0, Math.ceil(e / deg) - 1);
  if ((y1 - y0 + 1) * (x1 - x0 + 1) > maxTiles) return [];
  const out = [];
  for (let ty = y0; ty <= y1; ty++) {
    for (let tx = x0; tx <= x1; tx++) out.push({ level, ty, tx, key: tileKey(level, ty, tx) });
  }
  return out;
}

/** Is every tile of `level` over bounds loaded (`tiles`: Map of key to tile)? */
export function tilesCover(tiles, bounds, level) {
  const need = tilesForBounds(bounds, level);
  return need.length > 0 && need.every(t => tiles && tiles.has(t.key));
}

// How many cells of level `fine` fit along a tile or cell of level `coarse`
const per = (outerDeg, innerDeg) => Math.round(outerDeg / innerDeg);
const floorDiv = (a, k) => Math.floor(a / k);

// A cell's index, from the response or (a level-0 answer cached from before
// 2026-12-11 has none) from its position
function cellIndex(c, level) {
  if (c.length >= 9 && Number.isInteger(c[7]) && Number.isInteger(c[8])) return [c[7], c[8]];
  const k = per(1, CELL_LEVELS[level].cell);
  return [Math.floor(c[0] * k), Math.floor(c[1] * k)];
}

/**
 * The cells the map shows: every loaded tile of the finest level, then the
 * next level's cells outside those tiles, then level 0's outside both.
 * `tiles` is a Map of key to { level, ty, tx, cells }. Each restaurant counts
 * once, whatever mix of levels is loaded.
 */
export function composeCells(base, tiles) {
  if (!base) return null;
  if (!tiles || !tiles.size) return base;
  const loaded = [new Set(), new Set(), new Set()];
  for (const t of tiles.values()) loaded[t.level].add(`${t.ty},${t.tx}`);
  // Is the cell (level `level`, index gy, gx) inside a loaded tile of a finer level?
  const covered = (level, gy, gx) => {
    for (let fine = level + 1; fine < CELL_LEVELS.length; fine++) {
      if (!loaded[fine].size) continue;
      const k = per(CELL_LEVELS[fine].tile, CELL_LEVELS[level].cell);
      if (loaded[fine].has(`${floorDiv(gy, k)},${floorDiv(gx, k)}`)) return true;
    }
    return false;
  };
  const out = [];
  const levels = [...tiles.values()].sort((a, b) => b.level - a.level);
  for (const t of levels) {
    for (const c of t.cells || []) {
      const [gy, gx] = cellIndex(c, t.level);
      if (!covered(t.level, gy, gx)) out.push(c);
    }
  }
  for (const c of base) {
    const [gy, gx] = cellIndex(c, 0);
    if (!covered(0, gy, gx)) out.push(c);
  }
  return out;
}

// The map switches to its records from this zoom on, complete or not (the
// on-open GPS view, z12.5, shows pins). Was 11 while every cell was 20 km.
export const AGGREGATE_MAX_ZOOM = 12;

// From this zoom on the cells show only where the finest level has loaded
// for the whole view: a 0.2-degree cell over a few streets would be worse
// than the records (it is what z11 to z12 showed before the finer levels).
export const FINE_ONLY_ZOOM = 11;

/**
 * Should the map show the cells rather than its loaded records?
 *  - cells: the /api/map-cells payload's cells, or null (API down, local dev)
 *  - zoom: the map's zoom (null before the first viewport report: the map
 *    opens on the whole country)
 *  - viewComplete: every restaurant in the visible area has loaded (a
 *    viewport load that was not cut at its row limit covers it)
 *  - narrowed: a question the cells cannot answer is active (a city, metro
 *    or place, an issue filter, a search, Low scores near me); the grade
 *    filter is fine, the cells carry the grade mix
 *  - fineCovered: the finest level's tiles cover the view (only asked from
 *    FINE_ONLY_ZOOM on)
 */
export function showCells({ cells, zoom, viewComplete, narrowed, viewportZoom = 9, fineCovered = false }) {
  if (!cells || !cells.length || narrowed) return false;
  const z = zoom == null ? 0 : zoom;
  if (z >= AGGREGATE_MAX_ZOOM) return false;
  if (z >= viewportZoom && viewComplete) return false;
  if (z >= FINE_ONLY_ZOOM && !fineCovered) return false;
  return true;
}

const GRADE_INDEX = { A: 3, B: 4, C: 5, F: 6 };

/**
 * Apply the grade filter: a cell keeps only the selected grades' counts and
 * its total becomes their sum; cells left empty are dropped. No filter
 * returns the cells as they are.
 */
export function filterCells(cells, grades = []) {
  if (!cells) return [];
  const picked = (grades || []).filter(g => GRADE_INDEX[g]);
  if (!picked.length) return cells;
  const out = [];
  for (const cell of cells) {
    const next = [cell[0], cell[1], 0, 0, 0, 0, 0];
    for (const g of picked) {
      const i = GRADE_INDEX[g];
      next[i] = cell[i] || 0;
      next[2] += next[i];
    }
    if (next[2] > 0) out.push(next);
  }
  return out;
}

/** Restaurants in cells whose position lies inside bounds ({w,s,e,n}); all of them without bounds. */
export function countInBounds(cells, bounds) {
  let total = 0;
  for (const cell of cells || []) {
    if (!bounds || (cell[0] >= bounds.s && cell[0] <= bounds.n
      && cell[1] >= bounds.w && cell[1] <= bounds.e)) total += cell[2];
  }
  return total;
}

/** Is box `outer` ({w,s,e,n}) wholly inside one of `boxes`? */
export function boxCovered(boxes, outer) {
  if (!outer) return false;
  return (boxes || []).some(c => c && c.w <= outer.w && c.s <= outer.s && c.e >= outer.e && c.n >= outer.n);
}

/**
 * The cells as a GeoJSON source the map clusters (weights in properties).
 * wy and wx are the cell's position times its count, which the map sums per
 * cluster so a donut sits where its restaurants are (cellDonutCenter), not
 * halfway between a downtown cell and a few rural ones.
 */
export function cellsGeojson(cells) {
  return {
    type: 'FeatureCollection',
    features: (cells || []).map((c, k) => ({
      type: 'Feature',
      geometry: { type: 'Point', coordinates: [c[1], c[0]] },
      properties: { k, n: c[2], a: c[3], b: c[4], c: c[5], f: c[6], wy: c[0] * c[2], wx: c[1] * c[2] },
    })),
  };
}

/**
 * Donuts that would overlap on screen become one, so the map never shows a
 * pile of circles and groups merge continuously as the map zooms out (the
 * clustering underneath steps at whole zoom levels only: at zoom 9.0 it
 * leaves twice the donuts it leaves at 9.5). Largest first; a donut that
 * would touch one already placed (centres closer than the two radii plus
 * `gap` px) is added to it: counts summed, position the count-weighted mean.
 * Repeated while anything merges, since a merged donut can grow a size.
 *   items: [{ x, y (screen px), lng, lat, total, safe, good, caution, avoid, id }]
 *   radiusOf(total): the donut's radius in px
 * Returns [{ ...sums, x, y, lng, lat, r, ids }] (ids: the merged items' ids).
 */
export function mergeOverlapping(items, radiusOf, gap = 2) {
  let groups = (items || []).map(it => ({
    x: it.x, y: it.y, lng: it.lng, lat: it.lat, total: it.total || 0,
    safe: it.safe || 0, good: it.good || 0, caution: it.caution || 0, avoid: it.avoid || 0,
    r: radiusOf(it.total || 0), ids: [it.id],
  }));
  for (let pass = 0; pass < 4; pass++) {
    groups.sort((a, b) => b.total - a.total);
    const out = [];
    let merged = false;
    for (const g of groups) {
      const host = out.find(d => {
        const lim = d.r + g.r + gap;
        return (d.x - g.x) ** 2 + (d.y - g.y) ** 2 < lim * lim;
      });
      if (!host) { out.push(g); continue; }
      merged = true;
      const t = host.total + g.total;
      const w = t > 0 ? g.total / t : 0.5;
      host.x += (g.x - host.x) * w;
      host.y += (g.y - host.y) * w;
      host.lng += (g.lng - host.lng) * w;
      host.lat += (g.lat - host.lat) * w;
      host.total = t;
      host.safe += g.safe; host.good += g.good; host.caution += g.caution; host.avoid += g.avoid;
      host.r = radiusOf(t);
      host.ids.push(...g.ids);
    }
    groups = out;
    if (!merged) break;
  }
  return groups;
}

/**
 * A donut's key in the marker cache: its position quantized to ~64px squares
 * at the integer zoom `zb` (the world is 256 * 2^z px), so a donut survives
 * re-clustering in place. `used` holds the keys taken in this pass; a second
 * donut in one square gets '+' appended. The prefix ('r' records, 'g' cells)
 * is part of the key the check reads: until 2026-12-11 it was added after
 * the check, so two donuts in one square shared a key and the second
 * replaced the first (half of Atlanta's 5 km cells had no donut at zoom 10).
 */
export function donutPosKey(coords, zb, used, prefix = '') {
  const scale = Math.pow(2, zb) * 4;
  const x = ((coords[0] + 180) / 360) * scale;
  const latRad = (coords[1] * Math.PI) / 180;
  const y = (0.5 - Math.log(Math.tan(Math.PI / 4 + latRad / 2)) / (2 * Math.PI)) * scale;
  let key = `${prefix}${zb}:${Math.round(x)}:${Math.round(y)}`;
  while (used[key]) key += '+';
  return key;
}

/**
 * Where a rendered cells feature's donut goes, [lng, lat]: a cluster of
 * cells at its restaurants' mean position (the summed wx / wy over the
 * total), a lone cell where it is.
 */
export function cellDonutCenter(props, coords) {
  if (props && props.cluster && props.total > 0
    && Number.isFinite(props.wx) && Number.isFinite(props.wy)) {
    return [props.wx / props.total, props.wy / props.total];
  }
  return coords;
}

/**
 * One donut's counts from a rendered feature of the cells source: a cluster
 * of cells carries sums (clusterProperties), a lone cell its own counts.
 * Shaped like a records cluster's properties, so one donut drawer serves both.
 */
export function cellDonutProps(props) {
  if (props.cluster) {
    return {
      point_count: props.total || 0, safe: props.safe || 0, good: props.good || 0,
      caution: props.caution || 0, avoid: props.avoid || 0,
    };
  }
  return {
    point_count: props.n || 0, safe: props.a || 0, good: props.b || 0,
    caution: props.c || 0, avoid: props.f || 0,
  };
}
