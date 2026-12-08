/**
 * The zoomed-out map's true totals (pure; `node tests/test_map_cells.mjs`).
 *
 * The browser holds only data.js's sample (about 65k of the database's
 * 750k restaurants, each city's newest) plus whatever it loads for the area
 * in view, and it must never hold the whole database (CLAUDE.md, the
 * iPhone-crash invariant). So until 2026-12-08 the zoomed-out donuts and the
 * list header counted that sample: "60,347 restaurants" for the whole
 * country, "5.9k" for Texas. /api/map-cells sends ~7,500 grid cells instead
 * (each 0.2 degrees square: its restaurant count, grade mix and the mean
 * position of its restaurants), and while the records in view are not
 * complete the map draws its donuts from those cells and the header counts
 * them. A cell is [lat, lng, n, a, b, c, f].
 */

// The map switches to its records from this zoom on, complete or not:
// at street level a 20 km cell would be one huge donut over a few blocks.
export const AGGREGATE_MAX_ZOOM = 11;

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
 */
export function showCells({ cells, zoom, viewComplete, narrowed, viewportZoom = 9 }) {
  if (!cells || !cells.length || narrowed) return false;
  const z = zoom == null ? 0 : zoom;
  if (z >= AGGREGATE_MAX_ZOOM) return false;
  if (z >= viewportZoom && viewComplete) return false;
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

/** The cells as a GeoJSON source the map clusters (weights in properties). */
export function cellsGeojson(cells) {
  return {
    type: 'FeatureCollection',
    features: (cells || []).map((c, k) => ({
      type: 'Feature',
      geometry: { type: 'Point', coordinates: [c[1], c[0]] },
      properties: { k, n: c[2], a: c[3], b: c[4], c: c[5], f: c[6] },
    })),
  };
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
