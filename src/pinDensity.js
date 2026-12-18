/**
 * How big the map's restaurant pins are drawn, from how many are in view:
 * a few pins get big, easy-to-tap discs, a packed view shrinks them only as
 * far as their letters stay readable.
 *
 * The size changes only once the count is well past a band's edge
 * (`nextDensity`). Until 2026-12-18 it changed at the edge itself, so a
 * view holding 12 or 13 pins flipped every pin between two sizes, animated,
 * whenever the camera moved a little: the GPS button re-centered on every
 * fix, a phone's fix wanders by tens of meters, and the owner saw every pin
 * on his street grow and shrink over and over. Pure; `node
 * tests/test_pin_density.mjs`.
 */

// Upper pin count of each band and the size factor drawn for it; above the
// last band the floor factor applies (~14px marker at mid zoom).
export const DENSITY_BANDS = [
  [12, 1.5],
  [30, 1.3],
  [80, 1.12],
  [200, 1.0],
  [500, 0.85],
];
export const DENSITY_FLOOR = 0.72;

// How far past a band's edge the count must go before the size changes:
// a quarter of the edge's count, and never less than three pins.
const MARGIN_SHARE = 0.25;
const MARGIN_MIN = 3;

function bandOf(count) {
  for (let i = 0; i < DENSITY_BANDS.length; i++) {
    if (count <= DENSITY_BANDS[i][0]) return i;
  }
  return DENSITY_BANDS.length;
}

function factorOf(band) {
  return band < DENSITY_BANDS.length ? DENSITY_BANDS[band][1] : DENSITY_FLOOR;
}

/** The size factor for a count of pins in view, with no memory. */
export function densityFactor(count) {
  return factorOf(bandOf(count));
}

/**
 * The size factor to draw now, given the one drawn so far (`current`, or
 * null for none yet). A count inside the current band, or only just past
 * its edge, keeps the current size.
 */
export function nextDensity(count, current) {
  const target = densityFactor(count);
  if (current == null || target === current) return target;
  let band = -1;
  for (let i = 0; i <= DENSITY_BANDS.length; i++) {
    if (factorOf(i) === current) { band = i; break; }
  }
  if (band < 0) return target; // a factor from older code: start over
  const margin = edge => Math.max(MARGIN_MIN, Math.round(edge * MARGIN_SHARE));
  if (bandOf(count) > band) {
    // More pins: shrink only once clearly past the band's upper edge
    const edge = DENSITY_BANDS[band][0];
    return count >= edge + margin(edge) ? target : current;
  }
  // Fewer pins: grow only once clearly under the band's lower edge
  const edge = DENSITY_BANDS[band - 1][0];
  return count <= edge - margin(edge) ? target : current;
}
