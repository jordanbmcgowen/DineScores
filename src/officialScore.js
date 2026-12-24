// How to show a health department's own number (original_score, `os`).
//
// Most departments publish a 0-100 score, higher is better, and the card
// prints it as "Official score 94". These publish points AGAINST the place
// instead, lower is better: a perfect McKinney visit is 0 demerits and read
// "Official score 0" until 2026-12-11. The list is every source whose stored
// original_score sat under its risk score on most rows (a D1 query that day).
// Pure; shared by the card, the restaurant page and the public API.
// Tests: node tests/test_official_score.mjs

const DEMERITS = 'demerits';
// The kind's name is an /api/v1 value (official_score_kind) and stays; what a
// reader sees is "penalty points" (owner's word rule, 2026-12-22: "violation"
// is the health department's word, and only NYC calls its points that).
const POINTS = 'violation points';
const POINTS_SHOWN = 'penalty points';
const DEDUCTED = 'points deducted';

export const OFFICIAL_POINT_SCALES = {
  // NYC's "score" is violation points: 0-13 is an A.
  'NYC Open Data': POINTS,
  'Southern Nevada Health District': DEMERITS,
  // Washington's red and blue points.
  'King County Open Data': POINTS,
  'Snohomish County Health Department': POINTS,
  'Kitsap Public Health District': POINTS,
  'Tacoma-Pierce County Health Department': POINTS,
  'Thurston County Public Health & Social Services': POINTS,
  'Benton-Franklin WA Health Dept': POINTS,
  'Grant County WA Health Dept': POINTS,
  'Clallam County WA Health Dept': POINTS,
  'Island County WA Health Dept': POINTS,
  'Okanogan County WA Health Dept': POINTS,
  'Adams County WA Health Dept': POINTS,
  'Walla Walla County WA Health Dept': POINTS,
  'Salt Lake County Health Department': POINTS,
  'Utah County Health Dept': DEMERITS,
  // The Texas form's demerit total.
  'Fort Worth Health Dept': DEMERITS,
  'Frisco Health Dept': DEMERITS,
  'McKinney Health Inspections': DEMERITS,
  'Smith County TX Health Dept': DEMERITS,
  'Waco-McLennan County Public Health District': DEMERITS,
  'City of Nacogdoches Inspection Services': DEMERITS,
  // Colorado's risk-index points.
  'Colorado CDPHE Health Dept': POINTS,
  'El Paso County CO Health Dept': POINTS,
  'Larimer County Health Dept': POINTS,
  'Adams County Health Dept': POINTS,
  'Weld County Health Dept': POINTS,
  'Arapahoe County Health Dept': POINTS,
  'Douglas County CO Health Dept': POINTS,
  'Pueblo County Health Dept': POINTS,
  'Mesa County Health Dept': POINTS,
  'Broomfield Health Dept': POINTS,
  // Merced County CA: the county's points total (0-6 Good, 7-13
  // Satisfactory, 14+ Unsatisfactory).
  'Merced County Environmental Health': POINTS,
  // Published as a negative number: -22 is 22 points off a perfect 0.
  'San Luis Obispo County Health Dept': DEDUCTED,
};

// 'score' for a 0-100 score (higher is better), else the unit of the points.
export function officialScoreKind(source) {
  return OFFICIAL_POINT_SCALES[String(source || '').trim()] || 'score';
}

// "Official score 94", "0 demerits", "12 penalty points",
// "22 points deducted"; '' when the department published no number.
export function officialScoreText(source, os) {
  if (os === null || os === undefined || os === '') return '';
  const n = Number(os);
  if (!Number.isFinite(n)) return '';
  const kind = officialScoreKind(source);
  if (kind === 'score') return `Official score ${n}`;
  const v = Math.abs(n);
  if (kind === DEMERITS && v === 1) return '1 demerit';
  if (kind === POINTS) return v === 1 ? '1 penalty point' : `${v} ${POINTS_SHOWN}`;
  if (kind === DEDUCTED && v === 1) return '1 point deducted';
  return `${v} ${kind}`;
}
