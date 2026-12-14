/**
 * A note on how a health department publishes, for every place it inspects,
 * where that changes how its grades read. The card (InspectionModal.jsx),
 * the restaurant page (functions/restaurant) and /api/v1 (`source_note`)
 * show it.
 *
 * Suffolk County NY (owner, 2026-12-14): the county posts only the visits
 * that found a violation. A clean visit never reaches DineScores, so a
 * place there blends only its visits with findings, and its grade can run
 * lower than a place's in a county that posts every visit.
 *
 * Matched on the record's source label (`src` in data.js and the API,
 * `source` in D1). Pure. Tests: node tests/test_source_notes.mjs
 */

export const SOURCE_NOTES = {
  'Suffolk County Department of Health Services':
    'Suffolk County posts only the inspections that found a violation. Visits with nothing wrong are never published, '
    + 'so grades here count only visits with findings and can run lower than in places whose health departments post every visit.',
};

/** The note for a record's health department, or null. */
export function sourceNote(r) {
  const label = String((r && (r.src ?? r.source)) || '').trim();
  return Object.prototype.hasOwnProperty.call(SOURCE_NOTES, label) ? SOURCE_NOTES[label] : null;
}
