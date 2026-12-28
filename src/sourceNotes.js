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
 * Monmouth County NJ (owner, 2026-12-14): the county posts each place's
 * newest report only, and about one in five is a scanned image with no
 * text. Such a place is shown on the county's own rating (Satisfactory,
 * Conditionally Satisfactory, Unsatisfactory) with no findings.
 *
 * Solano County CA (2026-12-24): the county's site lists each inspection's
 * major violations only. Minor ones never reach DineScores, so a grade there
 * rests on major findings alone and can run higher than a place's in a
 * county that posts everything.
 *
 * Spokane County WA (2026-12-24): the district's report lists the items
 * each inspection cited, with no points and none of the inspector's words.
 * DineScores counts each item at the points Washington's inspection form
 * gives it; hot and cold holding, which the form scores two ways, count in
 * full. The file is replaced about once a year.
 *
 * Riverside County CA (2026-12-28): the county's record sites turn robots
 * away; what it posts openly is a 60-day list of the inspections that
 * scored under 90 and of the places it closed. A place that passes is never
 * on it, so every place of this source is a B, a C or an F, and a later
 * passing inspection is not seen.
 *
 * New York Agriculture and Markets (2026-12-28): the state's file lists
 * what an inspection found only when it found a critical deficiency (its B
 * and C letters). An A lists nothing, so its general deficiencies never
 * reach DineScores.
 *
 * Matched on the record's source label (`src` in data.js and the API,
 * `source` in D1). Pure. Tests: node tests/test_source_notes.mjs
 */

export const SOURCE_NOTES = {
  'Suffolk County Department of Health Services':
    'Suffolk County posts only the inspections that found a problem. Visits with nothing wrong are never published, '
    + 'so grades here count only visits with findings and can run lower than in places whose health departments post every visit.',
  'Monmouth County NJ Health Department':
    'Monmouth County posts only the newest report for each place, and about one in five is a scanned image that DineScores cannot read. '
    + "For those places the grade follows the county's own rating: Satisfactory reads as an A, Conditionally Satisfactory as a C "
    + 'and Unsatisfactory as an F, with no findings listed.',
  'Solano County Environmental Health':
    'Solano County posts only the major findings from each inspection. Minor findings are not published, '
    + 'so grades here rest on major findings alone and can run higher than in places whose health departments post everything.',
  'Spokane Regional Health District':
    'Spokane Regional Health District posts one report about once a year. It lists the items each inspection cited, without points '
    + "or the inspector's words, so DineScores counts each item at the points Washington's inspection form gives it. "
    + 'Inspections here can be up to a year old.',
  'Riverside County Department of Environmental Health':
    'Riverside County posts only the inspections that scored under 90 and the places it closed, each for 60 days. '
    + 'A place that passes is never listed, so every Riverside County place on DineScores has a B, a C or an F, '
    + 'and a later passing inspection does not show here. The county usually inspects a place again within a week.',
  'New York State Department of Agriculture and Markets':
    "New York's Department of Agriculture and Markets inspects grocery stores, delis and bakeries, and gives each "
    + 'inspection a letter: A for no critical deficiency, B when every critical one was fixed during the inspection, '
    + 'C when one was not. It lists what it found only for a B or a C, so an A here shows no findings.',
};

/** The note for a record's health department, or null. */
export function sourceNote(r) {
  const label = String((r && (r.src ?? r.source)) || '').trim();
  return Object.prototype.hasOwnProperty.call(SOURCE_NOTES, label) ? SOURCE_NOTES[label] : null;
}
