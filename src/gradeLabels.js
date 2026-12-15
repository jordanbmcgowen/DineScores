// The one word shown beside each grade letter: on the map's filter chips and
// list, the restaurant card, How grades work, the restaurant pages, the share
// card, the public API (`grade_label`) and the MCP server's instructions.
//
// Owner, 2026-12-15: B was "Good" and C "Caution" until then, but a B has
// findings on record, so "Good" read as an all-clear. The words now follow
// the hazard sign scale whose colours the grades already use (ANSI Z535:
// Caution yellow, Warning orange, Danger red).
//
// To show a different word, change it here: everything above reads this
// table. The share card (scripts/brand/social-card.html, re-rendered with
// scripts/brand/render_social_cards.cjs) and index.html's og:image:alt spell
// the words out and are the two places to change by hand.
export const GRADE_LABELS = Object.freeze({
  A: 'Safe',
  B: 'Caution',
  C: 'Warning',
  F: 'Avoid',
});

export const UNRATED_LABEL = 'Unrated';

export function gradeLabel(grade) {
  return GRADE_LABELS[grade] || UNRATED_LABEL;
}
