// Follow-up tags on a record, from inspection_followups: `ro`, a reopening
// clearance the agency issued (2026-12-02), and `fx`, a follow-up that found
// every cited item corrected (2026-12-03). The tags are display only, and
// since 2026-12-24 only `ro` is shown as a tag (owner: a "Corrected" label
// beside the grade read like a clean bill of health; a follow-up checks only
// what was cited). The corrected follow-up is still a row of the card's and
// the restaurant page's visit history. Since
// 2026-12-10 a clearance whose visit before it is an F (the closure) is ALSO
// graded, as an inspection of type 'Reopening' scored 70, a C (the
// pipeline's REOPENING_SCORE), so a record whose `ro` is its own `d` shows
// that grade. A clearance after anything else stays a tag.
// Pure, `node tests/test_reopened.mjs`.
const MONTHS = ['Jan', 'Feb', 'Mar', 'Apr', 'May', 'Jun', 'Jul', 'Aug', 'Sep', 'Oct', 'Nov', 'Dec'];

function tagDate(r, field) {
  const v = r && typeof r[field] === 'string' ? r[field] : '';
  if (!/^\d{4}-\d{2}-\d{2}$/.test(v)) return null;
  return v >= String(r.d || '') ? v : null;
}

export const reopenedDate = r => tagDate(r, 'ro');
export const correctedDate = r => tagDate(r, 'fx');

function label(word, day) {
  const month = MONTHS[Number(day.slice(5, 7)) - 1];
  return month ? `${word} ${month} ${Number(day.slice(8, 10))}` : word;
}

// The tag a pin, card or list row shows: a reopening clearance, else null.
// A corrected follow-up (`fx`) is never a tag (2026-12-24); it is listed in
// the visit history only.
export function reopenedLabel(r) {
  const ro = reopenedDate(r);
  return ro ? label('Reopened', ro) : null;
}
