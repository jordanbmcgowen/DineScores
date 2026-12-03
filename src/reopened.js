// Ungraded follow-up tags on a record, from inspection_followups: `ro`, a
// reopening clearance the agency issued after the last scored visit
// (owner decision 2026-12-02), and `fx`, a follow-up that found every cited
// item corrected (2026-12-03). Display only: neither changes the grade.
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

// The tag a pin, card or list row shows: a reopening wins over a corrected
// follow-up (a closure is the bigger news), else null.
export function reopenedLabel(r) {
  const ro = reopenedDate(r);
  if (ro) return label('Reopened', ro);
  const fx = correctedDate(r);
  return fx ? label('Corrected', fx) : null;
}
