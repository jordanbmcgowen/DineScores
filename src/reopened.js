// A reopening clearance the agency issued after the last scored visit
// (`ro` on a record, from inspection_followups). Display only: it never
// changes the grade (owner decision 2026-12-02). Pure, `node tests/test_reopened.mjs`.
const MONTHS = ['Jan', 'Feb', 'Mar', 'Apr', 'May', 'Jun', 'Jul', 'Aug', 'Sep', 'Oct', 'Nov', 'Dec'];

export function reopenedDate(r) {
  const ro = r && typeof r.ro === 'string' ? r.ro : '';
  if (!/^\d{4}-\d{2}-\d{2}$/.test(ro)) return null;
  return ro >= String(r.d || '') ? ro : null;
}

export function reopenedLabel(r) {
  const ro = reopenedDate(r);
  if (!ro) return null;
  const month = MONTHS[Number(ro.slice(5, 7)) - 1];
  return month ? `Reopened ${month} ${Number(ro.slice(8, 10))}` : 'Reopened';
}
