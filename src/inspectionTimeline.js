const typeOf = row => row.type ?? row.inspection_type ?? '';
const isFollowUp = row => /follow[\s-]*up|re[\s-]*inspection|^reopening$/i.test(typeOf(row));

// A reopening clearance the agency published with no score is graded since
// 2026-12-10 (one letter above the grade before it, REOPENING_SCORES in the
// pipeline) and stored as an inspection of type 'Reopening'.
export const isReopening = row => /^reopening$/i.test(String(typeOf(row)).trim());

// The follow-ups that are still ungraded: a clearance counted as a
// 'Reopening' inspection on the same day is that inspection, not a second
// event. `extraDays` lists days known to be counted before history loads.
export function ungradedFollowups(scored, followups, extraDays = []) {
  const counted = new Set([...extraDays,
    ...scored.filter(isReopening).map(r => r.date ?? r.inspection_date)]);
  return followups.filter(f => !(f.status === 'cleared_to_reopen' && counted.has(f.date)));
}

// Merge regulatory follow-ups for display only. Never feed this into scoring.
export function inspectionTimeline(scored, followups) {
  followups = ungradedFollowups(scored, followups);
  return [
    ...scored.map(r => ({ ...r, date: r.date ?? r.inspection_date ?? '', ungraded: false })),
    ...followups.map(r => ({ ...r, ungraded: true })),
  ].sort((a, b) =>
    String(b.date || '').localeCompare(String(a.date || '')) ||
    Number(b.ungraded) - Number(a.ungraded) ||
    Number(isFollowUp(b)) - Number(isFollowUp(a)) ||
    String(a.id || '').localeCompare(String(b.id || '')));
}

// The restaurant card describes the report used for its grade, which is
// not necessarily the first (follow-up) report in the public timeline.
export function inspectionForGrade(scored, date, score, url) {
  const matches = scored.filter(r => r.date === date && r.rs === score);
  return (url && matches.find(r => r.url === url)) || (matches.length === 1 ? matches[0] : null);
}
