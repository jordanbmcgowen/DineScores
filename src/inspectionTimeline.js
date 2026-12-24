const typeOf = row => row.type ?? row.inspection_type ?? '';
const isFollowUp = row => /follow[\s-]*up|re[\s-]*inspection|^reopening$/i.test(typeOf(row));

// A reopening clearance the agency published with no score is graded since
// 2026-12-10 when the visit before it is an F (a C, REOPENING_SCORE in the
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

/**
 * The visits a record carries itself, for when the history API has none or
 * cannot be read: data.js's score history (`h`: [date, score, flag]; 'r' a
 * reopening, 'f' a follow-up, which never lifts the grade), else
 * the latest visit (`d`, `rs`, `os`), so the card never shows a grade with
 * no visit under it (2026-12-18: an A over "No history available" after the
 * history request failed). The latest visit keeps the record's own score, so
 * inspectionForGrade still finds it as the graded report.
 */
export function recordHistory(r) {
  if (!r) return [];
  const embedded = (Array.isArray(r.h) ? r.h : [])
    .filter(entry => Array.isArray(entry) && entry[0])
    .map(([date, rs, flag]) => ({ id: `${r.i}_${date}${flag === 'r' ? '_reopen' : ''}`, date, rs: rs || 0,
      type: flag === 'r' ? 'Reopening' : flag === 'f' ? 'Follow-up' : '' }));
  if (embedded.length || !r.d) return embedded;
  return [{ id: `${r.i}_${r.d}`, date: r.d, rs: r.rs ?? 0, os: r.os ?? null, type: '' }];
}
