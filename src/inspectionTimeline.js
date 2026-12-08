const isFollowUp = row => /follow[\s-]*up|re[\s-]*inspection/i.test(row.type ?? row.inspection_type ?? '');

// Merge regulatory follow-ups for display only. Never feed this into scoring.
export function inspectionTimeline(scored, followups) {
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
