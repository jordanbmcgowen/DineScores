// Merge regulatory follow-ups for display only. Never feed this into scoring.
export function inspectionTimeline(scored, followups) {
  return [
    ...scored.map(r => ({ ...r, date: r.date ?? r.inspection_date ?? '', ungraded: false })),
    ...followups.map(r => ({ ...r, ungraded: true })),
  ].sort((a, b) =>
    String(b.date || '').localeCompare(String(a.date || '')) ||
    Number(b.ungraded) - Number(a.ungraded));
}
