// Non-scoring regulatory decisions never enter the grade or score history.
const OFFICIAL_URL = /^https:\/\/inspections\.myhealthdepartment\.com\/[a-z0-9_-]+\/inspection\/\?inspectionID=[a-f0-9-]{36}$/i;

export async function readFollowups(db, id, restaurantPath, limit = 30, followupId = null) {
  const where = followupId ? 'restaurant_id = ? AND id = ?' : 'restaurant_id = ?';
  try {
    let query = db.prepare(
      `SELECT id, inspection_date, status, source_url FROM inspection_followups
        WHERE ${where} ORDER BY inspection_date DESC, id LIMIT ?`
    );
    query = followupId ? query.bind(id, followupId, limit) : query.bind(id, limit);
    const { results } = await query.all();
    return (results || []).filter(row => row.status === 'cleared_to_reopen' &&
        /^[a-f0-9]{24}$/.test(row.id) && OFFICIAL_URL.test(row.source_url))
      .map(row => ({
        id: row.id, date: row.inspection_date, status: row.status, score: null,
        label: 'Cleared to reopen', report_url: row.source_url,
        // A query parameter ensures an older follow-up is still rendered even
        // when it is no longer among the most recent history entries.
        path: `${restaurantPath}?followup=${row.id}#followup-${row.id}`,
      }));
  } catch (error) {
    // Deployment may briefly precede the additive D1 seed.
    if (/no such table: (?:main\.)?inspection_followups/i.test(String(error))) return [];
    throw error;
  }
}
