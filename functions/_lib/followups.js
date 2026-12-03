// Non-scoring regulatory decisions never enter the grade or score history.
const OFFICIAL_URL = /^https:\/\/inspections\.myhealthdepartment\.com\/[a-z0-9_-]+\/inspection\/\?inspectionID=[a-f0-9-]{36}$/i;
// Sources whose reopening rows have no page of their own link to the dataset
// (FOLLOWUP_DATASET_URLS in the pipeline).
const DATASET_URLS = new Set([
  'https://opendata.arlingtontx.gov/datasets/arlingtontx::food-establishments/about',
]);
const officialUrl = url => OFFICIAL_URL.test(url) || DATASET_URLS.has(url);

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
        /^[a-f0-9]{24}$/.test(row.id) && officialUrl(row.source_url))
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

// `ro` on area records: the newest reopening clearance per restaurant, so a
// pin can say "Reopened" (display only; never a grade). The table holds one
// row per clearance and stays small, so one grouped read per uncached area
// request is cheaper than a bound IN list over thousands of ids. Fails soft:
// records go out unchanged if the table is missing or the read fails.
export async function attachReopened(db, records) {
  if (!records.length) return records;
  let rows;
  try {
    ({ results: rows } = await db.prepare(
      `SELECT restaurant_id, MAX(inspection_date) AS d FROM inspection_followups
        WHERE status = 'cleared_to_reopen' GROUP BY restaurant_id`
    ).all());
  } catch {
    return records;
  }
  const latest = new Map((rows || []).map(row => [row.restaurant_id, row.d]));
  for (const rec of records) {
    const d = latest.get(rec.i);
    if (d && d >= String(rec.d || '')) rec.ro = d;
  }
  return records;
}
