// For tied day-only dates, list follow-ups (and a reopening, which comes
// after the day's closure) separately and ahead of other visits. Same-day reports within the same class have no known time order.
export const INSPECTION_HISTORY_ORDER = `inspection_date DESC,
  CASE WHEN REPLACE(LOWER(COALESCE(inspection_type,'')), '-', ' ') LIKE '%follow%up%'
         OR REPLACE(LOWER(COALESCE(inspection_type,'')), '-', ' ') LIKE '%reinspect%'
         OR REPLACE(LOWER(COALESCE(inspection_type,'')), '-', ' ') LIKE '%re inspection%'
         OR LOWER(COALESCE(inspection_type,'')) = 'reopening'
       THEN 0 ELSE 1 END, id ASC`;
