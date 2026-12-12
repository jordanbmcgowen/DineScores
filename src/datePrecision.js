// Some departments publish the month of an inspection, not its day: the
// City of Huntsville TX posts one list a month, the Town of Prosper TX one
// report a month and Hardin County TX one report a month (2026-12-12). Their records
// are stored on the month's last day, so freshness and the "publishing
// late" note stay honest, and every date shown for them is the month
// alone ("Nov 2026"), never a made-up day. Keyed by the record's source
// label (the `src` of data.js, `source` in D1). Pure; `node
// tests/test_date_precision.mjs`.
export const MONTH_ONLY_SOURCES = new Set([
  'City of Huntsville Health Inspections',
  'Town of Prosper Health Inspections',
  'Hardin County Health Services',
]);

const MONTHS = ['Jan', 'Feb', 'Mar', 'Apr', 'May', 'Jun', 'Jul', 'Aug', 'Sep', 'Oct', 'Nov', 'Dec'];

export function isMonthOnly(source) {
  return MONTH_ONLY_SOURCES.has(String(source || '').trim());
}

// 'month' or 'day': how precise a source's inspection dates are
export function datePrecision(source) {
  return isMonthOnly(source) ? 'month' : 'day';
}

// 'Nov 30, 2026', or 'Nov 2026' for a month-only source; '' for no date,
// the text as given when it is not YYYY-MM-DD.
export function formatInspectionDate(iso, source) {
  if (!iso) return '';
  const m = /^(\d{4})-(\d{2})-(\d{2})/.exec(String(iso));
  if (!m) return String(iso);
  const month = MONTHS[Number(m[2]) - 1];
  if (!month) return String(iso);
  return isMonthOnly(source) ? `${month} ${m[1]}` : `${month} ${Number(m[3])}, ${m[1]}`;
}
