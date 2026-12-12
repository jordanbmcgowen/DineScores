// node tests/test_date_precision.mjs
// A department that publishes only the month of an inspection shows the
// month alone, never the stored month-end day.
import assert from 'node:assert/strict';
import { isMonthOnly, datePrecision, formatInspectionDate, MONTH_ONLY_SOURCES } from '../src/datePrecision.js';
import { formatDate } from '../functions/_lib/seo.js';

const HV = 'City of Huntsville Health Inspections';
assert.ok(MONTH_ONLY_SOURCES.has(HV));
assert.equal(isMonthOnly(HV), true);
assert.equal(isMonthOnly(` ${HV} `), true);
assert.equal(isMonthOnly('Florida DBPR'), false);
assert.equal(isMonthOnly(undefined), false);
assert.equal(datePrecision(HV), 'month');
assert.equal(datePrecision('Florida DBPR'), 'day');

assert.equal(formatInspectionDate('2026-11-30', HV), 'Nov 2026');
assert.equal(formatInspectionDate('2026-01-31', HV), 'Jan 2026');
assert.equal(formatInspectionDate('2026-11-30', 'Florida DBPR'), 'Nov 30, 2026');
assert.equal(formatInspectionDate('2026-03-05'), 'Mar 5, 2026');
assert.equal(formatInspectionDate('2026-03-05T12:00:00Z', HV), 'Mar 2026');
assert.equal(formatInspectionDate('', HV), '');
assert.equal(formatInspectionDate(null), '');
assert.equal(formatInspectionDate('sometime'), 'sometime');

// The crawlable pages' formatter takes the source too.
assert.equal(formatDate('2026-11-30', HV), 'Nov 2026');
assert.equal(formatDate('2026-11-30'), 'Nov 30, 2026');
assert.equal(formatDate('2026-11-30', 'NYC Open Data'), 'Nov 30, 2026');
assert.equal(formatDate('nope'), '');

const PRS = 'Town of Prosper Health Inspections';
assert.equal(isMonthOnly(PRS), true);
assert.equal(formatInspectionDate('2026-10-31', PRS), 'Oct 2026');

const HDN = 'Hardin County Health Services';
assert.equal(isMonthOnly(HDN), true);
assert.equal(formatInspectionDate('2026-09-30', HDN), 'Sep 2026');

console.log('date precision: ok');
