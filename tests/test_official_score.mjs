// node tests/test_official_score.mjs
// The department's own number (original_score) is shown as a score only
// where it is a 0-100 score; points against the place say what they are.
import assert from 'node:assert/strict';
import { officialScoreKind, officialScoreText, OFFICIAL_POINT_SCALES } from '../src/officialScore.js';
import { officialPart } from '../functions/restaurant/[slug].js';

// A 0-100 score, the default.
assert.equal(officialScoreKind('Dallas County HHS (University Park)'), 'score');
assert.equal(officialScoreKind(''), 'score');
assert.equal(officialScoreKind(undefined), 'score');
assert.equal(officialScoreText('Florida DBPR', 94), 'Official score 94');
assert.equal(officialScoreText(undefined, 88), 'Official score 88');

// Nothing published.
assert.equal(officialScoreText('McKinney Health Inspections', null), '');
assert.equal(officialScoreText('McKinney Health Inspections', ''), '');
assert.equal(officialScoreText('NYC Open Data', undefined), '');

// McKinney's perfect visit read "Official score 0" (2026-12-11).
assert.equal(officialScoreText('McKinney Health Inspections', 0), '0 demerits');
assert.equal(officialScoreText('McKinney Health Inspections', 1), '1 demerit');
assert.equal(officialScoreText('McKinney Health Inspections', 16), '16 demerits');
assert.equal(officialScoreText('NYC Open Data', 12), '12 violation points');
assert.equal(officialScoreText('King County Open Data', 1), '1 violation point');
assert.equal(officialScoreText('Southern Nevada Health District', 6), '6 demerits');
// San Luis Obispo publishes the deduction as a negative number.
assert.equal(officialScoreText('San Luis Obispo County Health Dept', -22), '22 points deducted');
assert.equal(officialScoreText('San Luis Obispo County Health Dept', -1), '1 point deducted');
assert.equal(officialScoreText('San Luis Obispo County Health Dept', 0), '0 points deducted');
// A label with stray spaces still matches.
assert.equal(officialScoreKind(' Frisco Health Dept '), 'demerits');

// Every listed source has a known unit.
for (const [src, unit] of Object.entries(OFFICIAL_POINT_SCALES)) {
  assert.ok(['demerits', 'violation points', 'points deducted'].includes(unit), src);
}

// The restaurant page's history table.
assert.equal(officialPart('Florida DBPR', 88), 'official: 88');
assert.equal(officialPart('Waco-McLennan County Public Health District', 4), '4 demerits');

console.log('test_official_score: ok');
