import assert from 'node:assert/strict';
import { correctedDate, reopenedDate, reopenedLabel } from '../src/reopened.js';

assert.equal(reopenedLabel({ d: '2026-11-10', ro: '2026-11-16' }), 'Reopened Nov 16');
assert.equal(reopenedDate({ d: '2026-11-10', ro: '2026-11-10' }), '2026-11-10');
// A scored visit after the clearance supersedes it.
assert.equal(reopenedLabel({ d: '2026-12-01', ro: '2026-11-16' }), null);
assert.equal(reopenedLabel({ d: '2026-11-10' }), null);
assert.equal(reopenedLabel({ d: '2026-11-10', ro: 'soon' }), null);
assert.equal(reopenedLabel(null), null);
// A follow-up that found every item corrected is never a tag (2026-12-24):
// it is a row of the visit history only.
assert.equal(reopenedLabel({ d: '2026-11-10', fx: '2026-11-24' }), null);
assert.equal(correctedDate({ d: '2026-11-10', fx: '2026-11-24' }), '2026-11-24');
assert.equal(correctedDate({ d: '2026-12-01', fx: '2026-11-24' }), null);
// A reopening is the bigger news and wins.
assert.equal(reopenedLabel({ d: '2026-11-10', ro: '2026-11-16', fx: '2026-11-24' }), 'Reopened Nov 16');
console.log('test_reopened: ok');
