import assert from 'node:assert/strict';
import { reopenedDate, reopenedLabel } from '../src/reopened.js';

assert.equal(reopenedLabel({ d: '2026-11-10', ro: '2026-11-16' }), 'Reopened Nov 16');
assert.equal(reopenedDate({ d: '2026-11-10', ro: '2026-11-10' }), '2026-11-10');
// A scored visit after the clearance supersedes it.
assert.equal(reopenedLabel({ d: '2026-12-01', ro: '2026-11-16' }), null);
assert.equal(reopenedLabel({ d: '2026-11-10' }), null);
assert.equal(reopenedLabel({ d: '2026-11-10', ro: 'soon' }), null);
assert.equal(reopenedLabel(null), null);
console.log('test_reopened: ok');
