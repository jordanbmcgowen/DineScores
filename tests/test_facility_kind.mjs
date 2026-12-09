// src/facilityKind.js against tests/fixtures/facility_kinds.json (the cases
// with no agency type; the Python side checks them all).
import assert from 'node:assert/strict';
import { readFileSync } from 'node:fs';
import { kindFromName, facilityKind, facilityKindLabel, FACILITY_KINDS } from '../src/facilityKind.js';

const { cases } = JSON.parse(readFileSync(new URL('./fixtures/facility_kinds.json', import.meta.url)));
let n = 0;
for (const [name, type, state, expected] of cases) {
  if (type) continue;
  assert.equal(kindFromName(name, state), expected, `${name} (${state})`);
  n += 1;
}
// The pipeline's kind wins over the name; an unknown kind is ignored.
assert.equal(facilityKind({ n: 'Grace Commons', k: 'care' }), 'care');
assert.equal(facilityKind({ n: 'Lincoln Elementary', k: 'bogus' }), 'school');
assert.equal(facilityKind({ n: 'Taco Joint' }), '');
assert.equal(facilityKindLabel({ n: 'Mercy Hospital Cafe' }), 'Hospital');
assert.equal(facilityKindLabel({ n: 'Taco Joint' }), '');
assert.equal(facilityKind(null), '');
// Repeated calls must not depend on a global regex's lastIndex.
assert.equal(kindFromName('Old School Pizza'), '');
assert.equal(kindFromName('Old School Pizza'), '');
assert.deepEqual(Object.keys(FACILITY_KINDS).sort(), ['care', 'childcare', 'hospital', 'school', 'senior']);
console.log(`facilityKind: ${n} name cases ok`);
