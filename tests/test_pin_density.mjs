import assert from 'node:assert/strict';
import { densityFactor, nextDensity } from '../src/pinDensity.js';

// The bands themselves (unchanged from the old in-component table)
assert.equal(densityFactor(0), 1.5);
assert.equal(densityFactor(12), 1.5);
assert.equal(densityFactor(13), 1.3);
assert.equal(densityFactor(30), 1.3);
assert.equal(densityFactor(80), 1.12);
assert.equal(densityFactor(200), 1.0);
assert.equal(densityFactor(500), 0.85);
assert.equal(densityFactor(501), 0.72);

// Nothing drawn yet: the band's own factor
assert.equal(nextDensity(13, null), 1.3);
// The map starts at 1.0: a sparse first view goes straight to big pins
assert.equal(nextDensity(5, 1.0), 1.5);
assert.equal(nextDensity(900, 1.0), 0.72);

// The 2026-12-18 bug: 12 and 13 pins in view, back and forth, as the
// camera re-centered on each GPS fix. Once drawn, neither flips the size.
let d = nextDensity(12, null);
for (const n of [13, 12, 13, 14, 12, 11, 13, 10, 14]) {
  d = nextDensity(n, d);
  assert.equal(d, 1.5, `count ${n} flipped the pin size`);
}
d = nextDensity(13, null);
for (const n of [12, 13, 11, 10, 12, 16, 20]) {
  d = nextDensity(n, d);
  assert.equal(d, 1.3, `count ${n} flipped the pin size`);
}

// Clearly past an edge still changes the size, either way
assert.equal(nextDensity(15, 1.5), 1.3);
assert.equal(nextDensity(9, 1.3), 1.5);
assert.equal(nextDensity(250, 1.0), 0.85);
assert.equal(nextDensity(249, 1.0), 1.0);
assert.equal(nextDensity(150, 0.85), 1.0);
assert.equal(nextDensity(151, 0.85), 0.85);
// A big jump skips bands
assert.equal(nextDensity(3, 0.72), 1.5);
assert.equal(nextDensity(700, 1.5), 0.72);
// An unknown factor starts over
assert.equal(nextDensity(40, 1.23), 1.12);

console.log('pin density: ok');
