import assert from 'node:assert/strict';
import {
  OPTICAL_WEIGHT, inkMetrics, opticalShift, opticalWeightFor, DISPLAY_LETTER_NUDGE_EM, displayLetterStyle,
} from '../src/letterCentering.js';

// A size x size RGBA canvas with the given cells painted opaque.
function canvas(size, paint) {
  const rgba = new Uint8ClampedArray(size * size * 4);
  for (let y = 0; y < size; y++) for (let x = 0; x < size; x++) {
    if (paint(x, y)) rgba[(y * size + x) * 4 + 3] = 255;
  }
  return rgba;
}

const S = 40;

// Nothing drawn: no metrics, no shift
assert.equal(inkMetrics(new Uint8ClampedArray(S * S * 4), S, S), null);
assert.deepEqual(opticalShift(null, 20, 20), { dx: 0, dy: 0 });

// A symmetric block centred on the canvas needs no shift
const block = inkMetrics(canvas(S, (x, y) => x >= 10 && x < 30 && y >= 8 && y < 32), S, S);
assert.deepEqual(block, { boxX: 20, boxY: 20, massX: 20, massY: 20 });
assert.deepEqual(opticalShift(block, 20, 20), { dx: 0, dy: 0 });

// The same block drawn 3 px left and 2 px high moves back by exactly that
const off = inkMetrics(canvas(S, (x, y) => x >= 7 && x < 27 && y >= 6 && y < 30), S, S);
const back = opticalShift(off, 20, 20);
assert.equal(back.dx, 3);
assert.equal(back.dy, 2);

// An F, box-centred: its weight is the stem and the top arm, so it has to
// move right and down, by OPTICAL_WEIGHT of the way to its centre of mass.
const F = (x, y) => (x >= 12 && x < 18 && y >= 8 && y < 32)   // stem
  || (x >= 12 && x < 28 && y >= 8 && y < 13)                    // top arm
  || (x >= 12 && x < 25 && y >= 18 && y < 22);                  // middle arm
const f = inkMetrics(canvas(S, F), S, S);
assert.equal(f.boxX, 20);
assert.equal(f.boxY, 20);
assert.ok(f.massX < 20 && f.massY < 20, 'an F is heavy up and left');
const fs = opticalShift(f, 20, 20);
assert.ok(fs.dx > 0 && fs.dy > 0, 'so it moves right and down');
assert.ok(Math.abs(fs.dx - OPTICAL_WEIGHT * (20 - f.massX)) < 1e-9);
assert.ok(Math.abs(fs.dy - OPTICAL_WEIGHT * (20 - f.massY)) < 1e-9);
// ... but not all the way to its centroid (that reads low and right)
assert.ok(fs.dx < 20 - f.massX && fs.dy < 20 - f.massY);

// Per-letter weights: a C, open on the right, has its centroid left of its
// box, and the shared weight pushed it visibly right (owner, 2026-12-15). It
// takes far less of the centroid horizontally and the shared weight
// vertically; the other letters keep the shared weight on both axes.
assert.deepEqual(opticalWeightFor('A'), [OPTICAL_WEIGHT, OPTICAL_WEIGHT]);
assert.deepEqual(opticalWeightFor('F'), [OPTICAL_WEIGHT, OPTICAL_WEIGHT]);
assert.deepEqual(opticalWeightFor('?'), [OPTICAL_WEIGHT, OPTICAL_WEIGHT]);
const [cwx, cwy] = opticalWeightFor('C');
assert.ok(cwx < 0.35, 'a C barely follows its centroid sideways');
assert.equal(cwy, OPTICAL_WEIGHT);
const C = (x, y) => (x >= 10 && x < 16 && y >= 8 && y < 32)   // spine
  || (x >= 10 && x < 30 && y >= 8 && y < 13)                    // top arm
  || (x >= 10 && x < 30 && y >= 27 && y < 32);                  // bottom arm
const c = inkMetrics(canvas(S, C), S, S);
assert.equal(c.boxX, 20);
assert.ok(c.massX < 20, 'a C is heavy on the left');
const shared = opticalShift(c, 20, 20);
const own = opticalShift(c, 20, 20, opticalWeightFor('C'));
assert.ok(own.dx > 0 && own.dx < shared.dx, 'so it moves right, less than the shared weight would');
assert.ok(Math.abs(own.dx - cwx * (20 - c.massX)) < 1e-9);
assert.equal(own.dy, shared.dy);
// A single number still means both axes
assert.deepEqual(opticalShift(c, 20, 20, 0.5), opticalShift(c, 20, 20, [0.5, 0.5]));

// Faint anti-aliasing fringe does not widen the box
const fringe = canvas(S, (x, y) => x >= 10 && x < 30 && y >= 8 && y < 32);
for (let y = 8; y < 32; y++) fringe[(y * S + 9) * 4 + 3] = 40; // a faint column on the left
assert.equal(inkMetrics(fringe, S, S).boxX, 20);

// A blocked canvas read (every pixel opaque, or noise everywhere) is no
// reading: the letter stays where it was drawn.
assert.equal(inkMetrics(canvas(S, () => true), S, S), null);
assert.deepEqual(opticalShift(inkMetrics(canvas(S, (x, y) => (x * 7 + y * 3) % 5 === 0), S, S), 20, 20), { dx: 0, dy: 0 });

// Display-font nudges: every grade letter has one, small, and F's is the
// largest (right and down); anything else is left alone.
for (const L of ['A', 'B', 'C', 'F']) {
  const [x, y] = DISPLAY_LETTER_NUDGE_EM[L];
  assert.ok(Math.abs(x) < 0.06 && Math.abs(y) < 0.06, `${L} nudge stays small`);
  assert.match(displayLetterStyle(L).transform, /^translate\(-?[\d.]+em, -?[\d.]+em\)$/);
}
assert.ok(DISPLAY_LETTER_NUDGE_EM.F[0] > 0 && DISPLAY_LETTER_NUDGE_EM.F[1] > 0);
assert.equal(displayLetterStyle('?'), undefined);
assert.equal(displayLetterStyle(null), undefined);
assert.equal(displayLetterStyle('–'), undefined);

console.log('letter centering tests passed');
