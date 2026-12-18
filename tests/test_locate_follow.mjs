import assert from 'node:assert/strict';
import { followMoveNeeded } from '../src/locateControl.js';

const phone = { width: 390, height: 600 };
const desktop = { width: 1024, height: 800 };

// A fix that wandered a few tens of pixels (tens of meters at street
// level) leaves the camera where it is
assert.equal(followMoveNeeded({ dx: 20, dy: -15, ...phone }), false);
assert.equal(followMoveNeeded({ dx: 0, dy: 0, ...phone }), false);
assert.equal(followMoveNeeded({ dx: 90, dy: 0, ...phone }), false); // limit 97.5
assert.equal(followMoveNeeded({ dx: 150, dy: 100, ...desktop }), false); // limit 200

// Walking toward the edge brings the camera along
assert.equal(followMoveNeeded({ dx: 100, dy: 0, ...phone }), true);
assert.equal(followMoveNeeded({ dx: 0, dy: -250, ...desktop }), true);

// A tiny map still tolerates a small wander
assert.equal(followMoveNeeded({ dx: 50, dy: 0, width: 150, height: 150 }), false);
assert.equal(followMoveNeeded({ dx: 61, dy: 0, width: 150, height: 150 }), true);

// A sharper fix that allows half a zoom level more moves the camera
assert.equal(followMoveNeeded({ dx: 5, dy: 5, ...phone, zoomGain: 0.5 }), true);
assert.equal(followMoveNeeded({ dx: 5, dy: 5, ...phone, zoomGain: 0.3 }), false);

console.log('locate follow: ok');
