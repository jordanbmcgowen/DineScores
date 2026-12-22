import assert from 'node:assert/strict';
import { followMoveNeeded, fitZoom, openZoom, isPhoneWidth, OPEN_ZOOM, PHONE_LOCATE_ZOOM } from '../src/locateControl.js';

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

// The open on the user's fix (owner, 2026-12-22): a phone at street level
// as far as the fix allows, a computer at 12.5 as before
assert.equal(PHONE_LOCATE_ZOOM, 16);
assert.equal(OPEN_ZOOM, 12.5);
assert.equal(isPhoneWidth(390), true);
assert.equal(isPhoneWidth(767), true);
assert.equal(isPhoneWidth(768), false);
const dallas = 32.78;
// A GPS or good Wi-Fi fix on a phone: street level
assert.equal(openZoom({ phone: true, lat: dallas, accuracy: 15, side: 390 }), 16);
assert.equal(openZoom({ phone: true, lat: dallas, accuracy: 65, side: 390 }), 16);
// A cell-tower fix: as close as its circle allows, never wider than before
const cell = openZoom({ phone: true, lat: dallas, accuracy: 400, side: 390 });
assert.ok(cell > OPEN_ZOOM && cell < 15, `cell-tower fix opens at ${cell}`);
assert.equal(openZoom({ phone: true, lat: dallas, accuracy: 5000, side: 390 }), OPEN_ZOOM);
assert.equal(openZoom({ phone: true, lat: dallas, accuracy: undefined, side: 390 }), 16);
// A computer opens where it always did, however sharp the fix
assert.equal(openZoom({ phone: false, lat: dallas, accuracy: 10, side: 800 }), OPEN_ZOOM);
// fitZoom: a circle half the screen's shorter side across
const z = fitZoom(0, 100, 512);
const metersPerPx = 40075016.686 / (512 * 2 ** z);
assert.ok(Math.abs(metersPerPx * 512 - 400) < 1e-6);

console.log('locate follow: ok');
