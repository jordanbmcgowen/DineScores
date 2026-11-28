// The map must never pull the whole database into the browser.
//
// Until 2026-11-28 App.jsx streamed every record after the first paint
// (fetchAllFromApi, /api/restaurants?cursor=). At 500k restaurants that was
// 185 MB of JSON and a 3.8 GB page on every visit, and every iPhone browser
// killed the tab within 20 seconds of opening the site. The client loads the
// embedded file plus what the user looks at (bbox, city/metro, search), each
// request capped. Run: node tests/test_client_load.mjs
import assert from 'node:assert/strict';
import fs from 'node:fs';
import path from 'node:path';
import { fileURLToPath } from 'node:url';

const src = path.join(path.dirname(fileURLToPath(import.meta.url)), '..', 'src');
const files = [];
(function walk(dir) {
  for (const e of fs.readdirSync(dir, { withFileTypes: true })) {
    const p = path.join(dir, e.name);
    if (e.isDirectory()) walk(p);
    else if (/\.(js|jsx)$/.test(e.name)) files.push(p);
  }
})(src);
assert.ok(files.length > 5, 'src/ files found');

let tests = 0;

// 1. No client code asks for the full-database cursor pages.
for (const f of files) {
  const text = fs.readFileSync(f, 'utf8');
  assert.ok(!/[?&]cursor=/.test(text),
    `${path.relative(src, f)} requests the full-database sync (cursor=)`);
  assert.ok(!/fetchAllFromApi/.test(text),
    `${path.relative(src, f)} still refers to fetchAllFromApi`);
}
tests++;

// 2. Every /api/restaurants list request the client makes names a filter
//    (bbox, city/metro or q) and carries a limit.
const api = fs.readFileSync(path.join(src, 'api.js'), 'utf8');
const listCalls = [...api.matchAll(/`\/api\/restaurants\?([^`]*)`/g)].map(m => m[1]);
assert.ok(listCalls.length >= 3, 'list requests found in api.js');
for (const q of listCalls) {
  assert.ok(/bbox=|\$\{param\}|q=/.test(q), `list request without an area or search filter: ${q}`);
  assert.ok(/limit=/.test(q), `list request without a limit: ${q}`);
}
tests++;

// 3. The default limits stay small enough for a phone: one area request can
//    never bring more than a metro's worth of records.
const limits = [...api.matchAll(/limit = (\d+)/g)].map(m => Number(m[1]));
assert.ok(limits.length >= 3, 'default limits found in api.js');
for (const n of limits) assert.ok(n <= 30000, `default limit ${n} is over 30,000`);
tests++;

console.log(`test_client_load: ${tests} tests passed`);
