// The report page and its CSV files (scripts/seo/food_safety_report.mjs):
// node tests/test_food_safety_report.mjs
import assert from 'node:assert/strict';
import fs from 'node:fs';
import { REPORT_PATH, chainSays, reportCsvs, reportPage } from '../scripts/seo/food_safety_report.mjs';

const d = JSON.parse(fs.readFileSync(new URL('../data/reports/food-safety-2026.json', import.meta.url), 'utf8'));
const html = reportPage(d);
const text = html.slice(html.indexOf('<main>'), html.indexOf('</main>')).replace(/<style>[\s\S]*?<\/style>/g, '').replace(/<[^>]+>/g, ' ').replace(/\s+/g, ' ');

assert.ok(!/undefined|NaN|\[object/.test(html.replace(/<script[\s\S]*?<\/script>/g, '')), 'a number is missing');
assert.ok(html.includes(`<link rel="canonical" href="https://dinescores.com${REPORT_PATH}">`));
// the brand book's words, and nobody's name
for (const bad of [/violation/i, /\brating/i, /\bworst\b/i, /\bfilthy\b/i, /—/, /!/, /McGowen|Jordan/]) assert.ok(!bad.test(text), String(bad));
// every number a reader could quote is the file's own
assert.ok(text.includes(d.kitchens.toLocaleString('en-US')));
// every chain is listed, by name, and each printed difference is one that passed
const names = d.chains.list.map(c => c.name);
assert.deepEqual(names, names.slice().sort((a, b) => a.toLowerCase().localeCompare(b.toLowerCase())));
const rows = html.match(/<tr><td><strong>[\s\S]*?<\/tr>/g);
const passes = d.chains.list.filter(c => Object.values(c.checks).some(v => v.says));
assert.equal(rows.length, passes.length);
for (const c of d.chains.list) assert.ok(html.includes(c.name.replace(/'/g, '&#39;')), c.name);
passes.forEach((c, i) => {
  const passed = Object.values(c.checks).filter(v => v.says).length;
  assert.equal((rows[i].match(/ times\)/g) || []).length, passed, c.name);
  assert.equal(chainSays(c, 'more').length + chainSays(c, 'fewer').length + (c.checks.low?.says ? 1 : 0), passed);
});
// "more than twice as many" gaps as pests
const gaps = d.us.problems.find(p => p.problem === 'pest_entry');
assert.ok(gaps.cited > 2 * d.us.rodents_or_roaches);
assert.equal(d.us.problems[0].problem, 'holding_temps');

const files = reportCsvs(d);
for (const [name, body] of Object.entries(files)) {
  assert.ok(html.includes(`${REPORT_PATH}${name}`), name);
  assert.ok(body.split('\n').length > 10 && !/undefined|NaN/.test(body), name);
}
assert.equal(files['states.csv'].trim().split('\n').length, d.states.length + 1);
console.log('test_food_safety_report: ok');
