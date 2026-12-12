// node tests/test_area_search.mjs
import assert from 'node:assert/strict';
import {
  indexCities, mergeCities, readAreaQuery, matchAreas, namesArea, areaLabel, median, foldTown,
} from '../src/areaSearch.js';
import { PLACES } from '../src/places.js';

let tests = 0;
const test = (name, fn) => {
  try { fn(); tests++; } catch (e) { console.error(`FAIL ${name}`); throw e; }
};

// /api/cities rows (bounding boxes around each city)
const row = (city, state, n, lat, lng) => ({
  city, state, restaurant_count: n,
  south: lat - 0.1, north: lat + 0.1, west: lng - 0.1, east: lng + 0.1,
});
const INDEX = indexCities([
  row('Dallas', 'TX', 6000, 32.78, -96.80),
  row('Dallas', 'GA', 60, 33.92, -84.84),
  row('Dallas', 'OR', 40, 44.92, -123.31),
  row('Dalton', 'GA', 300, 34.77, -84.97),
  row('Arlington', 'TX', 1500, 32.74, -97.11),
  row('Arlington', 'VA', 900, 38.88, -77.10),
  row('Springfield', 'MO', 1100, 37.21, -93.29),
  row('Springfield', 'IL', 800, 39.78, -89.65),
  row('Springfield', 'MA', 700, 42.10, -72.59),
  row('Fort Wayne', 'IN', 1200, 41.08, -85.14),
  row('Fort Walton Beach', 'FL', 300, 30.42, -86.62),
  row('Kansas City', 'MO', 2500, 39.10, -94.58),
  row('Destin', 'FL', 400, 30.39, -86.47),
  row('Portland', 'OR', 4000, 45.52, -122.68),
  row('Portland', 'ME', 500, 43.66, -70.26),
]);
const METROS = [
  { label: 'DFW', metro: 'DFW', state: 'TX', n: 827, lat: 32.8, lng: -96.9 },
  { label: 'Portland', metro: 'Portland', state: 'OR', n: 431, lat: 45.5, lng: -122.7 },
];
const AREAS = { cities: INDEX, metros: METROS, places: PLACES };
const DALLAS = { lat: 32.78, lng: -96.80 };
const SPRINGFIELD_MO = { lat: 37.2, lng: -93.3 };
const BOSTON = { lat: 42.36, lng: -71.06 };
const labels = (q, origin = null, limit) => matchAreas(q, AREAS, origin, limit).map(o => o.label);

test('index rows become city options labelled with their state', () => {
  assert.equal(INDEX[0].label, 'Dallas, TX');
  assert.equal(INDEX[0].city, 'Dallas');
  assert.equal(INDEX[0].state, 'TX');
  assert.equal(INDEX[0].n, 6000);
  assert.equal(INDEX[0].counted, true);
  assert.ok(Math.abs(INDEX[0].lat - 32.78) < 1e-9);
  assert.deepEqual(indexCities(null), []);
  assert.deepEqual(indexCities([{ city: '' }, null]), []);
  assert.equal(areaLabel('Austin', null), 'Austin');
});

test('loaded cities the index leaves out are added, uncounted; known ones are not doubled', () => {
  const merged = mergeCities(INDEX, [
    { city: 'Dallas', state: 'TX', n: 300 },
    { city: 'Tiny Town', state: 'MT', n: 4, lat: 46, lng: -110 },
  ]);
  assert.equal(merged.filter(o => o.label === 'Dallas, TX').length, 1);
  const tiny = merged.find(o => o.city === 'Tiny Town');
  assert.equal(tiny.label, 'Tiny Town, MT');
  assert.equal(tiny.counted, false);
  // No index at all (local dev): the loaded cities alone
  assert.equal(mergeCities(null, [{ city: 'Austin', state: 'TX', n: 9 }])[0].label, 'Austin, TX');
});

test('a trailing state code is read both as typed and as a state', () => {
  assert.deepEqual(readAreaQuery('Dallas, TX').map(r => [r.name, r.state]),
    [['dallas, tx', null], ['dallas', 'TX']]);
  assert.deepEqual(readAreaQuery('kansas city mo').map(r => [r.name, r.state]),
    [['kansas city mo', null], ['kansas city', 'MO']]);
  assert.deepEqual(readAreaQuery('new york').map(r => r.state), [null]);
  assert.deepEqual(readAreaQuery('la').map(r => r.state), [null]);
  assert.deepEqual(readAreaQuery('  '), []);
});

test('typing a city offers it first, nearest to the map first', () => {
  assert.equal(labels('dallas', DALLAS)[0], 'Dallas, TX');
  assert.equal(labels('dal', DALLAS)[0], 'Dallas, TX');
  assert.equal(labels('springfield', SPRINGFIELD_MO)[0], 'Springfield, MO');
  assert.equal(labels('springfield', BOSTON)[0], 'Springfield, MA');
  // No origin: the biggest
  assert.equal(labels('springfield')[0], 'Springfield, MO');
});

test('every state of a shared name is offered, up to the limit', () => {
  assert.deepEqual(labels('dallas', DALLAS), ['Dallas, TX', 'Dallas, GA', 'Dallas, OR']);
  assert.deepEqual(labels('arlington', DALLAS), ['Arlington, TX', 'Arlington, VA']);
  assert.equal(labels('spring', SPRINGFIELD_MO, 2).length, 2);
});

test('an exact name ranks before a longer name that starts the same way', () => {
  assert.deepEqual(labels('dallas', null).slice(0, 3), ['Dallas, TX', 'Dallas, GA', 'Dallas, OR']);
  assert.ok(!labels('dallas').includes('Dalton, GA'));
  assert.ok(labels('dal').includes('Dalton, GA'));
});

test('a state narrows to that state, with or without a comma', () => {
  assert.deepEqual(labels('dallas ga', DALLAS), ['Dallas, GA']);
  assert.deepEqual(labels('Dallas, OR', DALLAS), ['Dallas, OR']);
  assert.deepEqual(labels('portland me', null), ['Portland, ME']);
  assert.deepEqual(labels('kansas city mo'), ['Kansas City, MO']);
});

test('a last word that only looks like a state still matches as typed, first', () => {
  // "wa" is Washington, but "fort wa" is someone typing Fort Wayne
  const got = labels('fort wa', null);
  assert.deepEqual(got.slice(0, 2), ['Fort Wayne, IN', 'Fort Walton Beach, FL']);
});

test('metros come before the city of the same name; their state narrows too', () => {
  assert.deepEqual(labels('portland', { lat: 45.5, lng: -122.7 }).slice(0, 3),
    ['Portland', 'Portland, OR', 'Portland, ME']);
  assert.equal(matchAreas('portland', AREAS, null)[0].kind, 'metro');
  assert.deepEqual(labels('portland me'), ['Portland, ME']);
  assert.deepEqual(labels('dfw'), ['DFW']);
});

test('places match on label, alias and word, and defer to a city of the same name', () => {
  assert.ok(labels('south walton').includes('South Walton (30A and nearby)'));
  assert.ok(labels('pcb').includes('Panama City Beach'));
  const destin = matchAreas('destin', AREAS, null);
  assert.equal(destin[0].label, 'Destin, FL');
  assert.equal(destin.filter(o => o.kind === 'place' && o.label === 'Destin').length, 0);
  // A state that is not the place's own leaves it out
  assert.ok(!labels('south walton tx').length);
});

test('one-letter queries offer nothing', () => {
  assert.deepEqual(labels('d'), []);
  assert.deepEqual(labels(''), []);
});

test('Enter picks an area only when the query names it outright', () => {
  const [dallasTx] = matchAreas('dallas', AREAS, DALLAS);
  assert.ok(namesArea('dallas', dallasTx));
  assert.ok(namesArea('Dallas, TX', dallasTx));
  assert.ok(namesArea('dallas tx', dallasTx));
  assert.ok(!namesArea('dallas ga', dallasTx));
  assert.ok(!namesArea('dal', dallasTx));
  assert.ok(namesArea('dfw', { ...METROS[0], kind: 'metro' }));
  assert.ok(!namesArea('pizza', dallasTx));
  assert.ok(!namesArea('dallas', null));
});

test("an index city takes its loaded pins' centre over a stretched bounding box", () => {
  // Arlington TX's index box reached 13.8 degrees north (a stray pin)
  const stretched = indexCities([{
    city: 'Arlington', state: 'TX', restaurant_count: 2181,
    south: 13.82, north: 32.81, west: -103.76, east: -97.04,
  }, row('Arlington', 'VA', 249, 38.88, -77.10)]);
  assert.ok(stretched[0].lat < 25, 'the box middle is far from Arlington');
  const merged = mergeCities(stretched, [
    { city: 'Arlington', state: 'TX', n: 90, lat: 32.73, lng: -97.11 },
    // A ZIP 76017 food truck filed under Oklahoma
    { city: 'Arlington', state: 'OK', n: 3, lat: 32.66, lng: -97.22 },
  ]);
  const tx = merged.find(o => o.state === 'TX');
  assert.equal(tx.lat, 32.73);
  assert.equal(tx.counted, true);
  const got = matchAreas('arlington', { cities: merged }, DALLAS).map(o => o.label);
  // The index's cities first (nearest first), the stray "OK" town after them
  assert.deepEqual(got, ['Arlington, TX', 'Arlington, VA', 'Arlington, OK']);
});

test('a town is found however it is typed', () => {
  // One spelling per town is stored (data/city_aliases.json); people type the others
  const towns = { cities: indexCities([
    row('St. Petersburg', 'FL', 1038, 27.77, -82.64),
    row('Saint Augustine', 'FL', 500, 29.89, -81.31),
    row('Stanton', 'CA', 90, 33.80, -117.99),
    row('Winston-Salem', 'NC', 893, 36.10, -80.24),
    row('Mount Pleasant', 'SC', 502, 32.83, -79.83),
    row('Mt. Holly', 'NC', 60, 35.30, -81.02),
    row('Fort Worth', 'TX', 5000, 32.75, -97.33),
    row('Fortville', 'IN', 30, 39.93, -85.85),
    row("O'Fallon", 'MO', 300, 38.81, -90.70),
    row('Port St. Lucie', 'FL', 700, 27.27, -80.35),
  ]) };
  const first = q => (matchAreas(q, towns, null)[0] || {}).label;
  for (const q of ['st petersburg', 'st. petersburg', 'saint petersburg', 'St Pete', 'saint pete',
    'st petersburg fl', 'Saint Petersburg, FL']) {
    assert.equal(first(q), 'St. Petersburg, FL', q);
  }
  assert.equal(first('st augustine'), 'Saint Augustine, FL');
  assert.equal(first('st. aug'), 'Saint Augustine, FL');
  assert.equal(first('winston salem'), 'Winston-Salem, NC');
  assert.equal(first('winston s'), 'Winston-Salem, NC');
  assert.equal(first('mt pleasant'), 'Mount Pleasant, SC');
  assert.equal(first('mt. pleasant sc'), 'Mount Pleasant, SC');
  assert.equal(first('mount holly'), 'Mt. Holly, NC');
  assert.equal(first('ft worth'), 'Fort Worth, TX');
  assert.equal(first('ft. worth'), 'Fort Worth, TX');
  assert.equal(first('ofallon'), "O'Fallon, MO");
  assert.equal(first('o’fallon'), "O'Fallon, MO");
  assert.equal(first('port saint lucie'), 'Port St. Lucie, FL');
  // a word that only starts like one is not folded into it
  assert.deepEqual(matchAreas('st ann', towns, null), []);
  assert.deepEqual(matchAreas('stan', towns, null).map(o => o.label), ['Stanton, CA']);
  assert.deepEqual(matchAreas('fort', towns, null).map(o => o.label), ['Fort Worth, TX', 'Fortville, IN']);
  assert.deepEqual(matchAreas('ft', towns, null).map(o => o.label), ['Fort Worth, TX']);
  // the stored spelling typed in full is still the exact match
  assert.deepEqual(matchAreas('st. petersburg', towns, null).map(o => o.label), ['St. Petersburg, FL']);
  // Enter picks the town under any spelling of its whole name
  const stPete = towns.cities[0];
  assert.ok(namesArea('saint petersburg', stPete));
  assert.ok(namesArea('St Petersburg, FL', stPete));
  assert.ok(!namesArea('st pete', stPete));
  assert.ok(!namesArea('saint petersburg ga', stPete));
  assert.ok(namesArea('winston salem nc', towns.cities[3]));
});

test('foldTown', () => {
  assert.equal(foldTown('St. Petersburg'), 'st petersburg');
  assert.equal(foldTown('SAINT  Petersburg'), 'st petersburg');
  assert.equal(foldTown('Winston-Salem'), 'winston salem');
  assert.equal(foldTown("O’Fallon"), 'ofallon');
  assert.equal(foldTown('Mount Pleasant'), foldTown('Mt. Pleasant'));
  assert.equal(foldTown('Fort Worth'), foldTown('ft worth'));
  assert.notEqual(foldTown('Stanton'), foldTown('St Anton'));
  assert.equal(foldTown(''), '');
  assert.equal(foldTown(null), '');
});

test('median', () => {
  assert.equal(median([3, 1, 2]), 2);
  assert.equal(median([1, 2, 3, 100]), 2.5);
  assert.equal(median([]), null);
});

console.log(`ok - ${tests} area search tests`);
