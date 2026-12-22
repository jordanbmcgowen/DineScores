// Address suggestions and the town at a point for the area alert form
// (functions/_lib/geo_suggest.js, functions/api/geo/*.js). No network:
// Photon and the Census are stand-ins.
import assert from 'node:assert/strict';
import {
  toSuggestions, normalizeQuery, inUS, townFromGeographies, suggestAddresses, townAt, PHOTON_URL,
  GEOAPIFY_URL, geoapifyFeatures,
} from '../functions/_lib/geo_suggest.js';
import { handleSuggest, suggestKeyUrl } from '../functions/api/geo/suggest.js';
import { handleWhere } from '../functions/api/geo/where.js';
import { resetRateLimits } from '../functions/_lib/rate_limit.js';

let passed = 0;
async function test(name, fn) {
  try { await fn(); passed++; } catch (e) { console.error(`FAIL ${name}`); throw e; }
}

const feature = (props, lng = -96.8, lat = 32.78) => ({ type: 'Feature', geometry: { type: 'Point', coordinates: [lng, lat] }, properties: { countrycode: 'US', ...props } });
const PHOTON = {
  features: [
    feature({ type: 'house', housenumber: '1500', street: 'Marilla Street', city: 'Dallas', state: 'Texas', postcode: '75201' }, -96.79712, 32.77655),
    feature({ type: 'street', name: 'Marilla Street', city: 'Dallas', state: 'Texas' }),
    feature({ type: 'house', name: 'Dallas City Hall', housenumber: '1500', street: 'Marilla Street', city: 'Dallas', state: 'Texas', postcode: '75201' }),
    feature({ type: 'city', name: 'Dallas', state: 'Georgia' }, -84.84, 33.92),
    feature({ type: 'district', name: 'Uptown', city: 'Dallas', state: 'Texas' }),
    feature({ type: 'house', housenumber: '1500', street: 'Marilla St', city: 'Toronto', state: 'Ontario', countrycode: 'CA' }, -79.4, 43.7),
    feature({ type: 'state', name: 'Texas', state: 'Texas' }),
    feature({ type: 'house', housenumber: '1500', street: 'Marilla Street', city: 'Dallas', state: 'Texas', postcode: '75201' }, -96.79712, 32.77655),
  ],
};

await test('Photon rows become short US labels, each once', () => {
  const s = toSuggestions(PHOTON.features, '1500 marilla');
  assert.deepEqual(s.map(x => x.label), [
    '1500 Marilla Street, Dallas, TX 75201',
    'Dallas City Hall, 1500 Marilla Street, Dallas, TX 75201',
    'Dallas, GA',
    'Uptown, Dallas, TX',
  ]);
  assert.deepEqual(s[0], { label: '1500 Marilla Street, Dallas, TX 75201', lat: 32.7766, lng: -96.7971 });
  const street = toSuggestions(PHOTON.features.slice(1), '1500 marilla');
  assert.deepEqual(street[0], { label: '1500 Marilla Street, Dallas, TX' }, "a typed house number on a street without numbers: the street's point is not the house's");
  assert.equal(toSuggestions(PHOTON.features, 'marilla')[1].lat, 32.78, 'a street picked as a street keeps its point');
  assert.equal(toSuggestions(PHOTON.features, 'marilla')[1].label, 'Marilla Street, Dallas, TX');
  assert.deepEqual(toSuggestions(null), []);
  assert.deepEqual(toSuggestions([feature({ type: 'house', housenumber: '1', street: 'Rue X', city: 'San Juan', state: 'Puerto Rico' }, -66.1, 18.4)]), []);
});

await test('helpers', () => {
  assert.equal(normalizeQuery('  1500   MARILLA\tSt '), '1500 marilla st');
  assert.equal(normalizeQuery('x'.repeat(500)).length, 120);
  assert.ok(inUS(32.78, -96.8) && inUS(21.3, -157.85) && inUS(61.2, -149.9));
  assert.ok(!inUS(51.5, -0.12) && !inUS(43.7, -79.4 + 40) && !inUS('x', 1));
  assert.equal(townFromGeographies({ States: [{ STUSAB: 'TX' }], 'Incorporated Places': [{ BASENAME: 'Dallas' }] }), 'Dallas, TX');
  assert.equal(townFromGeographies({ States: [{ STUSAB: 'TX' }], 'Incorporated Places': [], 'Census Designated Places': [{ BASENAME: 'Spring' }] }), 'Spring, TX');
  assert.equal(townFromGeographies({ States: [{ STUSAB: 'TX' }], Counties: [{ NAME: 'Harris County' }] }), 'Harris County, TX');
  assert.equal(townFromGeographies({}), '');
});

await test('suggestAddresses asks Photon with the region, US only, and fails soft', async () => {
  const asked = [];
  const ok = async url => { asked.push(String(url)); return new Response(JSON.stringify(PHOTON)); };
  const { suggestions: s, upstream } = await suggestAddresses('1500 Marilla', [33, -97], ok);
  assert.equal(s.length, 4);
  assert.equal(upstream, 200);
  const u = new URL(asked[0]);
  assert.equal(`${u.origin}${u.pathname}`, PHOTON_URL);
  assert.equal(u.searchParams.get('q'), '1500 marilla');
  assert.equal(u.searchParams.get('lat'), '33');
  assert.equal(u.searchParams.get('lon'), '-97');
  assert.equal(u.searchParams.get('zoom'), '9');
  assert.ok(u.searchParams.get('bbox'));
  await suggestAddresses('1500 Marilla', [51, 0], ok);
  assert.equal(new URL(asked[1]).searchParams.get('lat'), null, 'no bias outside the US');
  assert.deepEqual((await suggestAddresses('ab', null, ok)).suggestions, [], 'under three letters: nothing asked');
  assert.equal(asked.length, 2);
  let tries = 0;
  const busy = async () => { tries++; return new Response('busy', { status: 429 }); };
  assert.deepEqual(await suggestAddresses('1500 Marilla', null, busy, { retryMs: 1 }), { suggestions: [], upstream: 429, source: 'photon' });
  assert.equal(tries, 2, 'a busy answer is asked again once');
  tries = 0;
  const onceBusy = async () => (++tries === 1 ? new Response('busy', { status: 503 }) : new Response(JSON.stringify(PHOTON)));
  assert.equal((await suggestAddresses('1500 Marilla', null, onceBusy, { retryMs: 1 })).suggestions.length, 4);
  tries = 0;
  const bad = async () => { tries++; return new Response('no', { status: 400 }); };
  assert.equal((await suggestAddresses('1500 Marilla', null, bad, { retryMs: 1 })).upstream, 400);
  assert.equal(tries, 1, 'a refused question is not asked again');
  assert.deepEqual(await suggestAddresses('1500 Marilla', null, async () => { throw new Error('down'); }, { retryMs: 1 }), { suggestions: [], upstream: 'error', source: 'photon' });
});

await test('the endpoint: the region comes from Cloudflare, never the request; misses are rate limited', async () => {
  const req = new Request('https://dinescores.com/api/geo/suggest?q=1500%20MARILLA&b=1,1&utm_source=x');
  // a plain Request has no cf; Cloudflare's carries the visitor's region
  const withCf = new Request(req.url);
  Object.defineProperty(withCf, 'cf', { value: { latitude: '32.78', longitude: '-96.80' } });
  assert.equal(suggestKeyUrl(withCf), 'https://dinescores.com/api/geo/suggest?q=1500+marilla&b=33%2C-97');
  assert.equal(suggestKeyUrl(req), 'https://dinescores.com/api/geo/suggest?q=1500+marilla', 'a b sent by the browser is dropped');
  resetRateLimits();
  const env = { GEO_RATE_PER_MIN: '2' };
  const fetchOk = async () => new Response(JSON.stringify(PHOTON));
  const ctx = url => ({ request: new Request(url, { headers: { 'cf-connecting-ip': '198.51.100.7' } }), env });
  let res = await handleSuggest(ctx('https://dinescores.com/api/geo/suggest?q=1500+marilla&b=33%2C-97'), fetchOk);
  let data = await res.json();
  assert.equal(res.status, 200);
  assert.equal(data.suggestions.length, 4);
  assert.match(res.headers.get('Cache-Control'), /max-age=86400/);
  assert.equal(res.headers.get('X-Geo-Upstream'), 'photon 200');
  res = await handleSuggest(ctx('https://dinescores.com/api/geo/suggest?q=ab'), fetchOk);
  assert.deepEqual((await res.json()).suggestions, []);
  res = await handleSuggest(ctx('https://dinescores.com/api/geo/suggest?q=main+st'), async () => { throw new Error('down'); });
  assert.equal(res.headers.get('Cache-Control'), 'no-store', 'an empty answer is never kept');
  res = await handleSuggest(ctx('https://dinescores.com/api/geo/suggest?q=elm+st'), fetchOk);
  assert.equal(res.status, 429);
});

await test('where: two decimals, US only, the Census town', async () => {
  resetRateLimits();
  const asked = [];
  const census = async url => {
    asked.push(String(url));
    return new Response(JSON.stringify({ result: { geographies: { States: [{ STUSAB: 'TX' }], 'Incorporated Places': [{ BASENAME: 'Dallas' }] } } }));
  };
  const ctx = url => ({ request: new Request(url), env: {} });
  let res = await handleWhere(ctx('https://dinescores.com/api/geo/where?lat=32.78049&lng=-96.80021'), census);
  assert.deepEqual(await res.json(), { ok: true, place: 'Dallas, TX' });
  assert.match(asked[0], /x=-96\.8&y=32\.78&/, 'the Census gets about a kilometre, not the fix');
  res = await handleWhere(ctx('https://dinescores.com/api/geo/where?lat=51.5&lng=-0.12'), census);
  assert.equal((await res.json()).error, 'outside_us');
  res = await handleWhere(ctx('https://dinescores.com/api/geo/where'), census);
  assert.equal((await res.json()).ok, false);
  assert.equal(asked.length, 1);
  assert.equal(await townAt(32.78, -96.8, async () => { throw new Error('down'); }), '');
});

await test('with a Geoapify key: its results, the same labels, the key never echoed', async () => {
  const GEO = { results: [
    { result_type: 'building', housenumber: '1500', street: 'Marilla Street', city: 'Dallas', state: 'Texas', state_code: 'TX', postcode: '75201', country_code: 'us', lat: 32.7766, lon: -96.797 },
    { result_type: 'amenity', name: 'Dallas City Hall', housenumber: '1500', street: 'Marilla Street', city: 'Dallas', state_code: 'TX', postcode: '75201', country_code: 'us', lat: 32.7762, lon: -96.7969 },
    { result_type: 'street', street: 'Marilla Street', city: 'Dallas', state_code: 'TX', country_code: 'us', lat: 32.776, lon: -96.79 },
    { result_type: 'city', city: 'Plano', state_code: 'TX', country_code: 'us', lat: 33.01, lon: -96.69 },
    { result_type: 'postcode', postcode: '75201', state_code: 'TX', country_code: 'us', lat: 32.78, lon: -96.8 },
    { result_type: 'building', housenumber: '1', street: 'Rue X', city: 'Montreal', state_code: 'QC', country_code: 'ca', lat: 45.5, lon: -73.6 },
  ] };
  assert.equal(geoapifyFeatures(GEO.results).length, 6);
  const asked = [];
  const geo = async url => { asked.push(String(url)); return new Response(JSON.stringify(GEO)); };
  const r = await suggestAddresses('1500 Marilla', [33, -97], geo, { geoapifyKey: 'k123' });
  assert.equal(r.source, 'geoapify');
  assert.deepEqual(r.suggestions.map(x => x.label), [
    '1500 Marilla Street, Dallas, TX 75201',
    'Dallas City Hall, 1500 Marilla Street, Dallas, TX 75201',
    'Plano, TX',
  ]);
  const u = new URL(asked[0]);
  assert.equal(`${u.origin}${u.pathname}`, GEOAPIFY_URL);
  assert.equal(u.searchParams.get('text'), '1500 marilla');
  assert.equal(u.searchParams.get('filter'), 'countrycode:us');
  assert.equal(u.searchParams.get('bias'), 'proximity:-97,33', 'lon first');
  assert.equal(u.searchParams.get('format'), 'json');
  assert.equal(u.searchParams.get('apiKey'), 'k123');
  resetRateLimits();
  const res = await handleSuggest({ request: new Request('https://dinescores.com/api/geo/suggest?q=1500+marilla'), env: { GEOAPIFY_KEY: 'k123' } }, geo);
  const text = await res.text();
  assert.ok(!text.includes('k123') && ![...res.headers.values()].some(v => v.includes('k123')), 'the key stays on the server');
  assert.equal(JSON.parse(text).source, 'geoapify');
  assert.equal(res.headers.get('X-Geo-Upstream'), 'geoapify 200');
});

console.log(`test_geo_suggest: ${passed} passed`);
