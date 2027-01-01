// node tests/test_analytics.mjs
import assert from 'node:assert/strict';
import vm from 'node:vm';
import { cleanSearchTerm, cleanParams, restaurantParams, GA_ID, track, initAnalytics, isLiveHost, analyticsEnabled, optedOut, deepLinkVia } from '../src/analytics.js';
import { DEFAULT_GA_ID } from '../functions/_lib/analytics_id.js';
import { withAnalytics, evAttrs, restaurantEvParams } from '../functions/_lib/seo.js';

let tests = 0;
const test = (name, fn) => { fn(); tests++; };

test('search terms that are names pass, normalised', () => {
  assert.equal(cleanSearchTerm('  Pizza   HUT '), 'pizza hut');
  assert.equal(cleanSearchTerm('tacos'), 'tacos');
  assert.equal(cleanSearchTerm('75201'), '75201'); // a zip is a place
  assert.equal(cleanSearchTerm("Gina's #2"), "gina's #2");
  assert.equal(cleanSearchTerm('x'.repeat(90)).length, 60);
});

test('anything that could be personal is dropped', () => {
  assert.equal(cleanSearchTerm('me@example.com'), '');
  assert.equal(cleanSearchTerm('(214) 555-0199'), '');
  assert.equal(cleanSearchTerm('+1 214 555 0199'), '');
  assert.equal(cleanSearchTerm('1234 Elm Street'), '');
  assert.equal(cleanSearchTerm('12 main'), '');
  assert.equal(cleanSearchTerm('a'), '');
  assert.equal(cleanSearchTerm(''), '');
  assert.equal(cleanSearchTerm(null), '');
});

test('params keep strings, numbers and booleans, clipped to 100', () => {
  const p = cleanParams({ a: 'x'.repeat(150), b: 3, c: true, d: null, e: { lat: 1 }, f: '' });
  assert.equal(p.a.length, 100);
  assert.equal(p.b, 3);
  assert.equal(p.c, true);
  assert.deepEqual(Object.keys(p).sort(), ['a', 'b', 'c']);
});

test('restaurant params carry public facts only, never coordinates or ids', () => {
  const p = restaurantParams({ n: 'Taco Spot', vg: 'B', c: 'Dallas', s: 'TX', lt: 32.7, ln: -96.8, i: 'abc', a: '1 Main St' });
  assert.deepEqual(p, { restaurant_name: 'Taco Spot', grade: 'B', city: 'Dallas', state: 'TX' });
  assert.deepEqual(restaurantParams(null), {});
});

test('the default stream id is used, but only the live hosts report', () => {
  assert.equal(GA_ID, DEFAULT_GA_ID);
  assert.ok(isLiveHost('dinescores.com'));
  assert.ok(isLiveHost('www.dinescores.com'));
  assert.ok(!isLiveHost('localhost'));
  assert.ok(!isLiveHost('78c03718.dinescores.pages.dev'));
  assert.ok(!isLiveHost('dinescores.com.evil.test'));
  assert.equal(analyticsEnabled(), false); // no window under node
  initAnalytics();
  track('search', { search_term: 'pizza' }); // must not throw
});

test('static and server pages get a host-gated tag; a bad override adds none', () => {
  const page = '<html><head><title>x</title></head><body></body></html>';
  assert.match(withAnalytics(page), new RegExp(DEFAULT_GA_ID));
  assert.match(withAnalytics(page, ''), new RegExp(DEFAULT_GA_ID));
  assert.match(withAnalytics(page, undefined), new RegExp(DEFAULT_GA_ID));
  assert.equal(withAnalytics(page, 'UA-12345-1'), page);
  assert.equal(withAnalytics(page, 'G-ABC"><script>'), page);
  const tagged = withAnalytics(page, ' G-ABC123XYZ ');
  assert.match(tagged, /googletagmanager\.com\/gtag\/js\?id=G-ABC123XYZ'/);
  assert.match(tagged, /"dinescores\.com","www\.dinescores\.com"\]\.indexOf\(location\.hostname\)<0\)return/);
  assert.match(tagged, /allow_google_signals:false/);
  assert.ok(tagged.indexOf('gtag/js') < tagged.indexOf('</head>'));
});

test('Global Privacy Control and Do Not Track opt out', () => {
  assert.equal(optedOut({ globalPrivacyControl: true }), true);
  assert.equal(optedOut({ doNotTrack: '1' }), true);
  assert.equal(optedOut({ doNotTrack: 'yes' }), true);
  assert.equal(optedOut({ doNotTrack: '0', globalPrivacyControl: false }), false);
  assert.equal(optedOut({}), false);
  assert.equal(optedOut(undefined), false);
  // Automated browsers (headless crawlers that run the tag) are not counted
  assert.equal(optedOut({ webdriver: true }), true);
  assert.equal(optedOut({ webdriver: false }), false);
  assert.match(withAnalytics('<head></head>'), /globalPrivacyControl===true\|\|n\.doNotTrack==='1'/);
});

// Runs the page tag the way a browser would and returns what it queued
function runTag(html, { hostname = 'dinescores.com', nav = {} } = {}) {
  const script = html.match(/<script>([\s\S]*?)<\/script>/)[1];
  const listeners = [];
  const ctx = {
    location: { hostname },
    navigator: nav,
    document: {
      createElement: () => ({}),
      head: { appendChild() {} },
      addEventListener: (type, fn) => listeners.push({ type, fn }),
    },
  };
  ctx.window = ctx;
  vm.runInNewContext(script, ctx);
  return { ctx, listeners };
}

// An attribute value as the browser hands it to getAttribute
function attr(html, name) {
  const m = html.match(new RegExp(` ${name}="([^"]*)"`));
  return m && m[1].replace(/&quot;/g, '"').replace(/&#39;/g, "'").replace(/&lt;/g, '<').replace(/&gt;/g, '>').replace(/&amp;/g, '&');
}

function clickLink(listeners, linkHtml) {
  const link = { getAttribute: n => attr(linkHtml, n) };
  const target = { closest: sel => (sel === 'a[data-ev]' && attr(linkHtml, 'data-ev') !== null ? link : null) };
  for (const l of listeners) if (l.type === 'click') l.fn({ target });
}

test('a marked link sends its event with its public parameters', () => {
  const { ctx, listeners } = runTag(withAnalytics('<head></head>'));
  assert.equal(listeners.filter(l => l.type === 'click').length, 1);
  const row = { name: `Joe's "Grill" </script> & Bar`, vetted_grade: 'B', city: 'Dallas', state: 'tx', lat: 32.7, lng: -96.8 };
  const link = `<a href="/#r/1"${evAttrs('open_map', { ...restaurantEvParams(row), via: 'restaurant_page' })}>Open</a>`;
  assert.ok(!link.includes('</script>') && link.split('"').length === 7, 'the attribute is escaped: three attributes, six quotes');
  clickLink(listeners, link);
  const sent = ctx.dataLayer.filter(a => a[0] === 'event');
  assert.equal(sent.length, 1);
  assert.equal(sent[0][1], 'open_map');
  assert.deepEqual({ ...sent[0][2] }, {
    restaurant_name: `Joe's "Grill" </script> & Bar`, grade: 'B', city: 'Dallas', state: 'TX', via: 'restaurant_page',
  });
  assert.ok(!('lat' in sent[0][2]) && !('lng' in sent[0][2]), 'never a position');
  clickLink(listeners, '<a href="/about/">About</a>');
  assert.equal(ctx.dataLayer.filter(a => a[0] === 'event').length, 1, 'an unmarked link sends nothing');
});

test('a marked <details> sends its event when it is opened, not when it closes', () => {
  const { ctx, listeners } = runTag(withAnalytics('<head></head>'));
  const toggles = listeners.filter(l => l.type === 'toggle');
  assert.equal(toggles.length, 1);
  const html = `<details class="visit"${evAttrs('select_inspection', { restaurant_name: 'X', grade: 'B', city: 'Waco', state: 'TX', via: 'restaurant_page' })}>`;
  const el = open => ({ open, getAttribute: n => attr(html, n) });
  toggles[0].fn({ target: el(true) });
  toggles[0].fn({ target: el(false) });
  toggles[0].fn({ target: { open: true, getAttribute: () => null } });
  const sent = ctx.dataLayer.filter(a => a[0] === 'event');
  assert.equal(sent.length, 1);
  assert.equal(sent[0][1], 'select_inspection');
  assert.deepEqual({ ...sent[0][2] }, { restaurant_name: 'X', grade: 'B', city: 'Waco', state: 'TX', via: 'restaurant_page' });
});

test('event attributes refuse bad names and keep only short public values', () => {
  assert.equal(evAttrs('Open-Map', { via: 'x' }), '');
  assert.equal(evAttrs('', {}), '');
  const a = evAttrs('official_record', { via: 'page', 'bad key': 'x', n: 3, o: { x: 1 }, long: 'y'.repeat(150), empty: '' });
  const p = JSON.parse(attr(a, 'data-evp'));
  assert.deepEqual(Object.keys(p).sort(), ['long', 'n', 'via']);
  assert.equal(p.long.length, 100);
  assert.deepEqual(restaurantEvParams({ name: 'X', vetted_grade: 'Z', city: 'Waco', state: 'tx' }),
    { restaurant_name: 'X', grade: '', city: 'Waco', state: 'TX' });
});

test('no listener where the tag does not run (preview host, GPC)', () => {
  assert.equal(runTag(withAnalytics('<head></head>'), { hostname: 'abc.dinescores.pages.dev' }).listeners.length, 0);
  assert.equal(runTag(withAnalytics('<head></head>'), { nav: { globalPrivacyControl: true } }).listeners.length, 0);
  assert.equal(runTag(withAnalytics('<head></head>'), { nav: { webdriver: true } }).listeners.length, 0);
});

test('a map deep link says where it came from', () => {
  assert.equal(deepLinkVia('https://dinescores.com/restaurant/joes-grill-0123456789abcdef', 'dinescores.com'), 'restaurant_page');
  assert.equal(deepLinkVia('https://dinescores.com/inspections/tx/dallas/', 'dinescores.com'), 'site_page');
  assert.equal(deepLinkVia('https://www.google.com/', 'dinescores.com'), 'shared_link');
  assert.equal(deepLinkVia('', 'dinescores.com'), 'shared_link');
  assert.equal(deepLinkVia(undefined, 'dinescores.com'), 'shared_link');
  assert.equal(deepLinkVia('https://dinescores.com/restaurant/x', ''), 'shared_link');
});

console.log(`test_analytics: ${tests} tests passed`);
