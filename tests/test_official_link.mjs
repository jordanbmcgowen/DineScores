// node tests/test_official_link.mjs
// Which "official record" links open the inspection and which only a
// department's search page (src/officialLink.js).
import assert from 'node:assert/strict';
import { isSearchPage, officialLinkText, SEARCH_PAGES } from '../src/officialLink.js';

let failed = 0;
function test(name, fn) {
  try { fn(); console.log(`ok - ${name}`); }
  catch (e) { failed++; console.error(`not ok - ${name}\n  ${e.stack}`); }
}

test('a source-wide page is a search page, with or without a trailing slash', () => {
  assert.ok(isSearchPage('https://houston-tx.healthinspections.us/media/search.cfm'));
  assert.ok(isSearchPage('https://www.phin.state.ok.us/inspections/'));
  assert.ok(isSearchPage('https://foodscores.state.al.us/'));
  assert.ok(isSearchPage(' https://data.cityofnewyork.us/resource/43nn-pn8j.json '));
  assert.ok(isSearchPage('https://snohomishonline.envisionconnect.com/#/pa1/search'));
  assert.ok(isSearchPage('https://www.sanpatriciocountytx.gov/page/health.environmental'));
  // Madison / Dane County WI: every page of its site is a postback inside a session
  assert.ok(isSearchPage('https://publichealthmdc.com/HealthInspections/Default.aspx'));
});

test('a whole dataset is a search page, the same dataset filtered to a record is not', () => {
  assert.ok(isSearchPage('https://data.cityofchicago.org/resource/4ijn-s7e5.json'));
  assert.ok(!isSearchPage('https://data.cityofchicago.org/resource/4ijn-s7e5.json?inspection_id=2647870'));
  assert.ok(!isSearchPage('https://data.kingcounty.gov/resource/r878-4sxa.json?inspection_serial_num=DAJ5'));
  assert.ok(!isSearchPage('https://services1.arcgis.com/x/arcgis/rest/services/FoodServiceData/FeatureServer/0/query?where=InspectionID%3D1&outFields=*&f=html'));
});

test("the place's own page and the report are records", () => {
  assert.ok(!isSearchPage('https://a816-health.nyc.gov/ABCEatsRestaurants/#!/Search/30075445'));
  assert.ok(!isSearchPage('https://snohomishonline.envisionconnect.com/#/pa1/detail/FA0001723/PR0001321'));
  assert.ok(!isSearchPage('https://onbaseprodext.sonoma-county.org/EHSEP5/api/Document/AWd4%3D/'));
  assert.ok(!isSearchPage('https://pubdoc.dhec.sc.gov/inspection/0d1f.pdf'));
});

test('prefixes: a per-county list and a one-page portal', () => {
  assert.ok(isSearchPage('https://public.cdpehs.com/KYEnvPBL/VW_PUBLIC_EST_INSP/ShowVW_PUBLIC_EST_INSPTable.aspx?COUNTY=12'));
  assert.ok(isSearchPage('https://swordsolutions.com/inspections/'));
  assert.ok(isSearchPage('https://grandprairie-tx.healthinspections.us/search.cfm?searchType=name&facility=Gong%20Cha'));
  assert.ok(isSearchPage('https://corinthtx.gov/2921/Building-Services'));
  assert.ok(isSearchPage('https://www.hardincountytx.gov/page/Health.Inspections'));
});

test('no link is not a search page', () => {
  assert.equal(isSearchPage(''), false);
  assert.equal(isSearchPage(null), false);
  assert.equal(isSearchPage(undefined), false);
});

test('the words follow the kind', () => {
  assert.equal(officialLinkText('https://a816-health.nyc.gov/ABCEatsRestaurants/#!/Search/1').inline, 'Open the official record');
  assert.equal(officialLinkText('https://a816-health.nyc.gov/ABCEatsRestaurants/#!/Search/1').button, 'Official record');
  assert.equal(officialLinkText('https://houston-tx.healthinspections.us/media/search.cfm').inline, "Look it up on the health department's site");
  assert.equal(officialLinkText('https://houston-tx.healthinspections.us/media/search.cfm').button, 'Health dept. site');
});

test('the list holds no filtered record and no trailing slash', () => {
  for (const u of SEARCH_PAGES) {
    assert.ok(!u.endsWith('/'), u);
    assert.ok(!/[?&](inspection_id|inspection_serial_num|where)=/.test(u), u);
  }
});

if (failed) { console.error(`${failed} failed`); process.exit(1); }
