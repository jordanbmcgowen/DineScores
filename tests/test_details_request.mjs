// node tests/test_details_request.mjs
// Where a reader can get the findings of a visit DineScores holds no lines
// for (src/detailsRequest.js).
import assert from 'node:assert/strict';
import { DETAILS_SOURCES, detailsSource, agencyStart } from '../src/detailsRequest.js';

let failed = 0;
function test(name, fn) {
  try { fn(); console.log(`ok - ${name}`); }
  catch (e) { failed++; console.error(`not ok - ${name}\n  ${e.stack}`); }
}

test('matches on the source label, in either record shape', () => {
  assert.equal(detailsSource({ src: 'Arlington Open Data' }).how, 'request');
  assert.equal(detailsSource({ source: 'Arlington Open Data' }).url, 'https://arlingtontx.govqa.us/WEBAPP/_rs/SupportHome.aspx');
  assert.equal(detailsSource({ src: 'Austin Open Data' }).how, 'online');
  assert.equal(detailsSource({ src: ' City of El Paso Public Health ' }).agency, 'the City of El Paso');
});

test('falls back to the source URL', () => {
  assert.equal(detailsSource({ url: 'https://foodscores.state.al.us/x' }).agency, 'the Alabama Department of Public Health');
  assert.equal(detailsSource({ source_url: 'https://www.waco-texas.com/Departments/Health-District/Environmental-Health/x' }).agency, 'the City of Waco');
  assert.equal(detailsSource({ src: 'Some Renamed Label', url: 'https://data.saccounty.gov' }).how, 'online');
  assert.equal(detailsSource({ url: 'https://www.midlothian.tx.us/Archive.aspx?ADID=9566' }).agency, 'the City of Midlothian');
  assert.equal(detailsSource({ url: 'https://app.myinspectora.com/ia/public/e5c2a5a6-b9da-4eaf-9d72-76c569f3cfa8/' }).agency, 'the City of Celina');
  assert.equal(detailsSource({ url: 'https://prospertx.gov/Archive.aspx?ADID=740' }).agency, 'the Town of Prosper');
  assert.equal(detailsSource({ url: 'https://mpcity.net/wp-file-download/restaurant-grades' }).agency, 'the City of Mount Pleasant');
  assert.equal(detailsSource({ url: 'https://gchdanalytics.my.site.com/gchdForms/s/gchdinspectionsearch' }).agency, 'the Galveston County Health District');
  assert.equal(detailsSource({ url: 'https://princetontx.gov/197/Restaurant-Health-Inspection-Scores' }).agency, 'the City of Princeton');
  assert.equal(detailsSource({ source: 'City of Grand Prairie Health Inspections' }).url, 'https://cityofgrandprairietx.nextrequest.com/');
  assert.equal(detailsSource({ url: 'https://corinthtx.gov/2921/Building-Services' }).agency, 'the City of Corinth');
  assert.equal(detailsSource({ source: 'Mobile County Health Department' }).url, 'https://mchd.org/who-we-are/');
  assert.equal(detailsSource({ url: 'https://services5.arcgis.com/iTkvnIp1V0G8Aliu/arcgis/rest/services/Inspections_Geocoded/FeatureServer/0/query?where=x' }).agency, 'the Mobile County Health Department');
  assert.equal(detailsSource({ source: 'Monroe County Health Department (IN)' }).how, 'online');
  assert.equal(detailsSource({ url: 'https://services1.arcgis.com/nYfGJ9xFTKW6VPqW/arcgis/rest/services/Food_Dashboard_Layer/FeatureServer/19/query?where=x' }).agency, 'the Monroe County Health Department');
  assert.equal(detailsSource({ source: 'Monroe County Health Department (MI)' }), null);
  assert.equal(detailsSource({ source: 'Erie County Department of Health (PA)' }).url, 'https://eriecountypa.viewpointcloud.com/search');
  assert.equal(detailsSource({ url: 'https://eriecountypa.gov/food-facility-inspection-reports/' }).how, 'online');
  assert.equal(detailsSource({ source: 'Erie County Department of Health (NY)' }), null);
  assert.equal(detailsSource({ source: 'Riverside County Department of Environmental Health' }).how, 'online');
  assert.equal(detailsSource({ url: 'https://weblink.rivcoeh.org/LFAPI/OpenDoc/1' }).agency, 'Riverside County');
  // Southeast Utah: a letter and a link to the report, which holds the findings
  assert.equal(detailsSource({ source: 'Southeast Utah Health Department' }).url, 'https://seuhealth.gov/environmental-data/');
  assert.equal(detailsSource({ source: 'Southeast Utah Health Department',
    url: 'https://drive.google.com/file/d/AAAAAAAAAAAA1' }).how, 'online');
});

test('a source that publishes findings, or none at all, is null', () => {
  assert.equal(detailsSource({ src: 'Dallas Code Compliance', url: 'https://example.gov/r/1' }), null);
  assert.equal(detailsSource({}), null);
  assert.equal(detailsSource(null), null);
});

test('every entry is complete and links over https', () => {
  const labels = new Set();
  for (const e of DETAILS_SOURCES) {
    assert.ok(['request', 'online'].includes(e.how), e.agency);
    assert.ok(e.agency && e.url.startsWith('https://') && e.urlPrefix.startsWith('https://'), e.agency);
    if (e.how === 'request') assert.ok(/request/.test(e.channel), e.agency);
    assert.ok(e.sources.length, e.agency);
    for (const s of e.sources) { assert.ok(!labels.has(s), `duplicate ${s}`); labels.add(s); }
    // Read in the middle of a sentence and at its start.
    assert.ok(!/^The /.test(e.agency), `${e.agency}: lower-case 'the'`);
    assert.ok(/^[A-Z]/.test(agencyStart(e)), e.agency);
  }
});

if (failed) { console.error(`${failed} failed`); process.exit(1); }
