/**
 * Where to get the findings of a visit DineScores holds no lines for, for
 * the health departments that publish a score online and nothing else
 * (owner, 2026-12-10: keep saying the department does not list them online,
 * and make it clear how a reader can ask for them).
 *
 * how 'request': the department shares its inspection reports only through
 * a public records request; `url` is its request portal (or the page that
 * explains how to file one).
 * how 'online': the department does post each inspection's findings, on a
 * site DineScores does not read yet; `url` is that site's search.
 *
 * Matched on the record's source label (`src` in data.js and the API,
 * `source` in D1); the source URL is the fallback, for rows written before a
 * label changed. Every URL was opened on 2026-12-10. Pure: the card
 * (InspectionModal.jsx) and the restaurant page (functions/restaurant) share
 * it. Tests: node tests/test_details_request.mjs
 */

export const DETAILS_SOURCES = [
  {
    sources: ['Arlington Open Data'],
    urlPrefix: 'https://opendata.arlingtontx.gov/',
    how: 'request',
    agency: 'the City of Arlington',
    channel: 'an open records request',
    url: 'https://arlingtontx.govqa.us/WEBAPP/_rs/SupportHome.aspx',
  },
  {
    // The scores site itself says full reports come through this system.
    sources: ['City of El Paso Public Health'],
    urlPrefix: 'https://foodscores.elpasotexas.gov/',
    how: 'request',
    agency: 'the City of El Paso',
    channel: 'an open records request',
    url: 'https://elpaso.govqa.us/WEBAPP/_rs/SupportHome.aspx',
  },
  {
    sources: ['Williamson County and Cities Health District'],
    urlPrefix: 'https://www.wcchd.org/',
    how: 'request',
    agency: 'the Williamson County and Cities Health District',
    channel: 'a public information request',
    url: 'https://www.wcchd.org/how_do_i/inforequest.php',
  },
  {
    sources: ['Waco-McLennan County Public Health District'],
    urlPrefix: 'https://www.waco-texas.com/Departments/Health-District',
    how: 'request',
    agency: 'the City of Waco',
    channel: 'an open records request',
    url: 'https://wacotx.mycusthelp.com/WEBAPP/_rs/SupportHome.aspx',
  },
  {
    sources: ['Denton Open Data'],
    urlPrefix: 'https://data.cityofdenton.com/',
    how: 'request',
    agency: 'the City of Denton',
    channel: 'a public information request',
    url: 'https://dentontx.mycusthelp.com/WEBAPP/_rs/SupportHome.aspx',
  },
  {
    sources: ['Lewisville Environmental Health'],
    urlPrefix: 'https://eservices.cityoflewisville.com/healthinspectionscores',
    how: 'request',
    agency: 'the City of Lewisville',
    channel: 'a public records request',
    url: 'https://cityoflewisville.justfoia.com/publicportal/home/newrequest',
  },
  {
    sources: ['City of New Braunfels Health & Food Safety'],
    urlPrefix: 'https://gismaps.newbraunfels.gov/',
    how: 'request',
    agency: 'the City of New Braunfels',
    channel: 'an open records request',
    url: 'https://newbraunfelstx.govqa.us/WEBAPP/_rs/SupportHome.aspx',
  },
  {
    // The inspection's EnerGov page shows its status; the checklist needs a
    // login.
    sources: ['City of Seguin Environmental Health'],
    urlPrefix: 'https://eportal.seguintexas.gov/',
    how: 'request',
    agency: 'the City of Seguin',
    channel: 'an open records request',
    url: 'https://seguintx.justfoia.com/publicportal/home/newrequest',
  },
  {
    sources: ['City of Rowlett Environmental Health'],
    urlPrefix: 'https://www.rowletttx.gov/164/',
    how: 'request',
    agency: 'the City of Rowlett',
    channel: 'an open records request',
    url: 'https://rowlett.justfoia.com/publicportal/home/newrequest',
  },
  {
    sources: ['City of Nacogdoches Inspection Services'],
    urlPrefix: 'https://www.nactx.us/954/',
    how: 'request',
    agency: 'the City of Nacogdoches',
    channel: 'an open records request',
    url: 'https://nacogdochestx.justfoia.com/publicportal/home/newrequest',
  },
  {
    sources: ['Town of Flower Mound Environmental Health Services'],
    urlPrefix: 'https://www.flowermound.gov/380/',
    how: 'request',
    agency: 'the Town of Flower Mound',
    channel: 'an open records request',
    url: 'https://flowermoundtx.justfoia.com/publicportal/home/newrequest',
  },
  {
    sources: ['City of Farmers Branch Environmental Health'],
    urlPrefix: 'https://app.powerbigov.us/view?r=eyJrIjoiODY4OTA4NDMt',
    how: 'request',
    agency: 'the City of Farmers Branch',
    channel: 'an open records request',
    url: 'https://farmersbranchtx.mycusthelp.com/WEBAPP/_rs/',
  },
  {
    sources: ['City of San Angelo Health Services'],
    urlPrefix: 'https://www.sanangelo.gov/326/',
    how: 'request',
    agency: 'the City of San Angelo',
    channel: 'a public information request',
    url: 'https://sanangelotx.mycusthelp.com/WEBAPP/_rs/',
  },
  {
    sources: ['City of Rosenberg Health Department'],
    urlPrefix: 'https://rosenbergtx.gov/177/',
    how: 'request',
    agency: 'the City of Rosenberg',
    channel: 'an open records request',
    url: 'https://rosenbergtx.justfoia.com/publicportal/home/newrequest',
  },
  {
    // Midlothian's cumulative score report (one PDF of every place)
    sources: ['City of Midlothian Health Inspections'],
    urlPrefix: 'https://www.midlothian.tx.us/Archive.aspx?ADID=',
    how: 'request',
    agency: 'the City of Midlothian',
    channel: 'a public information request',
    url: 'https://midlothiantx.justfoia.com/publicportal/home/newrequest',
  },
  {
    // Celina's score page (Inspector A): every place on one page, scores only
    sources: ['City of Celina Health Inspections'],
    urlPrefix: 'https://app.myinspectora.com/ia/public/e5c2a5a6-',
    how: 'request',
    agency: 'the City of Celina',
    channel: 'a public information request',
    url: 'https://celinatx.justfoia.com/publicportal/home/newrequest',
  },
  {
    // Prosper's monthly Development Services report: a score per visit, no findings
    sources: ['Town of Prosper Health Inspections'],
    urlPrefix: 'https://prospertx.gov/Archive.aspx?ADID=',
    how: 'request',
    agency: 'the Town of Prosper',
    channel: 'a public information request',
    url: 'https://prospertx.justfoia.com/publicportal/home/newrequest',
  },
  {
    // Mount Pleasant's score lists: each place's score and date, no findings
    sources: ['City of Mount Pleasant Health Inspections'],
    urlPrefix: 'https://mpcity.net/wp-file-download/restaurant-grades',
    how: 'request',
    agency: 'the City of Mount Pleasant',
    channel: 'a public information request',
    url: 'https://mpcity.net/city-secretary',
  },
  {
    // Galveston County Health District's inspection search: scores only, no findings
    sources: ['Galveston County Health District'],
    urlPrefix: 'https://gchdanalytics.my.site.com/gchdForms/s/gchdinspectionsearch',
    how: 'request',
    agency: 'the Galveston County Health District',
    channel: 'an open records request',
    url: 'https://www.gchd.org/about-us/i-want-to/request-an-open-record',
  },
  {
    // Princeton's score reports: each place's score and date, no findings
    sources: ['City of Princeton Health Inspections'],
    urlPrefix: 'https://princetontx.gov/197/',
    how: 'request',
    agency: 'the City of Princeton',
    channel: 'an open records request',
    url: 'https://princetontx.gov/296/Submit-an-Open-Records-Request',
  },
  {
    // Corinth's yearly score file: each visit's score and date, no findings
    sources: ['City of Corinth Health Inspections'],
    urlPrefix: 'https://corinthtx.gov/2921/',
    how: 'request',
    agency: 'the City of Corinth',
    channel: 'a public information request',
    url: 'https://corinthtx.justfoia.com/publicportal/home/newrequest',
  },
  {
    // Grand Prairie's list: each place's latest letter and date, no findings
    sources: ['City of Grand Prairie Health Inspections'],
    urlPrefix: 'https://grandprairie-tx.healthinspections.us/',
    how: 'request',
    agency: 'the City of Grand Prairie',
    channel: 'a public information request',
    url: 'https://cityofgrandprairietx.nextrequest.com/',
  },
  {
    sources: ['City of Greenville Public Health'],
    urlPrefix: 'https://www.greenvilletx.gov/440/',
    how: 'request',
    agency: 'the City of Greenville',
    channel: 'a public information request',
    url: 'https://www.greenvilletx.gov/DocumentCenter/View/22200/The-Public-Information-Act',
  },
  {
    sources: ['San Bernardino County Environmental Health Services'],
    urlPrefix: 'https://ehscsp.dph.sbcounty.gov/',
    how: 'request',
    agency: 'San Bernardino County',
    channel: 'a public records request',
    url: 'https://sanbernardinocounty.nextrequest.com/',
  },
  {
    sources: ['Alabama Department of Public Health'],
    urlPrefix: 'https://foodscores.state.al.us/',
    how: 'request',
    agency: 'the Alabama Department of Public Health',
    channel: 'an open records request',
    url: 'https://adph.nextrequest.com/',
  },
  {
    // No request portal: the department's contact page lists Inspection
    // Services (food and lodging), which keeps the inspection sheets.
    sources: ['Mobile County Health Department'],
    urlPrefix: 'https://services5.arcgis.com/iTkvnIp1V0G8Aliu/',
    how: 'request',
    agency: 'the Mobile County Health Department',
    channel: 'a records request to its Inspection Services office',
    url: 'https://mchd.org/who-we-are/',
  },
  {
    sources: ['City of Albuquerque Environmental Health Department'],
    urlPrefix: 'https://www.cabq.gov/environmentalhealth',
    how: 'request',
    agency: 'the City of Albuquerque',
    channel: 'a public records request',
    url: 'https://nextrequest.cabq.gov/',
  },
  {
    // The portal pages carry the county's score and no observation.
    sources: ['Somerset County NJ Health Dept'],
    urlPrefix: 'https://inspections.myhealthdepartment.com/scdoh/',
    how: 'request',
    agency: 'Somerset County',
    channel: 'an OPRA (public records) request',
    url: 'https://www.somersetcountynj.gov/about/open-public-records-act/request-for-public-records',
  },
  {
    // Lines ship for the inspections the city counts as failed; the rest
    // are published as a score.
    sources: ['Louisville Metro Open Data'],
    urlPrefix: 'https://data.louisvilleky.gov/',
    how: 'request',
    agency: 'Louisville Metro',
    channel: 'an open records request',
    url: 'https://louisvillemetrogov-ky.nextrequest.com/',
  },
  {
    // The open data set has scores only; the department's own portal has
    // every inspection's findings (not read yet: its ids differ).
    sources: ['Austin Open Data'],
    urlPrefix: 'https://datahub.austintexas.gov/',
    how: 'online',
    agency: 'Austin Public Health',
    url: 'https://inspections.myhealthdepartment.com/aph',
  },
  {
    sources: ['Sacramento County Open Data'],
    urlPrefix: 'https://data.saccounty.gov',
    how: 'online',
    agency: 'Sacramento County',
    url: 'https://inspections.myhealthdepartment.com/sacramento',
  },
  {
    // The dashboard layer has the county's counts only; the dashboard links
    // each inspection's report PDF, on a SharePoint site whose robots.txt
    // keeps every robot out (2026-12-14).
    sources: ['Monroe County Health Department (IN)'],
    urlPrefix: 'https://services1.arcgis.com/nYfGJ9xFTKW6VPqW/arcgis/rest/services/Food_Dashboard_Layer/',
    how: 'online',
    agency: 'the Monroe County Health Department',
    url: 'https://experience.arcgis.com/experience/cfec8ef461304070b0cd46d854716df4',
  },
  {
    // The county's public table has each visit's counts only; it files the
    // full report on its permitting site, whose robots.txt keeps every
    // robot out (2026-12-24), so a reader looks a place up there by address.
    sources: ['Erie County Department of Health (PA)'],
    urlPrefix: 'https://eriecountypa.gov/food-facility-inspection-reports',
    how: 'online',
    agency: 'the Erie County Department of Health',
    url: 'https://eriecountypa.viewpointcloud.com/search',
  },
  {
    // The county's public lists give the score and the closure reason; each
    // inspection's report is on its Facility Records Portal, which turns
    // robots away (2026-12-28), so a reader opens it there.
    sources: ['Riverside County Department of Environmental Health'],
    urlPrefix: 'https://weblink.rivcoeh.org/',
    how: 'online',
    agency: 'Riverside County',
    url: 'https://weblink.rivcoeh.org/',
  },
  {
    // Southeast Utah's grade map gives a letter and links each inspection's
    // report (a Google Drive file DineScores links and never opens: the
    // download host turns robots away). A visit with no report linked
    // falls back to the map.
    sources: ['Southeast Utah Health Department'],
    urlPrefix: 'https://seuhealth.gov/',
    how: 'online',
    agency: 'the Southeast Utah Health Department',
    url: 'https://seuhealth.gov/environmental-data/',
  },
];

/**
 * The entry for a record ({ src, url } in the card's compact shape, or
 * { source, source_url } as D1 stores it), or null when its department
 * publishes findings or is not listed.
 */
export function detailsSource(record) {
  if (!record) return null;
  const src = String(record.src ?? record.source ?? '').trim();
  const url = String(record.url ?? record.source_url ?? '').trim();
  if (src) {
    const bySource = DETAILS_SOURCES.find(e => e.sources.includes(src));
    if (bySource) return bySource;
  }
  if (url) return DETAILS_SOURCES.find(e => url.startsWith(e.urlPrefix)) || null;
  return null;
}

/** "Agency" with a capital first letter, for the start of a sentence. */
export function agencyStart(entry) {
  const a = String(entry?.agency || '');
  return a ? a[0].toUpperCase() + a.slice(1) : '';
}
