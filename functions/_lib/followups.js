// Non-scoring regulatory decisions never enter the grade or score history.
const OFFICIAL_URL = /^https:\/\/inspections\.myhealthdepartment\.com\/[a-z0-9_-]+\/inspection\/\?inspectionID=[a-f0-9-]{36}$/i;
// Sources whose reopening rows have no page of their own link to the dataset
// (FOLLOWUP_DATASET_URLS in the pipeline).
const DATASET_URLS = new Set([
  'https://opendata.arlingtontx.gov/datasets/arlingtontx::food-establishments/about',
  'https://swordsolutions.com/inspections/',
  'https://smcehs.my.site.com/s/inspection-report-search?language=en_US',
  'https://publichealthmdc.com/HealthInspections/Default.aspx',
  'https://citizenportal.jeffco.us/citizenportal/app/public-search4',
  'https://aca-prod.accela.com/DAVISCO/GeneralProperty/PropertyLookUp.aspx?isLicensee=Y&TabName=APO',
  'https://www3.tippecanoe.in.gov/HealthFood/RestaurantSearch.aspx',
  'https://vanderburghhealth.org/food-inspection-report/',
  'https://www.in.gov/localhealth/portercounty/food-service-division/food-service-inspections/',
  'https://hcapps.co.hendricks.in.us/DataWarehouse/Food_InspectionSearch.aspx',
  'https://www.in.gov/counties/floyd/health-department/environmental-health/food-service/food-establishment-inspections/',
  'https://aca-prod.accela.com/ALLEGHENYCO/Cap/CapHome.aspx?module=EnvHealth&TabName=Home',
  'https://aca-prod.accela.com/TPCHD/GeneralProperty/PropertyLookUp.aspx?isFoodFacility=Y&TabName=APO',
  'https://www.lchdmo.org/permanent-food-establishments',
  // San Joaquin County CA: a corrected re-inspection links the archive's search page; graded visits link their report
  'https://lfweb.sjgov.org/EHD/CustomSearch.aspx?SearchName=FacilitySearch',
  // Stanislaus County CA: a corrected reinspection or a reopening links the county's inspection page
  'https://secure.stancounty.com/foodinspections/',
  // Pasadena CA: a reinstated permit or a corrected reinspection links the city's inspection site
  'https://healthinspectionreports.cityofpasadena.net/',
  'https://eriecountypa.gov/food-facility-inspection-reports/',
  'https://www.yourfoodsafety.com/mahoning/',
  'https://www.yourfoodsafety.com/greene/',
  'https://www.yourfoodsafety.com/sandusky/',
  'https://www.yourfoodsafety.com/merceroh/',
  'https://www.yourfoodsafety.com/ashland/',
  'https://www.yourfoodsafety.com/hchd/',
  'https://col-eco-prod.envisionconnect.com/#/pa1/search',
  'https://col-eco-prod.envisionconnect.com/#/pa2/search',
  'https://www.healthspace.com/Clients/NewYork/Erie/Erie_Live_Web.nsf/Food-List-ByName?OpenView',
  'https://aca-prod.accela.com/CLARKCCHD/Cap/CapHome.aspx?module=EnvHealth&TabName=EnvHealth',
  'https://aca-prod.accela.com/CRAWFORDCPH/Cap/CapHome.aspx?module=EnvHealth&TabName=EnvHealth',
  'https://aca-prod.accela.com/ERIECGHD/Cap/CapHome.aspx?module=EnvHealth&TabName=EnvHealth',
  'https://aca-prod.accela.com/FRANKLINCPH/Cap/CapHome.aspx?module=EnvHealth&TabName=EnvHealth',
  'https://aca-prod.accela.com/NOBLECHD/Cap/CapHome.aspx?module=EnvHealth&TabName=EnvHealth',
  'https://aca-prod.accela.com/WARRENCNTYHD/Cap/CapHome.aspx?module=EnvHealth&TabName=EnvHealth',
  'https://aca-prod.accela.com/WASHINGTONCHD/Cap/CapHome.aspx?module=EnvHealth&TabName=EnvHealth',
  'https://www2.mda.state.mi.us/MiSafe/Default',
  // Sacramento County CA: a reopening on the day of the closure (one report on the portal), and the
  // reopenings of visits read from the county's open layer before 2026-12-24, link the county's page
  'https://inspections.myhealthdepartment.com/sacramento',
  // Riverside County CA: a reopening or a corrected re-inspection links the county's public 60-day lists
  'https://app.powerbigov.us/view?r=eyJrIjoiNWU5NGFjYWUtMTUyNy00NmY3LWI0MzQtZmRlYjFhMWFjYzY1IiwidCI6ImQ3ZjAzNDEwLWUwYTgtNDE1OS1iMzAwLTU0OTgwZWY2MDVkMCJ9',
  // Spokane County WA: a corrected re-inspection links the district's page (one report file, no page per visit)
  'https://srhd.org/programs-and-services/foodsafety/food-establishment-inspections',
]);
// Ungraded follow-up kinds (FOLLOWUP_STATUSES in the pipeline), their label
// and the area-record field that carries the newest one's date.
const KINDS = {
  cleared_to_reopen: { label: 'Cleared to reopen', field: 'ro' },
  violations_corrected: { label: 'Findings corrected', field: 'fx' },
};
// Lake County IL's per-inspection report (LAKE_REPORT_URL in the pipeline).
const LAKE_REPORT = /^https:\/\/il\.healthinspections\.us\/_templates\/132\/Food%20Inspection\/_report_full\.cfm\?inspectionID=\d+$/;
const officialUrl = url => OFFICIAL_URL.test(url) || LAKE_REPORT.test(url) || DATASET_URLS.has(url);

export async function readFollowups(db, id, restaurantPath, limit = 30, followupId = null) {
  const where = followupId ? 'restaurant_id = ? AND id = ?' : 'restaurant_id = ?';
  try {
    let query = db.prepare(
      `SELECT id, inspection_date, status, source_url FROM inspection_followups
        WHERE ${where} ORDER BY inspection_date DESC, id LIMIT ?`
    );
    query = followupId ? query.bind(id, followupId, limit) : query.bind(id, limit);
    const { results } = await query.all();
    return (results || []).filter(row => Object.hasOwn(KINDS, row.status) &&
        /^[a-f0-9]{24}$/.test(row.id) && officialUrl(row.source_url))
      .map(row => ({
        id: row.id, date: row.inspection_date, status: row.status, score: null,
        label: KINDS[row.status].label, report_url: row.source_url,
        // A query parameter ensures an older follow-up is still rendered even
        // when it is no longer among the most recent history entries.
        path: `${restaurantPath}?followup=${row.id}#followup-${row.id}`,
      }));
  } catch (error) {
    // Deployment may briefly precede the additive D1 seed.
    if (/no such table: (?:main\.)?inspection_followups/i.test(String(error))) return [];
    throw error;
  }
}

// `ro` / `fx` on area records: the newest reopening clearance / corrected
// follow-up per restaurant, so a pin can say "Reopened" or "Corrected"
// (display only; never a grade). The table holds one
// row per clearance and stays small, so one grouped read per uncached area
// request is cheaper than a bound IN list over thousands of ids. Fails soft:
// records go out unchanged if the table is missing or the read fails.
//
// With `cacheMs` the grouped read is kept in the isolate that made it for
// that long (the table changes with the weekly refresh): under a traffic
// spike every uncached map area would otherwise read the whole table again.
let latestCache = null; // { at, latest }
let latestPending = null; // the read in progress, shared by concurrent requests

/** Forget the isolate's copy of the grouped follow-ups (tests). */
export function resetFollowupsCache() {
  latestCache = null;
  latestPending = null;
}

async function readLatest(db) {
  const { results: rows } = await db.prepare(
    `SELECT restaurant_id, status, MAX(inspection_date) AS d FROM inspection_followups
      GROUP BY restaurant_id, status`
  ).all();
  const latest = new Map();
  for (const row of rows || []) {
    const kind = KINDS[row.status];
    if (kind) latest.set(`${kind.field}|${row.restaurant_id}`, row.d);
  }
  return latest;
}

export async function attachReopened(db, records, { cacheMs = 0, now = Date.now() } = {}) {
  if (!records.length) return records;
  let latest;
  if (cacheMs > 0 && latestCache && now - latestCache.at < cacheMs) {
    ({ latest } = latestCache);
  } else if (cacheMs > 0) {
    if (!latestPending) {
      latestPending = readLatest(db)
        .then(map => { latestCache = { at: now, latest: map }; return map; })
        .finally(() => { latestPending = null; });
    }
    try {
      latest = await latestPending;
    } catch {
      return records;
    }
  } else {
    try {
      latest = await readLatest(db);
    } catch {
      return records;
    }
  }
  for (const rec of records) {
    for (const { field } of Object.values(KINDS)) {
      const d = latest.get(`${field}|${rec.i}`);
      if (d && d >= String(rec.d || '')) rec[field] = d;
    }
  }
  return records;
}
