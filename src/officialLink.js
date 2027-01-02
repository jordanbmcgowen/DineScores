/**
 * Whether an "official record" link opens the inspection (its report, the
 * place's own page on the department's site, or the agency's own data record
 * of it) or only a department's search page, dataset or home page, where the
 * reader still has to look the restaurant up (owner, 2026-12-11: "Open the
 * official record" took readers to a department's website, not to the
 * inspection).
 *
 * Since 2026-12-11 the pipeline saves the most specific link each source
 * allows (dinescores_pipeline.py: `soda_record_url`, `arcgis_record_url`,
 * the NYC, EnvisionConnect and Sonoma helpers). Some departments only serve a
 * report inside a browser session (Houston, Las Vegas, LA County, Vermont,
 * Pennsylvania, Oklahoma, the Michigan counties on Sword Solutions ...), and
 * records stored before then keep the source's one page until they are read
 * again: for those the card and the restaurant page say the link is a
 * search, not a record. Pure; shared by the card (InspectionModal.jsx) and
 * the restaurant page (functions/restaurant). Tests: node
 * tests/test_official_link.mjs
 */

// Pages that are the same for every record of a source (the URL as stored,
// without a trailing slash). A filtered record URL on the same host is NOT
// here: `https://data.cityofchicago.org/resource/4ijn-s7e5.json` alone is the
// whole dataset, `...json?inspection_id=2647870` is one inspection.
export const SEARCH_PAGES = new Set([
  'https://data.lacounty.gov/datasets/lacounty::environmental-health-restaurant-and-market-inspections',
  'https://www.pafoodsafety.pa.gov/Web/Inspection/PublicInspectionSearch.aspx',
  'https://data.cityofnewyork.us/resource/43nn-pn8j.json',
  'https://health.data.ny.gov/Health/Food-Service-Establishment-Last-Inspection/cnih-y5dw',
  'https://health.data.ny.gov/resource/cnih-y5dw.json',
  'https://health.data.ny.gov/resource/2hcc-shji.json',
  'https://www.phin.state.ok.us/inspections',
  'https://foodscores.state.al.us',
  'https://www.rowletttx.gov/164/Food-Establishment-Health-Scores',
  'https://www.nactx.us/954/View-Restaurant-Health-Scores',
  'https://www.flowermound.gov/380/Food-Inspections',
  // Farmers Branch's public score report (Power BI): every place, no deep link
  'https://app.powerbigov.us/view?r=eyJrIjoiODY4OTA4NDMtMzhjNy00MzM1LWEzMjYtYTIwMGU1NWE0NzBlIiwidCI6IjkzNzA4MjNmLTM0MzYtNDg0OS04OWMyLWI0ZTU2NTNmODY4OCJ9',
  // Southeast Utah's grade map page: the link of a visit with no report file
  'https://seuhealth.gov/environmental-data',
  // Riverside County's public 60-day downgrade and closure lists (Power BI): no deep link
  'https://app.powerbigov.us/view?r=eyJrIjoiNWU5NGFjYWUtMTUyNy00NmY3LWI0MzQtZmRlYjFhMWFjYzY1IiwidCI6ImQ3ZjAzNDEwLWUwYTgtNDE1OS1iMzAwLTU0OTgwZWY2MDVkMCJ9',
  // San Angelo's monthly grade list PDF: every place, no deep link
  'https://www.sanangelo.gov/326/Health-Inspections',
  // Longview's monthly and weekly grade lists (Laserfiche archive): no deep link
  'https://www.longviewtexas.gov/2852/Food-Service',
  // Rosenberg's and Greenville's score tables: every place on one page
  'https://rosenbergtx.gov/177/Restaurant-Scores',
  'https://www.greenvilletx.gov/440/Food-Establishment-Scores',
  // Celina's score page on its inspection vendor's site: every place on one page
  'https://app.myinspectora.com/ia/public/e5c2a5a6-b9da-4eaf-9d72-76c569f3cfa8',
  // Mount Pleasant's score lists: every place in one file
  'https://mpcity.net/wp-file-download/restaurant-grades',
  // Galveston County Health District's inspection search: no page per place
  'https://gchdanalytics.my.site.com/gchdForms/s/gchdinspectionsearch',
  // Princeton's score reports: every place in a few PDFs a year
  'https://princetontx.gov/197/Restaurant-Health-Inspection-Scores',
  // San Patricio County's monthly report, replaced (and the old file emptied) each month
  'https://www.sanpatriciocountytx.gov/page/health.environmental',
  // Corinth's yearly score file: every place in one PDF, linked from this page
  'https://corinthtx.gov/2921/Building-Services',
  // Hardin County's monthly reports: every place in one PDF a month, linked from this page
  'https://www.hardincountytx.gov/page/Health.Inspections',
  'https://www.southernnevadahealthdistrict.org/permits-and-regulations/restaurant-inspections/restaurant-inspection-search',
  'https://foodserviceprod.adh.arkansas.gov/Web/inspection/publicinspectionsearch.aspx',
  'https://data.kingcounty.gov/resource/f29f-zza5.json',
  'https://data.kingcounty.gov/resource/r878-4sxa.json',
  'https://houston-tx.healthinspections.us/media/search.cfm',
  'https://data.sfgov.org/resource/tvy3-wexg.json',
  'https://data.sf.gov/resource/tvy3-wexg.json',
  'https://data.cityofchicago.org/resource/4ijn-s7e5.json',
  'https://data.sccgov.org/Health/SCC_DEH_Food_Data_INSPECTIONS/2u2d-8jej',
  'https://datahub.austintexas.gov/resource/ecmv-9xxi.json',
  'https://data.saccounty.gov',
  'https://data.boston.gov/dataset/food-establishment-inspections',
  'https://data.louisvilleky.gov/datasets/louisville::food-service-data',
  'https://data.montgomerycountymd.gov/resource/dkrp-gr48.json',
  'https://foodscores.elpasotexas.gov',
  'https://public.cdpehs.com/UTENVPBL',
  'https://data.delaware.gov/resource/384s-wygj.json',
  'https://data.wake.gov/datasets/Wake::food-inspections/about',
  'https://data.cincinnati-oh.gov/resource/rg6p-b3h3.json',
  'https://fims.doh.nd.gov/Web/Inspection/PublicInspectionSearch.aspx',
  'https://eco.vcrma.org/#/pa1/search',
  'https://sddoh.safefoodinspection.com/Inspection/publicinspectionsearch.aspx',
  'https://data.detroitmi.gov/datasets/food-service-establishment-inspections',
  'https://opendata.minneapolismn.gov/datasets/cityoflakes::food-inspections',
  'https://snohomishonline.envisionconnect.com/#/pa1/search',
  'https://vtdoh.safefoodinspection.com/Inspection/PublicInspectionSearch.aspx',
  'https://iowa.safefoodinspection.com/Inspection/PublicInspectionSearch.aspx',
  'https://www.arcgis.com/home/item.html?id=e540546f30854288a5279898946f5ba2',
  'https://opendata.arlingtontx.gov/datasets/arlingtontx::food-establishments/about',
  'https://www.wcchd.org/healthy_spaces/inspection_scores.php',
  'https://baltimoreportal.jadian.com',
  'https://www.waco-texas.com/Departments/Health-District/Environmental-Health/Food-Inspection-Scores',
  'https://marinfoodinspection.org/FoodInspectionSearch',
  'https://anchorageonline.envisionconnect.com/#/pa1/search',
  'https://col-eco-prod.envisionconnect.com/#/pa1/search',
  'https://col-eco-prod.envisionconnect.com/#/pa2/search',
  'https://www.healthspace.com/Clients/NewYork/Erie/Erie_Live_Web.nsf/Food-List-ByName?OpenView',
  'https://central.phims.org/Mchenry/Result.aspx',
  'https://sonomacounty.gov/health-and-human-services/health-services/divisions/public-health/environmental-health/programs',
  'https://experience.arcgis.com/experience/6213702418e14bb18cd4a65659aded0b',
  'https://discovery.cor.gov/public/health/healthtrak.nsf/WebScoresByDay.html',
  'https://data.cityofberkeley.info/Health/Restaurant-Inspections/izax-e46a',
  'https://eservices.cityoflewisville.com/healthinspectionscores',
  'https://data.cityofdenton.com/dataset/restaurant-health-scores',
  'https://data.colorado.gov/Health/Restaurant-Inspections-in-Boulder-County-2025-prese/6ytb-f2cq',
  'https://data.cambridgema.gov/Inspectional-Services/Sanitary-Inspections/ryb9-qzmw',
  'https://nh-dhhs.my.site.com/fsre/s/search-license-permit-holder',
  'https://smcehs.my.site.com/s/inspection-report-search?language=en_US',
  'https://www.cabq.gov/environmentalhealth/food-safety/restaurant-inspection-results',
  // Madison / Dane County WI: every page is a postback inside a session
  'https://publichealthmdc.com/HealthInspections/Default.aspx',
  // Jefferson County CO: the portal opens an inspection only inside its own session
  'https://citizenportal.jeffco.us/citizenportal/app/public-search4',
  // Davis County UT: a follow-up report has no page of its own; the licensee search lists every licensee
  'https://aca-prod.accela.com/DAVISCO/GeneralProperty/PropertyLookUp.aspx?isLicensee=Y&TabName=APO',
  // Tippecanoe County IN: a corrected follow-up links the county's finder (a visit's findings open only inside a session)
  'https://www3.tippecanoe.in.gov/HealthFood/RestaurantSearch.aspx',
  // Vanderburgh County IN: the weekly report PDFs' file names name a member of staff, so every record links the page that lists them
  'https://vanderburghhealth.org/food-inspection-report',
  // Monmouth County NJ: a visit shipped on the county's rating before its report is filed links the town-by-town list
  'https://mcapps.co.monmouth.nj.us/HealthDept/RestaurantInspection.aspx',
  // Porter County IN: one report PDF a month lists every visit; records link the page that lists the months
  'https://www.in.gov/localhealth/portercounty/food-service-division/food-service-inspections',
  // Hendricks County IN: a corrected follow-up has no report of its own; records link the county's establishment search
  'https://hcapps.co.hendricks.in.us/DataWarehouse/Food_InspectionSearch.aspx',
  // Floyd County IN: a corrected follow-up links the page that lists the year pages of report PDFs
  'https://www.in.gov/counties/floyd/health-department/environmental-health/food-service/food-establishment-inspections',
  // Allegheny County PA: a follow-up links the permit search (each permit's page opens only inside a session)
  'https://aca-prod.accela.com/ALLEGHENYCO/Cap/CapHome.aspx?module=EnvHealth&TabName=Home',
  'https://aca-prod.accela.com/CLARKCCHD/Cap/CapHome.aspx?module=EnvHealth&TabName=EnvHealth',
  'https://aca-prod.accela.com/CRAWFORDCPH/Cap/CapHome.aspx?module=EnvHealth&TabName=EnvHealth',
  'https://aca-prod.accela.com/ERIECGHD/Cap/CapHome.aspx?module=EnvHealth&TabName=EnvHealth',
  'https://aca-prod.accela.com/FRANKLINCPH/Cap/CapHome.aspx?module=EnvHealth&TabName=EnvHealth',
  'https://aca-prod.accela.com/NOBLECHD/Cap/CapHome.aspx?module=EnvHealth&TabName=EnvHealth',
  'https://aca-prod.accela.com/WARRENCNTYHD/Cap/CapHome.aspx?module=EnvHealth&TabName=EnvHealth',
  'https://aca-prod.accela.com/WASHINGTONCHD/Cap/CapHome.aspx?module=EnvHealth&TabName=EnvHealth',
  'https://aca-prod.accela.com/TPCHD/GeneralProperty/PropertyLookUp.aspx?isFoodFacility=Y&TabName=APO',
  'https://www.lchdmo.org/permanent-food-establishments',
  // San Joaquin County CA: a corrected re-inspection links the archive's search page; graded visits link their report
  'https://lfweb.sjgov.org/EHD/CustomSearch.aspx?SearchName=FacilitySearch',
  // Thurston County WA: one page lists every recent inspection
  'https://www.thurstoncountywa.gov/departments/public-health-and-social-services/environmental-health/food-safety/food-safety-look-up',
  // Spokane County WA: the district's page links one report file of every inspection (no page per inspection)
  'https://srhd.org/programs-and-services/foodsafety/food-establishment-inspections',
  // Erie County PA: the county's public table of the last thirty days (no page per inspection)
  'https://eriecountypa.gov/food-facility-inspection-reports',
  // Michigan Agriculture (MiSafe): a corrected follow-up links the search page; graded visits link their report PDF
  'https://www2.mda.state.mi.us/MiSafe/Default',
  // YourFoodSafety (Mahoning, Greene, Sandusky, Mercer, Ashland, Hocking counties OH): one search page per county, no page per inspection
  'https://www.yourfoodsafety.com/mahoning',
  'https://www.yourfoodsafety.com/greene',
  'https://www.yourfoodsafety.com/sandusky',
  'https://www.yourfoodsafety.com/merceroh',
  'https://www.yourfoodsafety.com/ashland',
  'https://www.yourfoodsafety.com/hchd',
  // fallbacks of sources that otherwise link each report
  'https://dataviz.dph.sc.gov/foodgrades',
  'https://www.fairfaxcounty.gov/health-humanservices/food',
  'https://www2.myfloridalicense.com/hotels-restaurants/public-records/inspection-records',
  // Sacramento County CA: a reopening with no report of its own links the county's page
  'https://inspections.myhealthdepartment.com/sacramento',
]);

// Search pages whose query only narrows the search (Kentucky's per-county
// lists) and portals that answer one page for every record.
export const SEARCH_PREFIXES = [
  'https://public.cdpehs.com/KYEnvPBL/VW_PUBLIC_EST_INSP/ShowVW_PUBLIC_EST_INSPTable.aspx',
  'https://swordsolutions.com/inspections',
  // Grand Prairie's letter-grade list: a name search is the place's only page
  'https://grandprairie-tx.healthinspections.us/search.cfm',
  // Farmington Valley Health District CT: one ratings page per town lists every place
  'https://fvhd.org/environmental-health/food/food-ratings/',
  // Stanislaus County CA: the county's page opens on a search for the place and day
  'https://secure.stancounty.com/foodinspections',
  // Pasadena CA: the city's inspection site is a search by the place's name
  'https://healthinspectionreports.cityofpasadena.net',
  // Weatherford TX: the permit site's license search, by the place's street
  'https://permits.weatherfordtx.gov/ActivitySearchTool',
  // Pearland TX: the city's results list, searched for the place's name
  'https://gis.pearlandtx.gov/Web/RestaurantOpenData',
];

function normalize(url) {
  return String(url || '').trim().replace(/\/+$/, '');
}

/** True when the link only opens a search page, dataset or home page. */
export function isSearchPage(url) {
  const u = normalize(url);
  if (!u) return false;
  return SEARCH_PAGES.has(u) || SEARCH_PREFIXES.some((p) => u.startsWith(p));
}

/**
 * The words for an official link: { inline, button }. `inline` sits in a
 * sentence on the card and the restaurant page, `button` is the card's short
 * action button.
 */
export function officialLinkText(url) {
  return isSearchPage(url)
    ? { inline: "Look it up on the health department's site", button: 'Health dept. site' }
    : { inline: 'Open the official record', button: 'Official record' };
}
