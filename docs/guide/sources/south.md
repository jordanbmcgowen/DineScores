# Sources: Alabama, Arkansas, Florida, Mississippi, North and South Carolina, Tennessee

Georgia and Louisiana are in `../vendor-sites.md`; Union County NC in
`../myhealthdepartment.md`. The Arkansas note also covers Rhode Island.

- **Arkansas shows risk-factor items only; Rhode Island's words are in the
  full report.** `fetch_arkansas` (`AR_`, group 'Arkansas', Sundays) reads
  ADH's public search (`foodserviceprod.adh.arkansas.gov`, the ASP.NET page
  Pennsylvania uses, through its own `_ArPage`: the form must post the
  county and state dropdowns' selected values, and PA's `ddlJurisdiction`
  field makes it answer 500) one day at a time, one row per inspection, and
  each routine row's "Observation(s) N" postback, whose lines must number
  N. A citation '20 CAR 19C-SSS' is Food Code subpart (C+1)-SSS, mapped to
  its FDA form item (`AR_SUBPART_ITEMS`; 3-501, 2-103 and 3-304 by title
  words) at the item's usual tier, each item once. The public page lists
  the form's risk factor items only (no pest, floor or plumbing citation
  in 1,300 sampled lines), so an Arkansas F comes from the score alone.
  No type: groceries ship, institutions, mobile units ('... Mobi', the name
  is cut), pantries and caterers go by name. No id: `source_id` hashes
  name, address, date and type. The window never starts later than
  `AR_REREAD_DAYS` (10) ago; a day whose list does not read completely
  raises, an unread observation page drops and holds its day. Sample
  (2026-11-30 to 12-02): 346 routine inspections, A 311, B 28, C 6, F 1.
  `fetch_rhode_island` (`RI_`, group 'Rhode Island', Sundays) is RIDOH's
  Tyler publicportals tenant (`ri.healthinspections.us/ri`) through
  `_tp_fetch` (inclusive one-day bounds, id order). The address is one
  line and the town is read off its end (`RI_PLACES`, longest match, 'N
  PROVIDENCE' read both ways); a line ending in no known town is skipped
  and logged. Only 'Seats' licences ship ('Cash Registers' are markets);
  routine visits only. The history lists the 2017 form items cited, one
  entry per observation: each item once at its usual tier. `_ri_enrich`
  reads each cited inspection's full report (`printablePath` from the
  site root, ~0.5 s) and ships the inspector's words when its item numbers
  are the history's, else the item titles (same score; never a hold). The
  report's continuation pages lay the item cell out differently
  (`RI_OBS_RE` takes both). RIDOH's pest sentence ('The presence of
  rodents is not controlled as evidenced by rodent droppings') reads as a
  negation to the text rule, so it ships as '... not controlled.
  Evidence: rodent droppings' (`RI_NOT_CONTROLLED_RE`). Item 38 ships in
  the registered pest wording, 52 as 'Wastewater properly disposed'.
  Licensed care homes ('AdviniaCare', 'The Bridge at Cherry Hill') hold
  'Seats' licences too; names catch some. `metro` 'Providence'. The list
  shows a facility under its newest visit days or weeks before its history
  holds that visit, and a held day was given up after three runs, so the
  visit was never read: a weekly window lists the last
  `RI_LISTING_MARGIN_DAYS` (35) days (`_tp_fetch` `listing_margin_days`,
  2026-12-28). Sample (2026-11-24 on): 60 routine inspections, A 41, B 13,
  C 4, F 2.

- **Alabama is a snapshot of each establishment's latest score, and its
  site answers HTTP 500 to an empty search.** `fetch_alabama` reads every
  county as type 'All' plus once per type that is not a restaurant
  (`AL_EXCLUDED_TYPES`) and removes those rows; a 500 on an excluded type is
  read as "none of that type" (Barbour County's Catering, Camp and Seasonal
  all 500, measured 2026-11-27). The type filter matches on the FIRST WORD
  ('Limited Retail' answers the 'Limited Food' rows too, the two School
  types the same rows), so Limited stays in. A row of an excluded type missing from the
  All list makes the county unread (dropped, group red; nothing is held: the
  next run reads the whole state again). Tallapoosa County (since 2026-11)
  and St. Clair County (since 2026-12-06, every type and town) 500 on every
  search (`AL_KNOWN_BROKEN`: still asked each run, a note, not a failure); Jefferson and Mobile
  are never asked (each county's own department has its own source here). Names are 'Owner LLC dba Trade Name' in either order:
  `_al_name` keeps the side that does not read as a company. Score only,
  so 99% of Alabama is an A (the site never lists below 60).

- **North Carolina is the state's CDP site; each inspection's cited items
  are one postback away.** `fetch_north_carolina` reads
  `public.cdpehs.com/NCENVPBL` county by county (`ESTTST_CTY` = the county's
  alphabetical number), a date-filter postback then the page as an HTML
  table (`_NcTable`). The official 0-100 score ships floored, so an 89.5
  stays the B the state's card shows. Since 2026-12-07 every row's
  "Violation Details" postback is followed to its report
  (`_nc_violation_page`): each cited 2017 FDA form item, its demerits and
  the inspector's comment, read only when name, date and score are the
  row's and the demerits add up to 100 - score (220 of 220 sampled). Until
  then the score shipped alone and a Charlotte Pizza Hut at 94 with eight
  cited items read "No violations listed" (the owner's example).
  `_nc_comment` keeps what was seen and what was corrected and drops the
  citation, title, tier mark, rule text and contacts; a line with nothing
  else ships the item's title (the pest and sewage items in the registered
  wording). The tier is the county's printed mark, else the Food Code's,
  else the item's usual one, and only labels the line. Types 1 Restaurant, 2
  Food Stand and 30 Meat Market ship; Wake County is skipped (`fetch_wake`).
  An unread report drops and holds its inspection; given up, it ships the
  score alone. Every run re-reads `NC_REREAD_DAYS` (35); an unreadable
  county makes the group 'error'. **Nash County's reports of late 2023 to
  2025 print each cited item's whole weight on the form, not the points it
  took** (an 89 over items worth 18): 1,092 of them were dropped as unread
  in three history chunks (2026-12-25). Such a report is read when every
  row carries its item's weight (`BNC_POINTS`) and the weights cover the
  points lost (`_nc_full_weights`); the score is the state's and the
  demerits are never shipped. The same reports open each comment with the
  status in capitals ('NOT IN COMPLIANCE; CORRECTED DURING INSPECTION',
  '; VERIFICATION REQUIRED': cut, a correction ships as the CDI note,
  `NC_STATUS_RE`), cut a comment at 255 characters mid-word (the unfinished
  last sentence goes, `NC_COMMENT_CUT`) and start sentences in lower case
  (split after a word of five letters or more, `_nc_sentences`). Its 2026
  reports add up. `refresh-data.yml`'s `nc_counties` input (env
  `NC_COUNTIES`) reads only the counties named, for a history chunk that
  re-reads one county. Some counties came to the site late, so nothing
  older is there: on 2026-12-25 Cherokee County had rows only from 2026,
  Greene, McDowell, Rutherford and Edgecombe only from 2025. Tests:
  `tests/test_nc_findings.py`.

- **Florida's and South Carolina's cited lines (2026-12-07).** Florida
  (`_fl_details`): each inspection with a violation has its own page,
  `inspectionDetail.asp?InspVisitID=<visit>&id=<licence>` (both ids are in
  the extract), listing every cited row with the state's tier word and the
  inspector's words; a page is read only when its date and High Priority /
  Intermediate / Basic counts are the extract's and its rows match the
  extract's per-item counts (122 of 122 live pages, about 0.1 s each at
  `FL_DETAIL_WORKERS` 10). The state's standard sentence for the code is
  kept (it says what was wrong), its boilerplate (training vendors, plan
  review links, phone numbers) is not. A row's marks ship as words:
  Corrected On-Site, Repeat Violation, and since 2026-12-09 Warning, Time
  Extended and Admin Complaint (`FL_ROW_MARKS`; the source QA audit found
  them dropped). An unread page drops and holds;
  given up, the counts ship alone. Earlier fiscal years come from DBPR's
  workbooks (`FL_ARCHIVE_URL`, read when a window starts before July 1).
  South Carolina (`_sc_details`): every inspection's PDF report
  (`pubdoc.dhec.sc.gov/inspection/<AuditResultGlobalID>.pdf`, the Department
  of Agriculture's form, read by `_oc_pdf_text_rows`): the state's Points
  are the score now, capped by the posted letter (`SC_GRADE_CAP`: B 89, C
  79), so the old 95/85/75 per letter is gone and an A the state gave at 88
  reads as a B; each section in the "Fail Notes Summary" is a line at the
  tier it prints (chapter 8 / 9 rules print none: core), the inspector's
  words with the state's "(Not) Corrected - Verification Required" and
  "Consecutive Violation ... Enforcement" tags turned into "Corrected
  during inspection." and "Repeat violation."; 8-404.11 (a voluntary
  closure) caps at 65. A report is read only when its date and letter are
  the row's and the form's cited sections are the summary's (84 of 84
  sampled). A follow-up keeps the routine visit's letter; one at 100 ships
  no line (it can reprint a corrected finding). Unread: dropped and held,
  given up the letter alone. Reports filed before about April 2026 have no
  summary page: the form carries each cited section and the inspector's
  bracketed words, read the same way (131 of 131 sampled from 2024-07 to
  2026-04; the first backfill left 13,236 unread for it). Reports from
  before mid-2024 (RizePoint, ABCpdf: text in form XObjects) are not read,
  and permit, pre-opening and change-of-ownership visits (AC_CODE COMPL /
  COO / Permit, or "Results: Permit Issued", no Points) are not
  inspections: both are left out, never held. `FL_DETAILS=0` / `SC_DETAILS=0` skip the
  reads. The report site can be down for hours while the layer reads
  (2026-12-14: 0 of 830 reports in five hours of timeouts and failed TLS
  handshakes, the whole fetch deadline): `SC_OUTAGE_STREAK` (30) reports in
  a row not answered, none read between them, stop the pass, and when the
  re-read pass finds the site down too the unread reports are held NOT
  counted (never given up for an outage) and the group goes red as "the
  report site was not answering". **The report site completes a handshake only with an RSA key exchange
  cipher suite, which Python's own list leaves out, and from 2026-12-14 to
  12-24 the pass read nothing at all** (830, 1,797 and 3,269 reports on
  three runs: three weeks with no new South Carolina inspection while the
  layer read and the group only said "the report site was not answering").
  Every request failed at once with "EOF occurred in violation of
  protocol" (an `SSLError`, which the log named only inside a count). The
  site (pubdoc.dhec.sc.gov) negotiates TLS 1.2 AES256-GCM-SHA384 and has no
  ECDHE suite at all; curl and a distribution's Python, which use OpenSSL's
  cipher list, are served, and setup-python's build, which uses Python's
  own list (ECDHE and DHE only), is dropped. Measured 2026-12-24 with
  `probe-sources.yml`'s `urls_tls` input (a dozen TLS client settings, the
  tool cache's Python first, then the runner's own, then curl): under the
  refresh job's Python only a context that offers the RSA suites got an
  answer. `_ScTLSAdapter` adds the two RSA AES-GCM suites to Python's list
  for that one host (`_sc_session`; the security level, the certificate and
  the host name checks are unchanged), as `_MercTLSAdapter` does for Merced
  County. Two wrong explanations came first and cost a day: "the site does
  not answer on Sundays" (PR 376: the source moved to Thursdays for a few
  hours) and "the site drops a client that asks too fast" (PR 378: read off
  a probe in which the runner's own Python answered 26 times and the tool
  cache's Python then failed; the pass was slowed to one report at a time,
  `SC_DETAIL_WORKERS` 1 and `SC_DETAIL_DELAY` 0.5 s under an honest user
  agent. That did not fix it, and it stays: the TLS probe, which opens
  two new connections every three seconds, saw handshakes that had just
  worked time out after about thirty connections, so one kept-open
  connection is the right shape for this host). A report not
  answered is asked again `SC_RETRY_PAUSE` (30 s) later, the site is called
  down after `SC_OUTAGE_STREAK` (10) in a row and the one second pass waits
  `SC_REREAD_PAUSE` (300 s). **When a source reads nothing for a second
  week, get the exception's own words before explaining it, and ask the
  host with the refresh job's own Python (`urls_tls`): curl and the
  runner's Python are different TLS clients.** Tests: `tests/test_florida_findings.py`, `tests/test_sc_findings.py`.

- **South Carolina's layer leaves the town blank on about four permits in
  ten; such a place takes its ZIP's town, and the table that says so must
  be there** (2026-12-12). Until then `fetch_sc` filed every place with no
  CITY under the city 'South Carolina': 9,250 stored places on one city
  page and in no town's search. `_sc_town` now takes the layer's CITY, else
  the ZIP's town from `data/sc_zip_towns.json` (`_sc_zip_towns`; 534 ZIPs:
  the town most of the department's own named facilities in the ZIP carry,
  when 3 or more of them and at least half do, 5 or more when GeoNames
  names another town the layer knows; else the US postal code place name
  from GeoNames, CC BY 4.0, credited in the file, the README and
  `/about/`), else `SC_NO_TOWN` ('South Carolina': 44 places
  whose ZIP is typed wrong). The id hashes the city, so a run without the
  table would file every such place under a new id: a missing file, or one
  under `SC_ZIP_TOWNS_MIN` (400) ZIPs, stops the fetch. The stored rows
  were moved by `scripts/sc_town_rekey.py` (`table` builds the file from
  the facility layer and GeoNames' US.txt; `read` takes the site's 'South
  Carolina' list, the towns' lists and both histories of every pair that is
  one place; `apply` writes the seed and the same move in data.js,
  `data/storefront_pins.json` and `data/city_sizes.json`):
  `data/d1_seed_2026-12-12_sc_towns.sql.gz` re-keyed 9,206 places, each old
  id answering 301 through `restaurant_redirects`. 319 of them were stored
  under their town already (a place with two permits, a restaurant and its
  bar, one filed with the town and one without) and were joined: the row
  with the newer inspection stays, the other's inspections join it, the
  weighted score is recomputed under `nyc_dedupe.py`'s rule (no letter
  moved), and a second report of one day keeps a row of its own under the
  id `write_d1_sql` gives it (20; the permit read from the state's layer by
  report id). Every statement is guarded, so the seed loads twice safely.
  Run `read` and `apply` again if 'South Carolina' ever fills up again (a
  refresh that started on the old fetcher). Tests: `tests/test_sc_towns.py`.

- **Mississippi's letter is the state's verdict and caps the score.**
  `fetch_mississippi` reads `apps.msdh.ms.gov/food`: the listing by
  inspection date (`FacilityListingDates.aspx`, 31-day chunks, one page of
  up to 10,000 rows), then each listed facility's record (name, address,
  ZIP and the inspection history) and each inspection's page, a 36-item
  checklist with the status and the COS / R boxes (`MS_ITEMS`, keyed on the
  checkbox ids). MSDH's letters: A = nothing cited, B = violations corrected
  during the inspection, C = critical violations not corrected. An item is
  cited when it is not in compliance, or corrected on site, or a repeat;
  each scores at its usual FDA form tier and the letter caps the result
  (`MS_GRADE_CAP`: B 89, C 79, like Flathead's letters), so an inspection
  never scores above the state's letter (owner to confirm). The site's grade
  still blends the last three inspections like every source: a state C after
  two clean visits shows a B (9,925 places on 2026-11-30: A 8,931, B 968,
  C 26, no F). The facility header prints the state as 'MS', 'Ms', '/M' or
  '1': the first backfill wanted two capitals and left 749 inspections
  unread. An A page
  with a cited item, or a B / C page with none, is unread (dropped and
  held), as is a page that is another inspection's. Listing results that are
  blank or 'X' (not graded; they never appear in a facility's history) are
  skipped. Only `MS_SHIP_TYPES` ship (restaurants, fast food, bakeries,
  bars, snowball stands, seafood markets): schools, hospitals, groceries,
  processors and warehouses are other programs' places. The sewage item
  ships as "Wastewater properly disposed" and the pest item's title is on
  the negated-title list the text rule already removes. The window never
  starts later than `MS_REREAD_DAYS` (14) ago; a missing listing table or a
  window with under 10 rows a day raises.

- **Florida FDACS answers only the site's relay, and its search pages
  need a session the relay cannot carry: read county by county, day by
  day.** `fetch_fdacs` (`FDACS_`, group 'Florida FDACS', slugs `fdacs` /
  `floridaag` / `floridagrocery`, Sundays, 2026-12-22) reads the Department
  of Agriculture and Consumer Services' Food Permit Center
  (foodpermit.fdacs.gov, no robots.txt), which inspects what DBPR does not:
  supermarkets (their delis, bakeries and seafood counters), grocery and
  convenience stores with food service, retail bakeries, meat markets and
  coffee and tea shops. It resets the TLS handshake from a cloud container
  and shows GitHub's runners a sign-in page (never worked around), and
  answers a fetch from Cloudflare's network, so every request goes through
  the relay (`_PortalSession`; `foodpermit.fdacs.gov` on the relay's
  allowlist, Jordan's ask of 2026-12-22 to try the relay on the remaining
  dead ends). The relay drops cookies, so nothing may need a session:
  `Reports/SearchFoodEntity.aspx` is posted with one GET's form, by county
  and a one-day range on each establishment's LAST visit (the end date is
  exclusive: one day is [day, day + 1); from = to finds nothing), 20 rows a
  page with a pager that needs a session, so a day that fills the page is
  searched again ZIP by ZIP of the rows it shows (an inspector's sweep of
  water machines), and one still full holds the day. Each establishment's
  `Visit/VisitList.aspx?id=` gives its name, address, FE type and every
  visit (number, date, inspection summary); `Visit/Default.aspx?id=<visit>`
  is the report PDF, the official record. Read with `_oc_pdf_text_rows(
  y_tolerance=1.5)`: the reader hands pages over out of order and the
  supplemental stop-sale notices follow, so the main report's pages are put
  in order by their 'Page N of M' footers (`_fdacs_pages`), text has the
  software's backslash-return wraps (`_floyd_text`), a scan is skipped. Each
  cited item: its number in the margin (x < 60), P or Pf printed below it
  (else core), Citation Description, Observation (the inspector's words,
  which ship), Repeat 'Y' and COS 'x' (else 'o'). No score is published:
  items of the RISK BASED and GRP sections count once at their most severe
  tier, 100 - 5P - 2PF - C (`SOURCE_TIER_SCORE_SOURCES`); item 99 (the
  permit not posted or missing) and the HEMP RETAIL, KRATOM PRODUCTS and
  CONTROLLED SUBSTANCE sections (product compliance) ship as notes that
  never count. Graded: visits summarised Met (Sanitation) Inspection
  Requirements (with or without a check-back), Re-Inspection Required (caps
  nothing, as on the Colorado portals) and Did not Meet Inspection
  Requirements, with or without an 'Operating Without a Valid Food Permit' /
  'Failure to Renew Food Permit' prefix; Focused Inspections (one product
  or aspect, most visits), Product Re-inspection Required, preoperational
  visits, FDA contract inspections and permit application visits ('Minimum
  Construction Standards' in the comments) ship nothing. FE types are a
  whitelist (`FDACS_SHIP_TYPE_RE`, `FDACS_SKIP_TYPE_RE`): vended water (four
  in ten listed establishments; 'VW ...' names are dropped before their
  list is read), packaged ice, hemp shops, processors, warehouses, dairies,
  mobile vendors and minor outlets with packaged food only ship nothing.
  The comments ship as notes without the department's standard sentences
  (`FDACS_NOTE_DROP_RE`) and through `_wda_clean`; the inspector, owner and
  person in charge on the report are never read. Every run re-reads
  `FDACS_REREAD_DAYS` (10); history from `FDACS_HISTORY_START`
  (2026-10-01). Statewide trial through a branch preview's relay (two days,
  2026-12-09 and 10): 134 county-days in 49 seconds, 181 establishments,
  26 graded inspections, none unread; eight counties over five days: 28
  inspections, A 14, B 8, C 2, F 4 (supermarkets cite a dozen items or
  more). Tests: `tests/test_fdacs.py` (rows in the PDF reader's shape).

- **The rest of Tennessee is searched by ZIP prefix.** The statewide
  'tennessee' slug caps a plain date search (a 'TN' search hit 225 rows on
  2026-11-24), so the four metros read it by city name (bucket mode).
  `tennessee:rest` (`_mhd_tn_rest_bucket`, CLI `tennesseerest`, Thursdays,
  display name 'Tennessee DOH (statewide)') searches the three-digit ZIP
  prefixes 370-385 instead: a searchStr also matches the ZIP, the largest
  prefix answered 45 rows a day, and the prefixes together answered every
  row the 'TN' search did (`probe-sources.yml` with `mhd_terms`, which
  `scripts/mhd_probe.py --terms` measures). Rows from a city a metro bucket
  reads are dropped (`city_deny`, the reverse of `city_allow`, built from
  `TN_METRO_CITIES`) and rows with no city too. About 1,200 detail pages a
  week. `metro` is ''. Every Tennessee bucket is `'tiers': 'wv-form'`
  (2026-12-09), labels only: a line takes its 2017 FDA form item's usual
  tier (keywords had called a core item Serious); the state's score stands.

- **Jefferson County AL (Birmingham) ships the county's own score; its
  list is every scored inspection of the last year.** `fetch_jefferson_al`
  (`JCDH_`, group 'Jefferson County AL', slug `birmingham`, Sundays,
  2026-12-06) reads www.jcdh.org: `FoodServScores.aspx` (an ASP.NET grid,
  50 a page, sorted newest first by `Sort$BeginDateTime` postbacks until
  page 1 reads newest first (`_jcdh_newest_first`: the page's own starting
  order flipped on 2026-12-06 and two fixed sorts read it oldest first) and
  paged with `Page$N` until the window) and `FoodServScoreDetails.aspx?
  PermitNbr=`, one tab per scored inspection of the permit's year whatever
  InspNbr says. Each tab has the 0-100 score, the type ('Regular') and the
  deducted lines with points, a critical mark (a 'Critical' column, or the
  row in red on the older layout) and the remark: citations 'code standard
  text.// the inspector's words[//COS]', a line with no code continuing the
  one before. The score ships as the county's (100 minus the points on 560
  of 569 sampled; the county's number stands); critical is priority, the
  rest core, labels only. A line ships as '<code> <words>'; the standard
  text never ships beside them ("Control pests" sits on every 6-501.111),
  and a citation with no words ships its standard text unless it names a
  pest or sewage ('Food Code <code>'). A score under 100 with no line, or a
  listed inspection missing from its page, is unread (held per permit).
  Alternative (non-scored) visits are not published. No type field:
  schools, child care, care homes, senior centres, caterers, trucks,
  stadiums and concessions go by name (`JCDH_EXCLUDED_NAME_RE` on top of
  Lake County's rules). The town is the address's end (`JCDH_TOWNS` for
  the two-word ones). Window never later than `JCDH_REREAD_DAYS` (21) ago.
  Sample (2026-11-01 on): 505 inspections, A 432, B 67, C 3, F 3 (roaches
  and droppings). ADPH's statewide source still skips the county.
  Tests: `tests/test_jefferson_al.py`.

- **Mobile County AL is a layer of permits, not places: rows are folded
  into places and the fold keeps the oldest live row's name, so ids do not
  move.** `fetch_mobile_al` (`MOB_`, group 'Mobile County AL', slugs
  `mobileal` / `mobilecounty`, Sundays, 2026-12-12) reads the one public
  layer behind the Health Department's "Food Inspection Scores" map
  (`MOB_LAYER`, ArcGIS Online; reloaded about once a month; mchd.org's
  robots.txt allows everything). ADPH's statewide site never carried the
  county. The layer is a geocoded spreadsheet (4,285 rows), one row per
  PERMIT back to 2000: name, street, ZIP and four cells `USER_F1`..`F4`,
  the permit's last four inspections newest first, each 'M/D/YYYY: Score
  NN' (the department's 0-100 score: 85+ passes, 70-84 re-inspected within
  30 days, 60-69 within 48 hours, under 60 closed on the spot). No finding,
  visit type or permit number. The layer's `Score` column is the
  geocoder's MATCH score, never the inspection's, and its ObjectIDs are a
  reload's row numbers, never an id. The score ships as the department's,
  with no verdict cap (under 70 is an F here already); the card links the
  department's contact page for a records request (`src/detailsRequest.js`).
  Only rows with a visit since `MOB_HISTORY_START` (2025-01-01) take part:
  a row last inspected before it is a closed permit, or one nobody can tell
  from one (3,137 rows). A business that renews under a new permit, changes
  hands or is typed again sits on two or three rows, so rows of one town,
  house number and street word (`_mob_place_key`) whose names are alike
  (`_mob_same_place`: equal once digits, punctuation and 'the' are dropped,
  one the start of the other, or 90% alike) are one place (`_mob_fold`).
  The place keeps the name and address of its row FIRST inspected since
  the floor: the id hashes both, and taking the newest spelling would file
  a new record each time a permit is re-typed. (The head can still change
  years from now, when the oldest row's four cells have all rolled past
  2025 visits; re-check the fold then.) Different names at one address stay
  apart (a food court's counters; 'AFC Sushi @ Publix' and Publix). A
  store's, hotel's or campus's department is cut from the name into the
  visit type ('Costco Wholesale (Deli Dish) #1192', 'Publix #1604 - Deli',
  'University of Mobile-Coffee Shop' ship as the place with 'Inspection
  (Deli Dish)' ...), so the counters' visits of one day are separate
  reports and the worst grades the day. There is no visit id: `source_id`
  is place and day, which D1 tells apart by that type
  (`_d1_report_identity`); two scores of one place, day and department
  cannot be told apart and the lower one ships. The town is the ZIP's
  (`MOB_ZIP_TOWNS`; the geocoder's City disagrees with itself inside one
  ZIP), from the row's own ZIP, else the geocoder's when it matched; a row
  with neither ships nothing (4 rows, one typed with a head office's ZIP).
  The pin is the layer's when the geocoder matched (Status M or T) inside
  the county's box, else geocoded. Left out by name: stadium, field,
  speedway and concession stands, every permit at Hancock Whitney
  Stadium's address (`MOB_VENUE_ADDRESS_RE`), the convention centre,
  hotels' breakfast rooms and kitchens (a hotel's named restaurant ships),
  veterans' posts, lodges and ministries, catering-only kitchens, a food
  trailer, camps, liquor stores and a high school's culinary classroom;
  hospital, child care and care home kitchens ship tagged. Never use the
  Texas name rules whose patterns hold the word 'mobile'
  (`SJT_EXCLUDED_NAME_RE`, `_citytbl_name_ships`): here it is the city's
  name, on 32 restaurants. The whole layer is read every run (three
  requests) and the visits in the window ship, never later than
  `MOB_REREAD_DAYS` (75) ago nor before the floor. Nothing is held: a short
  read, a layer under `MOB_MIN_ROWS` (2,500), a missing field or more than
  `MOB_UNREAD_MAX` (25) cells that do not read raises. Most permits carry
  one visit since 2025, so history builds from the runs. `metro` is ''.
  First read (2026-12-12): 1,093 inspections at 1,046 places (41 rows
  folded), A 976, B 111, C 5, F 1; 7 places with no pin. Tests:
  `tests/test_mobile_al.py`.

- **Buncombe County NC (Asheville) files the state's report form as a PDF
  per inspection on its Accela site; a report is read only when the
  deductions ticked add up to its total and its score.** `fetch_buncombe`
  (`BNC_`, group 'Buncombe County NC', slugs `buncombe` / `asheville` /
  `buncombecounty`, Thursdays, 2026-12-24) reads
  aca-prod.accela.com/BUNCOMBECONC (module EnvHealth, no robots.txt) with
  Allegheny County's session class (`_AchdSession`, given this agency's
  addresses): every session opens the search page first, and a challenge or
  401 / 403 stops the run as 'blocked', never retried around. One record per
  permit, listed by the search grid's own CSV export, one export per record
  type (`BNC_TYPES`: Restaurant, Food Stand, Meat Market, school lunchrooms
  tagged school, educational food service, elderly nutrition sites tagged
  senior, institutional food service tagged care; Limited Food Service,
  mobile units and pushcarts are not read: 1,279 permits on 2026-12-24,
  under `BNC_MIN_RECORDS` raises; a type with one permit answers that
  permit's page instead of a list and is logged). No date filter: every run
  opens every permit (about forty minutes at `BNC_WORKERS` 4) and downloads
  the attachments UPLOADED in the window: staff name the files by hand
  ('10/6/26', '012603INSPECT', '02_25_26'), so a file is chosen by its
  upload day, never its name (letters and image or Office files are skipped
  by name, `BNC_SKIP_FILE_RE`). The report is North Carolina's "Food
  Establishment Inspection Report" drawn by the state's software, read by
  position (`_bnc_report`): Score, the establishment id (it must be the
  permit's own number: "another permit's report" otherwise), the date, the
  visit kind's check box, the form's 56 items, each with one of IN / OUT /
  N/A / N/O, a deduction box (all, half or none of the item's points,
  `BNC_POINTS`: the state form's own weights, 100 in all) and CDI / R / VR
  marks, and TOTAL DEDUCTIONS. Then the "Comment Addendum": a temperature
  table and "Observations and Corrective Actions", the inspector's words by
  item number, the number centred on its block (Iowa SAFHER's `_sfh_rows`).
  Three layout traps, each found on real files: the 2025 layout draws a
  cell's third line over its second (same y, same x: a piece that starts
  back at the line's left edge is the next line, `BNC_LINE_PITCH`); the
  older layout runs the grid's last row onto page 2; and the "Additional
  Notes" row sits in the item column (read as item 99, the inspector's
  remarks). The signature block starts at 'Person in Charge (Print' at the
  left margin (a sentence that starts "Person in charge stated ..." is the
  inspector's words, not the block): the names, phone and REHS id after it,
  the permittee and the telephone on page 1 are never read. A report is
  read only when the grid has its 56 items, at least `BNC_MIN_MARKS` (50)
  carry one status, the deductions ticked add up to TOTAL DEDUCTIONS and
  the score is 100 less that total (119 of 119 sampled text reports); else
  it is logged by its reason, never held (it reads the same next week;
  `BNC_UNREAD_ERROR_MIN` unread that are most of a run raise). About one
  file in four is a picture of a paper report, a letter or another
  document, and every report filed before about March 2025 is a scan:
  those have no text and ship nothing, so such a visit is missing here. A
  file that does not download holds its day, a permit that does not open
  the window start; `BNC_OUTAGE_MIN` permits in a row stop the run, not
  counted. A report whose Date box is empty takes the date typed as its
  file's name when that is on or within `BNC_DATE_SLACK_DAYS` (45) before
  the upload day, else the upload day when its visit times are filled in
  (`_bnc_undated`). The score is the state's, shipped floored like every
  North Carolina county's (an 89.5 stays the B the card shows),
  `original_score` the state's number, `results` 'Grade A / B / C'
  (`SOURCE_TIER_SOURCES`, never re-scored). A line is 'NN: <what the
  inspector saw>' through the statewide reader's `_nc_line` (citation,
  rule text and tier mark cut; the tier is the printed mark, else the Food
  Code's, else the item's usual one, a label only), plus "Repeat
  violation." from the R box; an item marked OUT with no words ships its
  title (pest and sewage items in the registered wording); words under an
  item the grid does not mark OUT, and the remarks, ship as inspector's
  notes (never the sentences that say who led or watched the inspection,
  nor the grade card rule: `BNC_REMARK_DROP_RE`, then Wyoming's name
  filter); the temperatures ship as one note that is never counted. People
  an inspector names become 'staff' (`_mdn_unname`; Allegheny's word-list
  cleaner mangled food words here and is not used). Inspections and
  Re-Inspections ship graded (a re-inspection is a full, scored inspection
  in North Carolina; `source_id` 'bnc_<permit>_<YYYYMMDD>', '_re' for a
  re-inspection); a Visit, Verification, Name or Status Change, Pre-Opening
  or Education Visit ships nothing. The place is the permit list's name and
  address ('street, unit, TOWN NC zip'; ', THE' moves to the front), the
  town one of the county's (`BNC_TOWNS`; 'BUNCOMBE' or a slip takes the
  ZIP's town, `BNC_ZIP_TOWNS`). The record links the permit's page, which
  lists the files (it opens in a browser; a script's cold request is
  refused, as on Allegheny's and Denver's sites). Every run re-reads
  `BNC_REREAD_DAYS` (30) of upload days; history from `BNC_HISTORY_START`
  (2025-03-01). No point (geocoded), `metro` 'Asheville'. **An Accela
  attachment over about 240 KB arrives with a `<script>` tag in front of
  the file** (it hides the page's "downloading" overlay), so its bytes do
  not start with '%PDF-': until 2026-12-24 the reader took such an answer
  for "not downloaded". Buncombe's first load lost the same 102 of 3,700
  reports on two runs, each 244 to 500 KB. `_accela_pdf` cuts the tag, in
  this reader and in the other Accela readers that download attachments the
  same way (Washoe, Denver, Davis, Allegheny, the Ohio districts: their
  weekly runs of December reported no report not downloaded, their reports
  being smaller, but the same check sat in each;
  `tests/test_accela_download.py`). **aca-prod.accela.com is one host for
  every agency**: on 2026-12-23/24 the Wednesday run (Denver, Allegheny and
  the Ohio districts side by side in the pool) and other lanes' history
  chunks left 9 to 11% of each list unopened (725 Allegheny permits, 526
  Denver records, 2,267 Ohio licences), each a counted hold. Those three
  readers now ask every record that did not open once more at the end, after
  `ACCELA_REREAD_PAUSE` (120 s) with `ACCELA_REREAD_WORKERS` (2), and the
  group's detail names the reasons ('TimeoutError 12, ConnectionError 3';
  `_accela_read_again`, `_accela_whys`). Avoid running several Accela history
  chunks in different lanes at the same time.
  Sample (154 files):
  119 text reports, all read, A 118, B 1; 587 cited lines.
  Tests: `tests/test_buncombe.py` (rows in the PDF reader's shape, made-up
  places and people).
