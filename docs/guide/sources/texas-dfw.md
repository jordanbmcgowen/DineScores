# Sources: Dallas-Fort Worth

Dallas, Fort Worth, Frisco and the other MyHealthDepartment cities are in
`../myhealthdepartment.md` and `../grading.md`; Mesquite is Hedgerow
(`../vendor-sites.md`); Weatherford is in `texas-central-west.md`; Greenville
in `texas-gulf-east.md` (one note with Rosenberg). Nacogdoches is here, in
Rowlett's note.

- **McKinney's `total_score` is demerit points, and the item columns must add
  up.** The city's ArcGIS layer carries 47 TX-form item columns that are
  each 0 or the item's weight (3 / 2 / 1 → priority / priority foundation /
  core; verified on every live row) and a demerit total; the fetcher ships
  `risk_score = 100 − demerits` (the TX form score Dallas, Plano and
  Richardson ship) and drops and holds any inspection whose points do not
  reproduce the total, raising when more than 5% of a window disagree, so an
  emptied column can never read as a clean 100. Permit layers 0-3 are part
  of the complete-or-raise read: without them schools, mobile units and
  splash pads would ship as restaurants for good. The city label stays
  `Mckinney` (plain `.title()`, the label the Plano portal's rows already
  carry); `McKinney` would split the town. The map server answers from two
  instances, and on 2026-12-13 one of them answered about half the requests
  to every layer with HTTP 200 and `{"error": {"code": 404, "message":
  "Layer not found"}}`: `_arcgis_query_all` (`ARCGIS_PAGE_TRIES`, 6) and
  `_dfw_hole_get` retry that answer and "Unable to complete operation."
  (`_arcgis_transient_error`) for every ArcGIS source; any other error
  payload still raises at once.

- **Little Elm, Sachse, Pilot Point, Justin and Fannin County TX post each
  place's LATEST report on their inspection vendor's site; the score is the
  town's and must be 100 less the points of the items marked OUT.**
  `fetch_instant_inspector` (`INSI_`, group 'InstantInspector TX', slugs
  `instantinspector` / `littleelm` / `sachse` / `pilotpoint` / `justintx` /
  `fannincounty` / `bonham`, Sundays, 2026-12-24) reads
  www.instantinspector.com/app/pir.php (robots.txt: the pattern above).
  `?a=list&c=<client>` is one table of every location of a client (name,
  street, the score of its latest report, a link); five client ids are
  public (`INSI_CLIENTS`: 6 Little Elm, 8 Pilot Point, 25 Sachse, 28
  Justin, 33 Fannin County; the other ids redirect to the client's own
  site, and a directory made private answers a redirect: that client ships
  nothing and the group goes red). `?a=1&b=<location>&detail=1` is that
  location's latest report and no other, so history builds from the runs:
  name, score, street, 'Town, TX zip', 'Date of Inspection', 'Inspection
  Type', then the Texas form's 47 items under 'Priority Items 3 points
  each', 'Priority Foundation Items 2 points each' and 'Core Items 1 point
  each', each IN, OUT, NA or NO (NA and NO carry no colour class) with the
  inspector's words under it. A report is read only when its 47 items read
  and the score is 100 less the OUT items' points (493 of 493 on the first
  live read); else it is logged, never held (it reads the same next week).
  The score ships as the town's (`SOURCE_TIER_SOURCES`), the heading is the
  line's tier. A line is 'NN: <the inspector's words>' (`_acr_line`: with
  no words the item's title, the pest item 34 and the sewage item 20 in
  the registered wording). Words under an item not marked OUT ship as an
  inspector's note unless they only say what was used or restate the
  status ('Sani wipes', 'Digital. QAC', 'Not observed': `_insi_note`). The
  site hides e-mail addresses behind Cloudflare's '[email protected]' link:
  a sentence holding one never ships, and contacts and people's names are
  taken out (`_insi_words`, `_mdl_clean`). An inspector who closes the
  place caps it at 65 (`BUR_CLOSURE_RE`), unless it is a fire or building
  closure. Routine visits ship; another type ships nothing and is counted
  by its name in the log (only Routine was seen). A store's departments
  ('Walmart (Bakery)', 'Homeland Meat Department') are the store with the
  department in the visit type; a brand's counter keeps its name ('Snow
  Fruits (Kroger)'). Dollar stores, pharmacies, trucks, trailers and stands
  go by name; schools, child care, care homes and senior centres ship
  tagged. The town is the report's (an Aubrey or Frisco address on Little
  Elm's list stays Aubrey or Frisco; 'Little' or no town is the client's
  own), title-cased. No point (geocoded); `metro` 'DFW' for the four towns,
  '' for Fannin County. Every run reads every location (493 pages, one a
  second, about eleven minutes) and ships the reports dated in the window,
  never later than `INSI_REREAD_DAYS` (45) ago; nothing is held; a refusal
  stops the run as 'blocked'; `INSI_OUTAGE_MIN` pages in a row not answered
  stop it as an error. First live read (2026-12-24): 470 inspections at 466
  places, by score A 349, B 102, C 18, F 1; 34 school and 16 child care
  kitchens; newest 2026-12-16, oldest 2025-12-13. Tests:
  `tests/test_instant_inspector.py` (pages built in the site's markup,
  made-up places).

- **Arlington TX's layer is its whole year; its closures are F's and its
  reopenings count.** The ArcGIS layer (not a snapshot, ~3,900 rows) lists
  every visit; follow-ups carry no score. A scored row whose result is
  'Closed by COA' or 'Fail' is capped at `VERDICT_FAIL_RISK_CAP` (65,
  `ARLINGTON_VERDICT_F_RE`; `original_score` keeps the city's number):
  until 2026-12-10, 43 closures scored 76 to 95 read as A's and B's. A
  'Closed by COA' row with NO score (or 0: only closures carry a 0 there,
  the lowest real score is 49) is the closure itself, often on a follow-up
  visit, and ships as an F at 65 with `original_score` None
  (`ARLINGTON_CLOSED_RE`, `ARLINGTON_UNSCORED_CLOSURE`): skipped, it left
  the reopening after it following the B before (six places went to an A
  on 2026-12-10, a Pizza Hut among them; 14 closures at 13 places were
  stored by `scripts/arlington_closures_migration.py`,
  `data/d1_seed_2026-12-10_arlington_unscored_closures.sql.gz`).
  `fetch_arlington` ships a blank-score 'Reopened by COA' row as a
  `cleared_to_reopen` follow-up, which the output graded as a reopening
  (next invariant); 'Non Scored Followup' rows still ship nothing. Such
  rows have no page of their own: the follow-up links to the dataset
  (`FOLLOWUP_DATASET_URLS`, mirrored in `functions/_lib/followups.js`) and
  is keyed by restaurant and date. The layer never says WHY a place was
  closed; the city's spokesperson tells the Star-Telegram's weekly Arlington
  roundups, which named a reason for 11 of the 35 places closed in the year to
  2026-12-10: ten hazards found that day (roaches at four, backed-up drains,
  dead coolers, no water at the handwash sinks, food out of temperature) and
  one that was not (Cafe Bali, 2026-08-24: nobody on site for a scheduled
  follow-up). Such a closure goes in `ARLINGTON_NOT_HEALTH_CLOSURES` and
  changes no grade (owner's rule: only a closure for a hazard is an F;
  `scripts/arlington_not_health_closures.py`,
  `data/d1_seed_2026-12-10_z_arlington_not_health_closures.sql.gz`, named to
  load after the day's closure and reopening seeds). Arlington is in `LATE_POSTING_GROUPS`
  (a 2026-11-18 pass was posted after the window moved on; ~140 of a
  year's 3,400 scored visits were missing until
  `data/d1_seed_2026-12-03_arlington_reread.sql.gz`).

- **Plano files temporary-event booths as inspections; every DFW portal
  tenant leaves them out** (2026-12-25, `DFW_EVENT_EXCLUDE` on each
  `DFW_JURISDICTIONS` entry, which until then carried no row filter at
  all). A booth is permitType 'Temporary Event' (or '... - Additional
  Booth'), purpose 'Temporary Event', a name ending '(Temp)' and the
  VENDOR's home address, so they shipped as restaurants in Houston, Austin,
  Fort Worth, Little Elm, Ohio and Ireland (55 of Plano's 453 rows in 30
  days; 463 stored places, 696 visits, 99 embedded). Any one of the three
  marks is enough: a permanent restaurant's own booth carries its usual
  permit type and the purpose. Dallas, Fort Worth, Frisco and Tarrant had
  no such rows (probe runs 51745090036, 51745104391). The stored booths are
  removed by `scripts/dfw_event_booths.py` from a history export of 'Plano
  Health Dept' (`--seed`, guarded on source and name; `--data-js`), run
  on the owner's go of 2026-12-25 (card "Delete them"):
  `data/d1_seed_2026-12-25_plano_event_booths.sql.gz` deleted the 463
  places and their 696 visits, and the 99 embedded records left data.js;
  their pages are plain 404s. Run it again only if booths are found stored
  again (a run dispatched on older code). Tests:
  `tests/test_dfw_event_vendors.py`.

- **Garland is a snapshot: the layer keeps each permit's latest inspection
  only.** Every run re-reads 90 days and never holds; a missed week loses
  the earlier visit of any permit inspected twice. An inspection ships only
  when its item points add up to 100 − the city's score (item weights are
  Garland's own: items 1-20 are 3 points, 21-33 are 2, 34-47 are 1).

- **University Park TX is Dallas County's report, filed by the town as a
  PDF, in batches months late.** `fetch_university_park` (`UP_`, slug
  `universitypark`, Sundays, 2026-12-10) reads the town's Laserfiche
  WebLink archive (weblink.uptexas.org, folder 565, a subfolder a year;
  `FolderListingService.aspx/GetFolderListing2`, then `ElectronicFile.aspx`
  per document). Its anonymous sessions are a small licensed pool:
  cookie-less requests used them all up for ten minutes, so a run opens ONE
  session (`_up_session`) and asks one request a second. Reports before
  2026 are scans with no text (skipped, never held); 2026's are the
  county's electronic Texas form over a scanned page, ~3.7 MB each, read
  with `_oc_pdf_text_rows(carry_font=True)`: Acrobat set the font outside
  the text blocks that use it, and without carrying it over every label
  came out garbled (the default is unchanged for the other PDF sources).
  Page 1: values just under their labels (`_up_page1`; the demerit total
  under the lowercase 'scor'; ZIP from the street's row, kept only when it
  is one of the town's, `UP_ZIPS`). Later pages: 'NN - <item title>',
  'Code Reference:', 'Observation:', 'Violation Type:' (COS / Repeat,
  shipped as words) by row spacing (`_up_body`; ~103 points down are the
  general comments, shipped as notes without the sink temperature log).
  Each item counts once at its TFER weight (1-20 three, 21-33 two, 34-47
  one); they add up to the printed total on all 120 of 2026's reports, and
  a report where they do not is unread (dropped, held per document). The
  county's total is the score, never re-scored (`SOURCE_TIER_SOURCES`),
  and `original_score` is 100 - the total too: the card prints it as the
  "Official score" (the first backfill stored the demerits, a 90 read as 10;
  `data/d1_seed_2026-12-11_university_park_official_score.sql.gz`).
  A line is 'NN: <section> <the inspector's words>' with e-mail addresses
  removed (inspectors type theirs, `UP_EMAIL_RE`); with no words, the code
  text or title unless it names pests or sewage (then the registered pest
  title or 'Wastewater properly disposed'). The purpose box is an image, so
  pre-opening visits go by their words (`UP_PREOPENING_RE`: "final
  inspection", "ok to permit", "finish out"); SMU's fraternity and sorority
  kitchens, concession stands, the stadium and commissaries go by name,
  schools ship tagged. Document names carry typos ("GOFFS HAMBURGERS
  2006.01.16" filed in March 2026): a name date more than a year before the
  filing date is ignored, and the report's own name and date ship. A report
  uploaded twice ships once. Window: documents whose name (else filing)
  dates the visit on or after the window start, plus everything filed in
  the last `UP_REREAD_DAYS` (21), so a week downloads only the new batch.
  2026 was filed on 3/12, 6/10, 7/22 and 8/21 (visits through 7/16): the
  source-lag note between batches is normal. First read (2026-12-10): 120
  reports, 89 inspections, 8 pre-opening and 21 by name left out; A 80,
  B 9 by score. Highland Park (also Dallas County's) publishes nothing:
  its scores page lists no establishment, its WebLink archive holds
  minutes, ordinances and resolutions only, and its OpenGov "Health Permit"
  records are not public. Tests: `tests/test_university_park.py`.

- **Rowlett and Nacogdoches TX keep their scores in a Google Sheet**
  (2026-12-11, Sundays), read whole every run with nothing held. Each
  sheet's id is read from the city's page every run (a new upload changes
  it; the id in the code is used only when the page cannot be reached, and
  a page with no sheet link raises). `source_url` is the city's page, listed
  in `SEARCH_PAGES`. **Rowlett** (`fetch_rowlett`, `RWL_`, slug `rowlett`,
  metro 'DFW'): the workbook export (`export?format=xlsx`, read by
  `_xlsx_rows(sheet=)` over `_xlsx_sheet_paths`) has a tab per year, a row
  per place and up to four Date / Score pairs (2023: one 'Inspection Date' /
  'Score'); dates are sheet serials (`_sheet_cell_dates`, epoch 1899-12-30),
  a few typed as text, once two visits in one cell. The score is the city's
  0-100, shipped as it is. Rows with no name are the staff's totals. A tab
  named a year with another header raises; a date outside its tab's year is
  skipped. Every run re-ships `RWL_REREAD_DAYS` (180): staff type visits in
  late. 'Company DBA Trade Name' ships the trade name (`_sheet_trade_name`),
  and visits of one name at one house number and street take the newest
  visit's spelling (`_rwl_place_key`: '3001 Lakeview' in 2024, '3001
  Lakeview Parkway' since). First read: 1,118 inspections since 2023-01, 250
  places, A 872, B 177, C 58, F 11 (all by score). **Nacogdoches** (`fetch_nacogdoches`, `NAC_`, slug
  `nacogdoches`): the published CSV is one row per place with its LATEST
  visit (a snapshot, history builds from the runs) and the Texas form's
  demerits: score = 100 - demerits, `original_score` the demerits (in
  `src/officialScore.js`). The header row is hand-typed (a date over the
  names); the other three column names are checked. Food trucks, roadside
  and mobile vendors go by type, 'INVALID PERMIT' names and rows with no
  demerits ship nothing. Every run re-ships `NAC_REREAD_DAYS` (60). First
  read: 207 inspections, A 168, B 38, C 1. Smoke and vape shops, pharmacies
  and dollar stores go by `SGN_EXCLUDED_NAME_RE` in both. Tests:
  `tests/test_rowlett_nacogdoches.py`.

- **Burleson TX is an Inspect2Go portal with no date filter; the city's
  score ships and the report's comments table gives the lines.**
  `fetch_burleson` (`BUR_`, group 'Burleson TX', slug `burleson`, Sundays,
  2026-12-12) reads 1904.i2g20.com (robots.txt allows all, no session):
  `public-portal?keyword=%25&search_by=establishment_name&permission_type=food`
  lists every food establishment (408; '%' is the LIKE wildcard), each
  `/food-inspection/<id>` page lists its visits since 2020 and
  `/food-inspection-pdf/<report id>` is the report, a dompdf PDF of the
  Texas 47-item form. Every run reads every establishment's page (the row
  count must equal the report links, else the page is unread and holds) and
  the reports of the Routine visits in the window (never later than
  `BUR_REREAD_DAYS`, 21, ago). Page 1 prints the date ('23rd Jan, 2026') and
  TOTAL/SCORE (the first NOT bold number under it: bold ones are the repeat
  and corrected counts); the form's marks are images. "Final Comment:" (an
  inspector's note, most often the business's e-mail, which never ships)
  and "Violation comments", a table of the items written about in ascending
  order, two a row and an odd last one alone, each cell 'NN.', the item's
  title and the inspector's words a paragraph down. dompdf sizes the columns
  per report, so the split between the cells is read from each table
  (`_bur_sides`), never a fixed x. A title that does not read leaves the
  report unread (logged, not held: it reads the same next week); one that
  does not download holds. The city's score ships as it is
  (`SOURCE_TIER_SOURCES`): the items written about are not always the items
  marked (12 of 178 sampled do not add up to 100 - score), so the form
  weight (3 / 2 / 1) only labels a line. An inspector who closes the place
  writes it in the comments ("The restaurant must close until the water
  heater is repaired", a 94): capped at 65, an F (`BUR_CLOSURE_RE`, which
  must name the place, never a door or a dumpster lid). A Routine visit
  whose comment says pre-operational walk-through, final permitting or that
  the business had closed is not shipped. Staff type two-digit years
  ('04/28/0025', '28th Apr, 0025'): `_bur_day` reads 20YY. Names lose the
  city's status notes ('**OUT OF BUSINESS**', '(Renew as Mobile)') and
  counter suffixes ('HEB Grocery - Deli', 'Sprouts Farmers Market (Meat
  Market)'), so a store's counters share its id; 'BURRITO LOCO THE' ships
  as 'The Burrito Loco'. Concessions, mobile units, farmers-market vendors,
  vending, sampling, catering, churches, hotels and stores with no kitchen
  go by name; schools ship tagged. Only Burleson, Joshua, Alvarado and
  Crowley addresses ship (Fort Worth, Granbury, Caldwell vendors do not), a
  town typed into the street cell brings its own ZIP, and a ZIP outside the
  area is dropped. Reports filed in early 2023 (ids about 1240-1520) are an
  older layout and are not read. Sample (2026-12-12, 2024-2026 routine
  reports): 178 read, 2 old-layout unread; A 169, B 8, F 1 (the closure).
  Words that only praise an item ('VERY GOOD.') are no citation, a visit
  scored 100 ships its item words as notes (nothing was marked out), a bare
  'COS' ships the item's title and "Corrected on site.", and the closing
  "make a copy available to the public" sentences are not notes.
  Tests: `tests/test_burleson.py`.

- **Anna TX is Burleson's portal with its own report layout; only F-
  permits ship.** `fetch_anna` (`ANN_`, group 'Anna TX', slug `anna`,
  Sundays, 2026-12-12) reads 1906.i2g20.com through the same reader
  (`_i2g_fetch` with `_ann_cfg()`; `_bur_cfg()` is Burleson's). The report
  prints the date 'M/D/YYYY' under its label and a temperature table after
  the Final Comment; its signature block names the person in charge and the
  inspector and is never read. dompdf draws a wrapped line's last word as a
  run of its own, which read as the other cell's ('cans' / 'for credit'):
  a run that starts exactly where the one before ends (Helvetica widths at
  7.5 points, `I2G_HELVETICA_WIDTHS`, WinAnsi quotes included) is joined
  first (`_i2g_join_runs`, both cities). The permit number under an
  establishment's name says its kind (`_bur_permit_type`): F- ships, M-
  (mobile), P- (HOA pools, the splash pad) and T- (temporary) do not
  (`ANN_SHIP_PERMITS`). Names lose a trailing ' Anna' ('Starbucks Anna'),
  '<company> DBA <trade name>' ships the trade name, and rows at one street
  number and street that are one business take the newest row's name
  ("Children's Lighthouse of Anna"). Grace Place (the food pantry) goes by
  name; a day care chain, the Kangaroo Pouch day care and three Anna ISD
  campuses filed under namesakes or initials are tagged (`ANN_KINDS`).
  Only Anna (75409) addresses ship. Visits since March 2021; every run
  re-reads `ANN_REREAD_DAYS` (21). Sample (2026-12-12): 65 reports from
  2021 to 2026 all read; live since 2026-10-01, 51 inspections, A 45, B 5,
  F 1 (an imminent-hazard closure). Tests: `tests/test_anna.py`.

- **Midlothian TX posts one cumulative PDF: every place, every visit since
  2023, scores only.** `fetch_midlothian` (`MLO_`: `MDL_` is Midland; group
  'Midlothian TX', slug `midlothian`, Sundays, 2026-12-12) reads the
  "Health Inspection Scores" archive (www.midlothian.tx.us/Archive.aspx?
  AMID=75; robots.txt asks 10 s between requests, `MLO_DELAY`) for the
  newest edition ('December 2, 2026 (PDF)', `Archive.aspx?ADID=<id>`) and
  reads only that one: each edition holds every visit since 2023. The page
  is turned (/Rotate 90) and placed by TJ kerning, read with Sugar Land's
  `_sgl_page_runs`: a row per permit (name, street) and two columns a year,
  each cell 'MM.DD.YYYY NN' (the city's 0-100 score), a re-inspection a
  second line in the cell. Columns come from each page's 'INSPECTION
  DATE/SCORE' headers, their years from the row above, rows from the rules
  between them; a cell's runs on one line are joined ('08.' + '07.2026
  98'), a score wrapped to the next line joins its date. Typing varies
  ('2.07.2023  91', '08.26.2024 - 94', '06.19-2025  94', '12.01.26  98'):
  a visit with no score ('Passed'), a date more than `MLO_COLUMN_SLACK_DAYS`
  (62) outside its column's year (Aldi's 2024 visit in a 2025 column) or
  after the edition is skipped and counted. No findings or visit kinds are
  published: every visit ships as 'Inspection', the score as the city's
  (the card links the city's JustFOIA portal, `src/detailsRequest.js`). A
  grocery's counters share the store's id ('Kroger- Deli' ships as Kroger,
  'Inspection (Deli)'), a brand's own counter its brand ('Kroger-Starbucks'
  is Starbucks), a location the street repeats is cut ('Sonic -Plainview'
  at 2220 Plainview), 'aka' / 'FKA' names go. Rows under COMMUNITY PARKS,
  fuel counters, bookstores, ice and water stores, a hotel, staff
  cafeterias and culinary classes go by name (`MLO_EXCLUDED_NAME_RE`, then
  `_citytbl_name_ships`); rows under MISD SCHOOLS, child care, care homes,
  the hospital and the senior centre ship tagged. No ZIP or point
  (geocoded), metro 'DFW'. An edition that does not download holds the
  window; one with under `MLO_MIN_PLACES` (120) places with a visit or more
  than `MLO_UNREAD_MAX` (25) cells that do not read raises. Every run
  re-reads `MLO_REREAD_DAYS` (120). First read (2026-12-02 edition): 1,324
  inspections at 155 places, A 1,132, B 151, C 39, F 2 (by score). Tests:
  `tests/test_midlothian.py` (the reader's runs of the top of page 1).

- **Celina TX shows each place's current and previous score on one page;
  scores only.** `fetch_celina` (`CEL_`, group 'Celina TX', slug `celina`,
  Sundays, 2026-12-12) reads the city's public page on its inspection
  vendor's site (`CEL_PAGE`, app.myinspectora.com "Inspector A", no
  robots.txt, one GET a run) with the shared `_citytbl_rows`: a row per
  permit with name, street, the current score and letter ('89 B') and its
  date, the previous score and its date. Both visits ship when in the
  window, the city's 0-100 score as it is; no findings or visit kinds are
  published (every visit is 'Inspection'; the card links the city's
  JustFOIA portal, `src/detailsRequest.js`, and the page is in
  `SEARCH_PAGES`). A row with no score (new places: Walmart, Dunkin') ships
  nothing. A ' - <location>' tail is cut only when it is the row's street
  ('7-Eleven - 1513 S Preston'); 'Starbucks - The Grove' stays as typed.
  Pharmacies and dollar stores go by `_citytbl_name_ships`; schools and
  child care ship tagged. No ZIP or point (geocoded), metro 'DFW'. The page
  is read whole every run and re-ships `CEL_REREAD_DAYS` (120); a changed
  header or under `CEL_MIN_ROWS` (30) scored rows raises; nothing is held.
  First read: 95 inspections at 51 places since 2025-07, A 94, B 1. Tests:
  `tests/test_celina.py`.

- **Prosper TX publishes one report a month with no day; its visits are
  dated on the month's last day and the site shows the month alone.**
  `fetch_prosper` (`PRS_`, group 'Prosper TX', slug `prosper`, Sundays,
  2026-12-12) reads the town's CivicPlus archive (prospertx.gov/Archive.aspx?
  AMID=40; robots.txt asks 10 s between requests, `PRS_DELAY`) for the
  "Development Services (Monthly) Report <Month> <Year>" links (titled a few
  ways, `PRS_REPORT_RE`; 76 from June 2020, none for November and
  December 2023), then the reports whose month ends in the window and the
  one before it (for a reprint and a closure it reopens). Each report's
  "Health ... Inspection Results" table has a row per visit: Business Name,
  Business Type, Address / Event Name, the inspection type or the town's
  0-100 score, and Pass/Fail. The tables are Calibri as a Type0 font placed
  by TJ kerning, read with Sugar Land's `_sgl_page_runs` and the fonts' own
  widths (`cid_widths=True`, `_pdf_cid_widths`; at the old 500-unit default
  words broke mid-way); Calibri's 'ti', 'ft' and 'tt' ligatures have no
  ToUnicode entry and are filled in (`PRS_LIGATURES`). Rows are the bands
  between the table's rules, else clusters of the Business Type column's
  lines; a run in no row, or a table with no score header, leaves the report
  unread (held, group red). 2021's continued pages print 'Address / Event'
  and 'Name' on two lines (`PRS_HEADERS` takes both). A row with a number
  ships ('Routine', the town's
  score; no findings are published, the card links the town's JustFOIA
  portal, `src/detailsRequest.js`). A closure written in the score or
  Pass/Fail cell caps it at 65; an unscored 'Complaint Inspection/Closure'
  ships as an F at 65; the first re-opening, or else the first follow-up or
  final inspection that passed after the closure, ships as the
  `cleared_to_reopen` follow-up (a C by `score_reopenings`). 'Remained
  Closed', fires (an electrical fire and the re-opening after it),
  preliminary, complaint, courtesy and pool visits ship nothing. June 2026's
  report reprints May's table (`PRS_REPRINT_SHARE`): skipped. Business types
  are a whitelist (`PRS_SHIP_TYPES`: restaurants, bakeries, groceries,
  convenience stores, school kitchens tagged school, day cares tagged
  childcare). A school's counters share the school's id ('Prosper HS - Main
  Kitchen', 'Richland High School: Union Coffee') when they sit at its house
  number AND street word (`_prs_street_word`: Folsom at 800 Somerville is not
  Windsong at 800 Copper Canyon); concession stands, the gym, culinary
  classes and the district's catering kitchen go. A store's counter ships
  under its brand ('Target: Starbucks'), a department under its place.
  Liquor stores typed as convenience stores ('Wine and Spirits'), Popshelf
  and Pinspiration go by name. January and February 2022 print N/A and
  October 2022 'Compliant' / 'Non Compliant' in the score column: nothing
  ships for them. Streets are written many ways (`_prs_street`), and rows of
  one house number that are one business (`_prs_same_place`: 'Crumbl' /
  'Crumbl Cookies', 'Tiff Treats' / "Tiff's Treats Dallas II", 'Chic Fil A'
  / 'Chick-Fil-A at Gates of Prosper' at one street and suite; never 'Taco
  Bell' / 'Taco Casa') take the newest month's name and the most common
  street. Records are dated on the month's last day (today if
  sooner) and `src/datePrecision.js` shows the month alone. No ZIP or point
  (geocoded), metro 'DFW'. Every run re-reads `PRS_REREAD_DAYS` (75). First
  read (all 76 reports, 2026-12-12): 848 inspections at 212 places, A 538,
  B 215, C 78, F 10 (eight closures, two scores under 70), 7 reopenings.
  The first backfill (since 2020) shipped 671 of them before 2021's
  continued pages read: six records it filed under a spelling or street the
  fix folds into another place were merged after the re-read
  (`data/d1_seed_2026-12-13_prosper_dedupe.sql.gz`: five old ids 301 to
  their keepers through `restaurant_redirects`, the liquor store deleted;
  an old id goes only if its keeper holds every one of its dates). Tests:
  `tests/test_prosper.py` (a synthetic Calibri PDF).

- **Princeton TX posts a score report every few months; only some of its
  rows print an address, and the rest are matched to them by name.**
  `fetch_princeton` (`PRN_`, group 'Princeton TX', slug `princetontx`,
  Sundays, 2026-12-12) reads the Restaurant Health Inspection Scores page
  (princetontx.gov/197; 2 s between requests, `PRN_DELAY`) for the links
  whose text names health inspections and a PDF ('Health Inspections July -
  September 2026 (PDF)'; the health ordinance and the spreadsheet copies
  are left out) and the months each names (`_prn_period`). Every run reads
  every report (14 on 2026-12-12, back to 2021): the older ones hold names
  the newer ones give addresses for. Five layouts, all read with Sugar
  Land's `_sgl_page_runs` (`_oc_pdf_text_rows` reads nothing in one): a
  line per row, its runs read as the name (runs that touch join, 'R' +
  "ivera's"), an address, the contractor's project number, an 'initials
  date score' cell (the initials are never kept), dates ('8-14-26',
  '07.02.24', '1/17/2023', never after today) and scores ('95', '91 - A',
  '83/B', '94/95/93/97' for Walmart's counters). A row needs one date and
  a score: two reports print no dates (150 rows), and a letter alone is no
  score. A date more than 120 days before or 45 after its report's months
  is a typing slip (`PRN_PERIOD_BEFORE_DAYS`, `PRN_PERIOD_AFTER_DAYS`).
  Rows that print an address make the places (`_prn_directory`, newest
  first): one street (a slip like 'Princton' is the same street,
  `_prn_same_street`), house numbers within 20 and names alike
  (`_prn_alike`: one key the start of the other, or the same first three
  letters and 0.8 alike: 'Quik Trip' / 'Quick Trip', 'Dutch Bros' / 'Dutch
  Brother's'), or at one house number the same first four letters
  (`_prn_close`: "Papa John's Pizza" / 'Papa Johns'). A row with no address
  ships only when its name is one place's (`_prn_match`, with the store
  number, then without); a name two places share (two Pizza Huts, two
  7-Elevens) or none is skipped and counted. A place shows the spelling its
  rows use most, the newest on a tie. Walmart's counters ('Walmart: Deli',
  'Walmart Grocery, Meat, Deli, Bakery' with a score each) are one place,
  the counter in the visit type; its fuel centre, the high school's
  culinary class, a park concession, pharmacies and dollar stores go by
  name. The report's 'Schools' and 'Day Cares' headings tag the rows under
  them, and Princeton Medical Lodge is a care home (`PRN_KINDS`). The score
  ships as the city's; no findings are published (the card links the
  city's open records page, `src/detailsRequest.js`, and the page is in
  `SEARCH_PAGES`). A reinspection cell carries no date and ships nothing.
  Every record is Princeton, ZIP 75407, geocoded, metro 'DFW'. A visit
  printed in two reports ships once. Every run ships `PRN_REREAD_DAYS`
  (150) back; a report that does not download or read holds the window and
  turns the group red, and fewer than `PRN_MIN_ROWS` (150) dated rows
  raises. First read (since 2021): 408 inspections at 84 places, A 333,
  B 59, C 16; 45 rows matched no single place. Tests:
  `tests/test_princeton.py` (synthetic PDFs).

- **Grand Prairie TX lists each place's latest visit as a letter on the
  city's demerit bands; the letter ships as the middle of its band.**
  `fetch_grand_prairie` (`GPR_`, group 'Grand Prairie TX', slug
  `grandprairie`, Sundays, 2026-12-12) reads the city's page on the older
  Tyler template (grandprairie-tx.healthinspections.us, no robots.txt, one
  request a second): `search.cfm?searchType=alpha&letter=X` for every
  letter and digit, ten a page, each facility a bold name, its cuisine
  type, street and 'GRAND PRAIRIE, TX <zip>', 'Last Inspection Date' and
  'Last Inspection Score: <letter>'. The city's letters are on the Texas
  form's demerits (A+ 0-3, A 4-10, B+ 11-14, B 15-20, C+ 21-24, C 25-30, D
  31-40, F 41+); no score, finding or visit kind is published, so a letter
  ships as the middle of its band on 100 - demerits (`GPR_LETTER_SCORE`,
  owner decision 2026-12-12 as Rockwall's and Longview's; an F at 59),
  `original_score` None, `results` 'Grade <letter>'; a letter not in the
  table raises. A place listed once per cuisine type (a panaderia's bakery
  and taqueria) ships once; two letters on one day are two reports. Names
  lose the owner before 'DBA' and an owner company after a slash; notes
  typed after the street ('In Target', '107 too', a second suite) go. Lone
  Star Park's concession operator and the shops `_citytbl_name_ships`
  drops go by name. The list is read whole every run (about 70 pages) and
  visits in the window ship, never later than `GPR_REREAD_DAYS` (120) ago,
  so history builds from the runs; a letter whose rows do not number its
  "N facilities found" holds the window and turns the group red, a read
  under `GPR_MIN_ROWS` (250) raises. The official record is a name search
  on the same site (`SEARCH_PAGES`); the card links the city's NextRequest
  records portal (`src/detailsRequest.js`). No point (geocoded), `metro`
  'DFW'. The city has not posted since 2026-04-17 (the source-lag note says
  so). First read (since 2024-01): 384 inspections, A+ 342, A 39, B+ 1, B
  2. Tests: `tests/test_grand_prairie.py` (made-up places).

- **Flower Mound TX publishes one PDF a month: each place's last four
  scores.** `fetch_flower_mound` (`FMD_`, group 'Flower Mound TX', slug
  `flowermound`, Sundays, 2026-12-12) reads the Food Inspections page
  (www.flowermound.gov/380; robots.txt asks 10 s between requests,
  `FMD_DELAY`) for the link whose text names the inspection scores, then the
  report it points to (`/DocumentCenter/View/<id>`, a new id every monthly
  rebuild, so the link is never stored). The report is SSRS output whose
  Identity-H fonts carry ToUnicode maps; `_oc_pdf_text_rows` reads it as it
  stands. Each establishment is a block (394 on 2026-12-01): name, street,
  licence ('FE17-2908') and its last four visits (type, M/D/YYYY date, the
  town's 0-100 score, 100 - the Texas form's demerits). `_fmd_blocks` places
  the columns from each block's own header row and joins a wrapped cell's
  lines with '' (SSRS keeps the breaking space: '7-ELEVEN #36315' + 'A'). A
  score cell holding words ships nothing (`FMD_UNSCORED_RE`: follow-ups,
  'PASSED', pre-opening and new-establishment visits, changed ownership,
  closed for the season, and twice 'IMMINENT HEALTH HAZARD OBSERVED', left
  unscored: grading it would be the owner's call); an unknown word is
  counted and logged. A store's departments share its id (`FMD_DEPARTMENT_RE`:
  'Kroger #456 - Bakery' ships as 'Kroger #456'; its Starbucks and sushi
  counters keep their names); concessions, canteens, fuel centres,
  pharmacies and church halls go by name, schools, child care, care homes
  and hospitals ship tagged. No town, ZIP or point: every record is Flower
  Mound, metro 'DFW', geocoded. Score only: the card links the town's open
  records portal (`src/detailsRequest.js`) and the page is in
  `SEARCH_PAGES`. The whole report is read every run and visits in the
  window ship, never later than `FMD_REREAD_DAYS` (75) ago, from
  `FMD_HISTORY_START` (2020); nothing is held. Under `FMD_MIN_PLACES`
  blocks, more than `FMD_UNREAD_MAX` blocks with no name, street or licence,
  or a visit with no readable date raises. First read: 1,312 inspections at
  329 places (nearly all 2024-2026), A 1,225, B 82, C 5. Tests:
  `tests/test_flower_mound.py`.

- **Rockwall TX publishes a letter per inspection; its reports are behind
  a firewall.** `fetch_rockwall` (`RKW_`, group 'Rockwall TX', slug
  `rockwall`, Sundays, 2026-12-12) reads the city's inspection map layer,
  found through the web map item the city's dashboard draws
  (`RKW_WEBMAP_ITEM`; `RKW_LAYER`, a utility.arcgis.com proxy URL, when the
  item cannot be read): one row per active food permit (200), its Cityworks
  case number, name, street, a point and two slots a year from 2020,
  '<letter> — <YYYY-MM-DD>' plus the report PDF's address. The slots are
  routine inspections. The PDFs print the score ('10/90/A'), but
  www.rockwall.com's web application firewall refuses automated downloads,
  so they are never fetched (do not try another client): the PDF is only
  the official record link, which a reader's browser opens. The city's
  letters share DineScores' bands, so a letter ships as the middle of its
  band (`RKW_LETTER_SCORE`: A 95, B 85, C 75, D 65, South Carolina's old
  letter rule; owner decision 2026-12-12), `original_score` None, `results` 'Grade
  <letter>'; a letter not in the table raises. The whole layer is read every
  run and the slots dated in the window ship, never later than
  `RKW_REREAD_DAYS` (60) ago, from 2020; nothing is held. Exact duplicate
  rows ship once; '(TA) ' moves to the end of a name and ', LLC' / ', INC'
  go; food trailers and a vending canteen go by name. `metro` 'DFW'. First
  read: 1,857 inspections at 195 places, A 1,230, B 542, C 83, D 2. Tests:
  `tests/test_rockwall.py`.

- **Farmers Branch TX publishes its scores as a public Power BI report;
  routine visits only.** `fetch_farmers_branch` (`FBR_`, group 'Farmers
  Branch TX', slug `farmersbranch`, Sundays, 2026-12-12) reads the city's
  "Public Health Scores" report (publish to web, no sign-in; the open data
  portal's Health Inspection Scores dataset links it): GET
  `<api>/<resource key>/modelsAndExploration` names the model, dataset,
  report and table visual (found again every run, so a republish does not
  break it), POST `<api>/querydata` asks that table for every row
  (`FBR_WINDOW` 30,000) and `_pbi_dsr_rows` decodes Power BI's compressed
  answer (each row lists only the cells that changed, text through value
  dictionaries). An answer marked not complete, a table under
  `FBR_MIN_ROWS` or a report without the table raises. Every inspection
  since 2025-02 is there (512 rows, each with its own number,
  'IHLTH-015891-2025', and score); the city's page says scores come from
  routine or permit inspections only, so follow-ups and complaint visits
  do not ship, nor a 'Scheduled' row. Passed, Partial Pass and
  Re-inspection required (with or without a fee) ship with the status in
  `results`, never a cap; an unknown status ships nothing and turns the
  group red. The city's 0-100 score ships as it is; no lines are
  published (the card links the city's GovQA records portal,
  `src/detailsRequest.js`). Dates are Power BI's naive date-times, read as
  they stand. Names are permits' names: '<company> DBA[:] <trade name>'
  ships the trade name, and a permit filed under the company alone at the
  same address takes it too (Arch Fellow, LLC is McDonald's); legal
  suffixes and owners in brackets go; '- BAR' second permits and names
  re-spelled at one full address take the place's newest name
  (`_fbr_same_place`: Seguin's prefix, or keys 90% alike). Caterers (not
  'BBQ & Catering'), churches, motel breakfast rooms and
  `SGN_EXCLUDED_NAME_RE` shops go by name. No ZIP or point (geocoded),
  `metro` 'DFW'. First read: 451 routine inspections at about 180 places,
  A 268, B 154, C 26, F 3. Tests: `tests/test_farmers_branch.py`.

- **Corinth TX posts one score PDF a year, read as it fills; its font is
  one the shared PDF reader skips.** `fetch_corinth` (`COR_`, group
  'Corinth TX', slug `corinthtx`, Sundays, 2026-12-12) reads the Building
  Services page (corinthtx.gov/2921; CivicPlus, robots.txt asks 10 s
  between requests, `COR_DELAY`) for the links whose text names health
  inspection scores and a year ('2025 Health Inspections Scores',
  `/DocumentCenter/View/<id>`, `_cor_files`) and reads each linked year:
  a table of business, street, date ('05-02-25') and the city's 0-100
  score, two routine visits a year by the city's contracted sanitarian.
  The file is a Microsoft Print to PDF whose Type0 font carries its
  descendant font inline, which `_pdf_fonts` skips (it drops any object
  that names CIDFontType2), so `_cor_fonts` adds such fonts through their
  ToUnicode map; the shared reader is unchanged. Rows are runs on one line
  (`_cor_lines`, 2 points apart at most): the columns drift right down a
  page, so a row is read from its date cell (`_cor_row`: the name is the
  cells left of x 250, the street the cells before the date, the score the
  one after). A date more than `COR_YEAR_SLACK_DAYS` (45) outside the
  file's year, or after today, is a typing slip and skipped; a row with no
  name printed (6 in 2025), a row printed twice and a score that does not
  read are skipped and counted. The score ships as the city's; no findings
  are published (the card links the city's JustFOIA portal,
  `src/detailsRequest.js`, and the page is in `SEARCH_PAGES`). A grocery's
  counters are the store ('Albertsons - Deli' is Albertsons) and a brand's
  counter in a host its brand ('Albertsons - Starbucks' is Starbucks,
  `COR_STORE_RE`). Ballfield concessions go by `COR_EXCLUDED_NAME_RE`,
  pharmacies and hotels by `_citytbl_name_ships`; schools ship tagged, and
  the care homes and child care whose names do not say are tagged by
  `COR_KINDS` (checked before the name rules: 'Rehabilitation Suites' read
  as a hotel). No ZIP or point (geocoded), metro 'DFW'. Only the current
  year is linked: the 2023 and 2024 files on the old site answer 404, and
  the legacy archive that still holds them disallows every robot, so it is
  not read. Every run re-reads `COR_REREAD_DAYS` (550) so a year's file
  is shipped again as it fills; a file that does not download or read
  turns the group red, under `COR_MIN_ROWS` (60) dated rows raises. First
  read (the 2025 file, posted 2026-03-23): 92 inspections at 47 places, A
  91, B 1. Tests: `tests/test_corinth.py` (a synthetic PDF with an inline
  descendant font).
