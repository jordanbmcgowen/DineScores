# Sources: Indiana

- **Madison County IN is a publicportals tenant with its own filters and
  an unordered list.** `fetch_madison_in` uses the shared `_tp_fetch`
  (`madison-in.healthinspections.us`): the search takes `permitType`
  'Retail Food' (the site lists tattoo parlours too) and a last-inspection
  date range whose bounds are both INCLUSIVE (a day is from = to;
  Montgomery County PA's and Louisiana's are exclusive). A day's rows are
  not in id order, which is how the shared reader notices a row lost
  between pages, so the config says `unordered` and a day with rows is
  accepted only when two reads in a row list the same facilities. Each
  inspection lists the 2017 FDA form items it cited with a rule section and
  the inspector's comments, no score and no verdict: an item counts once at
  its usual form tier (`_mc_violations`, as Montgomery County PA), 100 - 5P
  - 2PF - C. Inspections before mid-2025 cite 410 IAC 7-24 section numbers
  (three digits) in the item's place and fall to the keyword tier. Routine
  visits only (a Follow-Up lists nothing once the items are corrected);
  mobile units, schools and churches are left out by name. First backfill
  from 2025-11-01 (2026-11-30): 907 inspections, 460 places (A 85%, one F,
  a real mouse-droppings line).

- **Marion County IN (Indianapolis) states a severity per citation and no
  score.** `fetch_marion_in` (`hhcwebfood.hhcorp.org`, group 'Marion
  County IN', slugs `indianapolis`, Sundays): `/Accela/GetMapRecords` is
  every licence as GeoJSON (type, status, point, ZIP, last inspection),
  `/Inspection/Index?id=MCPHD-<id1>-<id2>-<id3>` a licence's visits and
  `/Violations/Index?id=<visit>` the cited 410 IAC 7-26 sections with the
  department's Priority / Priority Foundation / Core ('Non-Critical', a
  county ordinance line, is core) and the inspector's words. Each section
  once at its most severe, 100 - 5P - 2PF - C; Routine visits only. A
  routine visit 'In Violation' whose page lists nothing is unread (dropped,
  held). 'Food Establishment License' records of `MARI_SHIP_TYPES` only:
  'Type 1-3' are mobile units, and groceries, schools, stadium vendors,
  pantries and hotel breakfasts are left out. The constants are `MARI_`:
  `MC_` is Montgomery County PA. Sample (2026-11-03 on): 279 inspections,
  A 186, B 47, C 26, F 20 (its inspectors cite many core items; the F's by
  score have 4+ priority items or a dozen lines). On 2026-12-13 every
  `/Violations/Index` page answered HTTP 500 while the licence and visit
  lists read: when at least `MARI_OUTAGE_MIN` (10) report pages fail and
  they are `MARI_OUTAGE_SHARE` (half) or more of the run's, the visits are
  held NOT counted, so an outage of the county's site never gives them up
  after three runs; a few failed pages stay counted. The site's
  `/Accela/GetInspectionReport` (JSON in, a base64 PDF out) still answered
  that day: a fallback if the outage lasts.

- **Tippecanoe County IN is scored on the county's own Priority / Priority
  Foundation / Core counts; its findings pages open only in the session
  that opened the establishment.** `fetch_tippecanoe` (`TIPP_`, group
  'Tippecanoe County IN', slugs `tippecanoe` / `lafayettein`, never a bare
  `lafayette`: that reads as Louisiana's; Sundays, 2026-12-14) reads the
  Health Department's inspection pages (www3.tippecanoe.in.gov/HealthFood;
  the host has no robots.txt, the address answers the site's own error
  page). Three WebForms pages. `RestaurantSearch.aspx` is a grid of
  establishments, 100 a page (number, name, street, town, ZIP, type,
  status): a search posts the select options' VALUES (their text answers
  HTTP 500) and the page's own button, and the next page is a postback of
  the page before it. A search that matches nothing answers the grid's
  header alone under "Page 1 of 1" ('New This Year' on 2026-12-14; the
  first live run read that as an unread list and shipped nothing).
  `Inspections.aspx?establishment_id=<id>` opens cold and lists every
  visit since 2025-07-18 with its date, inspection type and the county's
  Priority / Priority Foundation / Core counts and a No Violations flag; it
  is the official record link. `Violations.aspx?inspection_id=<n>` answers
  HTTP 500 unless the cookie session opened that establishment's page, so
  each establishment is read in a session of its own (`_tipp_session`) and
  a findings page that answers 500 has the establishment read once more in
  a new one (`_TippSessionLost`). A findings row is the 2017 FDA form's
  item number, a 410 IAC 7-26 section, the inspector's narrative and
  Warning / Fine / Repeat marks; a clean visit is one row numbered 0, "No
  Violations at Time of Inspection". There is no date filter: every run
  lists the open 'Food Service' and 'Retail Food Market' establishments
  (771 on 2026-12-14; under `TIPP_MIN_PLACES`, 500, raises), opens each one
  that ships by name and reads the findings of its visits in the window
  (`TIPP_WORKERS` 2, half a second between requests, about five
  minutes a run).
  **No score is published.** The county counts every ROW of a visit as
  Priority, Priority Foundation or Core (rows == P + PF + C on every one
  of 199 sampled visits) and does not say which row is which, so the score
  is the county's counts, 100 - 5P - 2PF - C (`SOURCE_TIER_SCORE_SOURCES`,
  never recomputed, floor 0), and the tier shown on a line is an estimate:
  rows are ranked by their form item's usual tier (`_tipp_item_rank`;
  plumbing, item 51, core unless the words name backflow) and the county's
  P rows, then its PF rows, are handed out in that order. A visit whose
  rows do not number its counts is unread (dropped, held per visit); once
  that hold is given up it ships on the county's counts with the rows it
  has. A graded visit with zero counts ships at 100 only when the list's
  No Violations flag or the clean row says so; with neither it ships
  nothing. 'Routine' and 'Routine from Complaint' visits ship graded; a
  'Follow-up to Routine' with zero counts and no cited row is the
  `violations_corrected` follow-up (it links the search page:
  `FOLLOWUP_DATASET_URLS`, `functions/_lib/followups.js`, `SEARCH_PAGES`);
  any other follow-up and complaint, pre-opening, temporary event and
  investigation visits ship nothing. A line is 'NN: <the inspector's
  narrative>' plus "Warning issued." / "Fine assessed." / "Repeat
  violation." from the marks. Cut from the narrative: the county's
  ordinance notice ("You have been assessed a warning as per Tippecanoe
  County Ordinance ...:", `TIPP_ORDINANCE_RE`; the marks already say it,
  and the audit strips it too: `data/qa/allowlist.json`, `strip` >
  `tippecanoe`) and a form item title or short rule heading typed before
  the words, so "Insects, rodents, & animals not present." never reaches
  the text rule as a finding. A row left with no words ships its form
  item's title (`TIPP_FORM_TITLES`; the pest item in the registered
  wording, the sewage item as 'Wastewater properly disposed'), else '410
  IAC 7-26-<section>'. A row numbered 0 with other words is an inspector's
  note. The list has a type and no finer kind: fuel stations, convenience,
  liquor and hardware stores go by name among the retail markets
  (`TIPP_RETAIL_OUT_RE`), hotels, halls and shops with no food word among
  both, a row filed under a person's name never ships; schools, hospitals,
  child care and care homes ship tagged. Mobile, temporary, vending,
  commissary, farmers-market, micro-market, warehouse and bed-and-breakfast
  types are never listed. Purdue's dining halls are inspected by the
  university and are not on the site. Reports go public ten days after the
  visit, so every run re-reads `TIPP_REREAD_DAYS` (30); visits before
  2025-07-18 sit on separate archive pages and are not read
  (`TIPP_HISTORY_START`). A 401 / 403 or a challenge page stops the run and
  reports 'blocked', never retried. An outage is never counted:
  `TIPP_OUTAGE_MIN` (10) establishments in a row not answered stop the run,
  what was read ships, and the rest are held NOT counted ("the county's
  site stopped answering"). `TIPP_UNREAD_ERROR_MIN` (20) unread visits that
  are most of a run raise. The log prints counts only. No point
  (geocoded), `metro` ''. Sample (60 establishments, 204 visits, saved
  2026-12-14): 159 graded visits, the line tiers reproduce the county's
  counts on all 159; A 134, B 15, C 6, F 4; 7 corrected follow-ups. Live
  30-day read (2026-12-14): 771 establishments listed, 631 opened (140
  left out by name), 77 visits in the window, none unread, 288 seconds; 66
  graded inspections and 3 corrected follow-ups at 65 places: A 44, B 14,
  C 6, F 2 (visits scored 65 and 66); 8 visits ship nothing (3
  complaint visits, 3 follow-ups with items still open, 1 training visit,
  1 with no findings and no clean mark); the county's counts (90 P, 56 PF,
  18 Core) sit close to the form items' usual tiers (94, 52, 18). Tests:
  `tests/test_tippecanoe.py` (pages built in the site's markup, made-up
  places).

- **Vanderburgh County IN (Evansville) posts two PDFs a week: every
  visit with its count, and every finding with no date; a visit ships only
  when its findings number its count.** `fetch_vanderburgh` (`VBH_`, group
  'Vanderburgh County IN', slugs `vanderburgh` / `evansville`, Sundays,
  2026-12-14) reads the Health Department's Food Inspection Report page
  (vanderburghhealth.org/food-inspection-report/; robots.txt keeps out only
  /wp-admin/): link text "<Month> Week N No Violations" is the week's
  inspection list (name, address, date, number of violations, comments),
  "<Month> Week N Violations" its findings (name, address, P / Pf / C,
  observation, comments, no date). The page's hrefs are plain http on the
  bare host and are read over https. **The file names are typed by hand and
  carry a member of staff's first name**: a file is named in the log by its
  link text only, and every record links the page (`SEARCH_PAGES`,
  `FOLLOWUP_DATASET_URLS`). Each PDF is a Chrome print of a report whose
  filter line gives the week ('Inspection Date between ... AND (Facility)
  Facility Type = 'Restaurant''); the week comes from there, never from the
  file name. Body text is 9 points, cells are told by x (`VBH_COL_BOUNDS`),
  a cell's wrapped lines are 14 points apart and rows 32 or more; a second
  line with a date or tier cell starts a row however close it is. Staff
  hand-edit the prints: a cell typed in at another size joins the nearest
  row, some rows were removed. Files are downloaded only when uploaded in or
  after the window's month (the upload path names it), two seconds apart.
  Weeks before the week of 2026-09-06 are the old layout, whose list prints
  0 for every count, and ship nothing (`VBH_HISTORY_START`). A visit and its
  findings join by name and address inside the week: a place listed once
  ships when its count equals its finding rows; a place listed twice ships
  its zero-count visits clean and gives the rows to its one cited visit when
  the counts match; one visit printed twice is one. Anything else is an
  unread visit, logged, never held (the file reads the same next week). No
  score is published: the county's P / Pf / C on each finding, 100 - 5P -
  2PF - C (`SOURCE_TIER_SCORE_SOURCES`); a blank tier takes the keyword tier
  (one in 256 lines), a finding with no words still counts and says the
  report gives no description. A finding's comment ships as a note on it
  (never counted). No visit kind is printed, so it is read from the list's
  comment: "Approved for operation / opening / re- opening" is an opening
  approval and ships nothing; a comment naming prior violations, a
  follow-up or a re-inspection with count 0 that says they were corrected
  is the `violations_corrected` follow-up, any other such visit ships
  nothing; every other visit is graded, its comment an inspector's note
  unless it only says nothing was found (`VBH_NOTE_BOILER_RE`). The list
  has no town or ZIP: every record is Evansville (some are Newburgh or
  Darmstadt addresses in the county; the geocoder places them), no point.
  Names lose legal suffixes and are title-cased when typed in capitals;
  Tippecanoe's name rules leave out hotels, shops, jails, pantries, stands
  and church halls, plus fuel, convenience and liquor stores with no food
  word; schools, hospitals, child care and care homes ship tagged. A week
  missing one of its two files, or whose findings name places off its list
  (over half), holds that week; an unread file holds the window and turns
  the group red. Every run re-reads `VBH_REREAD_DAYS` (45): the county posts
  two to four weeks late. First read (2026-12-14, weeks of 2026-09-06 to
  11-15): 464 visits, 1 unread, 407 inspections at 405 places (A 400, B 4,
  C 3: two by score, one dead-pest cap), 31 school, hospital, child care or
  care home kitchens; 57 left out by name and 12 opening approvals. Tests:
  `tests/test_vanderburgh.py` (synthetic PDFs, made-up places).

- **Monroe County IN (Bloomington) publishes the county's Priority /
  Priority Foundation / Core counts per visit and no finding; the report
  PDFs sit where robots may not go.** `fetch_monroe_in` (`MNR_`: `MC_`,
  `MOCO_`, `MAD_`, `MDN_` and `MCMB_` are other sources'; group 'Monroe
  County IN', slugs `monroecountyin` / `bloomingtonin`, never a bare
  `bloomington`: that is Bloomington MN; Sundays, 2026-12-14) reads layer 19
  of the Health Department's `Food_Dashboard_Layer` on ArcGIS Online
  (`MNR_LAYER`, behind the public dashboard `MNR_PAGE`): one row per visit
  since the county's current form began in late April 2025 (1,873 rows,
  1,140 facilities on 2026-12-14; a facility number, name, street, permit
  TYPE, purpose, a UTC timestamp read as its Eastern date, and the counts
  `pri`, `prif`, `corei`). The whole layer is read every run (one strict
  paged query, `_arcgis_query_all(strict=True)`, naming its fields: the
  county's other layers carry owners, inspectors and contacts, and nothing
  but `MNR_FIELDS` is ever asked for); under `MNR_MIN_ROWS` (1,200) rows or a
  field gone raises. The counts were checked against the county's Survey123
  form layer (678 of 688 joined visits equal) and against the items its form
  marks out (844 of 937); the layer's `Most_Severe_Violation` disagrees with
  both on about a fifth of visits (a join artefact) and is never read. No
  score is published: 100 - 5P - 2PF - C on the county's counts
  (`SOURCE_TIER_SCORE_SOURCES`), `original_score` None, `results` the counts
  in words, no lines. Each row's `pdf_rep` is the report on the county's
  SharePoint (monroecounty99.sharepoint.com), whose robots.txt is `Disallow:
  /`: never fetched; the card links the dashboard as the place the findings
  are posted (`src/detailsRequest.js`, 'online'). Routine visits of REST
  permits ship, SCHL permits ship tagged school; TEMP, MOBL, SEAS, Pushcart,
  PANTRY and Multi-Market (a market's vendors) permits and complaint,
  follow-up, emergency, temporary, seasonal and other visits ship nothing
  (each reports on one thing, or on a stand). A facility
  number is one place with one name and street. A visit listed twice with
  the same counts is one; two different reports of one place and day both
  ship, numbered worst first (`source_id` 'mnr_<facility>_<YYYYMMDD>', plus
  '_<p>-<pf>-<c>' on the second). A row with no street number ships nothing;
  one whose counts are not whole numbers is unread (a warning, and
  `MNR_UNREAD_ERROR_MIN`, 20, turn the group red). `IsArchived` marks a
  closed facility, whose inspections still ship. The layer names no town or
  ZIP: a point within `MNR_TOWNS`' radius of Ellettsville, Stinesville,
  Harrodsburg, Unionville or Smithville is that town, every other point
  Bloomington (the county's postal town; its older layers file places a few
  km out of Ellettsville under Bloomington); the id hashes the town, so keep
  the table. The layer's own point ships when inside `MNR_BOX`. Names: the
  Indiana rules (`_vbh_name_out`, `_vbh_ship_name`) plus community and
  recreation centres, a recovery house and a day shelter, two store-counter
  vendors and staff cafeterias that name no kind (`MNR_EXCLUDED_NAME_RE`); a
  pizza place named 'Pantry' ships (`MNR_PIZZA_PANTRY_RE`); hospital and care
  home kitchens ship tagged. Window: since_date, never later than
  `MNR_REREAD_DAYS` (60) ago, from `MNR_HISTORY_START` (2025-04-28); nothing
  is held. Not read: the Survey123 form layer, which carries each cited item
  but stopped in October 2025, and the 2011-2025 history layer (an older
  form). First read (2026-12-14, whole history): 965 inspections at 481
  places, A 880, B 66, C 15, F 4; Bloomington 923, Ellettsville 36,
  Stinesville 3, Unionville 3; 94 school, 15 hospital and 5 care home
  kitchens; none without a point; one row unread. Tests:
  `tests/test_monroe_in.py` (made-up features).

- **Porter County IN (Valparaiso) posts one report PDF a month: a table
  row per finding, with the county's P / PF / C on each.** `fetch_porter_in`
  (`PTR_`, group 'Porter County IN', slugs `portercounty` / `valparaiso`,
  Sundays, 2026-12-14) reads the Health Department's Food Service
  Inspections page on in.gov (`PTR_PAGE`; www.in.gov's robots.txt allows
  it; some links point at edit.in.gov or plain http and are read on
  https://www.in.gov), one link a month; the month is read from the file
  name, else the link text. From March 2026 (`PTR_HISTORY_START`) a month is
  one file; earlier months were posted as two files (visits, violations), an
  older layout that is not read. A file is an Excel print read with Sugar
  Land's `_sgl_page_runs` and Corinth's `_cor_fonts` (inline descendant
  fonts: `_oc_pdf_text_rows` garbles it): a row per finding, a visit's rows
  one after the other, each with the visit's count of violations (on its
  first row, or in some months its last: whichever most visits of the file
  use), name, street, town, M/D/YY date, type, the county's P / PF / C, the
  observation, the 410 IAC 7-26 section, Corrected Yes / No and the
  inspector. The Inspector column is cut off by the header's position
  before a row is read and is never kept. A cell that wraps prints its
  extra lines ABOVE its row (bottom-aligned), and they join the next row's
  name, observation or section by position. A visit's rows must number its
  count once rows printed twice are dropped; two visits of one place, day
  and type printed one after the other are split by their counts; a visit
  that does not number its count is unread (logged by type, never held: it
  reads the same next week). A file that does not download or read, or
  whose visits mostly do not number their count, holds the window
  (`report:<month>`) and turns the group red. A name the spreadsheet
  printed as '#VALUE!' takes the name of its visit's other rows, and
  double-encoded UTF-8 ('CafÃ©') is repaired (`_ptr_fix`). No score is
  published: each section once at its most severe tier, 100 - 5P - 2PF - C
  (`SOURCE_TIER_SCORE_SOURCES`); a row with no tier takes the keyword tier.
  A line is 'Section NN: <the observation>' plus "Corrected on site." when
  marked, '410 IAC 7-26-<section>' when the row has no words. Routine visits
  ship graded; a follow-up whose count is 0 is the `violations_corrected`
  follow-up (it links the page: `FOLLOWUP_DATASET_URLS`,
  `functions/_lib/followups.js`, `SEARCH_PAGES`), any other follow-up ships
  nothing, nor do complaint, pre-opening, enforcement and other visits;
  Temporary visits (event stands) are dropped before the rows are grouped.
  Names: a brand in brackets after its company ships as the brand, a
  counter typed after '--' ('<school>--Extra Milk Cooler') goes to the
  visit type ('Routine (Extra Milk Cooler)'), and a town, 'Food Permit' note
  or company typed after a slash, or a town after a dash, is cut. Left out
  by name: ball-field stands, shaved-ice trucks, camps, lodges and
  conservation clubs (`PTR_EXCLUDED_NAME_RE`), the region's fuel and
  convenience chain (`PTR_CONVENIENCE_RE`) and Tippecanoe's rules (fuel,
  convenience and liquor stores with no food word, hotels, halls, churches,
  jails, pantries); a cuisine word keeps a place (`PTR_CUISINE_RE`: a Thai
  smokehouse is not a smoke shop). Schools, care homes and senior centres
  ship tagged. No ZIP or point (geocoded), `metro` ''. Every run re-reads
  `PTR_REREAD_DAYS` (75); a visit dated more than `PTR_DATE_SLACK_DAYS` (45)
  outside its file's month is a typing slip. A visit printed in two months'
  files ships once. First read (2026-12-14, nine files, March to November
  2026): 1,036 visits, none unread; 806 inspections and 10 corrected
  follow-ups at 535 places, A 608, B 170, C 27, F 1; 50 school kitchens;
  every record has a street number. Tests: `tests/test_porter_in.py`
  (synthetic PDFs, made-up places).

- **Hendricks County IN reads one report PDF per inspection, listed town
  by town; the county's load balancer answers a slow list with a 504 page
  that says "rejected", which is an outage, never a block.**
  `fetch_hendricks_in` (`HNDR_`: `HDN_` is Hardin County TX; group
  'Hendricks County IN', slugs `hendricks` / `hendrickscounty`, Sundays,
  2026-12-14) reads the Health Department's DataWarehouse pages
  (hcapps.co.hendricks.in.us; robots.txt keeps crawlers out of /WebApps,
  /Health, /FoodInspections, /EH, /DWLookup and /Archive, not /DataWarehouse
  or /webview, and the Archive is never read). The search form names the
  towns (15, the 'ALL' and 'Mobile Unit' choices left out: asking for every
  town at once answers a database error and is never sent); a town's list
  (`Food_EstablishmentList.aspx?SearchEstName=&TownSelect=<town>`, the
  form's own encoding, '+' for a space) is every establishment filed under
  it, '<NAME> in <TOWN> at <STREET>', each linking its page
  (`Food_InspectionList.aspx?p=<permit>&e=<establishment>`), which lists its
  reports since January 2025, each a PDF under /webview/EnvHealth/
  FoodInspections/ (the page writes a backslash; the URL is asked with a
  forward slash, since the site's firewall answers "Request Rejected" to an
  encoded one: never try other encodings). A town's list can take the
  county's database 25 seconds, and the F5 load balancer gives up at 30
  with an HTTP 504 page whose template says "The requested URL was
  rejected": `_hndr_get` reads a refusal only below 500 (a 401 / 403, or a
  rejection or challenge page with a 2xx-4xx status stops the run as
  'blocked'), and any 5xx is retried and then an outage. A town whose list
  does not answer is asked once more after the others, after
  `HNDR_LIST_PAUSE` (60 s); one still unread holds the window (not counted
  for a 5xx) and the other towns ship; more than `HNDR_LIST_UNREAD_MAX` (3)
  unread make the whole list unread. The report is Indiana's 410 IAC 7-26
  form (reports on the older 7-24 rule, before about April 2025, are not
  read): page 1's header (establishment, street, town, ZIP, purpose, type,
  "Risk Factor/Intervention Violations N Date: MM/DD/YYYY"), the grid, then
  one entry per citation ('<form item>-<7-26 section>-<paragraph>', the
  inspector's observation, then the rule's text quoted from its first
  paragraph marker on, never shipped), each with 'Risk:' P / Pf / Core,
  'COS:' and 'Repeat:', and "Summary of Violations: P: n Pf: n Core: n",
  then the Published Comment. **The header's telephone, the permit holder
  (often a person), the certified food handler and the person in charge and
  inspector in the footer (below `HNDR_FOOTER_Y`) are never read.** A report
  is read only when its header count is its entries, its summary their
  tiers (162 of 162 sampled reports agreed) and its date the listed one;
  else it is logged by its reason, never held (it reads the same next week);
  one that does not download holds its day. No score is published: each
  citation once at its most severe printed tier, 100 - 5P - 2PF - C
  (`SOURCE_TIER_SCORE_SOURCES`). A closure written in the present tense caps
  at 65 unless it is a fire or building closure with no pest or sewage on
  the report (`CCEH_NOT_HEALTH_RE`). Routine visits ship graded; a Followup
  that cites nothing is the `violations_corrected` follow-up (it links the
  search page: `FOLLOWUP_DATASET_URLS`, `functions/_lib/followups.js`,
  `SEARCH_PAGES`); other follow-ups, complaint, pre-operational and other
  visits ship nothing. A line is '<item>: <the observation>' plus
  "Corrected on site." / "Repeat violation."; a citation with no observation
  ships its form item's title (the pest and sewage items in the registered
  wording). The comments ship as inspector's notes without the county's
  standard sentences (`HNDR_NOTE_DROP_RE`); a person they name becomes
  'staff' or their role (`_hndr_unname`), and a sentence still holding a
  capitalised pair of words not in `HNDR_PLAIN_WORDS` is left out
  (`_hndr_notes`): names never ship. The town is the list's (the county's
  mailing towns include Indianapolis, Camby and Mooresville addresses), the
  ZIP the report's. Gas stations, convenience and liquor stores, hotels and
  shops go by name (Vanderburgh's rules); schools, hospitals, child care and
  care homes ship tagged. No point (geocoded), `metro` 'Indianapolis'. Every
  run lists every town (about 1,000 establishments), opens each one in scope
  (`HNDR_WORKERS` 2, a second between requests) and reads the reports dated
  in the window, never later than `HNDR_REREAD_DAYS` (30) ago, from
  `HNDR_HISTORY_START` (2025-04-01). `HNDR_OUTAGE_MIN` (12) establishments in
  a row not answered stop the run: what was read ships and the rest is held,
  not counted. Live sample (2026-12-14, the four largest towns' lists, 704
  of their 813 places in scope by name, 200 of those read over visits since
  2026-08-16): 166 reports, none unread, 130 inspections and 9 corrected
  follow-ups; by score A 119, B 8, C 2, F 1, with the text rules A 117, B
  6, C 3, F 4 (rodent droppings twice, dead roaches, a drain backing up
  sewage); 33 school and child care kitchens. Tests: `tests/test_hendricks.py`
  (synthetic PDFs and pages, made-up places and people).

- **Floyd County IN posts one State Form 57480 report PDF per visit on
  in.gov; a report is read only when its grid's risk factor items marked
  OUT are the items its citations name.** `fetch_floyd_in` (`FLOYD_`,
  group 'Floyd County IN', slugs `floydcounty` / `newalbany`, Sundays,
  2026-12-14) reads the Health Department's "Food Establishment
  Inspections" page (`FLOYD_INDEX_URL`; www.in.gov's robots.txt asks
  nothing), which links a page per year of retail food establishments
  ('retail-inspections-2026') and of school kitchens
  ('school-food-inspections-2026'; `FLOYD_PAGE_RE`; the temporary event,
  school concession and festival pages are not read), each listing its
  reports as '<name> [(<location>)] [Follow-Up] MM-DD-YYYY' linked to
  `/dA/<hash>/<file>.pdf` (the official record; hrefs carry spaces, so
  they are quoted). A run reads the year pages of its window and downloads
  the reports listed within `FLOYD_LINK_SLACK_DAYS` (10) of it (a link's
  date can be a day off the report's), never later than
  `FLOYD_REREAD_DAYS` (75) ago, from `FLOYD_HISTORY_START` (2025-07-15):
  the department posts in batches weeks late. Links that name a temporary
  event, a mobile unit, a farmers market or a pre-operational visit are not
  downloaded. Since late July 2025 the reports are drawn by the department's
  software (Microsoft Reporting Services); the earlier Crystal Reports
  layout prints owners' and food handlers' names and is not read ('a report
  on the older layout'). A report (`_floyd_report`, read by position with
  `_hdn_lines`): page 1's header (Release Date, the report's Date, "No. of
  Risk Factor/Intervention Violations N", establishment, address,
  town, ZIP, telephone; licence number, permit holder, purpose, establishment
  type, risk category, in five columns, `FLOYD_HEAD_BOUNDS`), the FDA form's
  grid (items 1-29 IN / OUT / N/O / N/A, items 30-56 an X when out, COS and
  R boxes at fixed x, `FLOYD_GRID_COLUMNS`), then "OBSERVATIONS AND
  CORRECTIVE ACTIONS": an entry per citation, 'NN Violation of Code [410 IAC
  7-26-SSS(paragraphs)] (P|PF|Core): <the inspector's words>' and a
  correct-by date at the right (`FLOYD_TEXT_X`); reports of 2025 print the
  item and the words only, some with the section typed first ('37 222
  Observed ...'). Then "Published Comment" and the signatures. **The
  telephone column, the permit holder column (often a person) and the names
  above the signature lines (the person in charge, the inspector) are never
  read**: a comment is read only right of its label (`FLOYD_COMMENT_X`),
  where no name is printed, and goes through `_hndr_notes` with Floyd's
  plain words (`FLOYD_PLAIN_WORDS`). The software wraps long strings with a
  backslash and a carriage return (a PDF line continuation, which stands for
  nothing; the shared reader keeps both, so 'Chicken' read 'Chi cken'):
  `_floyd_text` takes them out. Some links of December 2026 answer in.gov's
  "not found" page (`FLOYD_NOT_FOUND_RE`, `_FloydMissing`): counted as a
  link to a file not on the site, never held, tried again while it stays in
  the window. A report is read only when its
  date reads, its grid gives `FLOYD_MIN_GRID` (20) risk factor statuses, the
  items 1-29 marked OUT are exactly the items 1-29 cited, and the header's
  count is the number of those items or, as some reports print it, of every
  item cited (87 of 87 sampled); else it is logged by its reason, never
  held (it reads the same next week); a report that does not download holds
  its day. No score is published: each citation (form item and section) once
  at its most severe printed tier, 100 - 5P - 2PF - C
  (`SOURCE_TIER_SCORE_SOURCES`); a 2025 citation takes its form item's usual
  tier (`_floyd_item_tier`; plumbing core unless the words name backflow). A
  closure written in the present tense caps at 65 unless it is a fire or
  building closure with no pest or sewage (`CCEH_NOT_HEALTH_RE`). Routine
  inspections ship graded; a Follow-up that cites nothing is the
  `violations_corrected` follow-up (it links the index page:
  `FOLLOWUP_DATASET_URLS`, `functions/_lib/followups.js`, `SEARCH_PAGES`);
  other follow-ups and complaint, pre-operational and temporary visits ship
  nothing, nor does an establishment typed only Mobile, Temporary or
  Non-permanent (`FLOYD_SKIP_TYPE_RE`) or an address outside Indiana. A line
  is '<item>: <the words>' plus "Corrected on site." / "Repeat violation."
  from the grid's boxes; a citation with no words ships its form item's
  title (the pest and sewage items in the registered wording). Names follow
  Indiana's rules (`_vbh_name_out`): fuel, convenience and liquor stores,
  dollar stores, pharmacies, halls and churches go; schools, hospitals, child
  care and care homes ship tagged. `source_id` is
  'floyd_<licence>_<YYYYMMDD>_<purpose>', so a report linked twice ships
  once. No point (geocoded), `metro` '' (Louisville's own source is '').
  Live read of the whole history (2026-12-14, 659 reports listed, 417 in
  the window): 269 inspections at 238 places and 6 corrected follow-ups,
  2025-07-22 to 2026-09-08; by score A 205, B 44, C 15, F 5, with the text
  rules A 200, B 42, C 13, F 14 (rodent droppings, cockroaches); 28 school
  kitchens; 4 reports unread ('Re-inspection' since read as a follow-up, one
  grid), 6 links to files not on the site. 'Re-inspection' is a follow-up. Fixed with it: `_mdn_unname` took
  one word of a full name ('Robin Placeholder stated' became 'Robin staff
  stated'; 'spoke with Robin Placeholder' became 'spoke with staff
  Placeholder'), so Madison's, Hendricks's and Floyd's lines could ship half
  a name; it now takes both words, and `_hndr_named` drops a note sentence
  that still holds 'staff <Name>'. Tests: `tests/test_floyd.py` (PDFs built in
  the form's layout, made-up places and people).

- **Morgan County IN (Martinsville) is an Inspect2Go portal whose report
  draws the risk factor grid as coloured boxes and prints no tier.**
  `fetch_morgan_in` (`MGN_`, group 'Morgan County IN', slugs
  `morgancountyin` / `martinsville`, never a bare `morgan`: 'wv:morgan' is
  Morgan County WV; Sundays, 2026-12-22) reads morgan.inspect2go33.com
  (`/PublicPortal/AutoComplete` lists every establishment as
  '<name>_<street>, <town>, IN, <zip>', about 275; `/PublicPortal/GetAll/<id>`
  a place's visits; `GenerateFoodInspectionpdf?id=` the report). The report
  is Indiana's 410 IAC 7-26 form: the risk factor items 1-29 are filled
  boxes whose colour is the status (green IN, red OUT, grey N/A, blue N/O,
  mapped through the page's matrix to the nearest item label, `_mgn_grid`),
  the good retail practices 30-58 an X mark, then "Observations and
  corrective actions" by item number in the inspector's words and a final
  comment. No tier is printed: each item takes its usual FDA form tier
  (`_floyd_item_tier`), once, 100 - 5P - 2PF - C
  (`SOURCE_TIER_SCORE_SOURCES`). A risk factor counts only when its box is
  OUT; words under an item left IN ship as an inspector's note, except item
  2 (the certified food manager, whose words name the holder), which never
  ships. An OUT item with no words ships its title. Routine visits ship
  graded; a follow-up with nothing OUT is the `violations_corrected`
  follow-up, any other ships nothing, nor do pre-operational, complaint and
  other visits. A report whose date is not the visit's or whose purpose or
  item numbers do not read is unread (logged, never held); one that does not
  download holds its day. The header's telephone and permit holder and the
  person in charge and inspector are never read. Names: the trade name
  around 'dba', bracketed notes cut; pools, sports clubs, lodges, the
  fairgrounds and church kitchens go by name (`MGN_EXCLUDED_NAME_RE`, then
  Indiana's rules, but Church's Chicken stays); schools, care homes and the
  senior centre ship tagged (`MGN_KINDS` for two whose names do not say).
  Every run re-reads `MGN_REREAD_DAYS` (45), history from 2026-01-01. No
  point (geocoded), `metro` ''. Live read (2026-12-22): 275 listed, 207
  opened, 268 records (A 179, B 62, C 20, F 3, 4 corrected follow-ups),
  none unread; 42 school kitchens. Tests: `tests/test_morgan_in.py`
  (synthetic PDFs, made-up places).

- **Fort Wayne / Allen County IN has no list of places: a run sweeps the
  search by street.** `fetch_allen_in` (`ALN_`, group 'Allen County IN',
  slugs `allencounty` / `fortwayne` / `allenin`, Sundays, 2026-12-28) reads
  allencountyhealthinspector.acfw.net (the Department of Health's CakePHP
  site; a 404 robots.txt; it answered a Cloudflare 403 on 2026-12-03 and a
  DineScores user agent since 2026-12-27). The search refuses fewer than
  three characters, so a run posts every street string '100' to '999' and
  some street words (`ALN_SWEEP`, 939 posts, about 13 minutes) and keeps
  each food place once (2,081 on 2026-12-27; under `ALN_MIN_PLACES`, 1,500,
  raises). A result's "Last Routine Inspection" picks the places whose page
  is read; only ROUTINE visits ship (follow-ups, openings, complaints and
  "Other" ship nothing). The report is Indiana's 410 IAC 7-26 form as two
  lists, "Not In Compliance" and "In Compliance"; their sum must equal the
  visit list's count, or the report is unread (logged, not held: it reads
  the same next week). A cited item holds one "Section <n>: <words>" block
  per section cited, each its own finding counted once per (item, section)
  at the form item's usual tier (`_floyd_item_tier`), 100 - 5P - 2PF - C;
  "To be corrected: 90 days" and "Follow-up required" are taken off. Item 2
  (the certified manager) ships a fixed wording, as its words name the
  manager. The site stores a few U+FFFD characters for lost apostrophes.
  Reports on the older 7-24 form (before mid-2025) are left out. Trial of
  2026-10-01 to 12-27: 294 routine visits, A 181, B 55, C 20, F 38; one
  report with neither list. Tests: `tests/test_allen_in.py` (pages built in
  the site's layout, made-up places).

- **Boone County IN answers one request every 2.5 s, and asks for each
  place by its exact name.** `fetch_boone_in` (`BNE_`, group 'Boone County
  IN', slugs `boonein` / `zionsville` / `lebanonin`, Thursdays, 2026-12-28)
  reads the Health Department's page on boonecounty.in.gov (WordPress;
  robots.txt allows all): a select of every establishment name (1,359), and
  two admin-ajax actions that take the page's nonce: `get_inspections`
  (exact name: inspection id, date and permit; the owner's and inspector's
  names in the answer are never read) and `get_inspection_pdf` (the report
  as base64, about 900 KB). The page is cached for days with a stale nonce
  in it ('nonce verification failed'), so it is asked for with a query
  string of the run's time. **About a dozen quick requests get 403s**: one
  request at a time, 2.5 s apart (`BNE_DELAY`; about 70 minutes a run), and
  a 403 stops the run ('blocked', held). Permits BCH-F ship; BCH-M (mobile)
  and BCH-T (event stands) and visits dated after today (the county typed
  some into 2027) do not. The report (read with `_hdn_lines`): name, date,
  permit, 'Establishment Address' on one line (town by `BNE_TOWNS`, else the
  ZIP's), Purpose, 'P n PF n Core n R n', then the findings table: the 410
  IAC 7-26 section, the tier and a repeat mark at the left, the section's
  title and 'Comment: <words>' in the narrative column (a finding's title is
  the lines above its 'Comment:' back to the wider gap that ends the one
  before), then the signatures and the general 'Comments:' (the inspector's
  notes, the initials signing them taken off). Each section once at the
  printed tier, 100 - 5P - 2PF - C; the findings must equal the summary's
  counts and each section must have its comment, or the report is unread
  (logged, not held). Routine visits and follow-ups ship ('Violation
  Follow-up' lowers a grade, never raises it); complaints and openings ship
  nothing; a report citing a 7-24 section is the older rule and ships
  nothing. History from `BNE_HISTORY_START` (2025-04-01, as Hendricks).
  Owner, person in charge, certified food handler, e-mail and signature
  lines are never read. Records link the search page (a report has no
  address of its own); metro Indianapolis, no point (geocoded).
  Trial of 2026-12-28 (visits since 2026-10-01, the full name sweep, 78
  minutes, no 403): 83 inspections at 75 places (72 routine, 11 follow-ups;
  A 72, B 6, C 3, F 2), 216 lines, one report whose address does not read,
  5 inspector's sentences left out. Tests: `tests/test_boone_in.py` (report PDFs built in
  the county's layout, made-up places and people).
