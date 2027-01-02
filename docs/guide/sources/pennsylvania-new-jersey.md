# Sources: Pennsylvania and New Jersey

Somerset and Camden counties NJ are in `illinois.md` (shared notes); Delaware
County PA is on Illinois's CDP reader.

- **Pennsylvania (PDA) is one ASP.NET search page; read it day by day and
  check every count.** `fetch_pennsylvania` posts a one-day search
  (`pafoodsafety.pa.gov`, 15 rows a page, `PA_SEARCH_CAP` 500 a search),
  pages the grid and opens each row's violations postback, whose citations
  must number the row's "Violation(s) N" or the inspection is unread
  (dropped, held per day and key). Rows nested under a row are its past
  inspections (`PA_PAST_ROW_RE`), not rows. A day at the cap or a row the
  layout no longer matches raises. The site also carries the inspections of
  the county and town departments that post there (Chester County, Bucks
  townships, Muhlenberg ...; the row's jurisdiction). Citations are Food
  Code sections ("3 - 501.16(A1)", PA's own "46.1201"); the tier is the Food
  Code's for that section (`_pa_code_tier`: `PA_CODE_TIERS`, then
  `CO_SECTION_TIERS` with the paragraph letter breaking ties, ~86% of
  citations), else keywords. An "Out" compliance verdict caps the score at
  79 (`PA_OUT_RISK_CAP`, like San Francisco's conditional pass; owner to
  confirm). Opening, pre-opening and plan reviews are skipped.

- **Philadelphia and Montgomery County PA are Tyler portals on the FDA form;
  score the form items.** Philadelphia (`philadelphia-pa.healthinspections.us`,
  the search.cfm template) filters on each facility's LAST inspection and
  caps a search at 100 (a capped day is re-read ZIP by ZIP); each facility
  page lists every inspection as "<item> <text>" lines on the 2013 form,
  mapped to the 2017 form's item (`fda2013_item_tier`) and its usual tier
  (`CO_ITEM_TIERS` + `FDA_FORM_EXTRA_TIERS`). Items 55+ are city ordinances
  and never score. An inspection citing nothing ships only when its full
  report's grid shows no OUT item (`_phl_report_outs`), else it is held.
  Montgomery County is the Georgia/Louisiana publicportals API (needs
  `municipality: 'ANY'`, exclusive date bounds) on the 2017 form. On both,
  the plumbing item (2013 49, 2017 51) is core unless the INSPECTOR'S words
  name backflow, a cross-connection, an air gap or sewage (the 2017 item's
  title itself says "backflow devices": judge the notes, not the title).
  Montgomery skips visits whose comments say no inspection was done and caps
  a closure at 65. Both carry `metro` 'Philadelphia'.

- **Monmouth County NJ lists each place's newest visit, and its report is a
  PDF form whose entries are all in form fields; a place whose report is a
  scan ships on the county's rating alone.** `fetch_monmouth` (`MONM_`,
  group 'Monmouth County NJ', slugs `monmouth` / `monmouthnj`, Sundays,
  2026-12-14) reads the county Health Department's search page
  (mcapps.co.monmouth.nj.us/HealthDept/RestaurantInspection.aspx, ASP.NET
  WebForms, no robots.txt). A search of every town answers nothing, so a run
  posts each of the page's 54 town options, one a second (35 list rows; the
  other towns, Long Branch, Freehold, Wall, Manalapan and more, have their
  own departments and answer "No results found."); under `MONM_MIN_ROWS`
  (2,000) establishments or `MONM_MIN_TOWNS` (28) towns raises, a town page
  whose layout does not read raises, a refused list is 'blocked'. A row is
  the name, street, the date and rating of the place's NEWEST visit
  (Satisfactory, Conditionally Satisfactory, Unsatisfactory or
  "Incomplete") and a link to `SansReports/<id>/report.pdf`: the id is the
  ESTABLISHMENT's and the county replaces the file at each later report, so
  the source is a snapshot and history builds from the runs. The file is
  asked for with If-Modified-Since (`MONM_MODIFIED_MARGIN_DAYS`, 10, before
  the window), so a week downloads only the new reports. **The report is New
  Jersey's form F-35 as a fillable PDF and nothing the inspector entered is
  in the page text**: `_pdf_form_fields` (the Monmouth section's own reader;
  the shared PDF helpers are untouched) follows the file's cross-reference
  chain (saved forms are rewritten with object streams and PNG-predicted
  xref streams) and reads only fields a page shows; hidden fields (the
  owner's name and contact) are never read. `scripts/source_qa.py`'s
  `pdf_text` reads the same shown values, or every line read "not in
  source". Four shapes (`_monm_report`): the full form with its 52-item grid
  (two in three), a one-page form with the remarks and no grid, a narrative
  form of free-text rows, and a scan or flattened print with no field (one
  in five); a pool form (the bathing code, pH and chlorine fields) ships
  nothing, nor does a pre-operational visit. No score is published: each
  form item marked OUT, or written up in the remarks, counts once at the
  usual tier of the FDA form item it stands for (Camden County's
  `CAM_ITEM_FDA` / `_cam_item_tier`; plumbing core unless the words name
  backflow), 100 - 5P - 2PF - C (`SOURCE_TIER_SCORE_SOURCES`), capped by the
  county's rating (Conditionally Satisfactory 79, Unsatisfactory 65, as
  Camden). A remark is three cells (item, N.J.A.C. 8:24 section, words) that
  inspectors fill every way: a section alone takes its item from
  `MONM_CITE_ITEMS` (counted on the county's own reports that number both),
  else `MONM_SECTION_ITEMS`; a row keyed by neither is a note. A line is
  'NN: <the inspector's words>' plus "Corrected on site." / "Repeat
  violation." from the COS box or the typed marks; a cited item with no
  words ships its plain title (`MONM_ITEM_TITLES`; the pest item in the
  registered wording, item 47 as 'Wastewater properly disposed'). The
  county's standard sentences (placard, summons and re-inspection warnings,
  `MONM_BOILER_RE`), area headings, legends, signatures, e-mail addresses,
  phone numbers and people's names never ship; a certificate holder's row
  ships as `MONM_CERT_LINE` without the name. **Pest words inside a
  negation or an entry route are written 'pests'**: "No evidence of insect
  or rodent activity was observed" is on hundreds of reports and the text
  rule reads it as a pest finding (556 false pest flags before this), so inside
  such a clause, typing slips included (`MONM_FUZZY_CUTOFF`), and inside a
  way in or a food source ("gap ... large enough to allow rodent entry",
  "potential roach food source") the pests named are written 'pests'; a
  sentence that reports anything seen of a pest is left as written. Known
  residuals (2026-12-14): a few misspelled negations and "have not
  observed ... roaches" wordings still read as findings, which Jev decides.
  **Scan-only places** (owner decision 2026-12-14): a visit whose report
  cannot be read (a scan, a form the reader does not know, no file) ships on
  the list's rating alone (`MONM_VERDICT_ONLY`), at the middle of the band
  it reads as (`MONM_VERDICT_SCORE`: Satisfactory 95, Conditionally
  Satisfactory 75, Unsatisfactory 65), with no line, linked to the file or,
  when the file is another visit's, to the search page (`SEARCH_PAGES`);
  the card, the restaurant page and `/api/v1` say so on every Monmouth place
  (`src/sourceNotes.js`). `_monm_plan` decides what a row and its file stand
  for: a report within `MONM_DATE_SLACK_DAYS` (7) of the listed day is the
  listed visit (the worse of the two ratings), an earlier report in a file
  written after the listed day is the listed entry under its own day, an
  older or a later report ships as itself beside the listed visit on its
  rating, and a listed visit with no report of its own waits
  `MONM_GRACE_DAYS` (14) before shipping on its rating. The source's
  freshness entry remembers the reports shipped whole (`detailed`, by day,
  `MONM_MEMORY_DAYS` 75), so a file later replaced by a scan never turns a
  graded visit back into its rating. The town is the list's town; the ZIP
  the report's, else the town's one ZIP (`MONM_TOWN_ZIPS`, with
  `MONM_TOWN_ALT_ZIPS` for the post offices next door; townships that span
  several ZIPs have none). The list has no type: notes typed into a name
  ('(Summer)', '(2x/yr ...)') are cut, the racetrack's stands, P.O. boxes,
  school and league stands, swim clubs, camps, trucks, shops, pharmacies
  and fuel stations go by name or address, liquor stores, fire houses,
  congregations and community centres unless a food word or a kind is
  named; schools, child care, hospitals and care homes ship tagged
  (`MONM_KINDS`). A report that answers no file ships the rating after the
  grace days; one that does not download holds its listed day;
  `MONM_OUTAGE_MIN` (12) requests failing in a row, the deadline or a block
  hold the window start, not counted. Every run ships `MONM_REREAD_DAYS`
  (35) back, from `MONM_HISTORY_START` (2025-01-01). No point (geocoded),
  `metro` ''. Trial over the whole site's files (list of 2026-12-13): 2,343
  inspections at 2,261 places; 1,839 graded on their reports (A 1,622, B
  171, C 44, F 2) and 504 on the rating alone at 422 places (A 461, C 43);
  247 school, child care, hospital and care kitchens; a weekly run after it
  downloaded 351 files and shipped 235. Tests: `tests/test_monmouth.py`
  (PDF forms and pages built in the site's layout, made-up places).

- **Sussex County NJ lists every facility at once and keeps each place's
  last three visits.** `fetch_sussex_nj` (`SSX_`, group 'Sussex County NJ',
  slugs `sussexnj` / `newtonnj` / `spartanj`, Sundays, 2026-12-28) reads
  nj.healthinspections.us/sussex (no robots.txt), the vendor's older layout
  of Camden County's site. Its date search ignores the dates and lists all
  1,897 facilities, ten a page (about 190 pages, 1.8 s each), with each
  one's last inspection; a run opens the facility pages whose last visit is
  in the window (the last three visits, date, rating and report id) and then
  the reports. The report is New Jersey's form F-35 in another layout: the
  header's Type ('Inspection Routine', 'Inspection Follow-Up', 'Inspection
  Field Investigation'), the rating, a grid with check images (an 'R' in the
  OUT box is a repeat) and a row per item with its N.J.A.C. 8:24 section and
  "Comments:". Graded as Camden's (`CAM_ITEM_FDA`, `_cam_item_tier`, capped
  by the rating, Conditionally Satisfactory 79, Unsatisfactory 65); an item
  marked OUT, or COS (corrected on site) alone, is cited, and one with no
  comment ships its form title. A comment under an item in compliance (IN,
  N.O.) is a note, not counted; items 1 and 2 (the person in charge, the
  certified manager) name people, so their remarks are dropped. The
  report's closing Comments box (the inspector's general remarks: "a deep
  clean of facility must be conducted", the dish machine's readings) ships
  a note per line since the audit of 2026-12-28 (`SSX_GENERAL_RE`); a line
  about a certificate, a manager or the person in charge names someone and
  is left out (`SSX_GENERAL_PERSON_RE`). Routine visits and
  follow-ups ship (a follow-up lowers a grade, never raises it); a field
  investigation (a complaint) does not. **One reader at a time**
  (`SSX_WORKERS` 1): the server answers 503 to a second reader at times,
  and more often to the DineScores user agent than to the Chrome one the
  vendor readers share (`_lake_get`). The list has no permit type: names
  that are not food businesses go as Lake County's do (`_lake_ships`). A
  facility page that does not read holds the window start; a report that
  does not read holds its day. History: the last three visits since
  `SSX_HISTORY_START` (2024-01-01); every run rereads `SSX_REREAD_DAYS`
  (14). No point (geocoded), `metro` ''. Trial over visits of 2026-09-01 to
  12-27: 231 inspections at 211 places (A 208, B 9, C 13, F 1; 210 routine,
  21 follow-ups; 16 pre-operational visits and 1 field investigation left
  out); 8 reports did not read then (remarks under items in compliance,
  items marked COS alone) and read since (A 6, B 1, C 1). Tests:
  `tests/test_sussex_nj.py` (pages built in the site's layout, made-up
  places).

- **Burlington County NJ is the county's own list by date and a report PDF
  per inspection; the server's error page is asked for again.**
  `fetch_burlington_nj` (`BCNJ_`, group 'Burlington County NJ', slugs
  `burlingtonnj` / `burlingtoncountynj` / `mountlaurelnj` / `bcnj`, Sundays,
  2026-12-28) reads bcnj.co.burlington.nj.us/Views/HealthInspections/ (no
  robots.txt; "Updated each Monday"), a host apart from the county's main
  site: the county stood on the dead-ends list as posting nothing until the
  Association of Food and Drug Officials' directory of inspection sites
  named the page (afdo.org/resources/online-inspection-reports: check it
  before calling a county closed). The list is a DevExpress grid holding
  EVERY program's inspections (food, pools, body art, mobile vendors), 50
  rows a page. A form post with a start and an end date lists start <= day
  < end (**the end day is not included**), three days at a time
  (`BCNJ_CHUNK_DAYS`); when the pager counts more rows than the page drew,
  the grid's own page-size request (a WebForms callback,
  `BCNJ_PAGE_SIZE_CALL`, sent with that page's `callbackState`) answers up
  to 200, a window past 200 is split in two, and the rows read must equal
  the pager's count or the window is held. `Report?id=` builds the
  inspection's PDF on request (about four seconds; text, read by
  `_oc_pdf_text_rows` with a y tolerance of 4.5, so a box drawn 3 points
  off its item stays on its row). Only the RISK-BASED INSPECTION REPORT
  ships; another program's form is skipped by its title. It is New Jersey's
  retail food form: items 1-24 (IN / OUT / N.O. / N/A / COS / REPEAT boxes)
  and 25-53 (OUT / COS / REPEAT), a checked box taken to the nearest column
  heading; "Additional Remarks" (a remark whose box is empty was not
  chosen); and the "Fail Notes Summary", a row per N.J.A.C. 8:24 section
  with the inspector's words under each cited item. Graded as Camden's
  (`_cam_record`, `CAM_ITEM_FDA`, capped by the result: Conditionally
  Satisfactory 79, Unsatisfactory 65). **"Satisfactory with Recall" is the
  county's Satisfactory with a return visit booked for the items cited: no
  cap, and its items count as on any report** (`BCNJ_RATINGS`; `results`
  keeps the county's words). Reasons Annual, Re-inspection and Recall ship
  (a recall's type reads 'Recall (re-check)' so the site's follow-up rule
  knows it: a follow-up lowers a grade, never raises it); Pre-opening and
  any other reason is skipped. An item marked out with no fail note ships
  its form title; a fail note under an item in compliance is a note that
  costs nothing, and is dropped on items 1 and 2 (the person in charge, the
  certified manager), where it names them. **The report prints people's
  names** (the inspector after "REHS:", the business owner, the certified
  manager): the reader takes only the date, the reason, the result, the
  grid, the remarks and the fail notes, and the source is in
  `STRICT_NAME_SOURCES`. The server answers a report with its error page
  now and then (9 of 56 on 2026-12-28, each read on a second ask three
  seconds later): `_bcnj_fetch_report` asks up to `BCNJ_TRIES` (3) times,
  one reader, and a report still unread holds its day. **The report server
  also goes down for hours at a time while the list still answers**
  (2026-12-28, about 09:00 to 12:00 UTC at least: every report its "A system
  error has occurred" page after 46 seconds; the first load asked for an
  hour, three tries a report, and read none of 324). After `BCNJ_DOWN_RUN`
  (5) reports in a row that the server would not give, the reader stops
  asking: the run's reports and the rest are held uncounted
  (`BCNJ_DOWN_WHY`), the group's status is an error, and what was read
  before ships. Before queueing a history load, open one `Report?id=` by
  hand; a load into a down server only spends its lane. The list has no
  permit type: names that are not food businesses go as Lake County's do
  (`_lake_ships`), and a row with no street (a mobile vendor) is skipped.
  History from `BCNJ_HISTORY_START` (2025-01-01; the list goes back to 2019
  at least): about 3,400 rows a year at five seconds a report, so load half
  a year a lane run; every run rereads `BCNJ_REREAD_DAYS` (21). No point
  (geocoded), `metro` ''. Trial over December 2026: 160 rows listed, 129
  inspections at 129 places shipped (15 not food businesses by name, 6
  mobile vendors, 4 pools, 3 body art, 3 pre-opening; none unread): by the
  form A 97, B 10, C 22, and the sitewide pest rule makes two of them an F
  (rodent droppings). Its lines go through the strict names net
  (`STRICT_NAME_SOURCES`; 15 of 376 lines changed before the form's
  abbreviations and the county's towns went on `STRICT_NAME_PLAIN`, 3
  after). The trial found a manager written 'First Beach': the net marked
  the first name and kept the surname, a plain word, so `strict_unname` now
  takes a Title-case word the Census surname list holds with the mark before
  it (`STRICT_NAME_TAIL_RE`; not what a street, a town or a firm ends in:
  `STRICT_NAME_TAIL_KEEP`), for every strict source. Tests:
  `tests/test_burlington_nj.py` (list pages and report text built in the
  site's layout, made-up places and people).

- **Erie County PA publishes a thirty-day table of counts and nothing
  else it lets a crawler read.** `fetch_erie_pa` (`ERPA_`: `ERNY_` is Erie
  County NY; group 'Erie County PA', slugs `eriepa` / `eriecountypa`,
  Sundays, 2026-12-24). The county inspects its own 1,600 food facilities;
  the PDA's statewide site names it and carries none of its places, and its
  own search page answers an error. Its "Food Facility Inspection Reports"
  page (eriecountypa.gov) is an OpenGov dashboard, read from the report's
  own API (controlpanel.opengov.com/api/reporting_service/v2; robots.txt
  allows it; no session): the saved view named "Last 30 Days" gives a
  configuration, which is posted back for the table's rows
  (`queries/detailTable`, `ERPA_PAGE_SIZE` a page) and for its row count,
  which must be the rows read. A row is the date, the establishment,
  'street, MUNICIPALITY, PA zip', IN or OUT of compliance, the number of
  violations, the number of risk factor violations and the purpose. Each
  inspection's full report is on the county's permitting site
  (eriecountypa.viewpointcloud.com), whose robots.txt disallows every
  robot: never read, so no finding ships and the card links that site
  (`src/detailsRequest.js`, 'online'). No score is published: 100 - 5 per
  risk factor violation - 1 per other violation
  (`SOURCE_TIER_SCORE_SOURCES`; Maine's and Erie County NY's rule for a
  source that publishes two kinds). OUT is not a verdict of its own (every
  sampled visit with a risk factor violation is OUT and no other is), so it
  caps nothing and goes to `results` with the counts. Regular inspections
  ship graded; a Follow-Up that is IN with no violation left is the
  `violations_corrected` follow-up (it links the county's page:
  `FOLLOWUP_DATASET_URLS`, functions/_lib/followups.js, `SEARCH_PAGES`);
  other follow-ups, Opening and complaint visits ship nothing. The town is
  the ZIP's postal town (a 165xx ZIP is Erie: Millcreek, Summit and
  Harborcreek townships are Erie addresses; `ERPA_ZIP_TOWNS`), else the
  municipality without 'City', 'Twp' or 'Boro'. No facility type: fuel,
  convenience and dollar stores go by name (`_achd_name_out`), schools,
  hospitals and care homes ship tagged; the trade name after 'DBA' ships.
  `source_id` hashes name, address, day and purpose; a visit listed twice
  ships once, the worse row. The table holds thirty days and no more, so a
  missed month is lost: every run reads it whole (`ERPA_REREAD_DAYS` 35)
  and history builds from the runs. Nothing is held; a table under
  `ERPA_MIN_ROWS`, a missing column, a count that is not the rows read or a
  fifth of the rows unread raises; a 401 / 403 is 'blocked'. First read
  (2026-12-24, 163 rows): 109 graded visits (A 106, B 1, C 1, F 1) and 14
  corrected follow-ups; 9 openings, 6 open follow-ups and 24 stores by name
  left out. Tests: `tests/test_erie_pa.py`.

- **Allegheny County PA (Pittsburgh) files one report PDF per inspection on
  Accela; the county's High / Medium / Low risk marks are the tiers and its
  placard caps.** `fetch_allegheny` (`ACHD_`, group 'Allegheny County PA',
  slugs `allegheny` / `pittsburgh` / `alleghenypa`, Wednesdays, 2026-12-22)
  reads the Health Department's Accela Citizen Access site
  (aca-prod.accela.com/ALLEGHENYCO, no robots.txt), where the county moved
  its food program in August 2025; the PDA's statewide source never covered
  the county, and before this only placards were public (WPRDC). Like
  Denver, a permit page asked cold answers a Cloudflare challenge and a
  session that opened the public search page first is served, so every
  session starts there and a challenge stops the run as 'blocked' (never
  retried around; `_dnv_check`). No date filter: a run takes the permit
  search's own CSV export ('EnvHealth/Food Retail/Food Facility/Permit',
  13,246 permits on 2026-12-22, all 'Permanent Food Facility Permit'; the
  search's default date range must be emptied or it keeps three years),
  opens each permit that can have a report in the window (Active, About to
  Expire, or any status but Withdrawn whose permit expires on or after the
  window start; names the Indiana rules leave out are not opened, with a
  restaurant word keeping 'The Church Brew Works'), lists its attachments
  (five a page in upload order: a permit with more is sorted newest first
  by two clicks on the date header and paged back to the window start) and
  downloads the 'FoodSafety_Inspection_Report_567_[DIT_]<YYYYMMDD>_<HHMMSS>.pdf'
  files stamped in the window (about 7,300 permits for a history window,
  an hour a run at `ACHD_WORKERS` 5). A short permit number ('810') answers
  a list of the permits it starts; the exact one is opened. The migrated
  'FPREP_<permit>_<MMYYYY>_...' reports of 2020-2025 are Oracle Reports PDFs
  with ASCII85 streams the shared reader does not read: not read (a history
  reader of their own is possible). The report: page 1's header (Client ID,
  Client Name, Address, City, Zip, Inspection Date, Purpose, Category Code,
  Class; the Inspector is never read) and the county's 33 Food Safety
  Assessment Categories, each with an X under its status (Diamond, S, NA,
  NO, V) and, when violated, under one or more risks (High, Med., Low,
  Imminent), with a totals row per section; page 2 on, the placard
  (Inspected & Permitted, Follow Up Required, Consumer Alert, Ordered to
  Close; the Contact, a person, is never read), a block per violated
  category (typed '*HIGH RISK*' headings over the inspector's '-' bullets,
  the county's code numbers, its standard Corrective Action, never shipped)
  and Satisfactory / Exceptional Observations and General Comments. A
  report is read only when its blocks are exactly the categories marked V
  and each section's V and risk totals are the marks counted (64 of 66
  sampled; the other two printed no date and no inspection number, not
  finished reports); else it is logged, never held. One that does not
  download holds its day. Scoring (no score published): the county's own
  risks, High (and Imminent) priority, Medium priority foundation, Low (or a
  V with no risk, 'Administrative') core, each violated category once per
  risk it is marked with, 100 - 5P - 2PF - C (`SOURCE_TIER_SCORE_SOURCES`).
  The placard caps (the settled placard rule): Consumer Alert 79 (high or
  medium risk violations remaining or recurring, ten days to correct),
  Ordered to Close 65 unless the report names a fire or building work and
  no pest or sewage (`CCEH_NOT_HEALTH_RE`); Follow Up Required caps nothing.
  Comprehensive inspections ship graded, and any visit that posts a
  Consumer Alert or closes the place (the closure usually comes on the
  re-inspection ten days after an alert). A green re-inspection within
  `CCEH_STILL_CLOSED_DAYS` of a closure is the `cleared_to_reopen`
  follow-up; a green re-inspection with nothing marked V is the
  `violations_corrected` follow-up (both link the permit search:
  `FOLLOWUP_DATASET_URLS`, functions/_lib/followups.js, `SEARCH_PAGES`);
  other re-inspections, complaint, service request, consultation, change of
  ownership and pre-operational visits ship nothing. A line is '<category>:
  <bullet>' ('>' sub-points join it, a leading county code number is cut,
  "Repeat violation." for '*REPEAT VIOLATION*') at the risk heading it sits
  under; a violated category with no bullet ships its title (pest and sewage
  in the registered wording). People become 'staff' and a clause giving a
  phone or e-mail goes (`_achd_words`). The observation sections ship as
  inspector's notes without the placard instructions and the department's
  demands ('must', 'shall', 'Remove all mice ...', which would otherwise
  read as a pest finding). Scope: the header's Class must be 3 or 4 (the
  county's classes 1 and 2 handle packaged food only); pool snack bars and
  the like go by category; 'Child Food Service' ships as child care unless
  the name is a library, park or church site (summer meals), 'Hospitals,
  Other Institutions' as a hospital or care home by name, else nothing;
  school kitchens ship tagged. The place is the permit's own name and
  address (the export's 'street TOWN PA zip' cut at the report's City),
  which every report of the permit shares (a report can type the address
  another way: 'E Warrington' / 'Warrington', '5102 Baum' / '5102 Baum
  Blvd'), with the county's suffix abbreviations spelled out (AV Ave, BO
  Blvd, HI Hwy, PI Pike, WA Way, VI Vlg; `_achd_street`). The town is the
  postal City, never the Municipality. `metro` 'Pittsburgh', no point
  (geocoded). Some permits carry the county's older reports in the new
  layout, filed after the move (one place's visits from 1992 to 2015): they
  ship as history. Two of them are dated before 2000, which no records file
  can hold, and the second history chunk's data.js re-merge after a conflict
  failed on them (2026-12-23); since then `main()` drops any record whose
  date `sane_inspection_date` refuses (before 2000, or not a date), as it
  drops one dated after tomorrow. Every run re-reads `ACHD_REREAD_DAYS` (30) of report stamps;
  history from `ACHD_HISTORY_START` (2025-08-01). Sample (66 reports: 70
  random permits plus five reports the county posts on its alerts page,
  2025-08 to 2026-12): 38 shipped, A 19, B 8, C 8, F 3 (two by score, one
  closure), four Consumer Alerts; 10 from packaged-food-only permits. Tests:
  `tests/test_allegheny.py` (rows in the PDF reader's shape, made-up places).
