# Sources: Houston, the Gulf coast and East Texas

Bell County (Killeen, Temple) is here, in Victoria County's note, and
Greenville in Rosenberg's. Nacogdoches is in `texas-dfw.md` (Rowlett's note).
Fort Bend, Orange County TX, Tyler and Jasper-Newton are MyHealthDepartment
tenants (`../myhealthdepartment.md`).

- **Harris County's search field trails its inspection lists.** HCPH's
  `lastCompletedInspectionDate` stays stuck on an earlier visit for ~2% of
  establishments (visits 5-11 days later never reflected, months on; probed
  2026-11-03 over 390 establishments), so `fetch_harris` reads every window
  from `HARRIS_LC_LAG_DAYS` (28) before its start, search filter and kept
  inspections alike — do not optimise the margin away; an unreflected visit
  more than ~28 days after the previous reflected one is still missed until
  the next reflected inspection. Only ACTIVE permits are searchable (a 404
  inspection list is skipped and held; closed places' history is
  unreachable). A score of 100 has no OUT items, so its item list is not
  requested. 'Permitting' is the annual permit inspection of an operating
  place, not the pre-opening visit, and ships. The county's score sits 2
  points above 100 − demerits on ~1.5% of inspections (county score kept).
  metro is '' like `fetch_houston`'s records: set both to 'Houston' together
  or neither.

- **Houston is read from the health department's Hedgerow portal since
  2026-12-27; the Tyler search's reader is off the weekly list, and its copy
  of a visit is replaced, never kept beside the portal's.** The department
  left houston-tx.healthinspections.us (`fetch_houston`, slug `houston`,
  label 'Houston Health Dept': newest visit 2026-11-24, every search empty
  since) for hhd-portal-prod.hedgerowsoftware.com (`fetch_houston_portal`,
  `HH_PORTALS['houstonhh']`, slugs `houstonportal` / `houstonhh`, Sundays,
  label 'Houston Health Department', prefix `hhd_`, `metro` ''). Never run
  `houston` and `houstonportal` in the same period. What differs from the
  family's other tenants (the section comment above `HOU_PLACES_PATH`):
  the list holds a row per grease trap ('<name> - Grease Trap', 11,195 of
  24,670) and enforcement files ('ILLEGAL ESTABLISHMENT OPERATION'), left
  out by name (`HOU_NOT_FOOD_RE`); only the new system's visits ship
  ('Routine', 'Re-inspection', 'Complaint', 'Change of Ownership', from
  2026-11-17): the visits migrated from the old system ('Routine
  Inspection (001)' ...) carry an EMPTY checklist, their findings are the
  stored `hou_` rows. No score is published (hazardScore reads 0 on visits
  citing 13 items), so risk is 100 - 5P - 2PF - C over the department's own
  severities, as the old reader computed it. criticalInfractionCount is 0
  on visits citing Priority items (`'count_fields': ()`), so an empty
  checklist is clean only with a hazardScore of 0 and no re-inspection
  within 14 days (`empty_needs_zero_score`). **The place**: `_hou_place`
  (the config's `place_fn`) gives a row the old reader's name, street and
  town (always 'Houston') and, where its `_kkm_key` is a stored place's,
  that place's spelling (`data/houston_places.json`, 19,190 of 20,065
  stored places; under `HOU_PLACES_MIN` stops the group). The API answers
  5,000 places a town, so Houston's table was built with `scripts/
  place_table.py --bbox` (the box read in 0.05-degree cells); a place with
  no pin was not in it and ships under the portal's spelling, and the
  Saturday merge folds such pairs once both feeds hold one visit
  (`SUCCESSORS`). **The visit**: `'supersedes': 'hou_'` (the Hedgerow
  reader passes it on like the MHD one). A point published with under four
  decimals (`coord_min_decimals`: 3,200 rows round to a kilometre) ships
  no pin, or it would replace a stored one; the geocoder places it.
  **Staff names come out of the inspectors' comments** (2026-12-28): the
  first month named about 15 people in 13 of 2,756 comments ("employee
  (<name>)", "Person in charge (PIC) <name>", "certificates (<name>,
  <name>)"), none of which the sitewide scrub caught (it wants a clue right
  beside a name). The observation and location (never the form's title)
  pass through `_hou_unname` (the config's `comment_fn`, a hook of
  `_hh_violations`; `_hh_strict_unname` does the work): the sitewide scrub,
  a first name with a last initial ("<name> V,"), then the strict net
  `mark_unknown_names(..., HOU_PLAIN_WORDS)`, where a word in capitals stays
  when the Census lists lack it and it has four letters or fewer or is one
  slip from a plain word (NOT `scanned`, which lets a typed six-letter
  name one slip from a word through), then `_hou_name_lists`: a bracket
  of short items with one marked has them all marked ("(<name>, German,
  <name>)"). On that month it changed the 14 comments with a name and
  nothing else; a brand, street or typing slip it does not know reads
  '[name]' (Mae Ploy curry paste: first names that are brands stay off
  `HOU_PLAIN_WORDS`). **Wichita Falls** (`_wfalls_unname`,
  `WFALLS_PLAIN_WORDS`, the same hook) since 2026-12-28 too: about 40
  people in 45 of its 4,473 stored comments since 2024-08 ("Employees <a>,
  <b>, <c> could not provide", "UPDATE: <name> via phone stated"). The
  other portal tenants sampled that day (Pima, Lubbock, Mesquite, Alameda,
  Kent, Lincoln, Southwest District ID; 120 places each) showed none. Tests:
  `python3 -m unittest tests.test_houston_portal`.

- **Corpus Christi (InspectHub) has two page shapes that are read and
  skipped, never held:** a food visit with no Score line, and a score
  printed with "violation information is not available" (holding a shape
  that never changes would pin every window). An unpublished id answers 200
  with no name and IS held. The listing row, the page's Score line and 100
  − the item points must agree. No page carries a town: every record is
  'Corpus Christi' (Port Aransas and Robstown included), which is why about
  a fifth do not geocode.

- **Beaumont TX is a case layer plus one Texas-form report PDF per case;
  the city's score ships.** `fetch_beaumont` (`BMT_`, group 'Beaumont TX',
  slug `beaumont`, Sundays, 2026-12-11) reads the city's ArcGIS layer
  (`BMT_LAYER`, gis.beaumonttexas.gov `FoodEstablishmentInspections`; the
  survey's `Beaumont_Health_Inspection_Results` service is gone): one row
  per Cityworks case (EHI<year>-<n>) with the permit, its asset name
  (`LOCATION`, the store's name every permit shares), the date (local wall
  time stored as UTC: read as UTC, never shifted), the 0-100 score and
  letter, a point and the report link (cityworks.beaumonttexas.gov
  attachments, served to a cloud container). Rows repeat per case (joins):
  deduped on the case, the row with a `LOCATION` first. The layer is close
  to a snapshot of each permit's latest visit (892 cases on 2026-12-11), so
  it is read whole and reports are opened for the cases in the window
  (`BMT_REREAD_DAYS` 45 back); history builds from the runs. The report's
  fonts are subset TrueType with ToUnicode maps, which
  `_oc_pdf_text_rows(simple_tounicode=True)` reads (off by default for every
  other PDF source); runs join with '' (the strings carry their spaces).
  Each TFER item sits under its '3 / 2 / 1 Point Demerit' section marked IN,
  OUT, COS, R (a repeat, cited) or NA / NO; a mark with no item title under
  it counts at its section's points and ships with no item number. A
  report is read only when its case, score and date are the layer's, every
  item sits in its own section and the cited points are 100 - score (and
  the printed total); else unread, dropped, never held (the next run
  re-reads 45 days). The score is the city's (`SOURCE_TIER_SOURCES`), the
  section only labels the line. The line is 'NN: <what was seen>' with the
  TFER citation and pasted rule cut (`BMT_RULE_RE`) and the sentences that
  only say what the code wants after 'Corrective action:'; a manager's name
  on item 21 is cut (`BMT_PIC_NAME_RE`). Words under items marked IN
  (temperatures, sanitizer readings) ship as notes, without standard
  reminders and 'No violations to report'. No town is printed (every
  record is Beaumont) and the ZIP only sometimes; the street is the
  address's first part. Cases with no report link (147, mostly places last
  inspected before 2025) and 'CLOSURE' cases (4 in 2025, no report, no
  reason) ship nothing; mobile units, commissaries, the stadium and
  institutions go by name. Three cases link another case's report and one
  a report dated nine days earlier: unread, and a note on the report row,
  not a red run (`mislinked`); any other unread report is an error. First
  read (whole layer, 2026-12-11): 734 inspections, 541 places (87 with no
  point in the layer); A 653, B 69, C 5, F 7 (every F a recorded live roach
  or rodent droppings line; the C's three by score and two pest caps, roach
  carcasses and ants). Tests: `tests/test_beaumont.py`.

- **Bell County and Victoria County TX publish one PDF a week, the same
  Access report; the county's score ships.** `_acr_report` (group 'Bell
  County TX', slug `bellcounty`; 'Victoria County TX', slug
  `victoriacounty`; Sundays, 2026-12-11) reads 'Inspections Between
  (inclusive): <from> and <to>', a bold city heading, each establishment
  (name, street, ZIP; Bell's 2026 layout prints the score on the name row
  and the street below), each visit (bold date, type, score), the
  inspector's numbered narrative and the cited items as '<title> -
  <points>' (x >= 48). The form is told by the titles (`_acr_form`): Bell
  printed the Texas 47-item form (3 / 2 / 1 points) until April 2026 and the
  FDA form (2 / 1) since; Victoria the Texas form. Bell's score is 0-100 and
  must equal 100 - the item points, Victoria's is demerits and must equal
  them; a visit that does not add up is unread (logged, never held: the
  next week's report is another file; more than 20% unread raises). Bell's
  permit visits with 0 and nothing cited are not scored, follow-ups print
  no score: neither ships. Routine, Permit and change-of-owner visits ship.
  A visit printed across two pages or two files ships once. Lines are 'NN:
  <the inspector's words for that item>' (the narrative's item numbers;
  Bell's 2026 reports carry old numbers as "Converted to NN"), else the
  item's title (pest and sewage in the registered wording). Words for
  items not cited, temperatures and remarks ship as notes; "From previous
  inspection" items marked Corrected / OK are notes ("corrected"), never
  the words of today's citation, and an unnumbered paragraph under "From
  today:" is the words of the one cited item still without any. Some
  inspectors double-space (15.7 points): `ACR_DOUBLE_SPACE_MAX` keeps those
  lines one paragraph. Bell's names lose the town or its initials after a
  dash ('Wingstop #11- Killeen', 'Starbucks - HH'), a "- Closed 2026" note
  and its filing codes ('9P 4R'); warehouses, shelters, trucks and event
  vendors (a 'Bell County' street) go by name, schools, child care and
  care homes ship tagged. **Bell** (`fetch_bell_county`): every report is
  linked from the district's inspections page with an upload stamp
  (`?t=YYYYMMDD...`); a run reads the reports uploaded from a week before
  its window (`BELL_HISTORY_START` 2024-07-01 is the first). A report that
  does not download holds the window at a week before its upload. The
  Hat Creek Burger Co visit of 2026-10-15 prints 94 over items worth 8: the
  county's own slip, left unread. **Some weeks are linked at the site
  root** since the page's 2026-12-15 update
  (`bellcountyhealth.org/Dec 6 thru Dec 12 26.pdf`, a 302 to
  `cms3.revize.com/revize/bellcountyhealthtx/`), not under
  `/Documents/Environmental Health/Retail Food/`: `BELL_LINK_RE` reads
  both, and a file name linked twice is read once, at its newest upload.
  Until 2026-12-27 it read only the folder, and the newest stored day sat at
  2026-11-20 (Nov 1-7, Nov 22-28, Nov 29 - Dec 5 and Dec 6-12 missed). The
  file named "Nov 29 thru Dec 5 26" is a copy of Nov 22-28 (same bytes,
  checked 2026-12-27), so that week is not posted yet. **Victoria** (`fetch_victoria_county`):
  the Document Center's folder listing is served from `/Admin/`, which
  robots.txt keeps crawlers out of, so reports are found by document id:
  `/DocumentCenter/View/<id>` answers a 301 to '<id>/<title>' (weekly
  titles like 'November-12---November-18-PDF', `VIC_REPORT_SLUG_RE`), one
  request every 10 seconds (the site's Crawl-delay). A run asks ids from
  `doc_scan_from` in the freshness file (default `VIC_SCAN_FLOOR` 2929, the
  week of 2026-10-22) until 30 missing ids in a row; a history read
  (since_date before 2026-10-22) also walks down from 2928 until a report
  ends before since_date, resuming at `history_walk_at` when the deadline
  cuts it (about 15 ids a week, so a year is about two hours). Every report
  found ships all its visits. Samples: Bell, six weeks (2024-07 on the Texas
  form, 2026-09 and 10 on the FDA form): 266 inspections, every score
  reproduced but one; Victoria, three weeks: 45 inspections. Tests:
  `tests/test_texas_weekly_reports.py`.

- **San Patricio County TX posts Bell and Victoria's report once a month,
  and replaces it.** `fetch_san_patricio` (`SPC_`, group 'San Patricio
  County TX', slug `sanpatricio`, Sundays, 2026-12-12) reads the county's
  Environmental Health page (sanpatriciocountytx.gov/page/
  health.environmental; the site has no robots.txt) for the link named
  "Restaurant Scores" (a file named '<Year> <Month> Newspaper Report.pdf',
  `_spc_links`) and reads it with `_acr_report`: the Texas 47-item form, the
  demerit total printed as the score, a bold city heading over each town.
  The county replaces the file each month (October's posted 11/5) and the
  old name then answers an empty page, so every run ships every routine
  visit in the one linked report whatever the window, and history builds
  from the runs (only June 2026 is in the Wayback Machine, not read). The
  records link the health page (`SEARCH_PAGES`), not the file. Routine
  visits only (`ship_type_re` in the site dict, which `_acr_ships` now
  reads; Bell and Victoria keep `ACR_SHIP_TYPE_RE`): a 'Permit' visit
  there is the pre-opening inspection ("Initial inspection ... Firm good to
  open", 0 demerits) and a complaint follow-up reports on one thing. The
  report has no inspector's words for routine visits, so a line is the
  item's title (the pest item in the registered wording, no F). A Migrant
  and Seasonal Head Start (MSHS) and a rehabilitation centre are tagged by
  `SPC_KINDS`. A report that does not download turns the group red (no
  hold: the window does not choose what is read). First read (October
  2026): 44 visits, 40 shipped (two dollar stores, a pre-opening visit and
  a complaint follow-up left out), A 33, B 5, C 2. Tests:
  `tests/test_san_patricio.py` (a synthetic report).

- **Hardin County TX posts one free-text PDF a month: a paragraph per
  inspection, the county's score in the words, no day.** `fetch_hardin`
  (`HDN_`, group 'Hardin County TX', slug `hardincounty`, Sundays,
  2026-12-12) reads Hardin County Health Services' Health Inspections page
  (www.hardincountytx.gov/page/Health.Inspections, no robots.txt) for the
  report links (`/upload/page/0130/<file>.pdf`; the month and year are read
  from the file name, `_hdn_reports`), then the reports whose month ends in
  the window (from January 2025; never later than `HDN_REREAD_DAYS`, 75,
  ago). Each report is a Word print typed four ways over the months
  (bulleted 2025 paragraphs with the findings as a comma list, sentences
  from August 2025, no bullets from March 2026, the findings as indented
  bullets from September 2026): '<name> – <street>, <town>[, TX] – Earned a
  score of N. <the inspector's findings>' ('Scored a 96', 'earned a perfect
  score of 100'). `_hdn_lines` joins Sugar Land's runs (`_sgl_page_runs`)
  into lines and maps a font's WinAnsi bytes 0x80-0x9f to cp1252 when it
  has no ToUnicode map; `_hdn_entries` groups lines into paragraphs (a
  bullet, a blank line or a head line '<name> – <number>' starts one; an
  indented bullet is a finding, or a later re-inspection's score: 'A
  reinspection was conducted at a later date ... 98' ships as its own
  Re-Inspection record). A paragraph needs exactly one score; none or two
  is skipped and counted. The report ends with the department's staff
  names, titles, e-mail addresses and phone: a block holding an e-mail
  address or a phone number is never read, e-mail addresses are cut from
  findings, and the records link the county's page, never the file (file
  names carry a staff name; `SEARCH_PAGES`). The town is the address's
  last town word (`HDN_TOWNS`, its ZIP the town's; 'Batson Prairie Rd' is
  a street), 'LHS' is Lumberton. A paragraph with no town or no street
  takes it from another paragraph (same house number and street, or the
  one place of that name); with none or two it is skipped. Store
  departments ('produce dept - 100') are the store; '(Re-Inspection)'
  makes a re-inspection. 'Imminent Health Hazard Closure' caps at 65 and
  ships 'Closed' (at 65 when no score is printed), unless it is a fire or
  building closure with no hazard (`CCEH_NOT_HEALTH_RE`); a door's "proper
  closure" is not one. A paragraph printed twice ships once. A place's
  spellings across months (one town and house number, names alike,
  `_hdn_same_place`: 'Soda Go' / 'SodaGo', two schools of one level) take
  the newest month's name and street. Records are dated on the month's
  last day (today if sooner) and `src/datePrecision.js` shows the month
  alone. The score ships as the county's (`SOURCE_TIER_SOURCES`); the
  findings are the inspector's words split into sentences, so recorded
  droppings reach the text rule. Commissaries, hotels, food trucks, ball
  park concessions and the shops `_citytbl_name_ships` drops go by name
  (a curly apostrophe is straightened first: Church's Chicken is not a
  church); schools, child care and care homes ship tagged (`HDN_KINDS`).
  No point (geocoded), `metro` ''. A report that does not download or reads
  no paragraph holds its month and turns the group red; fewer than
  `HDN_MIN_LINKS` (6) reports linked raises. First read (21 reports,
  January 2025 to September 2026): 503 inspections at 250 places, A 451,
  B 40, C 9, F 3 (by score); 107 school, child care or care home kitchens.
  Tests: `tests/test_hardin.py` (synthetic PDFs, made-up places).

- **Sealy TX posts its inspector's findings as weekly press releases; most
  visits before February 2026 print no street.** `fetch_sealy` (`SLY_`,
  group 'Sealy TX', slug `sealy`, Sundays, 2026-12-12) reads the Planning &
  Community Development page's '<year> Health Inspection Reports' links
  ('PRESS RELEASE - Health Inspections MM.DD.YY.pdf', about 80 since
  January 2024, every run, two seconds apart). The 2024 and 2025 links go
  through '../planning_development/' and answer 403 unless the dot segment
  is resolved (`_sly_url`). Three layouts: a numbered paragraph per visit
  ('Sonic – 10/21/25 – 1. Very clean and organized. Grade – 100'), the same
  with the street in brackets (from February 2026), and a table (Date,
  Business, Address, Score, Report, re-inspection date, case closed; from
  October 2026), read with `_hdn_lines(with_runs=True)`. The city's 0-100
  score ships as it is (`SOURCE_TIER_SOURCES`); the report is split into
  sentences, each a line, so droppings or sewage reach the text rule;
  'clean and organized', 'back open' and a fixed item are no finding, and
  '(COS)' reads "corrected on site". A re-inspection inside a paragraph
  ('** Chicken Express dining area is open – 2/4/26 – ... Grade – 99') is
  its own 'Re-Inspection' visit; one with no date is skipped. A closure
  ('Closed Grade - 0', 'Store closed – 0', or a closure with no score) caps
  at 65, unless it is a fire or building closure with no hazard
  (`CCEH_NOT_HEALTH_RE`, then nothing ships); a 0 naming no closure and a
  pre-opening 'ready to open' visit ship nothing. A visit with no street
  takes the street of the one place its name belongs to (Princeton's
  `_prn_directory`, now with a `slack` argument: SLY_HOUSE_SLACK 100,
  'Subway #12984' at 2302 and 2382 Hwy 36 S) and is skipped when none or
  two fit (places gone before 2026: about 27 visits). A 2024 file is named
  for its week's FIRST day, so a visit may be up to `SLY_AFTER_DAYS` (14)
  after it, and up to `SLY_BEFORE_DAYS` (120) before. Misspellings the
  city typed are fixed (`SLY_NAME_FIXES`: Earnesto's, the junior high
  under the district's name). Each release's header names the newspaper's
  press contact (a person, phone, fax, e-mail): a line with a phone number,
  an e-mail address or the letterhead is never read, nor a lone page
  number. About eight 2025 releases are scans with no text: logged, never
  held. Dollar stores and pharmacies go by name; the Sealy ISD campuses ship
  tagged school. Every record is Sealy, ZIP 77474, geocoded, `metro` ''.
  Visits ship from `SLY_REREAD_DAYS` (45) back; a release that does not
  download holds the window, under `SLY_MIN_LINKS` (40) links raises. First
  read (79 releases, since 2024-01): 209 inspections at 55 places, A 180,
  B 17, C 5, F 7 (all seven closures). Tests: `tests/test_sealy.py`
  (synthetic PDFs, a made-up press contact and places).

- **Brazos County TX (Bryan, College Station) is an Inspect2Go portal with
  no date filter: every run lists every permit, then opens one report PDF
  per routine visit.** `fetch_brazos` (`BRZ_`, group 'Brazos County TX',
  slug `brazos`, Sundays, 2026-12-11) reads brazos.inspect2go33.com (live
  since 2024-10-30, no robots.txt): `POST /SearchEstablishments` with
  `estType` 'RF' lists every retail food permit (~1,560; mobile, temporary
  and day-care permits are other types), `GET /GetAllInspections?id=` a
  permit's inspections (date, purpose) and `GET
  /DownloadInspectionCheckListPdf?id=` the report: page 1 of the Texas
  47-item form, made by wkhtmltopdf, which draws every glyph with its own
  Tj, spaces included, so it is read with `keep_spaces=True` and glyphs are
  joined into segments by position (`_brz_segments`). The item columns sit
  at fixed x: the left column's OUT / IN / NO / NA / COS boxes at 5-100 and
  its R box at 425-445, the right column's 444 points further right; a mark
  belongs to the nearest item in its column (within 10 points). A cited
  item prints its points (3 / 2 / 1, the TFER weight) in its OUT box; they
  must be the item's weight and add up to 100 - TOTAL SCORE, every item must
  carry exactly one of OUT / IN / NO / NA (item 47, Other Violations, may
  be left blank) and the report's date must be the listed one, else the
  report is unread: logged, never held, since it is the county's record and
  reads the same next time (a grid nobody filled in is the one shape seen,
  1 in 200). A report that does not download is held. No inspector's words
  are published (page 2 of the packet is not online): a line is the item's
  title, plus "Corrected on site." or "Repeat violation." from the COS and R
  boxes; the pest and sewage items ship in the registered wording. The
  district's score ships (`SOURCE_TIER_SOURCES`); the weights only label the
  lines. Routine visits only ('Compliance' follow-ups print NS; opening,
  walk-through and field visits are other forms). A long name runs into
  the 'Physical Address:' label on the same text run and is split on the
  labels (`BRZ_LABEL_SPLIT_RE`); a campus address with no street takes the
  permit list's. Names of the person in charge and the inspectors are on
  the report and never shipped. Arena and stadium stands go by name. Every
  run re-reads `BRZ_REREAD_DAYS` (14). Sample (2026-12-01 on, 175 permits):
  206 routine visits, 203 read (two printed no score, one item unmarked); A
  169, B 29, C 5. Tests: `tests/test_brazos.py`.

- **Sugar Land TX inspects inside its city limits and posts one PDF table
  a quarter, made by three different programs; every one reads as text.**
  `fetch_sugar_land` (`SGL_`: `SL_` is Salt Lake County's; group 'Sugar
  Land TX', slug `sugarland`, Sundays, 2026-12-11) reads the Food
  Inspection Scores page
  (sugarlandtx.gov/2417; robots.txt asks 10 s between requests,
  `SGL_DELAY`), whose links name each quarter ("JUL 2026 - SEP 2026",
  `_sgl_quarter`), then the newest quarter's file every run plus every
  quarter ending on or after the window start (`SGL_HISTORY_START`
  2024-01-01; the page links quarters back to 2022). A file is a table
  with a row per inspection: name, 'street TOWN, TX ZIP', date, purpose,
  the city's 0-100 score and the cited sections with their titles, ';'
  between them. The files are Bluebeam prints (2024 to Mar 2025 upright,
  Apr-Jun 2026 turned with /Rotate 90: every glyph placed by TJ kerning,
  words often with no space glyph, fonts drawn at size 1 under a scaled
  text matrix), the spreadsheet's own export (Apr 2025 to Mar 2026: turned,
  fonts in object streams, `_sgl_objects` unpacks them) and a native table
  (Jul-Sep 2026). None is a scan. `_sgl_page_runs` follows each page's
  content (CTM, text matrix, glyph widths, q / Q with the text state, which
  the export sets inside q ... Q: a "3 Tr" there must end at the Q, or the
  next rows read as invisible text and are lost) and gives every run its
  position on the turned page. In the export a long cell's text runs past
  its short row (its first line printed above the row) and the cell's
  clip hides it there: a run outside its clip is filed under the clip's
  cell, so "6-501.114 Maintaining Premises, Unnecessary Items" stays one
  citation. Rows are the bands between the table's thin filled rules; a
  segment goes to the column whose header starts left of it (the 2024
  headers say 'Permit Name'). '&deg;' is printed as typed and is read
  before the ';' split; "3-50 8" is the city's slip for 3-501.18
  (`SGL_CODE_TYPOS`); a cell cut off after "6-" drops that fragment. The
  score ships as the city's (`SOURCE_TIER_SOURCES`; a 100 can list core
  items); a line is the citation as printed, its tier the Food Code's for
  the section, else keywords, a label only. 6-501.111 / .112 ship as the
  registered pest title, a citation naming pests or sewage otherwise as
  'Food Code <section>' or 'Wastewater properly disposed'. Routine and
  reinspection rows only; a row in another town (Rosharon, Pearland, Katy:
  a caterer's or truck's base) is skipped; a row whose date is outside its
  file's quarter or whose score or town does not read is left out and
  noted. A name the export printed over its empty address cell is split
  at the street number. A file with under `SGL_MIN_ROWS` rows or 80% of its
  bands read is a note, never a failure or a hold (a future scan or a new
  program ships nothing until read). A file that does not download holds
  the window and turns the group red. Fort Bend County's source covers the
  county outside the city (its 'Sugar Land' places are the ETJ). Every
  quarter Jan 2024 to Sep 2026 read (2026-12-11): 3,294 inspections, 786
  places, A 3,044, B 230, C 20, no F (four rows outside the city).
  Tests: `tests/test_sugar_land.py`.

- **Pearland TX is the city's results list on its GIS host (letters) plus
  each permit's report PDF (a score and findings)** (`fetch_pearland`,
  `PRL_`, group 'Pearland TX', slug `pearland`, Sundays, 2026-12-28).
  gis.pearlandtx.gov/Web/RestaurantOpenData (no robots.txt;
  www.pearlandtx.gov is behind Akamai), 20 rows a page, newest first with
  `sortOrder=date_desc`, each row a place's latest visit: name, street, the
  posted letter, the date and a report PDF named for the permit
  (`PRL_REPORTS` + '<permit>.pdf'). **The PDF is a visit of its own, mostly
  older than the row's** (57 sampled on 2026-12-28: 16 missing, the rest
  dated 2025): `_prl_report` reads it with `_oc_pdf_text_rows(...,
  simple_tounicode=True)`, the date, SCORE and License from the header, each
  of the 2017 FDA form's 56 items ('1a' permit, no 29) marked IN / OUT / NO /
  NA / COS in the status column of its half of the page (`PRL_MARK_X`; a
  mark a hair below its number's row is taken from the next row), and the
  "Comments:" paragraphs ('22. Proper cold holding temperature: <words>',
  the printed title cut by `_prl_words`). The items marked OUT are the
  findings, at the printed point value's tier (`PRL_ITEM_PV`: 3 priority, 2
  priority foundation, 1 core) and add up to the score; a COS item costs
  nothing and ships too; words under an item marked IN ship as notes. Item
  42's mark is in a font the reader cannot decode ('?') and counts only when
  the score misses exactly its one point. The record is the list row's place
  (one restaurant id), the city's score, `source_url` the PDF; a report
  dated the row's own day replaces the row; one naming another permit, an
  unreadable one (logged; 20% of 5+ raises) or one outside the window is
  left out. The reports are read on a backfill, a test run and in a month's
  first week (`_prl_read_reports`, `PRL_REPORT_DAY_MAX`), for the places in
  the window, `PRL_REPORT_PAUSE` apart. Only the header's date, SCORE and
  License, the item marks and the two comment sections are kept (nothing at
  or after "IMMINENT HEALTH HAZARDS" is read), so the names the form prints
  (the person in charge, the inspector) never are; the test
  fixtures (`report_<permit>.json`, the reader's rows) leave out the rows
  that name the person in charge or the inspector. The city's bands (A 92-100, B
  84-91, C 76-83, a number at 75 or below) are not DineScores', so a
  letter ships at the middle of DineScores' band for the same letter
  (`PRL_LETTER_SCORE` 95 / 85 / 75, the owner's 2026-12-12 rule for
  letter-only sources) and a place keeps the city's letter; a number ships
  as itself, a closure word is an F, anything else raises. Every run reads
  all 25 pages (`_prl_rows`, `PRL_PAUSE` apart) through `_citytbl_fetch`
  (now taking `read_rows`, `name_fn` and `url_fn`), so history builds week by
  week. `source_url` is the list searched for the place's name
  (`SEARCH_PREFIXES`). 2026-12-27: 495 rows, 473 shipped (A 432, B 36, C 5),
  newest 2026-09-18, so the source shows as posting late. Tests:
  `tests/test_pearland.py`.

- **Longview TX publishes a letter per inspection in two PDF lists; the
  letter ships as the middle of its band.** `fetch_longview` (`LGV_`, group
  'Longview TX', slug `longview`, Sundays, 2026-12-12) reads the Food
  Service page's three PDFs in the city's Laserfiche WebLink archive
  (archive.longviewtexas.gov, folder 1163112, each replaced in place, found
  by name in the folder listing, else `LGV_DOC_IDS`; one session, 2 s
  between requests, University Park's lesson): the monthly report (one
  block per permit: name in bold, permit type, the LATEST inspection's date,
  type and letter, then the full address and ZIP and the inspection before;
  221 places on 2026-11-13) and the weekly report by date (name, street,
  letter, date, no ZIP). Both read with `_oc_pdf_text_rows(
  simple_tounicode=True)`, runs joined with '' per column, columns placed
  from each page's header; the address keeps the run of spaces before the
  town (`LGV_CITY_ZIP_RE`). A weekly row at a monthly place's street under
  a name alike (`_fbr_same_place`) is that place; others ship in Longview
  with no ZIP (Raising Cane's, Zaxby's). No score or finding is published
  and the scale is not stated: owner decision 2026-12-12, as Rockwall's, A
  95, B 85, C 75, D 65 (an F), `original_score` None, `results` 'Grade
  <letter>'; a single capital not in the table raises. One visit of a place
  and day ships once, the worse letter. A store's food counters are the
  store ('Fresh By Brookshires #803-Deli/Gourmet C', `LGV_DEPARTMENT_RE`),
  owner groups and companies after a slash go ("O'Reilly Group
  McDonald's"); schools, hospitals and care homes ship tagged (`LGV_KINDS`
  for names that do not say). Every run ships `LGV_REREAD_DAYS` (75) back,
  from 2020; nothing is held. Under `LGV_MIN_PLACES` monthly places or more
  than `LGV_UNREAD_MAX` unreadable rows raises; a weekly report that does
  not download leaves the monthly alone. The city posts unevenly (both
  lists a month old on 2026-12-12). First read: 386 inspections at 213
  places since 2020, A 262, B 108, C 13, D 3. Tests:
  `tests/test_longview.py`.

- **Rosenberg and Greenville TX publish a score table, one row per place
  and its LATEST visit.** `fetch_rosenberg` (`ROS_`, slug `rosenberg`) and
  `fetch_greenville_tx` (`GVL_`, slug `greenvilletx`: `greenville` would
  read as South Carolina's), groups 'Rosenberg TX' and 'Greenville TX',
  Sundays, 2026-12-12, share one reader (`_citytbl_fetch`, `CITYTBL_`): the
  city's CivicPlus page (rosenbergtx.gov/177, ~380 rows; greenvilletx.gov/440,
  ~220), read whole every run, rows dated in the window shipping, never
  later than 90 days ago (history builds from the runs, as on New
  Braunfels' layer). The city's 0-100 score ships as it is; no findings are
  published (the card links each city's records portal,
  `src/detailsRequest.js`). Greenville's "Fail" / "Closure" rating is its F
  and ships at 65; a blank rating and Rosenberg's 'New' are not scored.
  Dates are typed by hand ('April16, 2026', 'Mat 8, 2026', a year 2089): a
  date that does not read, is in the future or is before 2015 is skipped
  and counted. Store counters share the store's id (`_citytbl_dept_cut`:
  'Kroger #10 (Bakery/Deli)' is Kroger #10, '- Deli' suffixes go), but a
  brand's own counter keeps its name ('Kroger #10 (Starbucks)' is
  Starbucks, a company's bracketed trade name too). Mobile units ('(MFE)',
  'Floating'), rows with no street number, storage, fuel kiosks, salons,
  liquor stores, stadiums and concession stands (read on the name BEFORE
  the counter is cut), lodges, veterans' posts, churches with no kind,
  jails, pantries and hotel breakfast rooms go by name; a hotel's bar or
  creamery ships (`CITYTBL_FOOD_WORD_RE`). Schools, hospitals and care
  homes ship tagged. A table under its `MIN_ROWS` dated rows or a changed
  header raises; nothing is held. First read: Rosenberg 287 inspections
  since 2020 (A 214, B 65, C 8), Greenville 191 (A 173, B 16, C 2). Tests:
  `tests/test_rosenberg_greenville.py`.

- **Huntsville TX publishes two PDF lists a month and no day: a record is
  dated on the month's last day and the site shows the month alone.**
  `fetch_huntsville` (`HVL_`, group 'Huntsville TX', slug `huntsvilletx`:
  a bare `huntsville` would read as Alabama's; Sundays, 2026-12-12) reads
  the Health Inspection Results page (www.huntsvilletx.gov/166; robots.txt
  asks 10 s between requests, `HVL_DELAY`) for each month's "Routine Health
  Inspections" and "Re-Inspections" links (the wording varies; month, year
  and kind are read in any order), then the PDFs whose month ends in the
  window (the page keeps twelve months; older documents answer 404). A list
  is an Excel print whose text sits in form XObjects drawn with the "'"
  operator, pages and fonts in object streams: `_hvl_runs` walks them with
  the shared PDF helpers (`_oc_pdf_text_rows` reads nothing there). Each
  numbered entry is a name (wrapped), the street, 'Score: NN' (the city's
  0-100) and bullet findings in the inspector's words, which ship as lines
  ('No critical violations observed' does not). Entries must be numbered
  in increasing order from 1 (April 2026 skips 48-52: rows hidden in the
  city's sheet, logged); a list that does not read that way or does not
  download, or a routine list with no entry, holds its month. The date is
  the month's last day (today if sooner), and `src/datePrecision.js`
  (`MONTH_ONLY_SOURCES`, `node tests/test_date_precision.mjs`) makes the
  card, list, restaurant and city pages print 'Nov 2026'; `/api/v1` says
  `inspection_date_precision` 'month'. Add a source there if it publishes
  months only. Routine and re-inspection entries both ship ('Re-Inspection'
  type); a place's two entries of one month are one day to the grade. A
  blank score (child care and preschools) ships nothing. The score is the
  city's (`SOURCE_TIER_SOURCES`). A store's counters share its id
  (`_hvl_store`: 'Wal Mart Grocery & Produce #285'), and one place's
  spellings across months (same house number, names alike or one inside
  the other, store numbers not different; the street is typed '1102 SH
  190', '1102 US 190', '1102 Us190') take the newest month's. Hotels,
  dollar stores, arena and league stands, warehouses, food trucks and a
  mission go by name; schools, the hospital and care homes ship tagged. No
  ZIP or point (geocoded). Live read (Dec 2025 to Nov 2026): 492
  inspections, 237 places, A 383, B 107, C 2. Tests:
  `tests/test_huntsville.py` (synthetic PDFs).

- **Mount Pleasant TX posts two score lists as PDFs: each place's latest
  visit, scores only.** `fetch_mount_pleasant` (`MTP_`, group 'Mount
  Pleasant TX', slug `mountpleasanttx`, Sundays, 2026-12-12) reads the "Restaurant Grades"
  category of the city's WordPress file library
  (mpcity.net/wp-file-download/restaurant-grades; robots.txt allows all but
  `/wp-admin/`, which is never used): "Restaurant Inspection Scores" (each
  place's latest visit, 181 rows from 2025-01 to 2026-07 on 2026-12-12) and
  the older "Restaurant Inspection Grades" (189 visits from 2024-12 to
  2025-07). The category page is drawn by script, so the files are found
  through the site's own search (`MTP_SEARCH`), else `MTP_FILES`. Both are
  Excel prints with pages and fonts in object streams, read with Sugar
  Land's `_sgl_page_runs`: a row is exactly four runs (name, address, the
  city's 0-100 score, date), else it is unread. The score ships as the
  city's; no findings are published (the card links the city secretary's
  public information request page, `src/detailsRequest.js`). A date that
  does not read or lies in the future ('12/31/2026') is skipped and
  counted. A grocery's counters are the store, the counter in the visit
  type (`MTP_STORE_RE`: 'Wal-Mart Deli' is Walmart, 'Inspection (Deli)'); a
  brand's counter in a host is the brand ('Subway @ Wal-Mart'); a street
  direction tail that repeats the address is cut ('Donuts Etc N
  Jefferson'), and rows of one house number and street word whose names
  are alike (`_mtp_place_key`, `_fbr_same_place`) take the newest row's name
  and the newest address with a ZIP. One row filed under a person's name is
  left out by the hash of its name key (`MTP_PERSON_NAME_KEYS`; the name is
  never in the code). Trucks, trailers, vending, caterers named only
  '<name> Catering' (Mardi Gras Seafood & Catering is a restaurant and
  ships), a poultry plant's canteen and the shops `_citytbl_name_ships`
  drops go by name; schools and child care ship tagged, and the care homes,
  the senior meal centre and the hospital kitchen (filed under its
  contractor, shipped as Titus Regional Medical Center) whose names do not
  say are tagged by `MTP_KINDS`. The files are re-read whole every run and
  visits of the last `MTP_REREAD_DAYS` (365) ship; a file that does not
  download holds the window and turns the group red, and a newest list under
  `MTP_MIN_ROWS` (100) dated rows or more than `MTP_UNREAD_MAX` (10) unread
  rows raises. The newest list was updated 2026-08-03. No ZIP on some
  rows, no point (geocoded), `metro` ''. First read: 327 inspections at 161
  places (2024-12 to 2026-07), A 309, B 14, C 3, F 1 (all by score). Tests:
  `tests/test_mount_pleasant.py` (a synthetic PDF).

- **Galveston County TX is a Salesforce search capped at 100 places an
  answer; a run searches every ZIP and splits a cut answer by street.**
  `fetch_galveston` (`GAL_`, group 'Galveston County TX', slugs
  `galveston`, `galvestoncounty`, `leaguecity`, `texascity`, Sundays,
  2026-12-12) calls the Health District's guest Apex class
  `GCHDPublicInspectionSearchController.search` on gchdanalytics.my.site.com
  through `/s/sfsites/aura` (New Hampshire's and San Mateo's call): every
  case (a permit) whose name or full address contains the text, each with
  its whole history (date, type, the district's 0-100 score, Pass or
  Reinspection Required). The district's page calls it a demerit score
  where 0 is clean; the data is 100 minus the demerits (high is good,
  checked on every type). No violation is published (the card links the
  district's open records page, `src/detailsRequest.js`; the search is in
  `SEARCH_PAGES`). An answer holds the 100 cases inspected most recently
  (cases with no inspection first) and says when there were more: a run
  searches the county's 25 ZIPs and its town names, and only where a cut
  answer's oldest case is still inside the window does it search the
  streets of the cases it got, then the street with each last digit of the
  house number ('4 SEAWALL BLVD', a substring match), up to three digits
  (`_gal_crawl`). A ZIP's 100 newest cases reached back 7 to 26 months on
  2026-12-12, so a weekly run (`GAL_REREAD_DAYS` 180 back: the district
  posts in batches, newest 2026-10-28 that day) is 45 searches. A history
  read (a window over `GAL_HISTORY_DAYS` back) also searches every street
  and a name word of each case it finds, up to `GAL_HISTORY_SEARCHES`; the
  cases go back to 2016. Regular Inspections only; the score ships as the
  district's and the grade word goes to `results`, never a cap. Food case
  types only (`GAL_SHIP_TYPES`): pools, septic, mobile units, caterers,
  farmers-market stalls and 'Hotel Food' go; pantries, dollar stores,
  pharmacies, lodges and churches by name; a '(N P)' (non-profit,
  fee-exempt) name or a fraternal lodge ships only when it names a kind.
  Schools ('Educational Building'), child care and nursing homes ship
  tagged. Names lose an 'ATTN: <person>' tail, the company before 'DBA' or
  a colon ('<X> HOLDINGS: <trade name>') and legal suffixes; 'LAMARQUE' and
  other typed towns are fixed (`GAL_TOWN_FIX`). A place re-filed under a new
  case at renewal carries the old history: an inspection id ships once.
  Nothing is held for an inspection; a weekly search that fails or a cut it
  could not split holds the window start and turns the group red, a history
  read only reports. First weekly read: 275 routine inspections since
  2026-06-15, A 237, B 29, C 5, F 4 (all by score). Tests:
  `tests/test_galveston.py`.
