# Sources: Missouri

Kansas City, Platte and Clay counties are in `../vendor-sites.md` (Paragon);
Johnson and Christian counties in `arizona-nevada-new-mexico.md` (the Yavapai
note); Joplin in `../myhealthdepartment.md`.

- **Taney County MO (Branson) prints the Food Code section's title on
  every line; the title is cut and the county's Fail is a C at best.**
  `taneycounty` (slug `taneycountymo`, 'MHD metros (Thursday)', 2026-12-01;
  Branson, Hollister, Forsyth, about 60 food rows a month). No score (0 on
  every row). A line is 'NN:S-SSS.SS (paragraphs) - <the section's title>[.]
  <the inspector's words>' on the 2013 FDA form's numbers (20 is cold
  holding, 36 pests, 49 plumbing). `'line_rewrite': 'mo13-form'`
  (`_mo13_line`) ships 'NN: S-SSS.SS(paragraphs) <words>': "Controlling
  Pests." and "Removing Dead or Trapped Birds, Insects, Rodents, and Other
  Pests." sit on cobweb and door-gap lines. Most titles end with a full
  stop, some run straight into the words ("Before Use After Cleaning There
  were no sanitizer ..."), two hold ' - ' themselves and the 4-602 ones are
  in lower case (`MO13_PLAIN_TITLE_RE`); `_food_code_title_cut` reads the
  rest by Title Case. Checked on all 294 sampled lines (74 titles). A line
  with no words keeps a harmless title, else 'Food Code <section>'.
  `'tiers': 'mo13-form'` (`_mo13_form_tier`): the Food Code's tier for the
  section and paragraphs (`MO13_CODE_TIERS` for the county's own paragraph
  groups, such as '3-302.11(A)(1)(a-b),(A)(2)', raw over ready-to-eat,
  priority, against '(A)(1)(c),(A)(3-8)', covering and storage, core; then
  `_pa_code_tier`), else the 2013 item's usual tier (`fda2013_item_tier`);
  310 of 322 sampled lines by section. Each item once, 100 - 5P - 2PF - C
  (one report cites 39 lines). Routine visits ONLY: a Revisit reprints the
  routine visit's lines with '(CORRECTED ...)' notes and a Complaint visit
  reports on one thing (9 of 12 sampled cite nothing). The row carries the
  county's verdict in `InspectionOutcome`, which goes to `results` and caps
  the score (`verdict_field`, `verdict_caps`, `_mhd_apply_verdicts`,
  `MHD_VERDICT_CEILINGS`), but the letter comes from the report's lines
  (owner, 2026-12-01, asked when every Fail was first an F: the county
  fails a quarter of routine visits, 'a revisit is due', and the sample had
  no C at all). Fail and Fail without Closure cap at 79, a C at best, so a
  failed visit never reads as an A or B; Fail with Closure caps at 65, an
  F, like every closure. The first pattern that matches wins, so the
  closure is listed first. A cap only lowers. On their own lines the nine
  sampled routine Fails scored 59 to 85 (five under 70, three in the 70s;
  the sampler keeps 14 lines a report, so the long ones score lower still)
  and the 27 Passes 81 to 100; no sampled FOOD row was a closure (those
  were pools and lodging). When most rows of a run
  carry no verdict the field is gone and the fetch raises. Fee-exempt
  permits (schools, churches, non-profit kitchens), temporary, seasonal
  and mobile ones go by type, institutions by name, pools, lodging and
  massage by program. The text rule fired on three of the 294 lines, all
  real (two live cockroaches, rodent droppings), with the titles in or out.
  `metro` is ''. Sample of 36 routine reports: 6 with nothing cited, A 20,
  B 6, C 4 (Fails scoring 70, 73 and 76, and one at 85 the cap lowered),
  F 6 (five Fails under 70 on their own lines and a Pass with a rodent
  droppings line).

- **Columbia / Boone County MO is scored on the Food Code tier of each
  citation, not on the county's own critical mark.** `fetch_columbia_mo`
  reads `columbia-mo.healthinspections.us` through the shared `_tp_fetch`
  as it stands (numeric ids, stable paging; `permitType` 'Retail Food',
  since the site also lists pools, tattoo parlours and tobacco permits;
  date bounds inclusive). Each violation is [form item, 'S-SSS.SS - Food
  Code title and paragraph', corrected?, repeat?, 'Comments: <the
  inspector's words>']. The county's critical / non-critical split exists
  only in a 500 KB PDF per inspection, which is never read: a line takes
  the Food Code's designation for the section cited (`_como_tier`:
  `COMO_CODE_TIERS` for six sections the Colorado table lacks, then
  `_pa_code_tier` with the paragraph letter of the text the county quotes),
  else the keyword tier. The county can rate a citation differently from
  the Food Code, so the score is an estimate, like Pennsylvania's (owner to
  confirm). Every entry is a violation (the PDF's totals equal the entry
  count), 100 - 5P - 2PF - C. The line is the inspector's comment; the
  citation's title never ships ("Controlling Pests"). Routine inspections
  only: a Reinspection lists what is still open and the attempt, complaint
  and emergency visits list nothing. A placeholder entry (inspection id 0)
  or an unreadable violation entry holds its day. More than half the lines
  of a run without a readable section raises (the citation format
  changed). The list's last-inspection date can trail a new inspection by
  days, so the window never starts later than `COMO_REREAD_DAYS` (21) ago.
  The list has no establishment type: fraternity and sorority kitchens
  (two Greek letters), care homes, church and school kitchens, child care,
  shelters, concession stands, staff cafeterias, dollar stores and
  pharmacies go by name (`COMO_EXCLUDED_NAME_RE`: 182 of the first
  backfill's 1,710 inspections; never a bare "stadium" or "ms", which took
  a pie shop on Stadium Boulevard). No coordinates (geocoded). `metro` is
  ''. First backfill from 2025-11-01 (2026-11-30): 860 facilities listed,
  1,528 routine inspections, 651 places; 2,847 of 3,010 cited lines tiered
  by their section.

- **Springfield-Greene County MO ships from a seven-day feed, twice a
  week.** `fetch_springfield_mo` (`SGF_`, group 'Springfield-Greene County
  MO', slug `springfieldmo`, on the Sunday AND Thursday lists, 2026-12-03)
  reads `www1.springfieldmo.gov/foodpermits/rss.aspx`: every inspection of
  the last seven days with the department's priority / nonpriority counts
  and one `<li>` per violation ('Observed: <words>' then 'Required:' /
  'Education Provided:' / 'Corrective Action:' advice, which is cut). The
  establishment pages hold years of history, but the only list of
  establishments is a name search of postbacks and Cloudflare answers 429
  after a few requests a minute (42 pages took twelve minutes), so there is
  no backfill: history builds from the first run. No score: 100 - 5P - C;
  a `<li>` count that is not the stated count is unread (held); a
  suspended, revoked or closed permit caps at 65. Routine inspections only.
  The town is the end of 'street TOWN' (`SGF_TOWNS`); no ZIP, geocoded. A
  window older than the feed's reach is a note, not a failure.

- **Adair County MO (Kirksville) posts a page per establishment with every
  visit; its Critical / Non-Critical headings are the tiers.** `fetch_adair`
  (`ADR_`, group 'Adair County MO', slugs `adair` / `kirksville`, Sundays,
  2026-12-21) reads the Health Department's Restaurant Inspections page
  (adair.lphamo.org/environmental-services/restaurant-inspections/, no
  robots.txt; the only Missouri county on lphamo.org) for its links to
  `/inspection-results/<slug>/` (149; under `ADR_MIN_PAGES`, 100, raises),
  then every page each run (two workers, half a second apart). A page is
  a header ('<name>', street, 'Town, MO zip'; the phone under it is never
  read) and an accordion per visit labelled 'M/D/YY - <type>', each panel
  'Critical Items' and 'Non-Critical Items' lists of '<Food Code section>
  <the inspector's words>' or 'None'. No score is published: critical is
  priority and non-critical core, each section once at its most severe,
  100 - 5P - C (`SOURCE_TIER_SCORE_SOURCES`); a county ordinance line
  (food handler cards) is core and ships as 'County ordinance: ...'.
  Routine visits ship; follow-ups, complaints and pre-opening visits do
  not. A label with a date and no type ('3/9/23', or the date typed twice)
  is a routine visit (Jordan: keep a fully graded visit with no type); an
  empty label is skipped. A page whose header or a label does not read is
  unread and holds the window (`page:<slug>`); `ADR_UNREAD_ERROR_MIN` (15)
  turn the group red. Only `ADR_TOWNS` (Kirksville, Novinger, Brashear,
  Greentop, Gibbs) ship: a vendor based elsewhere is skipped. Fuel and
  convenience stores, a cinema, the pool's and fair's concessions, lodges,
  the detention centre and a meal ministry go by name
  (`ADR_EXCLUDED_NAME_RE`, then the Indiana rules); schools, child care,
  care homes (`ADR_KINDS` for three whose names do not say), senior
  centres and the hospital ship tagged. No point (geocoded), `metro` ''.
  Every run re-reads `ADR_REREAD_DAYS` (45), history from
  `ADR_HISTORY_START` (2021-01-01). Local read of every page (2026-12-21):
  848 routine inspections, A 779, B 65, C 4; 197 school, child care, care,
  senior or hospital kitchens. Tests: `tests/test_adair.py` (made-up
  places).

- **Polk County MO (Bolivar) posts one table a month; its Priority and
  Core columns are lists typed by hand, each item one violation.**
  `fetch_polk_mo` (`PLK_`, group 'Polk County MO', slugs `polkmo` /
  `bolivarmo`, Sundays, 2026-12-21) reads the Polk County Health Center's
  Restaurant Inspections page (polkcountyhealthcenter.org, robots.txt allows
  all) for its '<Month> <Year>' links (September 2026's is
  '/__trashed/', a post the site trashed and still serves; July to December
  2025 are not linked and answer 404), then every month page from December
  2024 (`PLK_HISTORY_START`; November 2024 is an older five-column layout and
  is not read). A page is one table, a row per visit: date, name, address
  (typed by hand: '706 N. Leonard Place, Bolivar, MO-65613', '1027 W
  Broadway'), inspection type, core violations, comments, priority
  violations, comments, follow-up date. A blank row is skipped. Routine
  visits only (`PLK_ROUTINE_RE`: 'Routine', 'ROUTINE', '30-Day Routine', a
  slip like 'Rouine', and a visit with a date and no type); follow-ups,
  re-inspections, complaints, pre-opening, temporary event, mobile and
  sanitary visits ship nothing. No score is published: each item of a list
  (split on commas and semicolons outside brackets; a cell that only says
  none is empty) is one violation at its column's tier, each item once,
  100 - 5P - C (`SOURCE_TIER_SCORE_SOURCES`); some 2025 months list Food Code
  sections alone ('4-204.112'), which ship as typed. The comments ship as
  notes on the cited items, never counted. The town is the address's
  (`PLK_TOWNS`), else the ZIP's, else the town another row at the same house
  number and street word names, else the same name's; a ZIP outside the
  county (a vendor based elsewhere) or no town ships nothing. Addresses
  'Operating at <event>', mobile units and commissaries ship nothing; Dollar
  General, food trucks, kettle corn and shaved ice stands, lodges and the
  Indiana name rules (fuel and convenience stores, Casey's) go by name;
  schools and senior centres ship tagged. `source_id` hashes name and
  street with the day; `source_url` is the month page. A month page that
  does not read holds its month (`month:YYYY-MM`); half of them unread turns
  the group red, under `PLK_MIN_MONTHS` (12) links raises. Every run re-reads
  `PLK_REREAD_DAYS` (75). No point (geocoded), `metro` ''. Local read of
  every month (2026-12-21): 501 routine inspections at 347 places, A 383, B
  77, C 30, F 11 (by score: some visits list a dozen priority items); 57
  school kitchens. Tests: `tests/test_polk.py` (made-up places).

- **Laclede County MO (Lebanon) lists each place's latest visit on one
  page; history builds from the runs.** `fetch_laclede_mo` (`LCL_`, group
  'Laclede County MO', slugs `lacledemo` / `lebanonmo`, Sundays,
  2026-12-21) reads the Health Department's Food Establishments page
  (lacledecountyhealth.com/environmental-services/food-establishments/,
  no robots.txt) from its "Restaurants" heading: a paragraph per place,
  the name in bold, the address typed by hand, the date of its LATEST
  visit, the visit type and 'Critical Items:' / 'Non-Critical Items:',
  each '0' or numbered findings '(1) ... (2) ...'. A store's departments
  are written 'Deli - Routine Critical Items: ...' in one paragraph and
  ship as the store with the department in the visit type ('Routine
  (Deli)'); a town that runs into a department's name gives its words back
  to the address. Text is flattened before reading: lines run together,
  dates are typed '09/11 /2025', a name continues on the address line (its
  words before the house number join the name). No score is published:
  critical is priority and non-critical core, 100 - 5P - C
  (`SOURCE_TIER_SCORE_SOURCES`). Routine visits only (temporary event
  stands and pre-opening visits ship nothing). Only `LCL_TOWNS` (Lebanon,
  Conway, Richland, Phillipsburg, Stoutland, Falcon, Eldridge, Lynchburg)
  ship, each with its ZIP: vendors based elsewhere (about 100 rows) and
  P.O. / HC boxes do not. Trucks, shaved ice and kettle corn stands,
  concessions, lodges, camps, the jail and stores with no kitchen go by
  name (`LCL_EXCLUDED_NAME_RE`, then the Indiana rules); schools, senior
  centres and the hospital ship tagged. The page is read whole every run
  and visits of the last `LCL_REREAD_DAYS` (400) ship, from
  `LCL_HISTORY_START` (2024-01-01); nothing is held. Under
  `LCL_MIN_ENTRIES` (200) paragraphs raises; a refused page is 'blocked'.
  No point (geocoded), `metro` ''. First read (2026-12-21): 386
  paragraphs, 145 routine inspections at about 140 places, all A (the
  county cites few items: 33 visits with any). Lincoln County MO
  (lchdmo.org) was skipped here as closed to AI crawlers; its robots.txt
  does not say that, and it shipped 2026-12-24 (its own invariant).
  Tests: `tests/test_laclede.py` (made-up places).

- **Stone County MO (Table Rock Lake) posts one PDF a month: a paragraph
  per visit with the department's Priority and Core counts and the priority
  items numbered.** `fetch_stone_mo` (`STN_`, group 'Stone County MO', slugs
  `stonemo` / `kimberlingcity`, Sundays, 2026-12-21) reads the Health
  Department's Restaurant Inspections page
  (stonecountyhealthdepartment.com, robots.txt allows all) for its links to
  `/wp-content/uploads/YYYY/MM/<Month>-<Year>-Inspections.pdf` (older ones
  'foodstories<mon><yy>'), and reads only the files whose month overlaps the
  window. Each entry (`_stn_entries`, by position: the left margin is 72
  points before May 2025, 36 since) is the name at the margin with 'street,
  Town, MO' to its right, then the visit type and date, 'Priority N' and
  'Core N', and the priority items numbered '1.' (a trailing '*' means
  corrected on site). An entry whose items do not number its Priority count,
  or whose date does not read, is unread and logged, never held. No score is
  published: 100 - 5P - C (`SOURCE_TIER_SCORE_SOURCES`); core items are only
  counted. Routine visits only. Silver Dollar City's stands ('(SDC)') are not
  read (the park's concessions), nor festival booths with no street, trucks,
  storage, camps, dollar and fuel stores and lodges (`STN_EXCLUDED_NAME_RE`,
  the Indiana rules); schools ship tagged. Only `STN_TOWNS` ship (Clever and
  Billings vendors are Christian County's). `source_id` hashes name and
  street with the day; the record links the month's PDF. A file that does
  not download holds its month and turns the group red. Every run re-reads
  `STN_REREAD_DAYS` (75), history from July 2024. No point (geocoded),
  `metro` ''. Local read (18 files): about 185 routine inspections, nearly all
  A; 33 school kitchens. Tests: `tests/test_stone.py` (made-up places).

- **Perry County MO (Perryville) posts one fillable report PDF per visit;
  the entries are in form fields, and the comments that name people are never
  read.** `fetch_perry_mo` (`PRY_`, group 'Perry County MO', slugs `perrymo` /
  `perryville`, Sundays, 2026-12-22) reads the Health Department's Food
  Inspections page (www.perrycountyhealth.com/inspections-food.php; the site
  has no robots.txt) for its establishment pages (148; under `PRY_MIN_PAGES`,
  80, raises), each a name, 'street' and 'Town, MO zip' (a truck's reads
  'Mobile' and ships nothing) and a link per report, '<kind> <date>' typed by
  hand ('Routine inspection 3.2.' with no year: the file name's date). Only
  links that say routine are downloaded (pre-opening, follow-up and desk
  approvals are not), dated in the window or undated. The report is
  Missouri's form MO 580-1814 as a fillable PDF, read with `_pdf_form_fields`:
  page 1's 'date' field, the establishment type and purpose check boxes; on
  the next pages 'Priority Items' and 'Core Items' boxes, each beside a 'Code
  Reference' box (one Food Code section per finding) and a 'Correct By Date'
  box ('COS' or a date), paired by page and position. A finding is a
  paragraph: 'Observed: <the inspector's words>' ships, 'Required: <the
  rule>' never does, 'Corrected:' or COS adds "Corrected on site."; a
  paragraph that starts 'Note:' is an inspector's note. The owner, person in
  charge, inspector, telephone and the Comments boxes (which name people and
  give an e-mail address) are never read. No score is published: each section
  once at its most severe tier, a Priority-column section at the Food Code's
  tier for it (priority unless the code says priority foundation), a
  Core-column section core, 100 - 5P - 2PF - C (`SOURCE_TIER_SCORE_SOURCES`);
  codes and paragraphs are paired only when they number alike, else the lines
  ship without codes at their column's tier. The form's purpose boxes must
  include routine when any is ticked. Types: c.store alone, mobile,
  temporary, summer food program and caterer ship nothing; school and senior
  center ship tagged, institution only when the name names a kind; stands,
  hotels, clubs with no kitchen named and Dollar General go by name. A scan
  with no field (about one in eight) or a form whose date is not the link's
  is logged, never held; a page or report that does not download holds. Only
  `PRY_TOWNS` ship. Every run reads every page and re-reads
  `PRY_REREAD_DAYS` (60), history from 2023. No point (geocoded), `metro`
  ''. Live read (2026-12-22): 101 routine inspections at about 50 places,
  A 36, B 35, C 16, F 14 (its inspectors cite a dozen items a visit: harsh,
  same rule as everywhere); 39 school kitchens. Tests:
  `tests/test_perry_mo.py` (made-up places).

- **Lincoln County MO's reports are a flattened PDF form on InspectHub: the
  entries are form objects, a ticked button is a filled dot, and the
  county's robots.txt never closed it.** `fetch_lincoln_mo` (`LCMO_`:
  `LNK_` is Lincoln NE; group 'Lincoln County MO', slugs `lincolnmo` /
  `troymo` / `lincolncountymo`, never a bare `lincoln`; Sundays,
  2026-12-24). The county was logged as "robots.txt names AI crawlers to
  stay out": www.lchdmo.org serves Squarespace's standard file, ONE group
  that names the AI crawlers and `*` together and disallows only /config,
  /search, /api and the like. **Read a robots.txt by its groups before
  calling a site closed**: the same file is on Audrain County MO's site
  (which stays unbuilt for another reason: its reports give no address). The
  county's page links a listing on InspectHub (app.inspecthub.com, no
  robots.txt; Corpus Christi's vendor) by a link token, read from the page
  each run (`LCMO_TOKEN` is the fallback): every inspection since January
  2026, 'NAME - STREET' and 'Month YYYY' (no day), each linking `&i=<id>`,
  a page that opens with no session (the official record link) and names
  the report PDF in its viewer's `DEFAULT_URL`. The report is the county's
  one-page form filled in as a PDF form and flattened: the page's own text
  is the blank form and each entry is a form XObject, read where it sits
  with McHenry County's `_phm_placements`; a radio button is an XObject
  with no text, and a ticked one draws a filled black dot (`_lcmo_ticks`).
  Read by position (`_lcmo_report`): name, date, 'street, Town, MO, zip',
  establishment type and purpose buttons, the temperature table, eleven
  violation rows (Food Code section, the inspector's words, COS / NRI / a
  date), the comments box and the YOUR PERMIT IS HEREBY SUSPENDED /
  REINSTATED buttons. The phone, e-mail, person in charge, "received by"
  and inspector are other positions and never read. A two-page variant is
  the temporary-event form (fair stands): not read. No score or tier is
  published: a row takes the Food Code's tier for its section
  (`_lcmo_tier`: `_pa_code_tier`, `LCMO_CODE_TIERS`, then Madison's and
  Macomb's tables; a mistyped section or none takes the keyword tier),
  each section once at its most severe, 100 - 5P - 2PF - C
  (`SOURCE_TIER_SCORE_SOURCES`). `_lcmo_plan` decides what a report is:
  routine visits ship graded, and a visit with no purpose ticked that lists
  violations or says there were none; a routine visit with no row ships at
  100 when its comment (or a row typed 'NO VIOLATIONS NOTED') says so, or
  carries its comment as an inspector's note; no row and no comment ships
  nothing, as does an attempted inspection. A routine visit that suspends
  the permit is a closure, capped at 65, unless the comment names a permit
  fee, a fire or building work and no pest or sewage
  (`LCMO_NOT_HEALTH_RE`: five permits were suspended for the 2026 fee). A
  reinspection (or 'Other: reopening') that reinstates the permit is the
  `cleared_to_reopen` follow-up, one that lists nothing, or a visit whose
  comment starts "Violations corrected", the `violations_corrected`
  follow-up (they link the county's page: `FOLLOWUP_DATASET_URLS`,
  functions/_lib/followups.js, `SEARCH_PAGES`); a reinspection with the
  permit still suspended, complaint and emergency-response visits (boil
  orders, fires, water outages), openings, renewals and fee closures ship
  nothing. Types: Restaurant ships, School tagged school, Daycare
  childcare; Mobile, Lodging and Seasonal nothing; fuel and convenience
  stores, dollar stores, pharmacies, the jail and lodges go by name (the
  Indiana rules). The town is typed by hand ('Winfeld', 'Troy rcvd fee')
  and the id hashes it: `_lcmo_town` reads it as one of the county's
  (`LCMO_TOWNS`, each with its one ZIP, which replaces a mistyped ZIP); an
  address outside the county ships nothing; a school typed with its own
  name for a street ships with no street. A line is '<section> <words>'
  plus "Corrected on site." for COS; the comments ship as notes through
  Wyoming's name filter (`_wda_clean`), the temperatures as one note that
  is never counted. A run reads the listing and the reports of the months
  its window reaches (`LCMO_REREAD_DAYS` 45, one request a second); a
  report dated outside its listed month is unread; one that does not
  download holds its month. No point (geocoded), `metro` ''. All of 2026
  (2026-12-24): 447 listed, 24 temporary-event forms, 276 records at 149
  places: 259 graded (A 216, B 33, C 9, F 1: a closure), 15 corrected
  follow-ups, 2 reopenings; 42 school kitchen records. Tests:
  `tests/test_lincoln_mo.py` (form entries in the reader's shape, made-up
  places).

- **Grundy County MO (Trenton) publishes a Google Doc per establishment;
  a critical paragraph is priority, a non-critical one core.**
  `fetch_grundy_mo` (`GRU_`, group 'Grundy County MO', slugs `grundymo` /
  `trentonmo`, Sundays, 2026-12-22) reads the Health Department's Food
  Inspections page (grundycountyhealth.org/foodinspections, a Wix site whose
  robots.txt allows all) for its links to Google Docs published to the web
  (`docs.google.com/document/d/e/<id>/pub`; Google's robots.txt allows
  /document with Crawl-delay 1, so one request a second), those under the
  Schools heading tagged school. A doc is the place's name, its street (or
  the name again: about a third print no street and ship with an empty
  address, geocoded to the town if at all), then a table, a row per visit:
  date ('6/1/26', '8/4/2025', a slip like '3/.3/25') and type, the critical
  and the non-critical findings, a paragraph each in the inspector's words
  ('Ice machine is dirty. Clean.'). Placeholder sentences ("No critical
  violations noted", "approved to open", "All ... corrected") are dropped,
  and a paragraph that starts with advice ('All surfaces must be ...',
  'Discard', 'Repair') joins the finding before it. No score is published:
  100 - 5 per critical paragraph - 1 per non-critical one
  (`SOURCE_TIER_SCORE_SOURCES`). Routine visits and visits with a date and
  no type ship; pre-opening visits and follow-ups ship nothing. The town is
  Trenton unless the name or street names Galt, Spickard or Laredo. Fuel
  and convenience stores, dollar stores, a furniture liquidator, a discount
  store and a lemonade stand go by name; the North 65 Center (senior meals)
  is tagged senior. Every run reads every doc (57, about a minute) and ships
  visits since `GRU_REREAD_DAYS` (60) ago, from 2024. An unread doc holds
  the window (`doc:<key>`); `GRU_UNREAD_ERROR_MIN` (8) turn the group red,
  under `GRU_MIN_DOCS` (35) links raises. Local read (2026-12-22): 102
  routine inspections, A 94, B 8; 36 school kitchen visits; 59 with no
  street. Tests:
  `tests/test_grundy_mo.py` (made-up places).
