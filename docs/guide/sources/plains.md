# Sources: Iowa, Nebraska, Kansas, the Dakotas and Oklahoma

- **Kansas, Iowa and Connecticut (checked 2026-12-07).** Kansas's new KDA
  portal (`portal.kda.ks.gov/Food/FoodInspectionSearch`) gates search,
  map and export behind reCAPTCHA v3: never worked around (its detail
  endpoints are not used either). Iowa's SAFHER (Appian) portal answers
  again, with no reCAPTCHA key; violations are only in a PDF per
  inspection since 2026-10-20, and the public inspection list trails the
  facilities' "most recent inspection" dates by months (re-checked the same
  day). Connecticut: Chatham Health District is the only readable source;
  Fairfield publishes monthly scanned PDFs (183 pages of images for
  November), Naugatuck Valley a scanned PDF per report and the Northeast
  District a LogicalDoc archive of scans: candidates for Jev's image
  reading, not for the text reader.

- **Oklahoma is the state's ASP.NET grid: no score, no severity, no date
  filter, no ids.** `fetch_oklahoma` walks `phin.state.ok.us/inspections`
  county by county (`OK_COUNTY_IDS` 1-77, 15 rows a page, the pager's
  numbered links and its trailing '...'; Oklahoma and Tulsa counties are
  split over several sessions, `OK_BIG_COUNTIES`) and opens every
  establishment's Details postback: its whole history, each inspection a
  date row and the form items it cited, or "No violations reported". A
  Details answer is checked against the row's name (a stale view state
  answers another establishment) and a date with nothing under it is unread.
  Every run reads every establishment (~25k postbacks, ~55 minutes at
  `OK_WORKERS` 4), which is why it is on the Wednesday run; the state posts
  about two weeks late, so the window never starts later than
  `OK_REREAD_DAYS` (45) ago; a history chunk still reads every
  establishment but ships only the visits up to its `until_date` (since
  2026-12-25; before, a chunk re-shipped everything to today). Each item
  takes its usual tier on the FDA form
  (`_OK_ITEM_ROWS`, 58 site titles; 100 - 5P - 2PF - C); the site's orange
  highlight is a fixed property of nine titles, not a severity, and is not
  read. More than 20% of cited lines with a title the table does not know
  raises (the form changed), as does a statewide list under
  `OK_MIN_ESTABLISHMENTS`. Titles ship reworded so none reads as a finding:
  the plumbing-and-sewage item as "Plumbing and wastewater system ...", the
  premises item without its "removal of pests" clause, and the pest item
  ("Insects, rodents and other pests controlled") is registered in
  `CITED_PEST_ITEM_TITLES` (pest chip, "Pests found", no F); an inspector's
  note after the title still reaches the text rule. The list has no
  establishment type: cannabis dispensaries, mobile units, churches, school
  and senior nutrition sites, dollar stores and pharmacies are left out by
  name (`OK_EXCLUDED_NAME_RE` plus `_tp_institutional`). There is no
  inspection id: `source_id` hashes name, address, city, date and the
  visit's order on that date. An unread establishment or an unfinished
  county holds the window start (`_hold_window_start`); `metro` is 'Oklahoma
  City' for Oklahoma, Cleveland and Canadian counties and 'Tulsa' for Tulsa
  County. First backfill from 2025-11-01 (2026-11-30): 31,907 inspections,
  18,791 places (A 88%, F 0.6%).

- **Sioux Falls SD is a snapshot of each place's last two inspections.**
  `fetch_sioux_falls` reads two layers of the city's own ArcGIS server
  (`SXF_SITES_LAYER`, `SXF_VIOLATIONS_LAYER`; found 2026-11-30 through
  data.gov's catalog; constants are `SXF_`, `SF_` is San Francisco): the
  sites layer carries each food service's type, address, point, and the
  date, 0-100 score and control number of its last two inspections; the
  violations table every cited item of the last twelve months by control
  number, with a critical Y / N and the inspector's words. The city's
  score ships as the score (critical = priority, the rest core; never
  re-scored, like Anchorage). Only scored inspections ship: follow-ups
  carry no score and their lines are notes on what was corrected. Rows
  whose code starts with C are the inspector's remarks, not findings. A
  score under 100 with no line in the table is unread (dropped; over 10%
  raises), and an empty violations table raises: missing lines must never
  read as clean. The pest item (44) ships as "Pests and animals:
  <observation>" and the sewage item (36) as "Wastewater disposal". Schools,
  mobile stands, caterers, hospitals and care homes go by the city's site
  type. Request the layers with `outSR=4326`: the LAT / LON columns are
  state-plane feet. No holds; every run re-ships 60 days. First read
  (2026-11-30): 1,527 scored inspections, 860 places (A 828, B 32).

- **Lincoln NE is a Hedgehog tenant on the city's own host.**
  `HH_PORTALS['lincoln']` (`ephportal.lincoln.ne.gov`, program 'Food
  Inspections', slug `lincolnne`, Sundays, 2026-12-03): read like
  Southwest District Health ID below, each citation's stated Priority /
  Priority Foundation / Core, 100 - 5P - 2PF - C. No inspector's words are
  published, so a line is the form item's title (`rule_placeholder_re`
  keeps the code text out; the pest and sewage titles are reworded).
  `hasInfractions` is set on every row. Routine visits only (reason
  'Routine Regular'; 'Routine AMC' managerial reviews, follow-ups and
  complaints do not ship). The name's ' - <location>' tail is cut
  (`_lnk_name`). `LNK_SHIP_TYPES` is a whitelist (full service, fast food,
  limited food service, bakery). Its inspectors cite a median of four
  items: sample (2026-09-17 on) 281 inspections, A 180, B 64, C 26, F 11
  (all by score). Other Hedgehog tenants may sit on their own hosts too:
  a host answering `/api/v0/portal/siteInfo` is one.

- **South Dakota and North Dakota are Pennsylvania's search page; tell
  food from lodging before shipping.** `SFI_SITES`, `_fetch_sfi` (groups
  'South Dakota' and 'North Dakota', Sundays) read the vendor's ASP.NET
  search through `_pa_read_day(day, site)` (`_PaPage` and `_pa_rows` take
  the site's URL and row pattern; North Dakota's grid has no score column,
  hence its own `row_re`). Both states list lodging, campgrounds and
  vacation homes beside food. **South Dakota**: a food service row carries
  the state's 0-100 score and a lodging row none, which is the filter; the
  score ships as the state's (`SOURCE_TIER_SOURCES` only), and only
  44:02:07 / 44:02:35 lines ship. Sioux Falls rows are skipped
  (`fetch_sioux_falls`). **North Dakota**: no score; a line citing a Food
  Code section takes its tier (`_pa_code_tier`), 100 - 5P - 2PF - C; lines
  citing N.D.A.C. 33-39 (lodging) or fire codes never ship, a row citing
  only those ships nothing, and a row citing nothing ships only when its
  name is no motel, lodge, cabin, school, child care or institution
  (`SFI_NONFOOD_NAME_RE`, `_tp_institutional`). Routine visits only. No
  ids: `source_id` hashes name, address, date, type and jurisdiction.
  Every run re-reads `SFI_REREAD_DAYS` (21 since 2026-12-28: South Dakota
  posted a 12-10 routine after the 12-20 run); an unread line page drops and
  holds its day. Samples (2026-11-19 to 12-03): North Dakota 82 routine
  inspections, A 70, B 8, C 3, F 1; South Dakota 182, A 165, B 16, C 1.

- **Iowa is read from the state's old inspection site, which stopped at
  2026-10-14; it is loaded by hand, never weekly.** `fetch_iowa` (`IA_`,
  group 'Iowa', slugs `iowa` / `iowastate`, on no weekly list) reads
  iowa.safefoodinspection.com (no robots.txt), the vendor's site Vermont
  uses: the Department of Inspections, Appeals, and Licensing and the
  local departments under contract (Linn, Johnson, Scott, Black Hawk,
  Siouxland ...) kept every food inspection there until 2026-10-14; the
  state moved to SAFHER (an Appian portal) on 2026-10-19. The site's
  ASP.NET answers HTTP 500 to a user agent with no browser token, so the
  reader sends `IA_UA`, 'Mozilla/5.0 (compatible; DineScores/1.0;
  +https://dinescores.com)', the usual form for a crawler that names
  itself, never a browser's; the radius search must be turned off
  (`hfUseRadius`); and a search answers at most `IA_SEARCH_CAP` (500) rows,
  so a range that fills it is split in half. The date range filters on each
  establishment's most recent routine inspection, so date chunks partition
  the establishments; a search names one class (`IA_CLASSES`: restaurants
  and caterers, bars, bakeries, delis, and institutional kitchens, which
  ship only when the name names a school, hospital, care home or child
  care). A grid row is the name, 'street  Town, IA zip' (two spaces before
  the town; the telephone under it is never read), the latest routine
  inspection and a hidden table of every other inspection back to 2017, each
  with a report button (a postback answering a script that opens
  ExternalFileViewer.aspx). The report (PDFsharp, read by
  `_oc_pdf_text_rows`): the inspecting department, the risk factor count,
  the date, the establishment, the permit number, the permit holder (never
  read), the inspection reason, the 57-item grid (IN / OUT / N/A / N/O;
  '(*)' corrected on site, 'R' repeat), each cited provision (item, Food
  Code section, the department's P / PF / C, 'Observation: ...' and
  'Corrected by ...'), the "Inspection Published Comment", the guidance
  documents issued and the signatures (the person in charge and the
  inspector: never read; a comment is read only from rows starting at its
  margin, `IA_COMMENT_X`). A report is read only when its date is the
  grid's, its grid lists every item and the items it marks OUT are exactly
  the items cited (every report of the trial); else it is logged, never
  held (the site no longer changes). The header's risk factor count is not
  checked: about one report in fifty counts something else. Scored 100 -
  5P - 2PF - C, each cited provision once at its most severe level
  (`SOURCE_TIER_SCORE_SOURCES`); a provision printed with no level
  (3-501.13 thawing, 4-303.11 cleaning agents) takes the Food Code's tier
  for its section, else the form item's usual tier (`_ia_level`); a present-tense
  closure caps at 65 unless it is a fire or building closure. Routine
  visits from `IA_HISTORY_START` (2024-10-01) ship; follow-ups (Physical
  Recheck, Letter of Correction), complaints and pre-opening visits ship
  nothing. A line is '<item>: <the observation> [Corrected by ...]' plus
  "Corrected on site." / "Repeat violation."; the published comment ships
  as notes without the department's standard sentences (`IA_NOTE_DROP_RE`)
  or sentences that may name a person. A run reads its window's chunks by
  class (`IA_WORKERS` sessions, each its own search) and the reports of
  their routine visits; its window is the latest-visit range
  (`since_date`, `until_date`), and one that starts after `IA_LAST_DAY`
  reads nothing. Load it with `refresh-data.yml` by hand, `cities=iowa`, in
  chunks of that range. Older visits (the site holds 2017 on) come from a history chunk with
  `tp_history` (FROM..BEFORE, since 2026-12-25): it lists the same
  latest-visit range and ships each place's routine visits from FROM to the
  day before BEFORE instead of from `IA_HISTORY_START`. The new portal's robots.txt allows other crawlers
  but asks AI crawlers (ClaudeBot, GPTBot ...) to stay out: reading it is
  Jordan's call. Tests: `tests/test_iowa.py`.

- **Iowa's SAFHER portal is an Appian site answered as JSON; a facility
  opens with a save request, and a report's observation cells are centred
  on their item number.** `fetch_iowa_safher` (`SFH_`, group 'Iowa
  SAFHER', slugs `safher` / `iowasafher`, Sundays, 2026-12-21; source label
  the old site's, `IA_SOURCE`) reads safher-portal.dial.iowa.gov, the
  Department of Inspections, Appeals, and Licensing's system since
  2026-10-19. Its robots.txt (Cloudflare's managed template) lets `*` in and
  shuts out named AI crawlers: Jordan chose to read it as DineScores
  (2026-12-14), with `SFH_UA` 'DineScores/1.0 (+https://dinescores.com)',
  never as an AI crawler and never past a challenge (a 401 / 403 or
  challenge page is 'blocked'). The page `_/ui/page/g.public-search.p.
  inspections` answers GET and POST with the portal's own headers
  (`_sfh_headers`: Accept `application/vnd.appian.tv.ui+json`,
  `X-Client-Mode: PORTALS`, without which the page answers 500, and the
  client feature flags, the binary constant in the portal's
  `portals-*.cache.js`, `SFH_FEATURES`; an answer of "Client not supported"
  makes the reader read the constant from the script again). A click is a
  POST of the page's context and uuid with one SaveRequest
  (`_sfh_save`). The list is every facility (27,169 on 2026-12-21; under
  `SFH_MIN_TOTAL` raises), sorted newest first on "Date of Most Recently
  Completed Inspection", `SFH_BATCH` (100) a page, read down to the window.
  Facilities of type Retail Food & Lodging whose operation types are not
  only hotel, mobile unit, warehouse, unattended market, grocery or stand
  are opened: a facility's "Public Inspections" (type, reason, completed
  date shown as 7:00 PM CDT the day before: it is midnight UTC,
  `_sfh_utc_day`) and a report PDF (`/content/<opaque id>`, no session)
  for visits since the portal began; some visits are listed weeks after the
  facility's list date (so every run re-reads `SFH_REREAD_DAYS`, 45).
  Retail Food routine visits ship; the report (`_sfh_report`) must be the
  'Retail Food Report' of a 'Food Service' program (K-12 school programs
  tagged school; groceries, hotels, temporary, farmers market, mobile and
  processing reports ship nothing) and its start or end date the listed
  day. It prints the 2017 FDA form's grid (56 items plus Iowa's 57, IN /
  OUT with '*' corrected and 'R' repeat, N/O, N/A) and an observation table
  (item, Food Code section, the inspector's words, Repeat Yes/No, a
  correct-by date or COS) with NO tier: each row's lines are centred on its
  item number, so `_sfh_rows` picks the cuts between items that centre every
  row best (a page's first lines that centre on nothing continue the last
  row of the page before); a row that cannot be centred within
  `SFH_CENTRE_SLACK` leaves the report unread. Tier: the Food Code's for the
  section, else the form item's usual one; items 55-57 core; each item once,
  100 - 5P - 2PF - C. An item marked OUT with no row ships its title, a row
  under an item left IN counts. The published comments ship as notes, "No
  comments exist" does not; the owner, telephone and signature page are
  never read, and every line and note goes through Wyoming's name filter
  (`_wda_clean`, `data/plain_words.txt`). A facility that does not open or
  a report that does not download holds its day. The old site's places may
  sit under a second id here when the new system spells them differently.
  Sample (45 reports, 2026-11 and 12): 29 shipped, A 24, B 4, C 1. Tests:
  `tests/test_iowa_safher.py`.

- **Nebraska's state reports are images: they are read by the form's
  layout, and a report ships only when the findings read number its own
  totals table.** `fetch_nebraska_ag` (`NDA_`, group 'Nebraska Dept of
  Agriculture', slugs `nebraskaag` / `nebraskastate`, Wednesdays,
  2026-12-28). The Department of Agriculture inspects every retail food
  business outside Douglas, Lancaster and Hall / Hamilton / Merrick
  counties (Omaha, Lincoln and Grand Island have their own sources) and a
  few stores inside them, and posts each report in an OnBase public viewer
  (`ecmp.nebraska.gov/agr-fspav/`, no robots.txt, the honest `NDA_UA`). Its
  JSON search (`_nda_search`: `POST api/CustomQuery/KeywordSearch`, query
  711, keyword 1333 = the inspection date with `KeywordOperator` '>=' and
  '<=') lists date, firm name, owner, street and town, about 420 rows a
  month statewide, read a week at a time, the newest week first; columns
  are found by heading and the OWNER COLUMN IS NEVER READ (often a
  person). A row's document (`GET api/Document/<id>/`, the id is a token
  that differs per search) is a PDF of ONE IMAGE A PAGE, 1700 x 2200, with
  no text layer: the listed dead end of 2026-12-24 ("scans"). It is a
  printed form, not handwriting, so `_nda_scan` reads its STRUCTURE from
  pixels and only then its words (Pillow plus the tesseract program, which
  `refresh-data.yml` and `source-qa.yml` install only for a run whose
  cities name `nebraska`; without them the group reports itself skipped):
  - each item of the form has four answer circles (Y, N, N/O, N/A), one
    filled. The filled marks (`_nda_dots`: solid dark blobs in the right
    22%) are counted: 55 on the form numbered like the 2013 FDA form (item
    55 'Other violations'; every sampled report through November 2025) and 56 on the
    one numbered like the 2017 form (both in December 2025, every report
    from January 2026). Mark k is item k, so no word is read to number an
    item. Another count, or a mark outside the four columns
    (`_nda_statuses`), is not a form the reader knows (the 2021 layouts)
    and the report is not read;
  - what was cited sits in gray boxes under an item's row (`_nda_bands`:
    rows with no white from margin to margin). Each box is cut out and
    read on its own: read with the whole page, tesseract dropped lines
    inside the gray. A box belongs to the item whose mark is the last
    above it. A box split by the page break is white at the foot of the
    first page, which is read too and counts only when it opens on a code
    section and the next page's box does not;
  - a box holds one finding or several, each '<code section> <the
    inspector's words> - (R) - (COS) - (Core|PF|P)' (`_nda_chunks`): a
    finding ends at its tier mark, and a line that opens on a code section
    (Food Code or the Nebraska Pure Food Act's '81-2,272.01') starts the
    next. The Food Code's own '(Pf)' inside a sentence is not a mark: a
    mark follows a dash. 'Comment: ...' boxes are the inspector's notes on
    an item;
  - the last page prints a totals table (Priority / Priority Foundation /
    Core / Total, each with corrected on site and repeat). **Every report
    is checked against it** (`_nda_parse`, `_nda_totals`): each column
    must add up to its total (one row the reader lost is the total less
    the others), and the findings read must number exactly its priority,
    priority foundation and core counts. The form cuts a mark at the
    box's edge now and then ('- (P'): such a finding takes the one tier the
    table still misses; with two tiers open, more findings than the table
    or fewer, the report is NOT READ: logged and counted, never guessed,
    never held (it would read the same next week). What follows a tier
    mark with no letter or digit in it ('- (P)}', '- (Core) |') is the
    box's edge read as a stray mark, not a second finding with no tier
    (2026-12-28: one cause of the December check run's 5 unread reports).
    The table's ruled lines are erased before it is read (`_nda_unrule`: dark runs of 40+
    px across or down; with them a cell border read as '|' or ')' and one
    report in eight failed the check), and a zero that still reads '6)' or
    'O' counts as zero only because the sums must then agree. Two rare
    layouts are handled: a 1703 x 2201 page with a box drawn round every
    header field (the header is unruled too) and 850 x 1100 half-size
    pages (doubled first; the one sampled still failed its totals and
    stayed unread). Measured before shipping on 308 reports, 14 a month
    from January 2025 to October 2026: 305 records, 2 rows with no street
    left out, 1 unread, 0.6 s a report on four threads.
  The header gives the date (it must be the listed day), the purpose and
  the ZIP; nothing else of it is kept. 'Regular' ships as Routine;
  'FOLLOW-UP' ships as `inspection_type` 'Follow-up' with its own findings
  (`source_id` + '_f'), which the sitewide rule keeps from lifting a
  grade; any other purpose ships nothing. The firm number, owner,
  corporation, telephone, e-mail, inspector and person in charge are never
  parsed out: the additional comments ship only up to the 'Person in
  Charge' label, and when that label did not read nothing of the foot
  ships. Inspectors type staff names and their training certificate
  numbers into the remarks ("<first name> has taken manager ServSafe
  Cert: <number>"): `_nda_words` puts 'Staff' for a first name that opens
  a sentence and goes on with something a person does (`NDA_LEAD_NAME_RE`,
  the Census first names decide; the sitewide scrub wants a role or a
  speech verb beside a lone first name and left 2 in 305 reports) and
  drops a certificate or verification number (`NDA_CERT_NO_RE`); the
  sitewide scrub then runs as for every source. **Then every capitalised
  word the reader does not know is written '[name]'** (2026-12-28,
  `mark_unknown_names(..., scanned=True)`, the helper Pasadena's reader
  shares): the first two loads shipped a handful of staff names the Census
  lists lack or that had no clue beside them ("Store Manager <name> has the
  certificate", "they got ahold of <name>", a name in a comment typed in
  capitals). The plain-words list, `NDA_PLAIN_WORDS` and Wyoming's
  abbreviations say what is no name; the firm's own name and town are
  allowed on its own report (`own` in `_nda_record`), but a word of them
  that is a first name too (a bar named for its owner) only as the name is
  written, a possessive or beside another word of the name. Because the
  text is read off an image: a word one typing slip from a plain word
  stays when it has six letters or more and the Census lists do not hold
  it ('Bonstructed', 'Inpsector'; at any length the form's 'A sink' closed
  up as 'Asink' and the image reader's own letters: 'Qbserved' for O,
  'Eoods' for F, 'Miake' for M), a word in capitals stays when it is a
  plain word, four letters or fewer or such a slip, and a Census name in
  capitals is marked. Towns and counties (`NDA_TOWN_WORDS`) stay, but the
  forty that are first names too (Wayne, Gordon, Thomas, Howard, Aurora)
  only where the words beside them say it is the place ("in Wayne", "the
  Wayne office", "Thomas County", "Gordon, NE"; `PN_PLACE_BEFORE_RE`,
  `PN_PLACE_AFTER_RE`); Lincoln, Columbus, Denver, Cheyenne, Dakota and
  Jefferson always stay (`NDA_TOWN_ALWAYS`). Measured on the July to
  November 2026 load's 10,553 lines: about 270 change, 263 of 23,971 sentences
  carry a mark (brands and Spanish words among them: the price of the
  net), no Census name is left outside a place or the plain words, and no
  line's pest or sewage reading moves. Those lines were taken out of the
  two loads' Jev cache files (git history still holds them), and the three
  windows loaded before the fix (2026-01-01 to 2026-12-28) were read again.
  A new ordinary word that shows as '[name]' goes into `NDA_PLAIN_WORDS`.
  Name, street and town are the listing's own text (capitals:
  `_dvs_case`, 'X, THE', `NDA_TOWNS` for 'S SIOUX CITY' and 'MC COOK'); a
  row with no street ships nothing. No score is published: each item once
  at its worst printed tier, 100 - 5P - 2PF - C
  (`SOURCE_TIER_SCORE_SOURCES`; never re-tiered). A line is 'NN: <code>
  <the inspector's words>' plus "Corrected on site." / "Repeat
  violation." from the marks (an item's form title when a box has a code
  and no words, the pest and sewage items in the registered wording);
  item comments, 'Placed off sale: ...' and the additional comments are
  notes. Closure words in the inspector's text ("has agreed to stay
  closed", "asked to voluntarily close") cap the visit at 65 with result
  'Closed', by the reader's own rule (`NDA_CLOSED_RE`, `_nda_closed`,
  sentence by sentence): the shared 'remain closed' pattern made closures
  of two sampled reports that said dumpster lids and the back door must
  remain closed, so a sentence about lids, doors, containers or a
  conditional ("if ...", "failure to ...") is never one. The Food Code
  sentence these reports print for 5-403.12 ("... other non-sewage
  liquids shall be drained from point of discharge ...") read as sewage
  to the sitewide regex and would have been an F on 2 of the 305 whenever
  Jev's budget ran out: `SEWAGE_ISSUE_RE` no longer takes "non-sewage" /
  "nonsewage" for sewage, for every source (`src/grading.js` too; Jev had
  called 390 of the 392 such lines in its caches "conditions only"; tests
  in `tests/test_grading_rules.py` and `tests/test_grading.mjs`). Words come from an
  image, so a letter can be wrong ("Asign" for "A sign", "2110°F" for
  "≥110°F"): the counts are what the totals check guards, and the card
  links the state's viewer. `source_id` is 'nda_' + the place's id + the
  day (never the firm number, which is read from the image). `metro` '',
  no point (geocoded). Every run re-reads `NDA_REREAD_DAYS` (21: reports
  reach the viewer one to two weeks after the visit); history from
  `NDA_HISTORY_START` (2023-01-01 since the 2022 to 2024 sample of
  2026-12-28, five reports a month: 2023 read 60 of 60, 2024 59 of 60;
  January to August 2022 lost 12 of 40 to "no comments heading after
  the last item", an older print of the form, so 2022 is not loaded),
  `NDA_WORKERS` 4. On the GitHub runner a report takes 2.7 s, most of it
  the state's download, so a history load is HALF A YEAR a run (about
  two hours; fetch_minutes 200), never two lanes at once. An
  image-reading source like this one is how the other scan-only
  departments in `docs/coverage-dead-ends.md` could be read, but only a
  PRINTED form that prints something to check the read against: Grant
  County IN and Naugatuck Valley CT, sampled 2026-12-28, fill their
  forms in by hand and cannot be read this way. **The state's document
  server can run out of disk, and the reader stops when it says so**
  (2026-12-29): two history loads (July 2023 to June 2024) each had 849
  reports answer HTTP 500 and were cut by the deadline half read, the
  days before 2023-07-24 and before 2024-02-26 not read at all. Asked by
  hand, the server answered `{"Message":"There is not enough space on the
  disk."}` for about four documents in ten, in every period sampled, the
  same documents each time. Four healthy runs before it (about 12,000
  reports) had no download failure at all, and our own bulk loads (some
  17,000 documents in two days) may have filled it. So: that answer is
  never tried again (`NDA_DISK_FULL_RE` in `_nda_call`; any other 5xx
  keeps its four tries), and `fetch_nebraska_ag` watches the last
  `NDA_FAIL_WINDOW` (40) downloads as its workers finish them: one
  refusal, `NDA_DISK_FULL_MAX` (3) full-disk answers or
  `NDA_SERVER_FAIL_MAX` (10) reports the server failed (a 5xx after its
  tries, a timeout, a dropped connection; `_nda_download_failure`) and
  nothing more is asked that run. What was read ships, the rest is held
  without a count, and the group reports 'error' ('blocked' for a
  refusal) with "stopped asking". A missing document or one that is not
  a PDF is its own problem and stops nothing. **Before any history load,
  open a handful of documents of that window by hand; never re-run a
  window while the server answers that its disk is full, and load one
  half year at a time with a day between, not six in a row.** By
  2026-12-30 it answered again: the Wednesday run read 164 reports with
  no failure. **A week with nothing posted yet answers no rows and no
  column headings** (`{'Data': [], 'DisplayColumns': None}`): the newest
  week, most weeks, since reports reach the viewer one to two weeks
  late. Until 2026-12-31 that read as "the search columns changed" and
  the first scheduled run (2026-12-30) reported Nebraska as an error
  with 163 inspections shipped. `_nda_rows` now reads it as an empty
  week (headings that came and are not the ones read are still a changed
  search), and a window of `NDA_EMPTY_ERROR_DAYS` (14) or more that lists
  nothing at all is the error instead. Tests:
  `tests/test_nebraska_ag.py` (made-up places; the image tests draw a
  three-page report and need Pillow, which `pipeline-tests.yml` installs).
