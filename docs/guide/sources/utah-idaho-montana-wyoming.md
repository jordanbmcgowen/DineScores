# Sources: Utah, Idaho, Montana and Wyoming

Montana's Paragon counties are in `../vendor-sites.md`; Utah County, Montana
and Wyoming form scoring in `../grading.md`; Bear River and Central Utah in
`../myhealthdepartment.md`.

- **Teton County WY follow-up reports reprint the routine inspection's
  lines** (12 lines in, 12 lines out, a dated note on the corrected ones),
  so a follow-up grades like the visit it follows. That is the county's
  record, not a parser fault; Jackson's low grades (about a third F) come
  from its inspectors citing a median of five items a visit, and hold under
  form-section tiers and distinct-item counting alike (checked 2026-11-23).

- **Montana's state portal logs things that are not inspection reports.**
  40-55% of its retail-food rows are purpose `Other`: licence notes and the
  placeholders of the counties that keep inspections in their own systems
  (Missoula, Gallatin, Flathead: the Paragon source; Ravalli, Carbon and
  Fergus publish nothing). They have no observations and would each ship as
  a clean 100, so `purpose_allow` keeps Routine and Follow-up only. A
  `Routine` row can be a logged paper report too, so a zero-observation
  Montana inspection ships only when its printable PDF shows the compliance
  grid (`clean_proof: 'printable-grid'`, `_mhd_prove_clean`: 29 IN/OUT/N/A/N/O
  marks on a real report, 0 on a logged one); no grid = dropped for good, an
  unread printable = dropped and held. The portal builds each PDF on request
  (~20 s), one at a time. Itemised reports only became common in August 2026.

- **Salt Lake County UT is CDP too, but with no date filter.**
  `fetch_salt_lake` reads `public.cdpehs.com/UTENVPBL` (the session id is
  in the URL): the establishment list filtered to 'Food Service' (~5,600
  places, 56 pages of 100), then EVERY establishment's history postback
  each run (~45 min at `SL_WORKERS` 3, so it is on the Wednesday run), then
  a report postback for each inspection in the window that cites anything.
  The county marks each code's tier ('*' Priority, '**' Priority
  Foundation, the rest Core) and risk = 100 - 5P - 2PF - C over the cited
  lines; the county's own score (`original_score`) is a heavier demerit
  scale (median 16, a quarter over 30) that would have made 25% of its
  inspections F's against 12% on the tiers. A report is complete
  when its critical lines' occurrences add up to the history row's critical
  count and the rest to its non-critical count (397 of 397 did); otherwise
  it is unread, dropped and held. Mobile units, schools and temporary events
  are left out by establishment type. metro is '' like Utah County's.
  A history can list two reports of one date and type (Seven Eleven, 414 E
  200 S: two '01 - Routine' rows on 2026-12-17, 12 and 8 points, each with
  its own lines); the second and later take their place among those rows in
  the source_id (`_sl_numbered_rows`, counted from the top before any skip;
  the first keeps its old id). With one id the store kept the worse report
  alone and the other's lines were lost (Source QA, 2026-12-27).

- **Idaho: Eastern Idaho Public Health is a Paragon database; Southwest
  District Health a Hedgehog portal whose inspection rows count the
  citations.** Sundays (2026-12-03). **Eastern Idaho** (`IO_PORTALS['eiph']`,
  `id/bonnevilleidahofalls/inspect.nsf`, slug `easternidaho`): the Paragon
  client as for Clay County MO, no grade; routine and follow-up visits ship
  as the client does elsewhere. Sample (2026-11-01 on): 221 records, A 198,
  B 21, C 2. **Southeastern Idaho** (`IO_PORTALS['seiph']`,
  `id/bannockpocatello/inspect.nsf`, slug `southeasternidaho`) is the same
  client: 82 records 2026-10-27 on, A 77, B 5. Asking the host for every
  other Idaho county seat found nothing more. Idaho North Central District
  (`id.healthinspections.us/idaho`, Lewiston, Moscow) ignores its date
  filter and the newest visit sampled was 2026-06: not built.
  **Southwest District Health** (`HH_PORTALS['swdhid']`,
  `swdh3.hedgerowsoftware.com`, program 'Food Inspection Results', slug
  `swdhid`): Canyon, Payette, Washington, Gem, Owyhee and Adams counties.
  No score: each citation states Priority / Priority Foundation / Core,
  100 - 5P - 2PF - C. `hasInfractions` is null on every row, but each row
  carries criticalInfractionCount (P and PF) and nonCriticalInfractionCount
  (Core), the cross-check for an empty checklist (`count_fields`). Routine
  visits are 'Standard Frequency Inspection'. `SWDH_SHIP_TYPES` is a
  whitelist (restaurants, cafes, bakeries, taverns, delis, ice cream, a
  supermarket's deli and bakery): 'Low Risk' (1,111 permits), markets,
  convenience stores, schools, mobile units and temporary licences ship
  nothing. Sample (2026-10-01 on): 193 inspections, A 179, B 13, C 1. Not
  built: Central District Health (Boise) moved its results to Accela
  Citizen Access (`aca-prod.accela.com/CDH`); its old LicenseBrowser
  timed out from a cloud container. South Central (PHD5,
  `info.phd5.id.gov/HedgehogPortal`): checklists list cited items only and
  the rows carry no count or flag, so a clean visit cannot be told from an
  unpublished one. New Mexico publishes nothing online but Albuquerque's
  weekly PDF; New Hampshire's state portal and Boise's page answer 403 to a
  cloud container.

- **Davis County UT files its reports under the licensee on Accela;
  'follow-up needed' caps nothing, a suspended permit is the closure, and
  an outage of the vendor's host is never counted.** `fetch_davis` (`DVS_`,
  group 'Davis County UT', slugs `daviscounty` / `davisut`, Sundays,
  2026-12-14) reads the Health Department's Accela Citizen Access site
  (aca-prod.accela.com/DAVISCO, no robots.txt). Every session opens
  `Default.aspx` first and every request carries the site's own Referer; a
  challenge page or a 401 / 403 stops the run and reports 'blocked', never
  retried around. There is no date filter and no list of reports: a run
  searches the licensees of type 'Inspection' with every field empty and
  takes the grid's own CSV export (1,056 rows; under `DVS_MIN_ROSTER`, 800,
  raises), then walks the list by the first character of the name (29
  slices, `DVS_WORKERS` 4 sessions, one request a second each), opening
  every licensee whose name ships: its page and its attachment list, about
  three requests a licensee, twenty minutes a run. A slice is complete when
  its rows number the roster's for that character; a short walk is done
  again in a new session. The files are
  'public_inspection_report_<YYYYMMDD>_<HHMMSS>.pdf' (from April 2025,
  none to five a licensee); the stamp is the FILING day, the report's own
  day or up to three weeks later, so the window is by stamp
  (`DVS_REREAD_DAYS` 30 back) and a report dated after its stamp or more
  than `DVS_FILED_SLACK_DAYS` (60) before it is unread. Two files of one
  licensee, day and kind are one report filed twice: the later one ships.
  The report (`_dvs_report`, read by position): a bold title 'FOOD
  SANITATION PROGRAM - <ROUTINE | CRITICAL ITEM | FOLLOW-UP | PRE-OPENING>
  INSPECTION REPORT', the permit type beside 'PERMITTED ENTITY', name,
  permit number, address, date, the result and a Violation Counts box
  (Total, Major, Repeat, Corrected On Site), then the 2017 FDA form's 56
  items and Utah's 57 to 60, each IN / OUT OF COMPLIANCE, NOT OBSERVED or
  NOT APPLICABLE. Under an item marked out, one 'Violation:' entry per
  thing cited: the department's standard sentence (an asterisk marks a
  risk factor), the inspector's own words in round brackets at its end and
  the marks REPEAT / CORRECTED ON SITE / MAJOR; a 'Comment:' is the
  inspector's remark and 'Overall Inspection Comments' close the report.
  A report is read only when the box's Total is, over the items marked out,
  the entries of each (one for an item with none) and Major, Repeat and
  Corrected are the entries carrying that mark (305 of 305 sampled); a
  clean report can be one page with no item rows, so the printed Total is
  what says the box was read. Unread reports are logged by their reason,
  never held (they read the same next week; `DVS_UNREAD_ERROR_MIN`, 20,
  that are most of a run raise); a report that does not download holds its
  day. **Only 'FOOD ESTABLISHMENT' permit types ship** (`DVS_SHIP_TYPE_RE`:
  'FOOD ESTABLISHMENT - RISK 1' to 4 and 'SCHOOL FOOD ESTABLISHMENT'): a
  'MICROENTERPRISE HOME KITCHEN' (a kitchen in a private home, on a 22-item
  form of its own, which first read as 'text under no item') and a 'MOBILE
  FOOD BUSINESS' ship nothing and are counted by their type, not as unread.
  No score is published: an entry marked MAJOR is priority, any other entry
  that is starred or sits on a risk factor item (1-29) priority foundation,
  the rest core; each item once at its most severe entry, 100 - 5P - 2PF -
  C (`SOURCE_TIER_SOURCES`, never re-tiered). Results: 'Meets Minimum
  Standards', 'Critical Item Inspection Needed' and 'Follow-Up Inspection
  Needed' go to `results` and cap nothing (a follow-up is due, as
  'Reinspection Required' on the Colorado portals). 'Permit Suspended' is
  the department's closure and caps at 65 ('Closed') on whatever kind of
  report prints it, unless the report names a fire or building work and no
  pest or sewage (`CCEH_NOT_HEALTH_RE`: a routine report then ships
  uncapped, any other nothing); a suspension that cites nothing and names
  no hazard ships nothing. 'Permit Reinstated' ships as the
  `cleared_to_reopen` follow-up; a critical item or follow-up report that
  meets minimum standards with no item out is the `violations_corrected`
  follow-up; any other such report and every pre-opening report ships
  nothing. Follow-ups link the search page (`FOLLOWUP_DATASET_URLS`,
  `functions/_lib/followups.js`, `SEARCH_PAGES`); graded reports link the
  licensee's page, which lists the files. `source_id` is
  'dvs_<licence>_<YYYYMMDD>', so D1 tells a day's reports apart by their
  type. A line is '<item>: <the standard sentence> <the inspector's
  words>' plus "Corrected on site." / "Repeat violation.". The sentence
  says what was wrong and ships, except (`_dvs_sentence`): a placeholder
  nobody filled in ('(SPECIFY AREA)', '[EQUIPMENT]') is taken out, the
  sentences that name what a rule keeps out ("... protect against the
  entry of insects and rodents") are reworded without the pest
  (`DVS_SENTENCE_REWORDS`), and any other sentence naming vermin or sewage
  is dropped, so only the inspector's own words reach the text rule. An
  entry left with no text ships its item's title (item 38 in the
  registered pest wording, item 52 as 'Wastewater properly disposed').
  Remarks under items not marked out and the overall comments ship as
  inspector's notes, without sentences carrying an e-mail address, a phone
  number or the department's contact line, people written as 'staff'; a
  Comment beside an item's entries is a note on a cited item, never
  counted. A place is the roster's name and address (capitals to title
  case with initialisms kept, `_dvs_case`; the trade name after 'DBA';
  legal suffixes cut); a licensee listed with no address takes the newest
  report's. **The site does not open every licensee**: a licensee's own
  page prints 'License Number:' and its number above the details
  (`DVS_PAGE_LICENCE_RE`); for some (9 of 1,006 on 2026-12-14, five of
  them listed with no street) the site shows again the
  licensee the session opened before, without that line, and the files
  frame, which follows the session, lists THAT licensee's reports (2 of 134
  sampled pages carried the row before's files byte for byte, and the first
  live read shipped three reports under another business's name). Such a
  licensee is never read (`open_detail` answers no files page; counted in
  the log as 'no page of its own on the site', never a hold), and a report
  must print the licence number of the licensee it is filed under (305 of
  305 sampled) or it is unread ("another licensee's report"). The town is
  one of the county's (`DVS_TOWNS`), else as typed. A licensee filed under
  a person's name never ships, and the licensee page's phone, e-mail and
  mailing address are never read. The list has no type, so pools, recreation and event
  centres, hotels with no food word, pantries and caterers that name no
  kitchen go by name before a row is opened (`_dvs_name_out`: 50 of
  1,056); schools, child care and care homes ship tagged. **An outage is
  never counted**: on 2026-12-14 the vendor's host answered HTTP 502 for
  an hour. The licensee list is read again once after `DVS_LIST_PAUSE`;
  `DVS_OUTAGE_MIN` (3) searches failing one after another stop the run,
  what was read ships, and the slices and reports the outage cost are held
  NOT counted. The host's own 503 page ("HTTP Error 503. The service is
  unavailable.", every agency, about 09:00 UTC on 2026-12-13 and 12-14)
  carries Cloudflare's passive script
  (`/cdn-cgi/challenge-platform/scripts/jsd/main.js`, added to any HTML
  page it passes on): it is an outage, and `DNV_CHALLENGE_RE` (Denver's
  and this source's block check) no longer reads that script as a
  challenge; "Just a moment...", `cf-chl-`, `_cf_chl_`, a challenge form,
  an orchestrate script or a `Cf-Mitigated` header still are. No point
  (geocoded), `metro` ''. Sample (305 reports of 129 licensees, 2025 and
  2026, all read): routine A 234, B 34, C 6, F 3; 17 corrected
  follow-ups, 2 reopenings; 743 cited lines. Live 45-day read
  (2026-12-14): 1,056 licensees listed, 997 opened (50 left out by name, 9
  with no page of their own), 203 reports stamped in the window, 1 unread
  (a title row that does not read), none not downloaded, no search failed,
  19 minutes; 194 records at 189 places: 184 routine inspections (A 149, B
  27, C 7, F 1, a visit scored 56), 9 corrected follow-ups and 1
  reopening; 86 school kitchen records; no two records share a day and
  every line. Tests: `tests/test_davis.py` (reports built in
  the form's layout, made-up places).

- **Tooele County UT counts critical and non-critical lines but does not
  say which is which.** `fetch_tooele` (`TOO_`, group 'Tooele County UT',
  slugs `tooele` / `tooelecounty`, Sundays, 2026-12-21) reads the Health
  Department's lookup on the CDP Utah site (public.cdpehs.com/UTEnvPbl2,
  `DISTRICT=45`; the site's robots.txt is a 404; requests carry the honest
  DineScores user agent, unlike Salt Lake County's reader on the same
  vendor's other site). The establishment list is put on one page by its
  own pager (`TOO_PAGE_SIZE` 999; 381 places on 2026-12-21, under
  `TOO_MIN_ROWS` raises; the form posts its select filters too,
  `_too_form`), each place opens by its row's postback (about 3 s), its
  history lists date, type ('01 - Routine', '02 - Followup'), a blank score
  and the critical and non-critical counts, and each routine visit in the
  window that cites anything opens its violation page (Food Code or Utah
  R392 section, the section's title, the inspector's words). A page whose
  lines do not number the counts is unread and held. No tier is printed:
  the county's critical count goes to the lines whose section the Food Code
  rates most severe (priority where it says so, else priority foundation),
  the rest are core; each section once, 100 - 5P - 2PF - C. A line is the
  section and the inspector's words (Wyoming's name filter); with no words
  it ships the section's title, never a pest or sewage title. Routine
  visits only; places go by name (`_citytbl_name_ships`, the institution
  rules). Every run re-reads `TOO_REREAD_DAYS` (45), history from 2024; the
  whole list is opened each run (about 20 minutes). No point (geocoded),
  `metro` ''. A visit's id is `too_<number>_<yyyymmdd>`, and a second visit
  of one day and type gets `_2` (`_too_numbered`, as Salt Lake's same-day
  pairs; 2026-12-28). **The comments column shows a comment's first 100
  characters and '...'**: the whole comment is behind a rollover popup that
  the page asks for from its own page method (POST JSON to
  `ShowViolationsTable.aspx/GetRecordFieldValue` with the cell's table name
  and record key, `TOO_COMMENT_KEY_RE`; answers `{"d": [title, text, ...]}`).
  `_too_whole_comments` reads each cut one (one request each) and keeps the
  whole text only when it begins as the cut one did; one it cannot read
  ships cut and counts as 'comments left cut' (2026-12-28: every longer
  comment had shipped cut, against Jordan's rule that notes are never cut).
  Live sample (60 places since 2025): 115 inspections, A 110, B 4, C 1,
  none unread. Tests: `tests/test_tooele.py`.

- **Summit County UT's inspection map layer is a Survey123 form: one row
  per inspection, the county's score and each cited section filed under its
  tier.** `fetch_summit_ut` (`SUMUT_`, group 'Summit County UT', slugs
  `summitut` / `parkcity`, Sundays, 2026-12-21) reads the hosted layer behind
  the Health Department's inspection map (`SUMUT_LAYER`; the web map is the
  official record link). The layer also holds the inspector's user name and
  e-mail and the manager's e-mail: only `SUMUT_BASE_FIELDS` and the ITEM
  fields are ever requested, by POST (the field list is too long for a URL;
  `_sumut_rows`, checked against the layer's count; dates in the where
  clause as `timestamp 'YYYY-MM-DD 00:00:00'`). Each row: the inspection
  time, the establishment as a code of the layer's coded-value list
  (`_sumut_names`; '(DBA <name>)' gives the trade name; a code missing from
  the list takes its establishment id's name only where that name is known
  at the row's house number), street, a hand-typed town (`SUMUT_TOWNS`),
  the risk category ('Exempt' ships nothing), TOTAL_SCORE (0-100) and, per
  2017 FDA form item, IN / OUT / N/A with the cited Food Code sections in a
  field per tier (`ITEMn_P_VIOLATIONS`, `_Pf_`, `_PF_`, `_C_`) and the
  points taken (`ITEMn_SCORE`: 3 per P, 2 per Pf, 1 per C section). The
  score ships as the county's (`SOURCE_TIER_SOURCES`) and must equal 100
  plus the item points, else the row ships nothing; a line is '<item>:
  <title> (<sections>)' per tier field, the inspector's words for a group
  of items (`ITEMn_m_NOTES`) joined to the group's first cited line (else a
  note), NOTES and ADDITIONAL_NOTES as notes, all through Wyoming's name
  filter. Dates are the Mountain day (`_us_central_date`, the same day in
  working hours). Rows with no address (about one in ten) ship nothing.
  Every run re-reads `SUMUT_REREAD_DAYS` (60), history from 2025. First read:
  827 inspections at 324 places, A 807, B 15, C 5. Tests:
  `tests/test_summit_ut.py`.

- **The Wyoming Department of Agriculture is Iowa's site and report
  layout on the 2013 FDA form; C is critical, NC not, and the search
  answers HTTP 500 to a range longer than about two weeks.**
  `fetch_wyoming_ag` (`WDA_`, group 'Wyoming Dept of Agriculture', slugs
  `wyomingstate` / `wyag`, never `wyoming`: that is the MHD county slug;
  Sundays, 2026-12-21) reads wda.safefoodinspection.com (no robots.txt;
  the honest `IA_UA`, `_ia_post` and `_vt_fields` as Iowa). The department
  inspects every town outside Laramie, Natrona and Teton counties, whose
  own departments are on the MyHealthDepartment portal: a report in one of
  their towns ships nothing (`WDA_COUNTY_DEPT_TOWNS`). The search filters
  on each establishment's LATEST inspection, with no class filter, in
  ranges of `WDA_CHUNK_DAYS` (12; a month answers 500), split while one
  fills `WDA_SEARCH_CAP`; each row lists the place's past visits too. The
  same licence carries the meat plant, pool and spa inspections, each a
  report of its own on another form ('State Meat Inspection Report',
  'Aquatic Facilities ...'): only the 'Retail Food Inspection Report'
  ships, and only routine visits by the list's type and the report's
  Reason. The report (`_wda_report`, by position like Iowa's): the header,
  a grid of the 2013 FDA form's 54 items plus Wyoming's 55 (licence), 56
  (expired baby food, medicine), 57 (meat and poultry compliance, whose
  note answers a survey question) and 58 (USDA grind records), each IN /
  OUT / N/A / N/O with '(*)' corrected and 'R' repeat, the cited items
  (level C or NC printed once over a run of entries, item, code, the
  inspector's words, a correct-by date), "Non Violation Comments" by item,
  the published comment, a temperature table and the signatures (never
  read: the person in charge and the inspector; nor the permit holder,
  inspector id or telephone in the header). A report is read only when its
  date is the listed one and the grid reads (`WDA_MIN_GRID`); else it is
  logged, never held (it reads the same next week); one that does not
  download holds its day. The grid and the entries disagree on about one
  report in forty: an item written up under a row left IN counts (as
  Pinal's), and an item marked OUT with no entry ships under its title at
  its usual tier (as the MHD reader's bare 'NN:'). Scoring:
  each item once at its most severe entry, C at the item's usual 2017 FDA
  form tier when that is priority, else priority foundation (the 2013
  form's critical items hold both), NC core, 100 - 5P - 2PF - C
  (`SOURCE_TIER_SCORE_SOURCES`); a closure in the present tense caps at 65
  unless it is a fire or building closure. Establishment types: a place
  that prepares food ships (`WDA_SHIP_TYPE_RE`: food service, cafeteria,
  bar, bakery ...; schools tagged by name, child care centres by their
  type), a store of packaged food only,
  a convenience store, a hotel's continental breakfast, group homes and
  pools do not (`WDA_SKIP_TYPE_RE`). Inspectors write names into their
  words ("Discussed cooling with <first name>"), so every sentence of a
  line, item note and comment goes through `_wda_clean`: rule quotes,
  correction-report, contact and phone sentences go, a title before a name
  ('IIC <Name>') becomes 'the inspector', and a sentence holding a
  capitalised word not in `data/plain_words.txt` (the lower-case words of
  the Jev cache's lines, `scripts/plain_words.py`; a missing or short file
  stops the fetch) or a first name that is also a word ('Mark', 'Will') is
  left out (about one in four comments loses a sentence). A cited item
  left with no words ships its title (2013 item n is 2017's n+2 from 4 on:
  the pest item 36 in the registered pest wording, sewage 50 as
  'Wastewater properly disposed'). Every run re-reads `WDA_REREAD_DAYS`
  (30) of latest-inspection dates and ships their routine visits in the
  window; history from `WDA_HISTORY_START` (2025-01-01). No point
  (geocoded), `metro` ''. Live 30 days (2026-12-21): 208 places listed,
  321 routine reports, 138 of them meat plant or pool forms, 123 shipped
  (A 118, B 5; 27 school and 3 senior kitchens), 8 that the grid and the
  entries disagreed on, read since. Tests:
  `tests/test_wyoming_ag.py` (synthetic PDFs, made-up places and people).

- **Southeast Utah (Moab, Price, Green River) ships the department's letter
  grades from its grade map layer.** `fetch_southeast_utah` (`SEU_`, group
  'Southeast Utah', source 'Southeast Utah Health Department', slugs
  `southeastutah` / `seutah` / `moab`, Sundays, 2026-12-28). Found by a
  search of ArcGIS Online's public catalog for inspection layers
  (`sharing/rest/search`, 1,436 layers on 2026-12-28: every other current
  one belonged to a place already covered; Mont Belvieu TX is logged in
  docs/coverage-dead-ends.md). The department's Environmental Data page
  embeds a "Restaurant Grades Map" of one hosted layer: each place's trade
  name, street, town, ZIP, point, LATEST letter, date and a link to that
  report (a Google Drive file), and a second layer, a table the map does
  not show, with every inspection since December 2025 by permit number.
  The department's scale is A 90-100, B 80-89, C 70-79, D 60-69, F under
  60, so letters ship at band middles (A 95, B 85, C 75, D 65, F 55; the
  letter-only rule of 2026-12-12), no findings. A permit's visits are the
  table's rows plus the latest visit on its own row, one a day, the LOWEST
  letter where a day has several rows. **Only the fields the map shows are
  read: never the entity name (an owner's), the contact phone or e-mail.**
  The reports are linked (`source_url`), never opened: Google's download
  host turns every robot away. An instant at exactly midnight UTC is a
  typed date; any other is its Mountain-time day. The street is the
  department's "billing" field, which its map shows as the address: a row
  outside Utah, a PO box, or a point over 25 km from its town's other
  places (a school filed under its district's town) ships nothing. River
  outfitters, tour companies and hotels go by name. First read: 304
  inspections at 267 of 323 places (A 274, B 28, C 2; the two D's are
  hotel breakfast rooms). Tests: `python3 -m unittest
  tests.test_southeast_utah`.
