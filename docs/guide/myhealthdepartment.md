# The MyHealthDepartment (MHD) portal and its tenants

Read before configuring, sampling or debugging any MHD tenant. A tenant with
quirks of its own may also be in `sources/`.

- **A '<' an inspector typed is text, not a tag** (2026-12-25). The
  MyHealthDepartment portal prints inspectors' words unescaped, and the
  detail parser stripped tags with `<[^>]+>`: Austin's stock sentence for a
  holding temperature is "Observed improper hot hold of TCS foods, < 4
  hours. Observed rice at 115 degrees F<br />Corrective Actions: ...", and
  everything from that '<' to the next tag's '>' went as one tag, so the
  food and the temperature never shipped (56 of 1,999 Austin lines in four
  weeks, every one a holding-temperature finding; any tenant's "<41F" the
  same way). `_mhd_untag` (`_MHD_TAG_RE`) takes out only '<' plus an HTML
  element's name and its attributes, with no other '<' inside; anything
  else is text. Found by the source audit, whose REVIEW flags on the
  tenant's first audit were waved through as reworded sentences: **read a
  new source's `source_text_not_shown` flags one by one before merging it;
  a REVIEW verdict passes the gate and still hides lost words.** Stored
  lines heal as their inspections are read again (Austin's loaded months
  were read again). Any reader that strips tags from text an inspector
  typed has the same risk: prefer `_mhd_untag` to a bare `<[^>]+>` there.
  Tests: `tests/test_mhd_untag.py`.

- **An MHD item marked OUT with no comment is still a finding.** The
  observations block prints it as a bare 'NN:' (Tennessee follow-ups do
  this for every item still open); until 2026-12-09 the parser dropped it,
  so Twisted Oaks' follow-up at 95 with five items OUT read "no findings".
  It now ships as 'NN: <the item's title>' read from the page's compliance
  grid (`_mhd_out_item_titles`, only for an item the grid marks OUT), a
  `_MHDTitleLine` that no line rewriter touches. A pest title ships in the
  registered wording 'Insects, rodents, and animals not present' and a
  sewage title as 'Wastewater properly disposed' (`_mhd_item_title`), so a
  title alone never forces an F. On a no-score tenant these lines count
  toward the computed score, as any cited item does.
  A line that cites only a section ('5: 2-501.11', '14: 3-203.12(B)':
  Dallas and Fort Bend inspectors often write no words) ships as 'NN:
  <section> <the item's title>' the same way (`_mhd_citation_only`; the
  section stays first, so form tiers read the same), pest and sewage
  items as the safe titles alone; with no grid title it ships as printed.

- **MHD detail-page bans are temporary, search blocks are not.** The portal
  bans detail pages after a few hundred per ~15 min window and lifts it
  ~15 min later (measured Aug 2026); `_mhd_fetch_details_bulk` waits it
  out (`MHD_BAN_COOLDOWN`=900s, `MHD_BAN_COOLDOWNS`=16 per run, only inside
  the fetch deadline) and only then trips `_MHD_PORTAL_BLOCKED`. Don't turn
  a detail ban into a run-wide skip again.

- **MHD history backfills need score calibration.** Search-only backfills
  (no detail pages) are safe ONLY where the portal's `score` field is a
  real 0-100 score (Dallas, Plano, Frisco, Fort Worth, Portland-metro OR,
  Clark WA, Yolo — verified ≤4pt bias vs detail-computed scores). The
  `100−2×demerit` interim mapping runs 9-27 points HARSH for the CO
  counties and Utah County, and Tarrant's pre-2026 `score` mixes scales
  (a <50 demerit-like cluster) — backfilling those without the detail
  pass paints false F's. Detail pages rate-ban ~250 fetches/run (searches
  tolerate ~10k/day at `MHD_DELAY=3`).

- **MHD searches are one-day windows sorted on inspectionID.** Measured
  2026-11-03 over 16 jurisdictions x 3 weeks: the portal's default order
  (`'sort': {}`) pages unstably on inspectionDate ties — the weekly unsorted
  7-day read lost 6-9% of each week's rows (Dallas 28/256, Fort Worth
  22/192, Tarrant 27/190), always as rows repeated across pages — and ANY
  multi-day window returns one row per permit (its latest inspection), so a
  permit's Routine that earned a Follow-Up vanished (Plano 11/week).
  `MHD_WINDOW_DAYS` is 1 and `MHD_DEFAULT_SORT` is inspectionID asc for every
  plain jurisdiction (bucket entries keep the portal order; Orange County's
  newest-225 poll must stay unsorted). `_mhd_pages_consistent` fails a sorted
  query whose pages repeat a row (after one re-read) and the window then
  RAISES so the group goes red — do not check key order: Gwinnett's sorted
  pages are disjoint and complete but not in GUID order. Per-config `group`
  puts heavy jurisdictions in 'MHD metros (midweek)' (one fetch group per
  name, `_mhd_metro_groups`); per-config `exclude` drops rows by field regex;
  `_mhd_group_lag_note` leaves the group's source-lag note. The 2026-11-03
  backfill re-read the existing jurisdictions' last 90 days to recover the
  lost rows.

- **A portal tenant whose reports almost never show a finding is not
  publishing its findings.** `'clean_share_max': 0.9` (the West Virginia and
  Ohio districts; `_mhd_check_clean_share`): when over 90% of at least
  `MHD_CLEAN_SHARE_MIN` (20) detailed inspections of a run show no
  observation, the empty ones are dropped and held, the jurisdiction is
  reported failed (a red run) and only the reports that cite something
  ship. Mineral County WV showed no line on any of ten reports and
  Wheeling-Ohio County none on six; neither is configured. The printable
  report does not settle a single empty report: its violation counts are
  the detail page's lines counted (13 of 13 sampled), and some inspectors
  who do record findings never tick its In Compliance list (Marion County's
  cited report had none), so an empty list is not a paper report as it is
  in Montana. For comparison, 26% of Cuyahoga County's stored inspections
  cite nothing and 44% of the West Virginia sample.

- **The twelve small tenants of 2026-12-02 each sit on a reader an earlier
  tenant uses; sample before trusting the shape.** Two samples that day
  (thirty days, every report read, `mhd_probe.py` through the relay) of
  MyHealthDepartment tenants with 6 to 42 food rows a month; eleven are in
  'MHD metros (Thursday)' and Monroe County WV (`wv:mchd_wv`, Union,
  Peterstown; nine of twelve reports empty) is one more
  `_mhd_wv_district`. **Santa Cruz County AZ** (`az-santa-cruz`, slug
  `santacruzaz`: Nogales, Rio Rico): a real 0-100 score (79-99 sampled),
  shipped as it is; West Virginia's line and rewriter only label; Routine
  and Follow-Up visits. **Central Utah** (`utah-centralutah-county`,
  `centralutah`: Richfield, Manti, Gunnison, Loa): the district's 0-100
  score (a 100 had no line on any of six); a line is 'NN: <words>' or 'NN:
  R392-100-4; 4-501.111; ... <words>', the rules cut by `_ut_line`
  (`'line_rewrite': 'ut-form'`; the card's cleaner cannot strip that
  list). Its item numbers are the district's own (19 is food-contact
  surfaces, 31 the thermometer), so NO form-item tier: keyword labels.
  **Chatham Health District CT** (`chd`, `chathamct`: Colchester, East
  Hampton, Portland) and **Hancock County IL** (`il-hancock`,
  `hancockcountyil`: Carthage, Nauvoo): 'NN: S-SSS.SS (paragraph) <words>',
  no advice, `'tiers': 'wv-form'`. Chatham's '(P)' after a section is a
  PARAGRAPH (2-103.11 (P)), never a tier, which is why it is not
  'il-form'. Hancock's 'Class B - Fee Exempt' permits are the school and
  church kitchens. **Oak Park IL** (`il_oakparkdph`, `oakparkil`) and
  **Montgomery County IL** (`il-montgomery-county`, `montgomerycountyil`:
  Hillsboro, Litchfield): Jackson County's 'NN: <words>', the form item's
  tier (item 59, Illinois's allergen notice, on keywords); Montgomery's
  follow-ups reprint the routine lines. **Pike County IL**
  (`il-pike-county`, `pikecountyil`: Pittsfield) and **Clinton County IL**
  (`il-clinton-county`, `clintoncountyil`: Carlyle, Breese, Trenton): the
  county's printed (P) / (Pf) / (C), `'tiers': 'il-form'`. Pike adds
  'Corrective Actions: <advice>' (cut by 'wv-form') and the portal prints
  the word 'undefined' before that label on some lines, which
  `WV_ADVICE_RE` takes with it; `IL_CITATION_RE` also reads a section
  typed with a hyphen ('4-204-112 B&C (C)'). Clinton's follow-ups reprint
  the routine lines and 'Non-Profit Organization' is a permit type.
  **Tehama County CA** (`ca_tehama`, `tehama`: Red Bluff, Corning): San
  Luis Obispo's line ('NN: <CalCode sections> <words>', `_ca_line`) but NO
  score, so `'tiers': 'ca-form-items'` scores it: items 1-23 two points,
  24 on one, each item once (`_ca_form_score`). 'ca-form' itself stays
  out of `MHD_FORM_SCORERS`: San Luis Obispo's county score is never
  recomputed. Nothing there is ever 'priority', so an F comes from the
  text rule alone. The slug also carries storage tanks, water systems and
  body art (`programs` 'FOOD', `inspection_types` 'Food'). **Monroe
  County WI** (`wisconsin-monroe`,
  `monroecountywi`: Sparta, Tomah): a county that inspects as the state's
  agent, West Virginia's line with advice; its follow-ups cite nothing.
  **Jasper-Newton TX** (`tx_jaspernewton`, `jaspernewtontx`: Jasper,
  Newton, Kirbyville): score 0 or nothing on every row, 'NN: [section]
  <words>' on the FDA form's numbers (38 pests, 55 premises; NOT the
  Texas form's 47 items, so never 'tx-form'), some ending 'Corrective
  Actions: COS'. Routine visits only everywhere but Santa Cruz. All with
  no score carry `clean_share_max` 0.9; between a third and three
  quarters of their sampled reports cite nothing. Samples: Santa Cruz A
  8, B 1, C 2 (one C from "Dead roaches were found near traps"); Chatham
  A 15, B 7, C 1; Oak Park A 4, F 1 (67 on twelve lines); Montgomery A
  21; Tehama A 18; Monroe WI A 10, B 1, C 1; Central Utah A 12; Pike A
  10, B 2; Hancock A 7; Clinton A 12; Jasper-Newton A 7, F 1 (rodent
  droppings in a shop); Monroe WV A 8. Tests:
  `tests/test_small_portals_2026_12.py` and `..._12b.py`.

- **Tenants that were empty in November can start publishing: re-run the
  search-only recheck now and then.** On 2026-12-02 the 125 slugs that
  answered no rows on 2026-11-22 were searched again (ten days each,
  `mhd_details` 0, ten minutes; searches alone are not banned): nine had
  food rows, the Oregon counties, the Georgia districts and the Wisconsin
  agent counties still none. Built that day (`tests/..._12c.py`):
  **Henry and Stark counties IL** (`henry-stark`, slug `henrycountyil`,
  display name 'Henry County IL': Geneseo, Kewanee, Colona; about 48 food
  rows a month). A line is 'NN: S-SSS.SS (paragraphs) <the section's
  TITLE>: *P|*Pf|C <the inspector's words> Corrective Actions: <the rule's
  text>'. `_hs_line` (`'line_rewrite': 'hs-form'`) cuts the title and the
  rule (6-202.15's says "the entry of insects and rodents") and writes the
  tier in the brackets DeKalb County prints, so `'tiers': 'il-form'` reads
  it as stated: '23: 3-501.17 (A) (Pf) <words>'. A line with no words
  ships as its citation, a county ordinance item (58, allergen training,
  no section) as '58: <words>' at the item's tier. All 44 sampled lines
  matched; a line with no tier marker keeps its head as printed. Routine
  visits; food pantries, day care, schools, nursing and long-term-care
  homes, rented rooms and caterers are permit types. Sample: 25 reports,
  3 empty, all A. **Navajo County AZ** (`navajo`, `navajocountyaz`: Show
  Low, Holbrook, Snowflake, Winslow, Pinetop-Lakeside; about 54 a month):
  'NN: S-SSS.SS (paragraph) <the words and the rule restated in one
  run>', no label between them, so the line ships as written (like San
  Luis Obispo's) with `'tiers': 'wv-form'`; none of its 27 sampled lines
  trips the text rule (re-check on a new sample if the wording changes).
  `purpose_allow` 'Regular' (its routine visit; a Follow-Up restates what
  is open); program 'Food Establishment'; permit types are risk types, so
  institutions go by name and a food truck by its ADDRESS: the county
  writes the unit's class there ('Mobile Type III', 'Mobile Food Unit Type
  I') with no town or ZIP, and the first backfill shipped 32 of them in
  Holbrook with no pin (`exclude` on `addressLine1`; deleted by
  `data/d1_seed_2026-12-03_navajo_mobile_units.sql.gz`). After a tenant's
  first backfill, list its places with no ZIP or no pin: that is how
  these showed. Sample: 23 regular reports, 5 empty, all A.
  **Madison, Henry and Highland counties OH** (`oh_madison`, `oh_henry`,
  `oh_highland`: London, Napoleon, Hillsboro) are ordinary
  `_mhd_oh_district` entries in the Ohio group (42 districts now); 'Mc
  Clure' and 'Mcclure' are one town (`MHD_OH_CITY_MAP`). Samples: Madison
  14 read, 6 empty; Henry 16 A; Highland A 5, B 2. **Nicholas, Boone and
  Taylor counties WV** (`wv:nicholas`, `wv:boone`, `wv:wv-grafton-taylor`:
  Summersville, Danville, Grafton; eleven food rows a month each) are
  ordinary `_mhd_wv_district` entries (22 departments now). Nicholas's
  inspector writes long observations (9 of 11 reports cite something),
  Grafton-Taylor cites '02: 2-102.12' with no words on some reports
  (ships as 'Food Code 2-102.12') and its follow-ups can reprint a
  routine line; Boone showed a line on 2 of 11 reports, the rest grocery
  and convenience stores, so watch its share (`clean_share_max` needs 20
  reports in a run, which a weekly run of three never has). All 32
  sampled reports grade A. `il_kankakee` showed
  one row in thirty days (not built). A probe run that reads more than
  about 110 report pages inside half an hour is cut by the portal's ban
  (the 13:33 UTC run got 43 pages after runs of 114 and 70): split
  samples into runs of 50 to 60 pages, 15 minutes apart.

- **MHD jurisdictions carry their own row filters; do not loosen them.**
  Besides `programs` and `exclude`: `inspection_types` (Amarillo's vended
  water and farmers-market forms share the food program on other scales and
  would grade F; Minot's FOOD ESTABLISHMENT form runs under three programs),
  `purpose_allow` (read through `_mhd_row_purpose`: NET Health sends
  `purpose_retail_food`, Amarillo `purpose1`/`purpose2`), `city_map` (St.
  Louis arrives in three spellings and the id hashes the city),
  `observation_exclude` (Cheyenne's item-999 line is the inspector's praise,
  not a violation) and the `tx-demerit` scale (Smith County: the Texas
  form's demerit total, shipped as 100 − demerits and trusted like a '100'
  score; `MHD_TRUSTED_SCORE_SCALES`). The 2026-11-22 entries also drop mobile
  units by permit type and pre-opening visits by purpose.

- **A published 0 on a 0-100 MHD scale is "not scored", never a zero.**
  Orange County TX sends 0 on every `Visit` row and on unscored follow-ups,
  Dallas on its 'Retail Food Establishment (No Score)' visits, the
  Portland-metro counties on lodging visits; each shipped as an F at risk 0
  with nothing cited. `_fetch_mhd_jurisdiction_api` now grades such a row
  from its observations and leaves it out when it has none
  (`unscored_zero`); a window that is mostly zeros raises. The `tx-demerit`
  and `demerit` scales keep their 0 (no demerits). Multnomah, Washington and
  Clackamas counties also publish hotel, RV park, organised camp and pool
  inspections on the restaurant slugs (`MHD_OR_NON_FOOD_TYPE_RE`, an
  `exclude` on `inspectionType`; every food type starts with 'Food'). The
  stored rows were cleaned on 2026-11-26 (`scripts/unscored_cleanup.py`,
  export built from the site's own `/api/restaurants/:id` and `/history`):
  265 places deleted (257 of them F's: motels, RV parks, camps, and 8 Dallas
  places with only unscored visits), 846 inspections removed, 194 rows
  rebuilt or re-weighted (F's among them 89 to 7, the 7 with a pest line).
  Austin's Socrata dataset does the same (seven 0 rows, all warehouses or
  distributors with no violations; its lowest real score is 55):
  `fetch_austin` skips a score of 0, and
  `data/d1_seed_2026-11-29_austin_unscored.sql.gz` deleted the five stored
  places (2026-11-29). A D1 scan that day found no other source with a 0
  and no violations except Arlington's 'Closed by COA' closures (an F by
  the verdict rule) and Florida rows whose official counts reach 0.
  A 0 also left a sticky F behind: a kept data.js record never upgrades an F
  without new text (`_apply_grades`), so the cleanup re-reads the latest
  lines' text decision rather than keeping the stored F.
  **No score at all is the same thing on a tenant that scores its visits**
  (2026-12-25): a row whose `score` is null or blank on a '100',
  'tx-demerit', 'points' or 'neg-points' tenant (`MHD_TRUSTED_SCORE_SCALES`)
  goes through `unscored_zero` too: graded from its observations, left out
  when it has none, and a window mostly without scores raises. Until then
  `_parse_mhd_record`'s placeholder risk of 70 shipped whenever the report
  page was never read (the search-only history loads of 2024 to July 2026:
  about 1,800 stored DFW visits, a C with nothing cited) and the detail pass
  made it a clean 100 when the page listed nothing (Plano publishes no score
  on about one visit in ten; those read as A's). A 'none' tenant (its form
  publishes no score) keeps its empty reports as clean visits. Fort Worth's
  no-score rows were mostly its child care sanitation form ('Child Care
  Facility', 'Childcare Tier N': outlets, fences, diapering) and its lodging
  form ('Hotels/Motels'): not food, left out by an `exclude` on
  `inspectionType` (`DFW_FW_NON_FOOD_TYPE_RE`, added to `DFW_EVENT_EXCLUDE`);
  'Child Care Kitchen' is the food form and ships. The stored rows are for
  `scripts/unscored_null_cleanup.py` (a per-source history export; `--check`
  runs its seed on a SQLite copy and reports every letter that moves; event
  booths are left to their own cleanup). It deletes stored visits, so its
  seed waits for the owner's word. `scripts/mhd_probe.py` counts each
  tenant's no-score rows by type and purpose (`null_score`) and
  `--null-details` (probe input `mhd_null_details`) reads their pages.

- **The six portal tenants of 2026-12-24 each sit on a reader an earlier
  tenant uses, except Union County NC, whose line is North Carolina's
  comment.** A search-only recheck of 35 MyHealthDepartment slugs
  (`probe-sources.yml`, `mhd_details` 0) found six publishing; a detail
  sample of 12 pages each (run 51565816147) gave their shapes. **Union
  County NC** (`ucnc`, slug `unioncountync`, 'MHD metros (Thursday)',
  `metro` 'Charlotte'): the state's official 0-100 score, shipped floored
  like every North Carolina county's, on Inspections and Re-Inspections
  alike; a few rows print it without its decimal point ('955' for 95.5):
  `score_tenths` reads a score over 100 as tenths and keeps the half point
  on `original_score` (`_mhd_tenths`). A line is 'NN: S-SSS.SS <the rule's
  text> (P|Pf|C) <the inspector's words>', or, from other inspectors,
  'NN: S-SSS.SS Priority - <the rule's text> // <the words>': the tier as a
  word before the rule and '//' before the words, which the statewide
  reader's sentence splitter does not take for a break (the first branch
  audit caught the words of such lines being dropped and the item's title
  shipping instead; `NCM_TIER_WORD_RE`, `NCM_SLASHES_RE`; the audit's
  allowlist strips the rule's sentence, `strip` > `ucnc`, so a lost
  observation still shows). `'line_rewrite': 'nc-form'`
  (`_ncm_line`) ships 'NN: <section> (<the county's mark>) <what was
  seen>' through the statewide reader's `_nc_comment`: the rule's text
  never ships (6-501.111's names every pest; with nothing seen the pest
  and sewage items ship in the registered wording), the section's
  paragraph is printed glued to it ('2-102.12(A)') and the county's mark
  in a bracket of its own, so `'tiers': 'nc-form'` (`_ncm_form_tier`) never
  takes a paragraph '(P)' for a mark; with no mark the Food Code's tier
  for the section, else the item's. Programs: 'Food Service' with the
  'Food Code 2017' form only (the slug also carries institutions, child
  care and school building sanitation forms in demerits, pools and tattoo
  studios); mobile units, pushcarts, commissaries and limited food service
  go by permit type, as on the statewide source. **Lenawee County MI**
  (`lenawee-mi`, `lenaweemi`): no score, 'NN: S-SSS.SS (paragraphs) <words>
  Corrective Actions: <what was done>' on the 2013 FDA form's numbers, so
  Taney County's tier reader (`'tiers': 'mo13-form'`, no rewriter); nine of
  twelve sampled reports cite nothing (`clean_share_max` 0.9); Routine
  visits; 501(c)(3) kitchens, mobile and temporary units by permit type.
  **South Plains TX** (`tx_southplains`, `southplainstx`: Lamesa, Seminole,
  Brownfield): the Texas form's demerits (`'score_scale': 'tx-demerit'`),
  'NN: <words or the item's title>' on the Texas form's 47 items
  (`'tiers': 'tx-form'`, the first tenant of this table to use it). **Ledge
  Light Health District CT** (`llcthd`, `ledgelightct`: New London, Groton,
  Waterford, East Lyme, Old Lyme, Stonington, Ledyard): Chatham's shape, no
  score, `'tiers': 'wv-form'`; 'Groton (City)' and 'Groton (Town)' are
  Groton (`city_map`), a row with no state is Connecticut's, charitable
  feeding sites go by permit type. **Jackson and Morgan counties OH**
  (`jacksoncountyhd`, `morgancountyhd`) are ordinary `_mhd_oh_district`
  entries in the Ohio group (44 districts then); 'Mcconnelsville' ships as
  'McConnelsville' (`MHD_OH_CITY_MAP`). Wasatch County UT (`wchd`) showed
  only lodging rows in its sample and is not configured. Tests:
  `tests/test_small_portals_2026_12d.py`.

- **A portal tenant that looks empty may only need a search string, and
  one that ignores its date filter is read as a permit list; a search term
  is trusted only after a cross-check.** (2026-12-24.) Every tenant logged
  as "answers no rows" or "the date filter is ignored" was asked again WITH
  a search string (`probe-sources.yml`, `mhd_find` 'a'): seventeen answered.
  Three shapes. (1) **The date filter works once a search string is sent**
  (Cleveland, `oh_cleveland`: a plain date search answers nothing, so every
  recheck called it empty): bucket mode, `search_terms` ['441',
  'Cleveland'] with one-day windows; each of those two terms answered every
  row any of six terms found on five sampled days (`mhd_terms`), 7 to 17
  rows a day, the purpose filter ignored. An ordinary Ohio district
  otherwise (the state form, 'MHD Ohio counties', Thursdays). (2) **The
  date filter is ignored and a search answers one row a permit, its latest
  inspection** (Orange County CA, Toledo-Lucas County, St. Clair County
  MI): config `'permit_list': [terms]` (`_mhd_permit_rows`, one listing
  for the whole window in `_fetch_mhd_jurisdiction_api`; the rows dated in
  the window are kept). A term is a ZIP prefix: when its ascending and
  descending inspectionID answers share a row they are the whole set, else
  it is split (`_mhd_permit_children`: a prefix by its next digit, a ZIP by
  the next ZIP+4 digit where most rows carry one, else by a digit of the
  street address, '3 43615', up to three digits); a term that cannot be
  split and is still short is named in the log and the group's detail.
  Toledo ('434 435 436'): 2,373 permits, 2,140 food, 47 searches, seven
  minutes; St. Clair ('480'): 738 permits in 13 searches. (3) **A rolling
  three weeks whose search does not match every ZIP** (Lake County OH:
  '440' listed 51 permits of the 113 the names found; Geauga's ZIPs
  matched none): `permit_list` of `MHD_PERMIT_NAME_TERMS`, the 36 letters
  and digits, complete while no one of them fills both ends of the cap
  (Lake 113 permits, Geauga 49). **Never trust a term scheme unmeasured:**
  Virginia's statewide slug silently drops 40% of permits under a search
  string, and Lake's ZIP dropped half. The dry run is `probe-sources.yml`
  with `mhd_permit_list` (terms, or '@names') and `mhd_permit_check` ('a
  e': the two ends of broad name searches, whose rows inside the listing's
  ZIPs must all be in the listing; St. Clair 0 of 449 missing). It ships
  nothing and prints counts only. A permit list shows each permit's LATEST
  visit only, so a permit inspected twice between two runs keeps the later
  one: the group ('MHD permit lists', slug `mhdpermits`: `oh_toledolucas`,
  `oh_lake`, `oh_geauga`, `st-clair-county`) runs on Sundays AND Thursdays,
  and history builds from the runs (Toledo's tenant holds visits since
  about June 2026, St. Clair's permits back to 2020, Lake and Geauga three
  weeks). An unread listing ships nothing for the tenant and holds its
  window (never a partial list). Toledo's event stands are the permit type
  'Temporary FSO' (excluded there); St. Clair types a township or 'Port
  Huron City' as the city, so the town is the ZIP's postal town
  (`'zip_towns'`, `MHD_ST_CLAIR_ZIP_TOWNS`), its lines are Lenawee's shape
  (`'tiers': 'mo13-form'`), Routine visits only, charitable licences,
  STFUs, mobile units and camps by permit type. Van Wert County OH
  (`oh_vanwert`) and Hardy County WV (`wv:wv-hardy`) simply started
  publishing in 2026 and are ordinary district entries (46 Ohio districts
  with Cleveland, 23 West Virginia departments). Not built: Grays Harbor
  County WA (its search matches names only and 'a' fills both ends: it
  needs a two-letter name sweep), Columbia County WA (26 permits), Shelby
  OH (nothing since June 2026); `gdph` is Cobb and Douglas counties GA,
  which the Georgia source already reads. All of these are MyHealthDepartment
  tenants: shared lane only, never a lettered lane. Tests:
  `tests/test_mhd_permit_list.py` (a stand-in LIKE search).

- **Uncas Health District CT, Bear River UT and Joplin MO (2026-12-24):
  three tenants found by asking every tenant not yet read for a search
  string, the last two with a line shape of their own.** After the
  "empty" tenants, the rest of the portal's directory (343 tenants: 207
  configured, 68 already asked) was asked the same way (`mhd_find` 'a'),
  then six were sampled (thirty days, twelve reports each, run
  51606739534). All three are in 'MHD metros (Thursday)' with no score
  published, `clean_share_max` 0.9 and Routine visits only. **Uncas Health
  District CT** (`uhd`, slug `uncasct`: Norwich, Montville / Uncasville,
  Griswold, Lisbon, Bozrah, Lebanon, Voluntown): the 2022 FDA form, 'NN:
  <the inspector's words or the portal's library sentence>' with no
  section, so `'tiers': 'wv-form'` gives every line its form item's usual
  tier (Jackson County IL's shape); a cited item sometimes prints only its
  title and tier marks ('21: Proper Hot Holding Temperatures (P)'), which
  ships as printed. Mobile units ('MFU') and seasonal classes go by permit
  type. 11 of 12 sampled reports cite something: A 9, B 2, C 1. **Bear
  River Health Department UT** (`brhdut`, slug `bearriverut`: Logan,
  Brigham City, Tremonton, Smithfield; Cache, Box Elder and Rich counties):
  left out on 2026-11-30 (17 of 25 routine reports empty). The portal
  prints each finding AFTER the label 'Corrective Actions:' with only the
  citation before it ('38: 6-202.15 Corrective Actions: Outer openings are
  not protected ... back door propped open'), so `finding_text()` would
  read the whole finding as advice: `'line_rewrite': 'brh'` (`_brh_line`)
  drops the label when nothing but the citation precedes it, and writes
  '(A)(2) & (B)' as '(A)(2),(B)' (the card reads a citation up to its
  first word). The library sentence ships with the inspector's words
  after it ("Pests are not eliminated within the facility." names no
  pest, so only what an inspector adds can force anything). 6 of 12
  sampled reports are empty; the lines there carry inspectors' own words,
  so an empty report reads as a clean visit and `clean_share_max` watches
  the share. Mobile units and catering commissaries go by permit type;
  emissions stations, tanning and pools are other programs. **Joplin MO**
  (`jhd`, slug `joplin`): a line is '<chapter>: <section> Type: <Corrected
  On Site,Repeat,Violation> Violation Code: <section> – <Priority|Core> –
  <the section's title> <the inspector's words> Comments: <the words
  again> Corrective Actions: <advice>'. `_jhd_line` ships '<section>
  (P|Pf|C) <the words> [Corrected on site.] [Repeat violation.] Corrective
  Actions: <advice>': the words are the Comments box (the title runs into
  them before it and never ships beside words: "Controlling Pests"); with
  no Comments box the title and words ship as printed, a pest or sewage
  title as 'Food Code <section>'. `'tiers': 'jhd-form'` reads the city's
  own tier from the bracket `_jhd_line` writes last before the words (a
  paragraph '(C)' before it is not a tier) and counts each SECTION once at
  its most severe line (`_jhd_form_score`; three rusted things are three
  lines under 4-501.11). The row's `InspectionOutcome` (Pass / Fail) goes
  to `results` and a Fail is a C at best, a closure an F (`verdict_caps`,
  Taney County's rule: the one sampled Fail was a single cold-holding
  citation with a revisit due). 'Routine Re-Visit' is the follow-up and
  ships nothing; mobile units and concession stands go by permit type, a
  vendor's Kansas or Oklahoma address by state. 5 of 12 sampled reports
  empty; the seven with lines score 91 to 98. Also sampled and NOT built
  (docs/coverage-dead-ends.md): Fulton County IL (`fulton`: the rule's
  sentence and the inspector's words run together), Lake County CA
  (`ca-lakecounty`: one food visit in thirty days), Hampshire County WV
  (`wv-hampshire-county`: 11 of 12 reports empty); and two leads for
  places already covered, San Francisco's and Marin's own tenants. Tests:
  `tests/test_small_portals_2026_12e.py`.
