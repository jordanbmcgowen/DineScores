# Other vendor platforms, and which sites may be read

Tyler publicportals (Georgia, Louisiana), Hedgerow / Hedgehog, Paragon
(Montana, Kansas City), Tyler self-service, and the robots.txt rule.

- **Tyler publicportals (Georgia, Louisiana) filter on the FACILITY's last
  inspection.** Every listed facility costs one `inspectionsData` call, a
  facility inspected twice in the window is listed once and its earlier
  visit comes from the history, which is why windows are single days and
  inspections are deduped by id. Louisiana's search answers 500 without the
  `keyword` key and treats both date bounds as strictly exclusive (one day =
  from day-1, to day+1); its printable notices are a ~4-request token bucket
  (one worker, Retry-After, `LA_PRINTABLE_MAX_PER_RUN`, `LA_PRINTABLE_MAX_MINUTES`;
  a failed printable ships the item titles, never a hold). Notices are read
  newest first, and one the budget or deadline leaves unread holds the
  window only when its inspection is from the last `LA_NOTICE_HOLD_DAYS`
  (14); an older one ships on its titles. Every run re-reads every notice in
  its window, so holding the oldest unread one kept the window two months
  long (140 minutes of listing before the first notice) and Louisiana's
  latest sat at 2026-09-28 for a month. A manual refresh's
  `louisiana_notice_minutes` input raises the budget for a catch-up.
  **A notice already stored is not read or shipped again** (2026-12-27):
  each run re-ships its window plus 14 days, and D1's upsert writes what
  the run read over what it holds, so a notice the budget left unread went
  out on its titles and wiped the narrative an earlier run had stored (the
  weekly run of 2026-12-27 read 2,142 of 4,886 notices and re-shipped 2,742
  on titles; that night D1 held 111,678 Louisiana inspections on titles
  alone against 10,790 with the inspector's words, 16,639 of them a place's
  latest visit). `data/louisiana_notices.json` (`LA_NOTICES_FILE`, set by
  `refresh-data.yml`; source_id -> date, `LA_NOTICES_KEEP_DAYS` 400) lists
  every notice read; an inspection on it with the same day is taken out of
  the run's records (`_la_enrich_factory`), so the budget goes to notices
  never read. The workflow commits the file with data.js and the freshness
  file, only when D1 took the run, and `push_refresh_commit.sh` three-way
  merges it like the freshness file. Unset (tests, the source QA audit),
  every notice is read and shipped as before. A failed or unread notice is
  not listed and is tried again while its day is in a window. Seeded from
  the D1 export of 2026-12-27 (6,135 stored narratives since 2025-11-22).
  Tests: `tests/test_louisiana.py` (`StoredNoticeTests`). A Georgia row has no county: the
  county EH phone (`GA_ATLANTA_EH_PHONES`) is the only 'Atlanta' signal, and
  Gwinnett/Newton/Rockdale are re-checked by county filter every run so they
  stay on the MHD `gwinnett` slug. **A list page that 500s on every try while
  the next page reads is a poison row**: skipped, held per day
  (`list-page:<day>`, counted) and red until given up (Louisiana's
  2026-11-05 list did this for three weeks, and raising on it shipped
  nothing for the state twice); two bad pages in a row still raise.
  **Every facility whose history failed or held an inspection is read a
  second time** at the end of the run (`TP_REREAD_PAUSE`, at most
  `TP_REREAD_MAX`): Georgia serves ~0.5% of histories incomplete under load,
  all complete on a re-read, and each run's earliest one had held the
  state's freshness at the window start since September.
  **Older history comes from a `tp_history` chunk** (2026-12-21): the
  listing filters on each facility's LAST inspection, so a chunk with
  `since_date` and `until_date` lists the places last inspected in that
  window and, by default, ships their visits from 14 days before
  `since_date`. With `refresh-data.yml`'s `tp_history` input
  ('FROM..BEFORE', `TP_HISTORY`, `_tp_history_window`; only with an
  `until_date`) it ships each listed place's visits from FROM to the day
  before BEFORE instead: older visits behind what earlier runs stored, never
  those again (Louisiana's stored notice text would give way to the
  history's titles). Georgia, Louisiana, Rhode Island, Montgomery County PA,
  Madison County IN and Columbia MO all read through `_tp_fetch`; since
  2026-12-25 Philadelphia's reader (the search.cfm template, also listed by
  each facility's LAST inspection) takes the same input and honours
  `until_date` (it read only `PHL_UNTIL_DATE`, so a history chunk listed
  every day to today and spent its deadline listing). Tests:
  `tests/test_tp_history.py`, `tests/test_history_floors.py`.

- **Hedgerow portals have no server-side date filter.** Pima's whole
  facility list (5,177 rows, 5 MB) answers only sorted by id (the SPA's own
  name sort 500s) and the county publishes ~16 days late; Mesquite's list
  hides `lastInspectionDate` and `facilityType`, so every facility's
  inspection list is read each week (~700 requests) and its schools ship;
  Lubbock pages newest-inspected first and stops at the window. Mobile units
  are dropped by type (`HH_MOBILE_TYPE_RE`; 84 Pima trucks share one
  commissary address). An unread checklist drops the inspection; an unread
  facility list holds the whole window.

- **Paragon Inspections Online (Missoula, Gallatin, Flathead MT; Kansas City,
  Platte County and Clay County MO; Grand Island NE; Eastern and
  Southeastern Idaho; Ogden UT) prints rows that are not findings and a
  tier that is not a severity.**
  Flathead records its bonus credit for temperature logs as Risk Factor rows
  ("this facility exceeds regulatory requirements"; a third of its
  higher-tier rows): `IO_COMMENDATION_RE` drops them AFTER the report is
  checked against the document's counters, which count them. Montana's
  higher tier is a section of the state form holding Priority and Priority
  Foundation provisions alike, so the standard titles in `IO_MT_PF_TITLES`
  (provisions the FDA Food Code marks Pf at most) ship as
  priority_foundation; scored 5 points each they made 11% of Missoula's
  inspections F while the county's own letters had none below C. An unknown
  title stays priority. Central District NE (Grand Island, 2026-12-03) is
  the same: its risk-factor column holds Pf provisions ('Demonstration', the
  sanitizer test kit), re-tiered by `IO_NE_PF_TITLES` through the portal's
  `pf_titles` key (226 inspections from 2026-09: F 8 to 1). A sweep of the
  host over every county and place of sixteen states found only it and
  Buffalo County NE (`ne/buffalokearney`, two rows from 2025, not read).
  Kansas City's Critical is the city's own severity
  and is never re-tiered. Flathead's published letter only caps
  (`IO_GRADE_RISK_CAP`: B 89, C 79, D and F 69; an unknown letter is an
  unread inspection). The vendor score column the agencies switched off is
  never shipped. A report with fewer rows than its counters is unread
  (dropped and held), more rows ship. One host for every database: one
  shared throttle, 1 request a second; each window starts 14 days early.
  **Weber-Morgan Health Department UT** (`IO_PORTALS['webermorgan']`,
  `ut/weberogden/inspect.nsf`, slugs `webermorgan` / `ogden`, Sundays,
  2026-12-12: Ogden, Roy, North Ogden, South Ogden, Riverdale, Morgan)
  prints a third shape: a row's first cell is the Food Code section cited
  ('3-501.17(A)'), its title the rule's WHOLE text, then 'RECOMMENDED
  RESOLUTION:' (the department's advice, never read) and the inspector's
  words. `code_lines` in the portal's config ships a row as '<section> <the
  inspector's words>' (`_io_code_line`; a row with no words ships the rule's
  text, or 'Food Code <section>' when that text names pests or sewage:
  6-501.111's names every pest), and a Critical row whose section the Food
  Code marks Priority Foundation at most ships as priority_foundation
  (`_io_code_is_pf`: `_pa_code_tier`, plus `IO_CODE_PF_SECTIONS`): the
  department marks date marking, soap at a hand sink and a sanitizer test
  kit Critical alike, as Montana's and Nebraska's higher tier does. The
  town is typed by hand (11 spellings of 5 towns in 495 reports) and the id
  hashes it: `towns` in the config makes `_io_town` read a spelling as the
  town of that list it names or nearly names (`IO_TOWN_CUTOFF` 0.8:
  'Marriot Slaterville', 'Washington Terr', 'N Ogden'); a town outside the
  list stays as typed. Only this portal sets either key; the others read as
  before. History from 2025-01-01. Trial (2026-09-17 on): 495 inspections,
  none unread, A 401, B 74, C 18, F 2. Tests: `tests/test_weber_morgan.py`.
  Databases live at `<state>/<county><seat>/inspect.nsf`; asking the host for
  that path over Missouri's and Montana's counties (2026-11-30) found Clay
  County (`mo/clayliberty`, shipped: 746 places, 2,200 inspections since
  2025-11-01, A 86%, F 1%), Yellowstone County (`mt/
  yellowstonebillings`, 100-180 inspections a month until September 2026,
  then none: it moved to the state portal, which already ships Billings) and
  Lewis and Clark County (`mt/lewisandclarkhelena`, dwindling since August
  2026); the last two are not read. Never probe the host's Domino system
  databases (`names.nsf`, `catalog.nsf`, `log.nsf`): only the public
  `inspect.nsf` pages are ours to read.

- **The second Hedgerow group (District Health Department #10 MI, Monroe
  County MI, Bloomington MN) publishes no score; each citation states its
  severity.** Found 2026-11-30 through certificate transparency
  (`crt.sh/?q=%25.hedgerowsoftware.com`; each tenant's
  `/api/v0/portal/siteInfo` names its program GUID). Same client as Pima
  (`_fetch_hedgehog`), configured in a second `HH_PORTALS.update` block:
  100 - 5P - 2PF - C over the cited lines, the tier being the portal's own
  word (Michigan: Priority / Priority Foundation / Core, and 'LAW', a
  Michigan Food Law citation, counts as core; Bloomington: P1 / P2 / P3).
  A citation with no severity leaves the checklist unread
  (`require_severity`), never a keyword tier. Routine visits only
  (`ship_reason_re` / `ship_type_re`): a follow-up reprints or clears the
  routine visit's items. An empty checklist ships as a clean visit only
  when the inspection row's `hasInfractions` says so (District 10,
  Bloomington) or the checklist prints the whole form answered (Monroe);
  otherwise it is unpublished, dropped and held. One observation cited
  under two paragraphs of a rule prints the same line twice and counts
  once, at the more severe tier (`merge_same_observation`; 33 of Monroe's
  1,089 lines). The pest and sewage form titles are reworded
  (`HH2_TITLE_REWRITES`); the inspector's words after them still reach the
  text rule. No facility type on the Michigan portals: churches, schools,
  camps, township halls, senior meal sites and temporary units go by name
  (`_hh2_name_ships`; veterans' and fraternal lodges stay). Bloomington
  types the licence area after the name ('- Restaurant', cut off by
  `HH2_BLOOMINGTON_AREA_RE`): a place's areas are one restaurant, the
  'Grocery', produce, meat and dairy areas ship nothing (Kohl's, a tyre
  shop and Walgreens are 'Grocery'; a store's deli, bakery and sushi
  counters stay), nor do micromarkets, schools, staff cafeterias and care
  homes. It is `metro` 'Minneapolis' (the Minneapolis source does not
  cover it), and its inspectors cite a median of three items a visit, each
  observation its own line: 9% of its places are an F by score. Tenants found the same day and NOT built:
  Barry-Eaton, Calhoun County, District 4 and Jackson County MI (a
  checklist lists cited items only and the row has no infractions flag, so
  a clean visit cannot be told from an unpublished one), District 2 MI
  (every checklist empty), El Dorado County CA (newest row 2026-06-01), Houston
  Health Department (24,503 facilities; already covered by `fetch_houston`,
  and its ids would not match). First backfills from 2025-11-01
  (2026-11-30): District 10 972 routine inspections, 602
  places (A 92%, F 0.8%); Monroe County 458 inspections,
  297 places (A 81%, F 2%); Bloomington 797
  inspections, 477 places (A 52%, B 25%, C 15%, F 9%).

- **A Tyler self-service portal that asks its visitors for a browser check
  is closed, even when the calls behind the check answer.** Tyler's newer
  portals show "We couldn't verify your browser" (Cloudflare Turnstile)
  until a visitor passes: the page's first call, `api/tenants/gettenantslist`,
  answers 403 with `X-Cloudflare-Challenge-Required: true` and
  `{"errorCode":"challenge-required"}`. On Gloucester County NJ's portal
  (gloucestercountyhealthnj-energovweb.tylerhost.net; Deptford, Sewell,
  Williamstown, Woodbury) the daily list and the report call still answered
  a plain request that named the tenant, and a reader was built on them on
  2026-12-28 (PR 456), tried over six weeks of reports, merged, and taken
  out within the hour, its loads cancelled before one ran: nothing reached
  the database. **Reading behind a check a visitor must pass is a way
  around a block, whatever the inner calls answer** (the owner's rule: look
  for another official source or a records request, never a way around).
  `_tyler_gate_closed(base)` makes the page's first call as the page does;
  `fetch_champaign_il` calls it before anything else and stops as blocked
  the day Champaign's portal asks (it does not: 2026-12-28). **Before
  building on any Tyler portal, make that call first**: Jefferson County
  WA's (selfservice-op.jeffcowa.us, where the county says its restaurant
  inspections are) asks too; Allen TX's and Baytown TX's do not, and hold
  nothing to grade (Allen: Pass / Fail by address, no report; Baytown: no
  routine food visits). A `challenge-required` anywhere in a probe is the
  moment to stop and read the portal's page for the check, not a header to
  get past. Tests: `tests/test_champaign_il.py` (`BrowserCheckTest`).

- **A site whose robots.txt lets ordinary crawlers in and turns away only
  named AI crawlers may be read, as DineScores** (owner's standing rule,
  card pick of 2026-12-24: "Read these and future ones"; no card per site).
  The pattern is Cloudflare's managed robots.txt (`User-agent: *` /
  `Content-Signal: search=yes,ai-train=no,use=reference` / `Allow: /`,
  then `Disallow: /` for ClaudeBot, GPTBot, CCBot and the like), or a
  hand-written list of the same bots. Read such a site with the honest
  DineScores user agent, one request a second or slower, and stop at any
  block: a 401 / 403, a challenge page or a sign-in is never retried
  around. Nothing read there is used to train anything; lines go through
  the same reader as every source. The rule does NOT cover a host whose
  robots.txt disallows every robot (`User-agent: *` / `Disallow: /`):
  Tulare County CA's result files sit on such a document host
  (tc-web.acquiadam.com) and stay unread, like Ocean County NJ and Wylie
  TX. Read a robots.txt by its groups before deciding (the Lincoln County
  MO lesson). First use: the InstantInspector towns (next). Looked at
  under the rule and not built (docs/coverage-dead-ends.md): Newark NJ
  (the city's lookup link now opens another city program's intake form on
  QuickBase, with no inspection table visible to the public: nothing more
  was read there) and Vineland NJ (a lead, in the dead-ends list with what
  it publishes). Spokane County WA shipped the same day (its invariant,
  below).
