# Sources: Wisconsin

The DATCP note also covers Benton-Franklin and six more Washington counties.

- **Wisconsin DATCP is West Virginia's form with the item's title on
  every line; Benton-Franklin WA publishes Washington's points.** Two
  single tenants of the MyHealthDepartment portal (2026-11-30, fetch group
  'MHD metros (Thursday)', slugs `wisconsin` and `tricities`).
  **Wisconsin** (`wisconsin-datcp`): the state's own retail food
  inspections, in the counties and towns that are not its agents (125
  towns in thirty days; Milwaukee, Madison and the agent counties are not
  here). A line is 'NN: S-SSS.SS (A) - <the form item's title>
  Observation: <the inspector's words> Corrective Actions test: <standard
  advice>'. `'line_rewrite': 'wi-form'` (`_wi_line`) ships 'NN: <section>
  <words>': the title goes because item 38's is "Insects, rodents &
  animals not present" and item 52's "Sewage and waste water properly
  disposed", on every line cited under them; a line with no words keeps
  the title unless it names a pest or sewage, then 'Food Code <section>'.
  Tiers and score are West Virginia's (`'tiers': 'wv-form'`; item 58,
  public toilet rooms, is Wisconsin's own and core). No score is
  published (0 on every row). Routine, Re-Inspection and Follow-Up visits
  of the `Food` program ship; a Pre-Inspection is the visit before a
  licence is issued and an Administrative Follow-Up is paperwork. School
  kitchens ('DPI School'), mobile and transient units, micro markets and
  shops selling prepackaged food only go by permit type, and a row with
  another state is a licence holder's mailing address. `clean_share_max`
  0.9 like West Virginia. Sample (30 reports): 56 lines tiered by section,
  16 by item; routine visits A 17, B 3, C 1, F 1 (a recorded mice line).
  **Benton-Franklin** (`bfhd`): `'score_scale': 'points'`, the district's
  red and blue violation points shipped as 100 - points like King and
  Snohomish counties (`MHD_TRUSTED_SCORE_SCALES`; a 0 here is a clean
  visit, not "not scored": 141 of 256 rows), `original_score` the points.
  A line is 'NN[A]: WAC 246-215-xxxxx(..) <words> Rule: <the rule
  restated> Corrective Actions: <what was done>', with 'Observation:'
  before the words on some reports; `_wa_line` ships 'NN: <words>' (the
  rule restated names every pest on the pest item). `'tiers': 'wa-form'`
  only labels the line: items 1-27 are the form's red items (priority),
  the rest core; nothing recomputes the score. Routine and Follow-up
  visits; Pre-Operational visits, school kitchens, mobile units, caterers,
  commissaries and vending go. The district's own follow-up threshold is
  35 red points, an F here. Sample (30 reports): routine A 18, B 2, C 1,
  F 2. **Six more Washington counties** share the config
  (`_mhd_wa_county`, slug `washingtoncounties`: `grant-county`, `clallam`,
  `wa_islandcounty`, `wa-okanogan`, `adams-wa`, `wa-wallawalla-county`;
  about 290 rows a month between them before the filters). Each publishes
  the same points (a 0 had no line on any of 65 sampled reports), and
  each
  cites in its own way, all cut by `_wa_line`: Grant, Okanogan and Adams
  repeat the item ('14: Item #14 WAC 246-215-03306(1a) ...'), Clallam
  prints the section in brackets ('[06305]'), Island County bare
  ('05270'), Walla Walla like Benton-Franklin. Grant and Island run the
  rule restated into the words with no label, so it ships with them.
  Okanogan's rows carry no `programName` (no `programs` filter there; the
  `inspectionType` exclude keeps pools out). The shared permit filter
  drops school and institutional kitchens, satellite kitchens, senior
  centres, mobile units and push carts, donated-food pantries, caterers
  and pools; `^temporary` is anchored because Walla Walla's one
  restaurant permit type is a list ("Restaurants, Bars, Taverns, Wineries,
  Coffee Shops, Transien...", cut off in the sample). The display name is
  'Adams County WA': 'Adams County' is the Colorado source. The points
  are as harsh as King County's: in thirty days Grant County had 15 of 91
  rows over 30 points, an F.

- **Wisconsin's local health departments on HealthSpace are scored on the
  tier each line states, each code counted once.** `fetch_healthspace_wi`
  (`HSP_CLIENTS`, group 'HealthSpace Wisconsin', slug `healthspacewi`,
  Thursdays; found 2026-12-03 by asking
  `healthinspection.healthspace.com/clients/wi/<name>/web.nsf` for every
  Wisconsin county and place: an unknown client is a 404; the same sweep
  over Indiana, Minnesota, New Jersey, Massachusetts and Kentucky found
  none). These are the agents DATCP leaves the inspecting to, so they do not
  overlap the MHD `wisconsin` source. Per client: the Food module's facility
  list (50 rows a page, the XPages pager is a form POST naming the Next
  link), the page of each facility whose last inspection is in the window
  (its history: date, type and 'N priority, N priority foundation, N core',
  plus a 'N repeat' that is not a tier), then each Routine or 30 Day Routine
  report. A report's lines carry the department's tier word; the history
  counts each cited CODE once (Brown County writes one cold-holding code up
  for three foods: three lines, one count), and a report whose distinct
  (item, code, tier) do not add up to the history is unread (dropped,
  held). No score: each form item once at its most severe line, 100 - 5P -
  2PF - C, as for DATCP. The line is 'NN: <section> <observation>' with the
  tier word some inspectors type first removed; the title is cut (the pest
  and sewage titles), the correction advice never ships, and a line with no
  observation ships its title unless it names pests or sewage ('Food Code
  <section>' then). Only 'Serving Meals' types that are not mobile,
  transient, school (DPI) or 'Not Serving Meals' ship, institutions by name;
  Milwaukee's licence numbers are cut off the name (`_hsp_name`). Each
  department is its own source label (`HSP_SOURCES`, '<department> (WI)');
  `jev_reader` treats the whole family as source-tiered. Every run re-reads
  `HSP_REREAD_DAYS` (21). The list pager is server state: rows carry the
  view's running index and the last page has no Next link, so a page that
  does not start where the last ended (a Next whose answer timed out was
  applied anyway) or repeats one is unread, and the list is read again in
  a fresh session before the client holds (`HSP_LIST_TRIES`). Milwaukee's
  60-odd pages take 10-30 s each (`HSP_LIST_TIMEOUT` 180): at 60 s it was
  unread on five Thursdays in a row to 2026-12-11. Milwaukee's history
  leaves its licence-posting citation (item 57, 'ATCP 75.06 (1) (b)',
  "posting a retail food license") out of its counts while the report
  lists it (two reports on 2026-12-13): a report that matches the history
  once that code is left out is read (`HSP_UNCOUNTED_CODE_RE`), and the
  line still ships, as core. Sample (2026-11-12 on, eight departments): 152
  routine inspections, A 97, B 41, C 11, F 3. A client named for two places
  escapes a sweep of county names: the Jefferson County / City of Watertown
  consortium is `wi/JeffersonWatertown/web.nsf`, found and added 2026-12-27
  (367 facilities; Sept 1 to Dec 27: 53 routine visits, 41 at 100).
  A history load of all 57 departments does not fit one run (since
  2026-01-01 it read 7,723 visits in 240 minutes and left Milwaukee,
  Jefferson and five more unread, 2026-12-28): load one department with
  `refresh-data.yml`'s `hsp_clients` input (env `HSP_CLIENTS`, client
  paths, needs `until_date`) in a lane.

- **Madison / Dane County WI copies each visit's findings into the next
  visit; a visit is graded on its own rows only.** `fetch_madison_wi`
  (`MDN_`: `MAD_` is Madison County IN; group 'Madison / Dane County WI',
  slugs `madison` and `danecounty`, never `madisonin`; Sundays, 2026-12-12)
  reads Public Health Madison & Dane County's inspection site
  (publichealthmdc.com/HealthInspections; robots.txt allows it), the
  department DATCP leaves Dane County to. It is three ASP.NET pages that
  are postbacks of each other inside one cookie session, with no date
  filter and no link to a visit: a '%' search lists every licence (3,845
  rows; under `MDN_MIN_ROWS` raises), and a run opens each 'Primarily
  Restaurant' and 'Retail Food Establishment' licence that ships (about
  2,170, some 25 minutes at `MDN_WORKERS` 3) by a search of a piece of its
  name that holds no digit (the search matches the stored name, which the
  list prints without its '#'; the row is taken by licence id and the
  history's heading must be the listed name), then its history (type,
  date, result) and the visits in the window, each in two views (the
  priority rows and all rows). A page whose rows do not number its
  counts, or that is another visit's or place's, is unread and held. A
  row is a title over a cell: the inspector's Observation, the
  department's standard Corrective action (never shipped), the Wisconsin
  Food Code section (the FDA Food Code's numbers), the form's category,
  the action taken during the visit and the Repeat / Corrected Onsite
  marks. No score or tier is published: a row takes the Food Code's tier
  for its section (`_pa_code_tier`, `MDN_CODE_TIERS`; 'PEST - EVIDENCE'
  priority foundation, 'PEST - HARBORAGE' core), else priority foundation
  under a risk factor category and core under Good Retail Practice; each
  title once at its most severe row, 100 - 5P - 2PF - C
  (`SOURCE_TIER_SOURCES`). The line is '<section> <observation>
  Corrective action: <what was done>' plus "Corrected on site." / "Repeat
  violation."; a row with no words ships its title, a pest or sewage
  title as 'Food Code <section>'. **The department's system copies a
  visit's rows into the next visit listed for the place, word for word**
  (75 places and about 260 visits sampled: a re-inspection page is the
  routine visit's rows, and 5 of 20 routine visits of 2026 carried the
  whole visit before, one row "dated 2/27" of 2023), so a visit's own
  rows are its page's less, as a multiset, the rows of the visit listed
  just before it (`_mdn_own_rows`: the same title without ' - Not
  Corrected' and the same cell; the visit before is read even when it is
  outside the window). Copied rows ship nowhere and the log counts them;
  a finding written again is a row of its own. Routine Inspections ship
  graded; 'Reinspection Required' goes to `results` and caps nothing.
  'Immediate Suspension' (the licence is suspended) is a closure, capped
  at 65, unless its rows name a fire or building work and no pest or
  sewage (`CCEH_NOT_HEALTH_RE`: a routine visit then ships uncapped, any
  other nothing); a suspension visit that finds the place still closed
  ships nothing, and the first Re-Inspection after it that is not a
  suspension ships as the `cleared_to_reopen` follow-up. A Re-Inspection
  is never graded: one that requires nothing more and lists nothing is
  the `violations_corrected` follow-up, any other ships nothing, as do a
  Pre-Inspection and a routine visit that requires a re-inspection and
  lists nothing of its own. Visits are ordered by date, then inspection
  id (a suspension is entered after the scheduled re-inspection it
  followed). A follow-up has no page of its own and links the search
  page, which must be in `FOLLOWUP_DATASET_URLS` (mirrored in
  `functions/_lib/followups.js`; without it `_d1_followup_row` stores
  nothing) and is in `SEARCH_PAGES`. People an inspector names ("<Name>
  and <Name> indicated ...", "spoke with <Name>", an honorific) become
  'staff' (`_mdn_unname`; San Mateo's `_smc_unname` misfires on this
  wording); roles and things stay. There is no finer licence type:
  limited-service hotels, staff cafeterias, concession stands, pool and
  club snack bars, catering-only kitchens, liquor stores, orchards,
  pharmacies and hardware stores go by name; schools, hospitals, care
  homes and senior apartments ship tagged; a licence filed under a
  person's name ('Surname, Given') never ships. Findings are online from
  late December 2021 (`MDN_HISTORY_START` 2022-01-01). Every run re-reads
  `MDN_REREAD_DAYS` (45); an unread list, place or visit holds, and
  `MDN_UNREAD_ERROR_MIN` (20) unread places that are most of a run raise.
  `metro` 'Madison'. Sample (75 places, 203 records since 2022): A 101, B
  48, C 19, F 14 (12 by score, each a visit the department sent to
  re-inspection or the suspension; 2 by a recorded pest line), 20
  corrected follow-ups, 1 reopening; a live run on 25 places read 22
  records in 29 seconds, none unread. Tests: `tests/test_madison_wi.py`
  (pages built in the site's markup, made-up places).
