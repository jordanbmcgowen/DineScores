# Sources: Michigan

District Health Department #10 and Monroe County are in `../vendor-sites.md`
(the second Hedgerow group, with Bloomington MN); Lenawee and St. Clair in
`../myhealthdepartment.md`.

- **The Michigan counties (Sword Solutions) are listed one day at a time,
  and only routine inspections ship.** `fetch_michigan` reads
  `swordsolutions.com/wp-admin/admin-ajax.php` (robots.txt allows it):
  `get_locations` answers ONE header per location for any date range, and
  not the newest (a place inspected 11/10 and 11/20 listed once, with the
  11/10 visit), so a range longer than a day silently loses inspections;
  a one-day range answers that day's header for each location, 20 a page.
  `get_details` answers a header's cited lines: Food Code section, the
  county's own tier (`PfcFlag` P / F / C; 'N' is the page's "Violation
  (Critical)") and the inspector's words (Comments; Oakland writes them in
  Problems). No score is published (the `Score` and `CriticalCount` fields
  are 0 on every row): 100 - 5P - 2PF - C. A follow-up reprints the routine
  visit's items with a note on each ("CORRECTED"), Oakland's consultations
  and complaint investigations list nothing (each would be a clean 100) and
  60-day / new-owner visits are openings: `MI_ROUTINE_RE` keeps Routine
  only, which Muskegon County spells FULL EVALUATION (SEASONAL EVALUATION
  for a place open part of the year; its follow-ups are FOLLOW-UP
  EVALUATIONs). The first backfill missed all 812 of them. A line ships as the inspector's words; the code title is the
  fallback and never when it names pests or sewage ("Controlling Pests"
  becomes "Food Code 6-501.111"). Schools, churches, mobile and transitory
  units (STFU) and concessions are left out by name (no type field). The
  site's own coordinates ship when inside Michigan's box. Each county is its
  own source label with its own window (`_mi_window_start`: 30 days before
  its own newest shipped inspection, at most 400 back), because they post at
  very different speeds (2026-11-30: Oakland, Washtenaw, Livingston,
  Marquette within two weeks; Wayne and Muskegon two months; Grand Traverse
  eight; Allegan a year), so a group-wide window would either miss Wayne's
  batches or look stale forever. An unlisted county-day or an unread
  inspection holds that county's freshness at its date. Some answers carry
  Windows-1252 bytes (a degree sign): `_mi_decode`. Oakland's listing is
  empty from 2026-03-02 to at least 04-10 while the other counties answer
  normally and no location's history shows a March visit: a gap in what
  the county posted, not a failed read. Follow-ups ship as tags only (owner
  decision 2026-12-03): a follow-up whose every line's own words say it
  was corrected (Wayne: "Violation Corrected.", Washtenaw: "ITEM
  CORRECTED.") is an ungraded `violations_corrected` event, the
  "Corrected <date>" tag (`fx`) until the next routine visit; any other
  follow-up, Oakland's included (they reprint the routine words and say
  nothing), ships nothing, and an unread one is never held.
  `inspection_followups` takes both statuses since
  `data/d1_seed_2026-12-03_followup_statuses.sql.gz` (a CHECK cannot change
  in place, so the seed copies the table). First backfill from 2025-11-01
  (2026-11-30): 10,364 routine inspections, 7,313 places (Wayne 3,109,
  Oakland 1,865, Washtenaw 1,058, Muskegon 471, Livingston 361, Marquette
  230, Grand Traverse 199, Allegan 21); A 81%, F 1.9%. Jev removed 39 regex
  F's there (cans of Raid, "air gap to prevent sewage backflow") and added
  20 (backed-up floor drains).

- **Michigan Agriculture (MiSafe) lists every establishment with no
  session, but asks for inspections in a fresh session per batch: the site
  adds each selection to the session's last.** `fetch_michigan_ag`
  (`MIAG_`, group 'Michigan Agriculture (MDARD)', slugs `miag` / `mdard` /
  `michigangrocery`, Sundays, 2026-12-24) reads the Department of
  Agriculture and Rural Development's "Food Inspections Online Postings"
  (www2.mda.state.mi.us/MiSafe, robots.txt a 404), which inspects grocery
  and convenience stores, processors and warehouses; restaurants are the
  local health departments'. The list: `Default?<the search form's fields,
  CountyName>&Page=N` answers ten rows a page with no session (each
  county's "Records found" must equal the rows read, else the county is
  unread and the group red). The inspections: "View Inspections" posts
  `EstablishmentResults[k].EstablishmentId` / `.Selected` for up to
  `MIAG_BATCH` (50) ids; it needs a session that ran a search (one that
  has not answers 500) and ADDS the post to the session's earlier
  selections (a second batch answered the first's establishments too), so
  every batch is a new session; every id asked must come back. Names that
  are plainly not food made on site (liquor, wine, pharmacies, dollar
  stores, warehouses, vending: `MIAG_EXCLUDED_NAME_RE`) are never asked.
  The report: `Default/DisplayReport/<id>`, a PDF that opens with no
  session (the official record), read with `_hdn_lines(with_runs=True)`.
  Its "Establishment Description" (free text) decides scope
  (`_miag_scope`): a deli, bakery, meat or seafood counter, a hot case,
  roller grill or prepared food, a coffee bar ships (`MIAG_PREP_RE`);
  packaged goods alone, processors, warehouses, wholesale, shared kitchens,
  roasters and cottage food do not (`MIAG_NOPREP_RE`); an old record
  ("Migrated Data from LPS and Accela Systems") or a blank one ships only
  when the name says grocery, market, deli, bakery or a supermarket chain.
  Each violation: the Food Code or Michigan Food Law section in its own
  column (x under 120; 'MCL' and its section can wrap), the rule's text
  beside it (never shipped), a repeat count far right, then "Corrected On
  Date / Correct By Date, Cited On, Criticality, Status", "Observation:" and
  "Correction Details:". "Cited On" is the first time the section was ever
  cited at the place, not the visit: every listed violation is today's
  finding, and an earlier date (or a repeat count) marks it "Repeat
  violation."; Corrected on the visit's date marks "Corrected on site.". No
  score is published: the department's Criticality, each section once at
  its most severe, 100 - 5P - 2PF - C (`SOURCE_TIER_SCORE_SOURCES`). A line
  is '<Food Code|Michigan Food Law> <section>: <the observation>.
  Corrective action: <the correction>'; observations name products
  ("Nemo's Carrot Cakes"), so they are cleaned by `_miag_words` (people as
  'staff', contacts cut), not the word-list cleaner, which drops such
  sentences; `_achd_clean`'s closing-up is not used either (it takes the
  spaces around a straight quote). A continuation page's 'Inspection Number
  Inspection Date' header and its number line never join a citation; the
  footer (size 8) and everything from 'Report Provided To' on (recipients,
  inspector) are never read, nor the Person In Charge or the training
  table's names. The evaluation comment ships as an inspector's note
  through `_wda_clean` without sentences naming the inspector or a contact.
  Routine visits ship graded; a Follow-Up with "No Violations Cited." is
  the `violations_corrected` follow-up (it links the search page,
  `FOLLOWUP_DATASET_URLS`, functions/_lib/followups.js, `SEARCH_PAGES`), any
  other follow-up and Initial, Consultation, Investigation and Sampling
  visits ship nothing. The inspections list can date a visit up to weeks
  after its report (271 of the first history load's reports: a follow-up
  listed 2025-03-17 whose report, same inspection number, says 2025-02-05;
  routine visits a day apart): a report that prints the listed inspection's
  number and a date up to `MIAG_DATE_SLACK_DAYS` (60) earlier is that visit,
  shipped under the report's date (`_miag_visit_day`). A report of another
  inspection, one dated after the listing, one whose violation has no
  criticality or section, or that has neither violations nor "No
  Violations Cited" is unread (logged, never held); one that does not
  download holds its day. Every run lists every county (about 19,000
  establishments, three counties at a time) and reads the reports dated in
  the window, never later than `MIAG_REREAD_DAYS` (45) ago; history from
  `MIAG_HISTORY_START` (2025-01-01; the site holds April 2022 on). No point
  (geocoded), `metro` ''. Live read of Kalamazoo, Bay and Luce counties
  (2026-10-01 on): 919 establishments listed in about 70 seconds, 33
  reports, 9 shipped (15 packaged goods only, 5 processors), none unread.
  Tests: `tests/test_michigan_ag.py` (pages and report lines in the site's
  layout, made-up places and people).

- **Kent County MI (Grand Rapids) is a Hedgehog tenant whose chain
  certifi cannot build, and whose empty checklists are clean visits.**
  `HH_PORTALS['kentmi']` (`inspections.kentcountyhealth.org`, program
  'Food Safety Inspections', slug `kentmi`, Sundays, 2026-12-06). The host
  chains to "GoDaddy TLS Root CA - R1", not in certifi yet: requests are
  verified against `data/certs/kent_county_ca_bundle.pem` (certifi plus
  GoDaddy's published R1-by-G2 cross-certificate, provenance in the file
  header; `ca_bundle` in a portal config, `_hh_verify`), never unverified.
  Each citation states Priority / Priority Foundation / Core and the
  inspector's words, 100 - 5P - 2PF - C. The checklist lists cited items
  only and rows carry no `hasInfractions` or count, the shape that kept
  Barry-Eaton and Calhoun County out; here an empty checklist ships as a
  clean visit (`empty_is_clean`) because the sample backs it: 66 of 129
  routine visits since 2025-11 cited nothing and only 2 of 21 follow-ups
  came after an empty visit. An empty routine visit with a follow-up
  within 14 days (`followup_reason_re`, `followup_days`) is held as
  unpublished, and a run in which over 80% of shipped visits cite nothing
  (`empty_share_max`) holds the empty ones and goes red. Routine visits
  only (reason 'Routine'); no facility type, so schools, churches and
  pantries go by name (`_hh2_name_ships`). `metro` is ''. Tests:
  `tests/test_kent_mi.py`. **Barry-Eaton, Calhoun County, District #4
  and Jackson County MI** (`bedhd`, `calhounmi`, `dhd4`, `jacksonmi`,
  `HH_MI_TENANT_BASE`, 2026-12-06) are the same shape and ship on the same
  rules: 50 sampled facilities each, no empty routine visit followed by a
  follow-up. A follow-up is named by the visit's type or reason
  (`HH_FOLLOWUP_RE` over both); Calhoun's visits are all 'Standard
  Frequency Inspection' with no reason, District #4 puts Routine / Follow
  Up in the type. Calhoun and District #4 have facility types (schools,
  seasonal, mobile, transitory and service sites go by `skip_types`), the
  other two go by name. Ottawa County (`odph`) answered but showed an
  inspection on 7 of 928 facilities: re-check later. District 2
  (`mid2`) is still empty. **Branch-Hillsdale-St. Joseph MI** (`bhsj`,
  slugs `bhsj` / `coldwater` / `hillsdale` / `sturgis`, 2026-12-22) is the
  same tenant on the agency's own host, eh.bhsj.org (listed as not
  answering a cloud container; it answers now): 'Risk Based Inspection'
  visits with reason 'Routine' ship, and every row carries hasInfractions,
  which decides whether an empty checklist is a clean visit (140 of 246
  routine visits since 2026-09-17 were flagged clean and listed nothing).
  No facility type; Indiana mailing addresses go by state. First read: A
  241, B 5.

- **Macomb County MI publishes each place's latest routine visit and only
  its Priority and Priority Foundation violations; its server leaks the
  last page's date through the cookie session.** `fetch_macomb` (`MCMB_`,
  group 'Macomb County MI', slugs `macomb` / `macombcounty`, Sundays,
  2026-12-12) reads the Health Department's inspection result pages
  (apps.macombgov.org/inspectionresult, no robots.txt): the ZIP list
  (`ZipCodeSelection.aspx`, 58 options, two typed with four digits and
  still read), each ZIP's facilities (`FacilitySelection.aspx?ZipCode=`,
  2,775 in all; under `MCMB_MIN_FACILITIES` raises) and one page per
  facility (`InspectionReport.aspx?FacilityID=<guid>`, which is also the
  official record link): name, street, 'Town, MI ZIP', the date of its
  LATEST routine inspection and that visit's Priority and Priority
  Foundation violations, each a Food Code section, the rule's text and
  whether it was corrected. Core violations, the inspector's own words,
  follow-ups and earlier visits are not published, so history builds from
  the runs. Three page shapes: a date and a violation table; a date and no
  table at all (a routine visit with nothing cited at these tiers, which
  ships at 100); no date and an empty table (no inspection on file, ships
  nothing). **The server keeps the last page's date in the session**: read
  with one cookie session, a page with no inspection printed the date of
  the page read before it, so every request is its own cookie-less GET
  (`_mcmb_get`, never a Session). No score is published: each section once
  at its most severe tier, 100 - 5 per Priority - 2 per Priority Foundation
  (New Hampshire's and Anne Arundel's shape, priority items only). The tier
  is the department's suffix on the reference ('4-601.11Pf', '3-302.11P',
  '6-501.111f') where it prints one, else the Food Code's
  (`MCMB_SECTION_TIERS`, then `_pa_code_tier`); a section in neither is
  Priority Foundation, and a run where over 20% of lines fall there raises.
  The rule's text is not a finding ("The premises shall be maintained free
  of insects, rodents and other pests ..."; the keywords read a hand towel
  rule as a temperature finding), so a line is a plain title for the
  section and the section ('Hands not washed properly (Food Code
  2-301.12)'; `MCMB_SECTION_TITLES`, New Hampshire's wording where it has
  one, else 'Food Code <section>') plus ', corrected on site'; 6-501.111
  ships in the registered pest wording (pest chip, no F) and no title names
  a pest or sewage. A reference that is not a Food Code section leaves the
  page unread. The town is typed by hand (Clinton Township five ways) and
  the id hashes it: `_mcmb_town` reads a spelling, less Twp / Township /
  Village, as one of the county's towns (`MCMB_TOWNS`, cutoff 0.84), else
  its ZIP's town (`MCMB_ZIP_TOWNS`); an address outside the county or the
  state (a caterer's or a truck's base) ships nothing. The site cuts every
  name at 35 characters (`MCMB_NAME_CAP`; a dangling 'on the' is trimmed).
  There is no facility type: trucks, tents, commissaries, booster and
  parents' clubs, park and school concession stands, gyms, tobacco shops,
  churches with no kind, hotels (by chain name, unless a food word) and
  catering-only names go by name (`MCMB_EXCLUDED_NAME_RE` on top of the
  Michigan rules; never the shared township rule: a dozen restaurants carry
  their township in the name); bars, bistros, veterans' posts, lodges, golf
  and yacht clubs, bowling lanes and banquet halls stay; schools, care
  homes (`MCMB_KINDS` for the chains whose names do not say), hospitals and
  the county's senior nutrition sites ('MCSCNP/<site>', shipped as 'Macomb
  County Senior Nutrition Program (<site>)') ship tagged; a school's store,
  stand or cooking class does not. A challenge page or a 401 / 403 stops
  the run and reports 'blocked', never retried. Every run reads every page
  (ten minutes at `MCMB_WORKERS` 3) and ships the visits dated in the
  window, never later than `MCMB_REREAD_DAYS` (45) ago, from 2025; a page
  that does not read is a note and is read again next run,
  `MCMB_UNREAD_ERROR_MIN` (30) of them turn the group red; nothing is held.
  No point (geocoded), `metro` ''. The stored Warren and Sterling Heights
  records of Oakland County's source are its mobile units, so nothing
  overlaps. First read (2026-12-12): 2,775 facilities, 2,396 inspections,
  none unread: A 2,066, B 252, C 67, F 11 (all by score); 162 places with no
  inspection on file, 229 school kitchens. Tests: `tests/test_macomb.py`.
  **The facility's block is the one under the page's title and
  introduction** (2026-12-29): the title block ('Macomb County Health
  Department') closes with an unmatched `<P>`, so the header match ran from
  it through the introduction ('The following is a listing of the
  "priority" and ...') into the facility's block, and every stored name
  (2,395) began with both; an ALL-CAPS name was never title-cased, the
  senior sites shipped as '... MCSCNP' and one camp kitchen the rules leave
  out shipped. `_MCMB_HEAD_RE` may not cross another `<font>` or `<p>`, a
  name holding the introduction leaves the page unread, and the test pages
  carry the title and introduction. `scripts/macomb_names.py` healed the
  stored names in place from each place's page (seed
  `data/d1_seed_2026-12-29_macomb_names.sql.gz`, guarded on the old name;
  2,388 aliases in `data/place_aliases.json` from the fixed reader's id to
  the stored one, so ids, pins, page links and followers stayed; the camp
  kitchen was renamed, not deleted). Tests: `tests/test_macomb_names.py`.
