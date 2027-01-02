# DineScores — Restaurant Health Inspection Transparency

Multi-city restaurant health inspection scores with proprietary safety grading.
Shows weighted scores, grade badges (A Safe, B Caution, C Warning, F Avoid), infraction detection,
and violation summaries for ~100 metros and ten whole states: NYC and New York
State, Chicago, San Francisco, San Jose, Los Angeles and San Diego counties,
Sacramento, Orange County, Seattle, Portland, Las Vegas, Phoenix, Houston,
Dallas-Fort Worth, Austin, San Antonio, El Paso, Corpus Christi, most of
Montana, St. Louis, Kansas City, Boston, Washington DC, Richmond and
Hampton Roads, Nashville, Memphis, Omaha, Cleveland's suburbs, Denver's
southern suburbs, Atlanta and all of Georgia, New Orleans and all of
Louisiana, all of Virginia, Florida, Delaware, South Carolina, Alabama,
Pennsylvania (Philadelphia included) and North Carolina, Salt Lake County,
Marin County, Berkeley, Oakland and Alameda County, Cambridge MA, Boulder County,
Annapolis and Anne Arundel County MD, Sioux Falls, Mendocino County, Columbia MO, ten north-west Michigan counties (Cadillac, Ludington, Big Rapids), Monroe County MI, Bloomington MN, Nevada County CA (Grass Valley, Truckee), all of Oklahoma (Oklahoma City and Tulsa included) and
Mississippi, Detroit's suburbs and Ann Arbor, Everett and Snohomish County,
Anchorage, 42 Ohio health districts (Cincinnati's and Cleveland's suburbs, Canton,
Mansfield, the counties around Columbus), 22 West Virginia health departments
(Charleston, Huntington, Morgantown, Martinsburg, Parkersburg), the parts of
Wisconsin the state inspects itself, the Tri-Cities (Kennewick, Pasco,
Richland) and six more Washington counties (Moses Lake, Port Angeles, Oak
Harbor, Walla Walla), San Luis Obispo County, Prescott and Yavapai County AZ,
DeKalb County IL, Warrensburg, Nixa and Ozark MO, Carbondale, Macomb and
Princeton IL, Somerset County NJ, Branson MO, twenty small departments
added 2026-12-02 (Nogales, Show Low and Holbrook AZ, Red Bluff CA, Oak Park,
Geneseo and Kewanee IL, Sparta and Tomah WI, Richfield UT, Jasper TX,
Summersville and Grafton WV and more), and more
(see *Data sources* below).

---

## Architecture

```
┌──────────────────────────────────────────────────┐
│  Python Pipeline (dinescores_pipeline.py)         │
│  • Scrapes ~60 sources: APIs, portals, scrapers  │
│  • Classifies violations, computes scores/grades  │
│  • Weekly via GitHub Actions                      │
└──────┬──────────────────────────┬────────────────┘
       │                          │
  Cloudflare D1              public/data.js
  (full dataset:             (embedded map data:
   restaurants +              most recent 1,000
   inspection history)        per city)
       │                          │
┌──────┴───────────┐              │
│ /api/* Functions │              │
│ • /restaurants   │              │
│   city/bbox/q    │              │
│ • /:id/history   │              │
│ • /cities        │              │
└──────┬───────────┘              │
       │                          │
┌──────┴──────────────────────────┴────────────────┐
│  React Frontend (Vite build → public/)            │
│  • MapLibre GL JS map with clustering             │
│  • Map paints from embedded data.js               │
│  • Inspection history via D1 API                  │
│  • Grade badges, filters, dark mode, responsive   │
└───────────────────────────────────────────────────┘
              │
     Cloudflare Pages (auto-deploys from main)
```

## How grading works

Every inspection becomes a 0-100 score and a letter. The letter always means
the same thing, whatever the city: **A 90+ (Safe), B 80-89 (Caution), C
70-79 (Warning), F below 70 (Avoid)**. The words are in `src/gradeLabels.js`. The rules live in `calculate_vetted_grade`
in `dinescores_pipeline.py` (the source of truth) and `src/grading.js` (the
frontend mirror); change both together.

### 1. Where the score comes from

| The agency publishes | What we do | Examples |
|---|---|---|
| A 0-100 score | Use it as is | Dallas, Plano, Austin, Georgia, El Paso, North Carolina, Anchorage, Johnson and Christian counties MO, Somerset County NJ, Santa Cruz County AZ, Central Utah, Alameda County (its yellow / red placard also caps the score at 79 / 65) |
| Demerit points | 100 minus the demerits | Fort Worth, Frisco, McKinney, Smith County, Waco, Napa, Seattle / King County, Snohomish County, Benton-Franklin Health District and six more Washington counties (Washington's violation points), San Luis Obispo County (the points the county deducts) |
| Violations with a stated severity | 100 − 5 per Priority − 2 per Priority Foundation − 1 per Core | Maricopa, Louisiana, Boston, Detroit, Colorado, Sonoma, Mendocino, Marin, Salt Lake County, Pennsylvania, Philadelphia, Columbia MO (the Food Code tier of each cited section), the Michigan counties, Lake County IL, Cambridge MA, Berkeley (a major / minor flag per risk factor), Anne Arundel County MD (critical items only), District Health Department #10 and Monroe County MI, Bloomington MN, Nevada County CA (Major / Minor marks) |
| Inspection form items with no severity | The same formula, each item at the tier the FDA inspection form gives it | Oklahoma, Mississippi (its A / B / C letter also caps the score at 100 / 89 / 79), Montgomery County PA, Madison County IN, Camden County NJ and Monmouth County NJ (each county's Conditionally Satisfactory / Unsatisfactory evaluation also caps the score at 79 / 65), the Ohio health districts and Cuyahoga County (Ohio's state form; each form item counts once however many lines cite it), the West Virginia health departments, Wisconsin's state program and Yavapai County AZ (the Food Code's own tier for the section each line cites, else the form item's; each item once), DeKalb County IL (the tier the county prints after each citation; each item once), Taney County MO (Branson: the Food Code's tier for each cited section; each item once), Chatham Health District CT, Monroe County WI, Hancock County IL, Monroe County WV, Jasper-Newton TX and Navajo County AZ (the Food Code's tier for the section, else the form item's; each item once), Oak Park and Montgomery County IL (the form item's tier; each item once), Pike, Clinton, Henry and Stark counties IL (the tier the county prints; each item once), Tehama County CA (California's form: 2 points for a risk-factor item, 1 for a good-practice item, each item once) |
| Violations with no severity | The same formula, with the severity read from the wording by a keyword classifier | Chicago, NYC, San Francisco, Houston, Cincinnati, Virginia |
| A result only (Pass / Reinspection / Closed) | A fixed score per result | Orange County CA (90 / 75 / 50) |

The last two rows are estimates. A keyword-read severity is the weakest
link in the chain: where an agency states its own tier or score, that always
wins and is never re-read.

### 2. The agency's verdict caps the score

A score can look fine while the inspector failed or closed the place. So a
verdict only ever lowers a score, never raises it:

| Verdict | Cap | Letter |
|---|---|---|
| Closed, failed, emergency order, red placard (Chicago Fail, San Francisco Closure, NYC closed by DOHMH, Florida emergency orders, Colorado Closed, Waco FAILED, Arlington TX "Closed by COA" and Fail, Taney County MO Fail with Closure, Hawaii and Placer red) | 65 | F |
| Conditional pass, yellow placard (San Francisco, Sonoma, Hawaii, Placer); a Fail that only orders a revisit (Taney County MO, where the report's lines set the grade) | 79 | C at best |

Rows that are not inspections at all are left out instead of counting as a
clean 100: Chicago "Out of Business", "No Entry", "Not Ready" and "Business
Not Located", Sacramento "Not Applicable", Boston out-of-business rows,
unscored visits on the MyHealthDepartment portals.

### 3. The displayed score blends the last three inspections

`weighted score = 60% latest + 30% previous + 10% the one before`. The
letter comes from the weighted score, with one override: if the latest
inspection alone is below 70, the grade is F. One same-day rule: when
several permits share a name and address, the worst inspection of the day
is the one shown.

**Reopenings after a closure count as one of the three, as a C** (owner
decisions 2026-12-10). A closure that comes out of an inspection makes that
inspection an F. When the department then clears the place to reopen and
publishes no score or findings for that visit (Arlington's "Reopened by
COA", the MyHealthDepartment portals' reopening clearances), the visit is
graded 70, a C. While it is the newest visit the grade is a C; after the next
inspection it weighs 30% and then 10% like any other. A reopening whose visit
before it is not an F follows a closure no inspection records (a renovation,
a new owner, the off season) and changes no grade: it is shown as a
"Reopened" tag only. A reopening visit with its own
score or findings is an ordinary inspection. A follow-up that only confirms
the cited items were corrected is shown in the visit history ("Findings
corrected") and never graded.
Until 2026-12-10 an unscored reopening was a tag only and the closure stayed
the grade.

**A follow-up or re-inspection can lower a grade but never raise it**
(owner decision 2026-12-24, after comparing the method with Ecolab's Hazel
Score, which never scores a re-inspection). A re-check looks only at what the
earlier visit cited, so a clean one is not a clean kitchen: until then a
place that failed on Monday and passed its re-check on Tuesday showed an A,
and 87% of Boston's newest visits were such a 100. Now a follow-up that
scores higher than the visit before it is left out of the blend; after an F
it counts as a 70, a C, held in the C band while it is the newest visit,
like a reopening. A follow-up that scores the same or lower counts like any
visit. A visit is a follow-up when its type says so (follow-up,
re-inspection, recheck, revisit, compliance; never a type that also names a
routine or standard visit, a re-score or a reopening), or, where the
department publishes no type (Boston, Houston, Oklahoma), when it scores
higher than the visit before it within 21 days. Departments whose
re-inspection is a full inspection keep counting it: New York City (its
letter comes from the re-inspection), North Carolina, Wake, Union and
Buncombe counties NC and Jefferson County CO. The rule lives in
`followup_effective` / `mark_followups` (data.js, `h` entries flagged
`'f'`) and `_d1_entries_sql` (D1), which must agree; the stored rows were
re-weighted by `scripts/followup_regrade.py`
(`data/d1_seed_2026-12-24_followups_never_lift.sql.gz`: about 26,100
letters, almost all down one).

### 4. Pests and sewage

Some findings matter more than their points:

| Finding in the latest inspection | Effect |
|---|---|
| Live roaches or rodents, droppings, gnawing, nests, a sewage backup | **F**, whatever the score |
| Only dead or trapped pests, or ants | **C at best** |
| Flies, gnats, a pest-control item cited with no observation | No cap (a "Pests" chip only) |

When in doubt the rule keeps the F: a line that mentions both dead and live
pests, or pest "activity" that is not negated, is an F. An inspector's remark
that none were alive ("2 dead cockroaches on a glue board. No live activity
observed.") is not a live finding: that line is the dead-pest C.

### 5. Inspectors' notes count too

An inspector can write a problem into the report's general notes and leave
it off the scored items, so the score stays high. The notes are part of the
record, so they ship whole, and they count even where the department labels
them comments only (owner, 2026-12-10): the card and the restaurant page show them under
"Inspector's notes", never cut. And they are graded like any finding:

- The pest and sewage rules above read the notes too: "mouse droppings
  behind the fryer" in a comment box is an F however high the score.
- Jev (below) reads every note. When a note records a problem that no cited
  item on the same report names (a cooler at 48 F, no sanitizer at the
  dish machine) and does not say it was fixed, it counts as a finding at
  that problem's usual severity: 5 points for serious, 2 for moderate, 1 for
  minor, taken off the agency's score whatever scale it uses. A note that
  repeats a cited item, captions a photo of one, points at one ("see
  violation"), only records advice given, or names nothing wrong (a reading
  in range, "gloves seen in use") counts nothing; the same problem written
  twice counts once.
- A note that reports a problem fixed since an earlier visit (a
  re-inspection's "the droppings have been cleaned up and there is no
  longer any sign of mice") is not a finding: it neither counts nor makes
  an F. A problem put right during the inspection itself ("droppings ...
  cleaned during inspection") still is, as it is on a cited line.
- Each source's standard sentences (penalty warnings, permit renewal
  reminders, "all violations must be corrected") are removed first, so the
  agency's form wording is never read as a finding.

Sources whose notes ship this way: New York State (the comments field),
Vermont ("Inspection Published Comment"), South Carolina (the report's
footnotes and comments box) and Sioux Falls (the inspector's remarks).

### 6. Jev, the violation reader

Deciding whether a line describes a real pest or sewage finding is a
reading problem ("no evidence of rodents" versus "evidence of rodents"), so
the weekly refresh hands each violation line to **Jev**, a classification
model from TypeSafe (`jev_reader.py`). Jev answers up to two fixed-choice
questions per line: which plain-language summary phrase fits it ("Roaches
found", "Food held at unsafe temperature") and, when the line mentions a
pest, an animal, sewage, a drain or a gap a pest could use, which hazard it
describes. A line with none of those words is not asked about hazards: it
has none to find.

What Jev does not do: it never sets a score, a tier or a cutoff. Those stay
in code. Guard rails:

- An F from Jev needs a named pest in the line and a confidence of 0.7; any
  error, timeout or low-confidence answer falls back to the regex rule, so a
  refresh never fails or ships less because of Jev.
- Only the violation text is sent. No restaurant name, address or date.
- Answers are cached in `data/jev_judgments/` (append-only), so each
  distinct line is read once. A week with no backfill brings about 10,000
  new lines.
- The run summary of every refresh reports how many lines Jev read, how
  many fell back, and how often it disagreed with the regex.

### Schools, hospitals and care homes

Since 2026-12-09 the kitchens of schools, child care centres, hospitals,
care homes and senior meal sites are on the map too, wherever the health
department publishes them. Their inspectors use the same form as for
restaurants, so they are graded exactly the same way; the card and the
list say "School", "Hospital", "Care home" and so on, so a cafeteria never
reads as a restaurant. Jails, food pantries, shelters, private group and
in-home day-care homes, concession stands and district warehouses stay
off. Where a source row below says schools or hospitals are "dropped" or
"left out", that was the rule before 2026-12-09.

### Known limits

- Keyword-read severities (row four above) can run harsh or lenient by a
  few points per inspection. Sources move off it as their own tiers are
  found (Colorado in 2026-11, Fort Worth and Frisco on 2026-11-27).
- NYC's own inspection points are not used; its letters are computed like
  everyone else's and can differ from the card in the window.
- A grade is the latest inspection on record. About 9% of places were last
  inspected more than 18 months ago; the card shows the date.

The full review behind these rules: `docs/grading-review-2026-11-27.md`.

---

## What it costs to build and run

Short version: the data is free public records, so running the site costs
about $9 a month (about $26 if the code were in a private repository, where
GitHub charges for the automation it runs free for public ones). The real
cost was building it, and that was AI tokens, not infrastructure. The token
numbers are measured: Claude Code records each cloud session's token counts
and their price at API list rates, and the table adds them up.

### Building it (one time)

| Item | Amount | Basis |
|---|---|---|
| AI coding tokens (Claude Code) | **19.15 billion tokens** | Measured over the 153 Claude Code cloud sessions since August 2026 that record a token split: 18.52 billion cached context re-reads, 533 million written to cache, 30.9 million fresh input and 64.2 million output (the code and docs actually written). Five July sessions record only a cost ($244, included in the dollar figure below). |
| Same tokens at API list prices | **$11,680** | Measured: the sum of the recorded cost of all 158 DineScores sessions, July 2026 to January 2027. The three biggest (the late-December pass on the hardest coverage gaps, the December Midwest and Mountain West expansion, the late-October source expansion) are $3,447 of it. On a flat-rate Claude plan the actual spend is the plan fee. Not counted: February to June 2026 (the first 102 of 353 commits), when sessions recorded no usage or the work was done outside Claude Code. Estimate for those months: roughly 300 million tokens and $300 (range 200 to 500 million, $200 to $500), scaled from the measured months by lines of code changed (13.5k then against 174k since July, about 8%). |
| Violation reader (Jev): reading each distinct violation sentence once | **~$480** | Measured: 6,407,448 distinct inspector sentences read so far (counted from the committed cache, January 2027), the first 816,139 at $0.000162 each (`docs/jev-shadow-report.md`), the next 203,568 at $0.000149 (the 2026-12-06 run's tokens) and the 5,387,741 since then at $0.000059 (the input tokens in the refresh runs' logs, 7.57 billion in all). Most of it is history backfills: about 97% of the sentences read since Dec 6 came from runs started by hand, not the weekly schedule. A sentence that repeats, on another inspection or in a later week, comes from the cache and is never paid for again. The shadow and pilot runs that set it up cost $5.81. Since 2026-12-06 each new sentence costs about 60% less, because a run asks fewer questions about it (`docs/jev-cost-2026-12.md`). |
| Initial scrape and history backfills | **$0** | Every source is a free public portal or open-data API. The backfills ran on GitHub Actions, which is free for public repositories: 555 workflow runs, 14,844 billed runner minutes (about 247 hours) from March to 2026-12-11, measured from every job's start and end time. On a private repository that would have been about $58 (see *If the repository were private* below). |
| Geocoding the first ~650k places | **$0** | Census geocoder, OpenStreetMap Nominatim and Photon, all free (rate-limited to about one lookup a second). |

### Running it (ongoing)

| Item | Per month | Basis |
|---|---|---|
| Cloudflare Workers Paid (Pages, Functions, D1) | **$5** | Actual plan since Sept 2026, when the database outgrew the free tier's 500 MB. D1 storage, reads and writes stay inside the plan's included 5 GB, 25 billion rows read and 50 million rows written. |
| GitHub Actions (refreshes, Orange County poll, map and storefront pins, Source QA, tests) | **$0** | About 5,200 runner minutes a month for the scheduled jobs, 11,500 while storefront pins run daily (measured job times, below). Free because the repository is public; private, it would be about $17 a month, see below. |
| Jev violation reader | **~$3** | About 10,000 new distinct sentences in a week with no backfill (measured from the cache, October to November 2026), $1.50 a week at the measured $0.000149 a sentence; since 2026-12-06 a run asks fewer questions per sentence, about $0.00006 (estimate), so about $0.60 a week. Sentences already read come from the cache. A backfill of a new source adds about $6 per 100,000 new sentences. |
| Geocoding new places | **$0** | Same free services as above. |
| Map tiles | **$0** | OpenFreeMap vector tiles, no key or quota (CARTO would have been up to $500 a month past 1M tile requests). |
| Analytics, Search Console | **$0** | Google Analytics 4 and Search Console are free. |
| Domain | **~$1** | Estimate, ~$12 a year for a .com. |
| **Total** | **~$9 a month** | Plus any AI coding time spent adding new sources. |

### If the repository were private

GitHub gives a public repository its Actions minutes, artifact storage,
branch protection and secret scanning for free. The same work in a private
repository, at GitHub's 2026 prices ($0.006 a minute on a standard Linux
runner, $0.010 Windows, $0.062 macOS; minutes measured from every job of the
repository's 555 workflow runs, each rounded up to the minute as GitHub
bills):

| Item | Per month | Basis |
|---|---|---|
| Actions minutes, scheduled jobs | **~$13** | About 5,200 minutes a month, $31 at list price, less the $18 of compute GitHub Pro includes (per account, shared with any other private repository). Measured from recent runs: refreshes of 75 to 260 minutes three times a week, 190 on average (2,500 a month), storefront pins 245 on Mondays (1,050), map pins 70 twice a week (600), Source QA 130 on Saturdays (560), pull request tests and seed loads (290), the Orange County poll 6 six days a week (150). While storefront pins run daily for their first pass, as now, it is 11,500 minutes ($69 at list price, $51 after the $18). |
| GitHub Pro | **$4** | Needed to keep the force-push block on `main`: protected branches in a private repository need Pro (personal account) or Team. Pro also raises the included compute from $12 to $18, so it pays for itself here. Without it: about $19 for the minutes alone. |
| Artifact storage | **$0** | 0.41 GB stored on 2026-12-11, most of it a 193 MB database export kept three days, against 1 GB included with Pro. Past that, $0.25 per GB a month. |
| Secret scanning and push protection (optional) | **$23** | Free on a public repository and on here since 2026-11-28. Private, it needs the repository moved to an organization on GitHub Team ($4 a user, which then replaces Pro) plus Secret Protection ($19 per active committer; one here). Brings the total to about $36. |
| **Total** | **~$17 a month** | Steady state with Pro, about $36 with secret scanning. About $55 ($74) while storefront pins run daily. |

For scale: the last 30 days, the heaviest month of history backfills, used
13,210 minutes, $80 at list price. Everything since March is 14,844 minutes,
$90 at list price, or about $58 on the free plan after each month's $12 of
included compute (March to October fit inside it; November cost $6,
December so far $52).

Adding a new city or county is where money goes now: each batch of sources
is a Claude Code session to survey them, write and test the fetchers and run
the backfills, measured at $25 to $390 at API list prices (a small fix is $2
to $15). Keeping the
existing ~100 metros and states fresh costs almost nothing.

---

## Tech Stack

- **Backend**: Python pipeline → Cloudflare D1 (full dataset + history) + embedded `data.js` (map paint)
- **API**: Cloudflare Pages Functions (`functions/api/*`) querying D1
- **Frontend**: React (JSX) + Tailwind CSS (build-time) + MapLibre GL JS
- **Build**: Vite → outputs to `public/`
- **Hosting**: Cloudflare Pages (auto-deploys from `main`)
- **CI**: GitHub Actions weekly refresh of every source (see *Weekly refresh health* below — the DFW/Portland/Colorado/Utah portals and the Las Vegas API refuse GitHub runners, so those requests go through the site's own relay function)

---

## Quick Start

### 0. Basemap

The map's background is OpenFreeMap's vector tiles (https://openfreemap.org):
free, no API key, no request quota. The light and dark styles are vendored
in `src/basemap/` and point at OpenFreeMap's TileJSON, so the tiles stay
current on their own. Keep the OpenFreeMap / OpenMapTiles / OpenStreetMap
attribution on the map. (CARTO's raster tiles were used until 2026-11-28;
`VITE_CARTO_API_KEY` is no longer read.)

ZIP code place names in `data/sc_zip_towns.json` come in part from
[GeoNames](https://www.geonames.org/) (CC BY 4.0); the About page carries
the credit. Keep it there while the file ships.

### 1. Install Dependencies

```bash
# Frontend
npm install

# Pipeline
pip install requests
```

### 2. Development

```bash
npm run dev     # Vite dev server on port 3000
```

### 3. Production Build

```bash
npm run build   # Outputs to public/ (build output is gitignored)
```

### 4. Deploy

Merge to `main` — Cloudflare Pages runs the build and deploys it
automatically (~2 min). Build artifacts are never committed; the only
committed file in `public/` besides `CNAME` is the pipeline-generated
`data.js`.

---

## Data Pipeline

```bash
# Full load (Socrata cities 2024+, DFW cities current year)
python dinescores_pipeline.py --mode full --cities chicago nyc sf dallas plano \
  --output-data-js public/data.js \
  --merge-existing-data-js public/data.js

# Weekly refresh (last 8 days per source, widened automatically from the
# source's last recorded inspection via --freshness-file; ALWAYS pass
# --merge-existing-data-js so the partial pull merges into the accumulated
# dataset instead of replacing it)
python dinescores_pipeline.py --mode weekly --cities chicago nyc sf dallas plano \
  --output-data-js public/data.js \
  --merge-existing-data-js public/data.js \
  --output-d1-sql /tmp/weekly.sql \
  --freshness-file data/source_freshness.json

# Test run (25 records per city)
python dinescores_pipeline.py --mode test
```

### Data sources & scraping notes

| Source | Method |
|--------|--------|
| Chicago / NYC / SF | Socrata open-data APIs, paginated. Set `SOCRATA_APP_TOKEN` env var for higher rate limits (optional). Fetched concurrently. |
| Austin (Travis County) | Socrata (`datahub.austintexas.gov`). Scores only (no violation text published); Census-geocoded. |
| Boston | CKAN datastore SQL API (`data.boston.gov`), updated daily. One row per violation; `*`/`**`/`***` levels map to severity. |
| Seattle (King County) | Socrata (`data.kingcounty.gov` dataset `r878-4sxa`; the county republished under this id in 2026 and the old `f29f-zza5` now requires a login), ~30 King County cities. Violation POINTS (lower = better) converted to 100-scale; RED = priority, BLUE = core. The new dataset publishes no coordinates, so new restaurants are Census-geocoded, and it formats addresses differently, so `data/king_county_address_map.json` (business id → stored address) keeps existing restaurants on their ids. |
| Dallas / Plano / Frisco (DFW) | MyHealthDepartment portal JSON search API in one-day windows sorted on inspectionID (the portal's unsorted multi-day paging lost 6-9% of each week's rows and kept one row per permit until 2026-11; a page sequence that repeats a row fails the window — see *MyHealthDepartment search paging* below), then each inspection's public detail page is scraped for violation observations — they are rendered server-side in the HTML (or inline JS for Frisco), so no browser is needed. Frisco scores are demerit-based (lower = better) and are converted. The portal blocks GitHub runner IPs (the weekly job reaches it through `/api/relay`) and rate-bans detail pages — see *Weekly refresh health*. |
| Houston | Tyler `healthinspections.us` portal: session-based date-window searches (bisected at the 500-row cap); each inspection's detail page carries full ordinance text per violation in its tooltip markup. |
| Washington DC | Tyler portal (different template): monthly window searches; report pages publish OFFICIAL Priority/Priority Foundation/Core counts + observation text. DC-located records only (mobile-vendor commissary addresses in VA/MD are skipped). |
| Florida (statewide) | Florida DBPR CSV extracts for all seven districts — Miami, Tampa, Orlando, Jacksonville, Fort Lauderdale, St. Petersburg, and every other FL metro — with official High Priority/Intermediate/Basic counts. Extracts roll over each July 1 with the state fiscal year, so history accumulates weekly from FY start. |
| New York State | NYSDOH open data (`health.data.ny.gov`): every active permitted facility statewide with its latest inspection — Rochester, Syracuse, Albany, Yonkers, Nassau County on Long Island. Official critical/non-critical counts, violation text, and coordinates (typo'd source coords are repaired or re-geocoded). Excludes NYC (own richer DOHMH feed), Suffolk County (its own source, below) and Erie County/Buffalo (independent system, no public feed). |
| Suffolk County NY (Long Island) | Suffolk County GIS open data on ArcGIS Online: one table of cited violations a year (every Sanitary Code section cited on every visit, with the inspector's own words), posted each spring for the year before, so the newest inspections are from the last full year. No score is published and clean visits are not listed: graded on the county's inspection form items (each item once, 100 - 5 per priority, 2 per priority foundation, 1 per core). Permit and posting items show as notes and do not score. |
| Raleigh (Wake County) | County ArcGIS open-data service, updated daily: restaurants layer (with coordinates), inspections layer carrying the OFFICIAL North Carolina 0-100 sanitation score, and a violations layer with item text + point deductions (severity anchored to points assessed). |
| San Jose / Santa Clara County | County LIVES feed on Socrata (`data.sccgov.org`, three datasets joined: inspections, violations, businesses), refreshed daily. OFFICIAL 0-100 score plus the county's `critical` flag per violation and coordinates for every business; a red (closed) placard caps the grade at F and a yellow (conditional pass) placard at C. |
| San Diego County | County DEH public site (`sdfoodinfo.org`) JSON search, one form-encoded POST per 1,000 facilities for a date window; each facility carries its full inspection history with violations inline. OFFICIAL 0-100 score and A/B/C grade on routine inspections, the county's major/minor flag per violation, coordinates. Closures ("Ordered Closed"/"Self Closed") cap the grade at F; "No Access" visits are skipped. Routine and re-inspections only. |
| Omaha / Douglas County | County ArcGIS layer (one row per inspection since Dec 2025, with coordinates and the county's A-F rating) plus each inspection's public PDF report, parsed with the standard library for the inspector's P / PF / C totals and the OUT items; `risk = 100 - 5P - 2PF - C`. An unreadable PDF drops the inspection rather than shipping it clean (the county's endpoint 500s on ~2% of reports). |
| Orange County, CA (Anaheim, Santa Ana, Irvine, ...) | The county's MyHealthDepartment portal ignores every date filter and answers only its newest 225 inspections (about 1.7 days), so a separate workflow (`poll-orange-county.yml`) polls it every Monday-Saturday morning and keeps the last ten days in `data/orange_county_inspections.jsonl`; the Sunday refresh rebuilds data.js from that sidecar. The county publishes no numeric score, only Pass / Reinspection / Closed (mapped to 90 / 75 / 50); each inspection's printable PDF report is parsed with the standard library for its violations and the county's MAJ/MIN/OUT tags. An inspection ships once its printable has been read (after five days of failed retries it ships with the county's result alone). |
| San Antonio (Metro Health) | Tyler `healthinspections.us` portal (a different template from Houston's): one-day searches list every facility inspected that day (100-result cap, partitioned by zip when hit); the facility page carries each inspection's OFFICIAL 0-100 score (100 minus demerits) and violation text in four layouts. Census-geocoded. Metro Health left that portal on 2026-11-16: visits from then on come from the city's weekly "Restaurant Reports" spreadsheets on sa.gov and the report PDF each row links (the Texas 47-item form: the city's score, every item's mark and the inspector's words). The city's new search page is not read: it leaves out the low-scoring visits. |
| Nashville, Memphis, Knoxville, Chattanooga | Tennessee Department of Health on the MyHealthDepartment portal, slug `tennessee`. Statewide queries exceed the portal's 225-row cap every weekday and its pagination is unstable, so each metro is fetched in "bucket mode": one-day windows x city-name search terms x purpose (Routine / Follow-Up), rows kept only when their city is in the metro's allowlist and the program is Food Service Establishment. OFFICIAL 100-point score in the search rows; observations from the detail pages. |
| Gwinnett County, GA (Atlanta suburbs) | GNR Health (Gwinnett, Newton, Rockdale) on the MyHealthDepartment portal: OFFICIAL 0-100 score and A/B/C/U grade, detail-page observations. Atlanta proper (Fulton, DeKalb, Cobb) is not on that portal. |
| Las Vegas (SNHD) | Southern Nevada Health District live JSON API (~18k permits across Clark County): official grade + demerits + coordinates per permit, violation descriptions with demerit values, and prior-inspection history. Demerit bands map exactly onto `risk = 100 - demerits` (A: 0-10, B: 11-20, C: 21-40). Permits with unreadable details are skipped, never recorded as clean. |
| McKinney / Lewisville / Denton (DFW cities off the MHD portal) | McKinney: the city's ArcGIS MapServer (`maps.mckinneytexas.org`; inspections layer with a server-side date filter and a count check, permit layers for coordinates and scope). The city publishes TX-form DEMERIT points per item (3 / 2 / 1 → priority / priority foundation / core) and `risk = 100 - demerits` (the TX form score, as Richardson, Dallas and Plano ship); every inspection's item points must add up to the city's total or it is dropped and held. Inspector observations are parsed from the report text; school cafeterias, mobile and temporary vendors are dropped. Lewisville: one JSON web-service call (`query.cityoflewisville.com`), OFFICIAL 0-100 score, coordinates, no violations; the host omits its TLS intermediate, so requests verify against the committed `data/certs/lewisville_ca_bundle.pem`. Denton: CKAN DataStore SQL (`data.cityofdenton.com`, OFFICIAL 0-100 score, WAF-safe query shapes, DISTINCT pages). All three read the whole window or raise. |
| Williamson County, TX (Round Rock, Georgetown, Cedar Park, Leander, Hutto, Taylor) | WCCHD's Yelp-LIVES-style zip on Google Cloud Storage (`storage.googleapis.com/ehyelp/`): one GET per run holds the whole history since 2021-12; the weekly window is a client-side date filter that never starts later than 180 days ago, because a new restaurant's pre-opening inspections appear months before its business row. OFFICIAL 100-point Inspection Score (100 − demerits; < 70 = Fail); an IHH closure caps the grade at F; school kitchens, mobile units and temporary booths are dropped. No violation text, coordinates or zip are published (Census-geocoded). |
| Phoenix / Maricopa County, AZ (Phoenix, Mesa, Chandler, Scottsdale, Glendale, Gilbert, Tempe, Peoria, Surprise, ...) | County "Restaurant Ratings Tool" at `envapp.maricopa.gov`, scraped on captcha-free paths only, three phases per run: a JSON permit inventory (one `POST /Search/Results` per 5-digit zip, ~400 zips, ~21.7k food permits; mobile units, daycare and non-retail permit types left out), one permit page per permit (its 3-year inspection list; the only date filter is client-side, so every weekly run re-reads all ~21.7k pages at ~7/s, ~52 min), then the detail page of each new inspection (~3 s each, 2 workers). No numeric score: `risk = 100 - 5P - 2PF - C` from the Priority / Priority Foundation / Core tier the county states on every code citation (one line per citation). The county's voluntary grade card (A/B/C/D, Cutting Edge A+, Not Participating, R) is shown as the result. Coordinates from the county's public ArcGIS facilities layer joined on permit id (99%+), the rest geocoded. Rows post ~5 days late, so each run reaches back `MCESD_POSTING_LAG_DAYS` (21) and skips inspections already stored. |
| Georgia (statewide, 156 counties incl. Atlanta's Fulton/DeKalb/Cobb; Gwinnett/Newton/Rockdale stay on the MHD `gwinnett` slug) | Tyler "publicportals" JSON API at `ga.healthinspections.us/stateofgeorgia`: one single-day facility search per day of the window, paged 5 rows at a time to the `[]` terminator with the ordering invariant checked (a shifted day is re-read, then the group errors rather than ship a partial window), one `inspectionsData` call per listed facility (oldest first, 2 workers); a facility whose history cannot be read is dropped and held. OFFICIAL 0-100 score (A 90+/B 80-89/C 70-79, the state's own cutoffs); severity from the state's (p)/(pf)/(c) citation designations with a Points fallback; text = form item + the inspector's observation with corrective-action and rule boilerplate stripped. 'Temporary' event-booth inspections and institutional kitchens (schools, hospitals, senior centers, by name) are skipped; the three GNR counties are re-checked every run. No coordinates: Census-geocoded. metro 'Atlanta' for the nine core counties (from the row's county EH phone). |
| Louisiana (statewide, 64 parishes; 'New Orleans' and 'Baton Rouge' chips) | The same Tyler API at `la.healthinspections.us` (date bounds strictly exclusive, the `keyword` key mandatory), same window/hold rules. LDH publishes no score: `risk = 100 - 5*Critical - 1*Non-Critical` over the state's own two categories, `{'0': ['None']}` is the explicit clean marker and a malformed entry is never read as clean; the inspector's narrative comes from each inspection's printable "Notice of Violations" (one rate-limited worker, Retry-After honoured; a printable that cannot be read ships the item titles, never a hold). Institutional kitchens skipped by name; 'Summer Feeding' visits skipped. LDH posts about a week late. Census-geocoded. |
| Alabama (statewide ADPH, 64 of 67 counties: Huntsville, Montgomery, Tuscaloosa, Auburn, Dothan, Baldwin County; not Birmingham/Jefferson or Mobile, which run their own programs and have their own sources here) | ADPH Food Establishment Scores, `foodscores.state.al.us`: an ASP.NET WebForms page, one POST per county answering every establishment with its LATEST inspection (count checked against the page's total). Each county is read as 'All' and once per type that is not a restaurant (daycares, nursing homes, schools, institutions, camps, mobile units; the site matches a type on its first word, so 'Limited Retail' stays in with 'Limited Food'), whose rows are taken out. OFFICIAL 0-100 score only: no violations, no history, no coordinates (Census-geocoded). A snapshot, so every run re-reads the state and ships the last 60 days again; a latest inspection over two years old is left out as a closed place. Tallapoosa County's page has crashed at the source since 2026-11. |
| Pennsylvania (statewide: the Department of Agriculture plus the county and town health departments that post on its site, e.g. Chester County; not Allegheny/Pittsburgh) | PDA's public inspection search, `pafoodsafety.pa.gov`: an ASP.NET page searched one day at a time, every row's violations postback opened and checked against the row's count. Citations are Food Code sections, so each takes the Food Code's own tier (Priority / Priority Foundation / Core) and scores 100 − 5P − 2PF − C; an "Out of compliance" verdict caps the score at 79. No coordinates (Census-geocoded). |
| Philadelphia | The city's Tyler portal, `philadelphia-pa.healthinspections.us`: day searches on each facility's last inspection, then every inspection on the facility page, cited by 2013 FDA form item; each item takes its usual tier on the form. City ordinance items (55+) don't score. |
| Montgomery County, PA (King of Prussia, Norristown, Lower Merion, Abington) | The county's Tyler publicportals API (the one Georgia and Louisiana use), 2017 FDA form items scored by their usual tier; closures capped at 65. |
| North Carolina (every county but Wake, which has its own source: Charlotte, Durham, Greensboro, Winston-Salem, Asheville, Wilmington, Fayetteville ...) | The state's county inspection system on `public.cdpehs.com/NCENVPBL`: one CSV export per county by inspection date. OFFICIAL 0-100 sanitation score (the same A/B/C cut-offs as ours) and nothing else; restaurants, food stands and meat markets only. |
| Salt Lake County UT | The county's inspection system on `public.cdpehs.com/UTENVPBL`: every food establishment's history and each report's cited codes with the county's Priority (*) and Priority Foundation (**) marks. |
| Marin County CA | Socrata `73zb-z5me` on data.marincounty.gov, one row per cited violation with the CalCode section and a major flag, plus the green / yellow / red placard (yellow caps at a C, red at an F). |
| Cambridge MA | Socrata `ryb9-qzmw` on data.cambridgema.gov, one row per cited Food Code provision with the inspector's comments; a case with no code is an inspection that cited nothing. The city prints the provision's Priority / Priority Foundation / Core designation. |
| Berkeley CA | Socrata `izax-e46a` on data.cityofberkeley.info, one row per food facility: the date of its last inspection and a major and a minor flag for each of five risk factors. No inspector text. |
| Boulder County CO | Socrata `6ytb-f2cq` on data.colorado.gov (the county's 2025-present set), one row per inspector's comment with the county's verdict (a Closure caps at an F). Tiers as on the other Colorado sources. |
| Alameda County CA (Oakland, Fremont, Hayward, San Leandro, Livermore, Pleasanton) | The county's own inspection portal `ach-portal.hedgerowsoftware.com`: each facility's latest inspection with the county's 0-100 score, its green / yellow / red placard (yellow caps at a C, red at an F) and the form items cited, marked Major or Minor where the county marks them. Restaurants, bakeries, coffee houses and bars; markets, trucks and school cafeterias are left out. |
| Anne Arundel County MD | The county's ArcGIS table `DOH Restaurant Inspection Dataset` (first posted 2026-10-26), one row per inspection with a mark on each of Maryland's critical items and a closure mark. Critical items only; the town comes from the ZIP. |
| Sioux Falls SD | The city's ArcGIS layers behind its inspections map: each food service's last two inspections with the city's 0-100 score, and every cited item of the last twelve months with a critical flag and the inspector's words. |
| Mendocino County CA (Ukiah, Fort Bragg, Willits, Mendocino) | The county's inspection site `mendocino-ca.healthinspections.us`: the facilities inspected in the window, then each routine inspection's full report with the items marked out of compliance, the inspector's words and a Major / Minor severity. No score is published; a permit suspension caps at an F. |
| Michigan: Oakland County (Troy, Novi, Royal Oak, Farmington Hills, Pontiac), Wayne County outside Detroit (Dearborn, Livonia, Canton), Washtenaw County (Ann Arbor, Ypsilanti), Livingston, Muskegon, Allegan, Grand Traverse (Traverse City) and Marquette counties | The counties' shared inspection site, `swordsolutions.com/inspections` (JSON): each day's inspections per county, then each routine inspection's cited Food Code sections with the county's own Priority / Priority Foundation / Core flag and the inspector's notes; coordinates included. No score is published: 100 − 5P − 2PF − C. Routine inspections only (a follow-up reprints the routine visit's items; consultations and complaint visits list nothing). Wayne and Muskegon post about two months late, Grand Traverse and Allegan much later. |
| Snohomish County WA (Everett, Lynnwood, Marysville, Edmonds, Bothell) and Anchorage AK (Anchorage, Eagle River, Girdwood) | The two health departments' Accela EnvisionConnect portals (`snohomishonline.envisionconnect.com`, `anchorageonline.envisionconnect.com`): the public page's JSON API lists every facility, each facility's permits and each permit's inspection history with the cited lines and the inspector's notes. No date filter, so every run re-reads every permit. Snohomish publishes Washington violation points (100 minus the points, like King County; items 1-27 are the red, food-safety ones); Anchorage publishes a 0-100 score and marks each line critical or not, and only its Regular and Reinspection visits are scored. Schools, mobile units, caterers and vending machines are left out. |
| Oklahoma (statewide: Oklahoma City, Tulsa, Norman, Edmond, Broken Arrow, Lawton and the rest of the 77 counties) | The State Department of Health's inspection search, `phin.state.ok.us/inspections`: an ASP.NET grid walked county by county, then every establishment's inspection history. No score and no severity: each inspection lists the form items it cited, and each item takes its usual tier on the FDA form (100 − 5P − 2PF − C). No date filter, so every run reads every establishment; the state posts about two weeks late. Cannabis dispensaries, mobile units, churches, school kitchens, dollar stores and pharmacies are left out by name. No coordinates (Census-geocoded). |
| Mississippi (statewide: Jackson, Gulfport, Biloxi, Hattiesburg, Southaven, Tupelo ...) | The State Department of Health's food facility search, `apps.msdh.ms.gov/food`: a listing by inspection date, then each facility's record and each inspection's 36-item checklist. The state's OFFICIAL letter (A: nothing cited; B: violations corrected during the visit; C: critical violations not corrected) caps the score at 100 / 89 / 79; below the cap each cited item scores at its usual FDA form tier. Restaurants, fast food, bakeries, bars, snowball stands and seafood markets; schools, hospitals, groceries and processors are left out. No coordinates (Census-geocoded). |
| Fort Bend County TX, Arapahoe County CO, Douglas County CO, Cuyahoga County OH (Cleveland suburbs), Virginia (33 VDH health districts: Richmond, Hampton Roads, Northern Virginia outside Fairfax, and the rest of the state) | MyHealthDepartment portal (`inspections.myhealthdepartment.com`, slugs `fbceh`, `acph`, `dchd`, `ccbh`, `va-*`) via the relay, like DFW. One-day search windows sorted on inspectionID (the portal's unsorted paging drops 6-9% of rows and any multi-day window keeps one row per permit — measured 2026-11-03); a page sequence that repeats a row fails the window instead of shipping it short. Fort Bend publishes an OFFICIAL 0-100 score; Arapahoe and Douglas publish a demerit risk index (Pass 0-49 / Re-Inspection Required 50-109 / Closed 110+) and Cuyahoga and VDH publish no score, so for those `risk = 100 - 5P - 2PF - C` is computed from the detail page's observations (severity from the text classifier/Jev; the counties print no tier). No coordinates anywhere: Census-geocoded. Arapahoe mobile units (no address) are dropped; pools, child care, body art and schools are dropped by the programName allowlist. An unreadable detail page drops the inspection and holds the window. Cuyahoga and the VDH districts run in the 'MHD metros (midweek)' fetch group on the Wednesday cron (~1,200 detail pages a week). |
| Tucson / Pima County AZ, Lubbock TX, Mesquite TX (Hedgerow "Hedgehog" portals) | One JSON client for `healthinspect.pima.gov`, `clhd-portal.hedgerowsoftware.com` and `mesquite.hedgerowsoftware.com`: facility list → per-facility inspection list → per-inspection checklist, no server-side date filter (the window is applied client side; Pima's 5,177-row list only answers when sorted by id, Lubbock's pages newest-inspected first, Mesquite's hides dates so all 689 facilities are re-read each week). Pima publishes no score: `risk = 100 - 5P - 2PF - C` from the county's Priority / Priority Foundation / Core citations, the categorical rating in results, Fail/IHH/Probation cap the grade at F. Lubbock and Mesquite publish an OFFICIAL 0-100 score (Lubbock's letter follows its verified 90/80/70 bounds). Severity is the agency's per-citation tag; the Texas form's pest criterion ships as "Pests and animals: <observation>". Coordinates come from the portals (Mesquite's missing 39% are Census-geocoded). Temporary-event booths, mobile units (pinned at commissaries otherwise) and schools are dropped where the portal publishes the type (Lubbock, Pima); Mesquite hides it, so its schools ship. An unread checklist drops the inspection rather than shipping it clean; an unread facility list holds the window; a deadline cut reports the group skipped. |
| Harris County, TX (unincorporated Harris County + 23 contract cities: Katy, Humble, Tomball, La Porte, Deer Park, Bellaire, Seabrook, Jersey Village, ...; the City of Houston is covered separately) | Harris County Public Health's FSP portal JSON API (`secureweb.hcphtx.org/fspportal/api`, no auth): an establishment search filtered on `lastCompletedInspectionDate`, then each establishment's inspection list and each inspection's OUT items. That search field trails the inspection list (stuck on an earlier visit for ~2% of establishments), so every window is read from `HARRIS_LC_LAG_DAYS` (28) before its start. Score is the county's OFFICIAL `100 − demerits` (verified on 98.4% of inspections; the rest sit 2 points above); severity from the county's P / F / C violation groups (never re-tiered); violation text is the TFER item title (the county publishes no observation narrative). Ships Routine, Permitting (the annual permit inspection of an operating place), Complaint, Food Borne Illness and follow-ups of operating places; drops Pre-opening, Non-permitted, Consultation and school/day-care kitchen visits; skips schools, day care, institutions, pantries, commissaries and mobile units. Coordinates exist on 0.4% of establishments (39 of 9,138), the rest are Census/Nominatim-geocoded (~80-87%). A county-ordered closure caps the grade at F. A search page or inspection list that cannot be read fails the window; an unreadable item list drops the inspection and holds the window; a 404 inspection list skips and holds that establishment; 3 exhausted requests in a row trip a breaker ('blocked'). |
| Montana (statewide portal: Billings, Helena, Great Falls, Butte and the small counties), Amarillo TX, Tyler / Smith County TX, Orange County TX, Cheyenne / Casper / Jackson WY, Minot ND, St. Louis MO, Jackson County MO (Lee's Summit, Blue Springs), Colorado's state-inspected counties (Vail, Aspen, Breckenridge, Durango), Pueblo, Grand Junction, Broomfield | MyHealthDepartment portal, fourteen jurisdictions found in the portal's own directory (2026-11-22; slugs `montana`, `aaphd`, `net`, `orangecotx`, `cheyenne-laramie`, `casper-natrona`, `tetonwy`, `firstdistrict`, `mo-stlouis`, `mo-jackson`, `colorado`, `pueblo`, `mesacountyco`, `broomfield`), all in the midweek group. Per-jurisdiction row filters (program, inspection type, purpose, permit type). Montana's `Other` rows are placeholders and are never shipped, and a zero-observation Montana inspection ships only when its original PDF shows the compliance grid. The Colorado portals (these four and the six Front Range counties) are scored on the state's tier, not on keywords: the tier a line states (printed on CDPHE's and El Paso County's lines, carried by the cited section elsewhere), else the usual tier of the form item it is filed under. See `docs/expansion-2026-11b/mhd.md`. |
| Ohio, 39 health districts: Hamilton, Butler and Clermont counties and Middletown (Cincinnati's suburbs), Lorain and Medina counties (Cleveland's), Stark County, Canton and Massillon, Delaware, Licking, Fairfield, Pickaway, Union, Knox and Morrow counties (around Columbus), Richland (Mansfield), Wood (Bowling Green), Portage, Miami, Hancock (Findlay), Allen (Lima), Tuscarawas, Athens, Huron, Lawrence, Seneca, Ross (Chillicothe), Marion, Wyandot, Clinton, Carroll, Coshocton, Guernsey, Muskingum (Zanesville) and Harrison counties, Galion, Marietta / Belpre and Portsmouth | MyHealthDepartment portal, one slug per district (`oh_hamilton`, `oh_butler`, `lchd`, ... ; the `ohio` slug is all of them), in their own fetch group on Thursdays. Every district prints Ohio's Standard Inspection Report and no score: each cited line carries its form item, the item gives the tier (the 2017 FDA form renumbered) and an inspection counts each item once (100 − 5P − 2PF − C). Only `Food` program rows of commercial food service operations and retail food establishments ship: school, church and hospital kitchens, vending, micro-markets, mobile units and complaint, consultation and pre-licensing visits are left out. Summit County (Akron) is scored the same way. Sampled with `scripts/mhd_probe.py` (2026-11-30). |
| West Virginia, 18 county health departments: Kanawha-Charleston, Cabell-Huntington, Monongalia (Morgantown), Berkeley (Martinsburg), Mid-Ohio Valley (Parkersburg), Harrison-Clarksburg, Beckley-Raleigh, Putnam, Fayette, Mercer, Marion, Greenbrier, Jefferson, Lewis, Morgan, Wayne, Jackson and Hancock counties | MyHealthDepartment portal, one slug per department (the `westvirginia` slug is all of them), in their own fetch group on Thursdays after Ohio. Every department prints the FDA form and no score: a line is its form item, the Food Code section and the inspector's words, and the section gives the tier (the form item's usual tier where the section has several); each item counts once (100 − 5P − 2PF − C). The department's standard advice after "Corrective Actions:" is cut off every line: it names pests nobody saw. Only `Food` program rows of routine and follow-up visits ship; mobile units, vending, schools, day care and fee-exempt kitchens are left out. A department whose reports almost never show a finding (over 90% of 20 or more in a run) is reported, and its empty reports are not shipped as clean visits; Mineral County and Wheeling-Ohio County, which showed none at all, are not read. |
| Wisconsin, where the state inspects (DATCP): Sturgeon Bay, Portage, Shawano and about 120 more towns; not Milwaukee, Madison or the counties that inspect as the state's agents | MyHealthDepartment portal, slug `wisconsin-datcp` (`wisconsin`), Thursdays. The FDA form and no score: a line is its form item, the Food Code section, the item's title, the inspector's words and standard advice. Only the section and the inspector's words ship; the section gives the tier (else the form item) and each item counts once. Routine, re-inspection and follow-up visits; school kitchens, mobile units, micro markets and prepackaged-only shops are left out. |
| Benton-Franklin Health District, WA (Kennewick, Pasco, Richland) | MyHealthDepartment portal, slug `bfhd` (`tricities`), Thursdays. The district publishes Washington's violation points; `risk = 100 - points`, as for King and Snohomish counties. Lines ship as the inspector's words (the WAC citation, the rule restated and the corrective actions are cut off). Routine and follow-up visits; schools, mobile units, caterers and commissaries are left out. |
| Six more Washington counties: Grant (Moses Lake, Ephrata, Quincy), Clallam (Port Angeles, Sequim, Forks), Island (Oak Harbor, Coupeville), Walla Walla (Walla Walla, College Place), Adams (Othello, Ritzville) and Okanogan (Omak, Okanogan, Twisp) | MyHealthDepartment portal, one slug per county (`washingtoncounties` is all six), Thursdays. Same as Benton-Franklin: the county's violation points, `risk = 100 - points`, lines without their citation. Routine visits and their follow-ups; school and institutional kitchens, senior centres, mobile units, caterers and pools are left out. |
| San Luis Obispo County, CA (San Luis Obispo, Paso Robles, Atascadero, Pismo Beach, Arroyo Grande) | MyHealthDepartment portal, slug `ca-san-luis-county` (`sanluisobispo`), Thursdays. The county's score is the points it deducted, published as a negative number (0 is a perfect inspection); `risk = 100 - points`. Routine inspections only. Lines ship as written, without the list of CalCode sections some carry in front. Temporary events, caterers, schools, B&B kitchens and markets selling packaged food are left out. |
| Yavapai County, AZ (Prescott, Prescott Valley, Chino Valley, Cottonwood) | MyHealthDepartment portal, slug `az_yavapai` (`yavapai`), Thursdays. The FDA form and no score, read like West Virginia's: the Food Code section gives the tier (the form item's for the county's own code), each item counts once, and the standard advice after "Corrective Actions:" is cut off. Routine visits and re-inspections; hospitals and care homes, mobile units, commissaries, caterers and school kitchens are left out. |
| DeKalb County, IL (DeKalb, Sycamore, Genoa, Sandwich) | MyHealthDepartment portal, slug `dkchd` (`dekalbil`), Thursdays. The same form and no score; the county prints its own (P) / (Pf) / (C) after each citation and that is the tier. Each item counts once. Routine and follow-up visits; food pantries, seasonal and mobile units and vending are left out by permit type, school, church and care-home kitchens by name. |
| Johnson County, MO (Warrensburg, Knob Noster, Holden) and Christian County, MO (Nixa, Ozark) | MyHealthDepartment portal, slugs `johnsoncounty` (`johnsoncountymo`) and `christian` (`christiancountymo`), Thursdays. Each county's own 0-100 score, used as is, with the inspector's lines. Routine visits only (a follow-up repeats the routine visit's score or carries none); school kitchens, temporary and seasonal permits are left out. |
| Jackson County, IL (Carbondale, Murphysboro) | MyHealthDepartment portal, slug `il-jackson` (`jacksoncountyil`), Thursdays. The FDA form and no score; a line is the form item and the inspector's words, so each line takes its item's usual tier and each item counts once. Routine visits only (a follow-up carries notes on the routine visit's lines); non-profit kitchens by permit type and school, church and care-home kitchens by name are left out. |
| McDonough and Henderson counties, IL (Macomb, Bushnell) and Bureau, Putnam and Marshall counties, IL (Princeton, Spring Valley, Granville, Lacon) | MyHealthDepartment portal, slugs `il-msh-county` (`mcdonoughil`) and `bureau-putnam-marshall` (`bureauil`), Thursdays. The same form as DeKalb County: the county prints its own (P) / (Pf) / (C) after each citation and that is the tier; each item counts once. Bureau's standard advice and rule text after each line are cut. Routine visits only (a follow-up reprints the routine visit's lines); school, nursing-home, mobile and satellite permits and institutions by name are left out. |
| Somerset County, NJ (Somerville, Franklin Township, North Plainfield, Manville) | MyHealthDepartment portal, slug `scdoh` (`somersetnj`), Thursdays. The county's own 0-100 score, used as is; its reports show no findings online, so a record is a score with no lines. Initial inspections and re-inspections; pre-opening visits, child-care and school kitchens and vending machines are left out. |
| Taney County, MO (Branson, Hollister, Forsyth) | MyHealthDepartment portal, slug `taneycounty` (`taneycountymo`), Thursdays. The 2013 FDA form and no score; every line carries the Food Code section and that section's title, which is cut so only the inspector's words ship. The section gives each line its tier and each form item counts once. Routine visits only (a revisit reprints the routine visit's lines). The grade comes from those lines; the county's own verdict only caps it: a Fail (a revisit is due) is a C at best (79), a Fail with Closure an F (65). Fee-exempt, temporary and mobile permits, pools and lodging are left out. |
| Santa Cruz County, AZ (Nogales, Rio Rico) | MyHealthDepartment portal, slug `az-santa-cruz` (`santacruzaz`), Thursdays. The county's own 0-100 score, used as is, with the inspector's lines (the standard advice after each is cut). Routine visits and follow-ups; mobile units, temporary events, schools and pools are left out. |
| Chatham Health District, CT (Colchester, East Hampton, Portland, Hebron, Marlborough, East Haddam) | MyHealthDepartment portal, slug `chd` (`chathamct`), Thursdays. The FDA form and no score; each line takes the Food Code's tier for the section it cites, else its form item's, and each item counts once. Routine visits only; temporary, seasonal, mobile and itinerant permits and institutions by name are left out. |
| Oak Park, IL and Montgomery County, IL (Hillsboro, Litchfield) | MyHealthDepartment portal, slugs `il_oakparkdph` (`oakparkil`) and `il-montgomery-county` (`montgomerycountyil`), Thursdays. Jackson County's shape: the form item and the inspector's words, each line at its item's usual tier, each item once. Routine visits only; school, church, day-care and care-home kitchens, temporary and mobile permits are left out. |
| Tehama County, CA (Red Bluff, Corning) | MyHealthDepartment portal, slug `ca_tehama` (`tehama`), Thursdays. California's form and no score: the CalCode section list is cut from each line, items 1-23 (risk factors) count 2 points and the rest 1, each item once. Routine visits only; schools, senior meal sites, vehicles, carts, prepackaged-only markets, caterers and commissaries are left out. |
| Monroe County, WI (Sparta, Tomah) | MyHealthDepartment portal, slug `wisconsin-monroe` (`monroecountywi`), Thursdays. One of the counties that inspect as the state's agent (not in the DATCP source). West Virginia's line: Food Code section tier, else the form item's, each item once; the standard advice is cut. Routine visits only; school kitchens, mobile and transient units, vending, micro markets and campgrounds are left out. |
| Central Utah Public Health (Richfield, Manti, Gunnison, Loa) | MyHealthDepartment portal, slug `utah-centralutah-county` (`centralutah`), Thursdays. The district's own 0-100 score, used as is; the list of rules printed before each line is cut. Routine visits; temporary and mobile permits, schools and pools are left out. |
| Pike County, IL (Pittsfield), Clinton County, IL (Carlyle, Breese, Trenton) and Hancock County, IL (Carthage, Nauvoo) | MyHealthDepartment portal, slugs `il-pike-county` (`pikecountyil`), `il-clinton-county` (`clintoncountyil`) and `il-hancock` (`hancockcountyil`), Thursdays. Pike and Clinton print the county's (P) / (Pf) / (C) after each citation and that is the tier (Pike's standard advice is cut); Hancock cites the section alone, which takes the Food Code's tier. Each item once. Routine visits only; non-profit and fee-exempt kitchens, temporary and mobile permits and institutions by name are left out. |
| Jasper-Newton County Public Health District, TX (Jasper, Newton, Kirbyville) | MyHealthDepartment portal, slug `tx_jaspernewton` (`jaspernewtontx`), Thursdays. No score; a line is the FDA form item, sometimes a section, and the inspector's words, each at the section's or item's tier, each item once. Routine visits; processors, mobile and temporary permits and schools are left out. |
| Monroe County, WV (Union, Peterstown) | MyHealthDepartment portal, slug `mchd_wv` (in `westvirginia`), Thursdays. One more West Virginia department, read like the other eighteen. |
| Nicholas, Boone and Taylor counties, WV (Summersville, Danville, Grafton) | MyHealthDepartment portal, slugs `nicholas`, `boone` and `wv-grafton-taylor` (in `westvirginia`), Thursdays. Three more West Virginia departments on the same form and reader. |
| Henry and Stark counties, IL (Geneseo, Kewanee, Colona) | MyHealthDepartment portal, slug `henry-stark` (`henrycountyil`), Thursdays. No score; each line prints the Food Code section's title and the county's own tier, so the title and the rule text are cut and the county's tier is the tier, each item once. Routine visits; food pantries, day care, schools, nursing homes, rented rooms and caterers are left out. |
| Navajo County, AZ (Show Low, Holbrook, Snowflake, Winslow, Pinetop-Lakeside) | MyHealthDepartment portal, slug `navajo` (`navajocountyaz`), Thursdays. No score; each line takes the Food Code's tier for the section it cites, else its form item's, each item once. Regular (routine) visits; pools, hotels and institutions by name are left out. |
| Madison, Henry and Highland counties, OH (London, Napoleon, Hillsboro) | MyHealthDepartment portal, slugs `oh_madison`, `oh_henry`, `oh_highland` (in `ohio`), Thursdays. Three more Ohio health districts on the state form, read like the other 39. |
| El Paso, TX (city and county) | City form at `foodscores.elpasotexas.gov`: one POST per window returns every row. Official 0-100 score only (no violations); `source_id` is the permit plus the date. Behind Cloudflare: a refusal reports the group blocked. |
| Waco / McLennan County, TX | ArcGIS Feature Service `foodScoresView`: demerit total and a status, no violations. `risk = 100 - demerits`, and a FAILED inspection (the district's re-inspection-required verdict) is capped at 65, an F. |
| Garland, TX | City ArcGIS MapServer (`maps2.garlandtx.gov`): official 0-100 score, Texas item points and observation text, coordinates. A snapshot (each permit's latest inspection only): every run re-reads 90 days. |
| Corpus Christi / Nueces County, TX | InspectHub listing plus one page per inspection: official 0-100 score, Texas item points and observations. The source carries no town, so every record is labelled Corpus Christi. |
| Abilene / Taylor County, TX | Tyler EnerGov Civic Access JSON API: official score, agency-stated Priority / Priority Foundation / Core groups, observations. Windows are read by due date with a 60-day margin and shipped by completed date. |
| Wichita Falls, TX | A fourth Hedgerow portal (`wfeh-portal.hedgerowsoftware.com`); the tier is read from each item's category suffix. |
| Missoula, Gallatin (Bozeman) and Flathead (Kalispell) counties, MT | Paragon Inspections Online (`inspectionsonline.us`), one database per county: observations under the state form's two sections, no score. Flathead's published letter grade caps the computed score. |
| Kansas City, MO | Paragon Inspections Online: the city's Critical / Non-critical findings with observation text, no score. |
| Platte County and Clay County, MO (Parkville, Platte City; Liberty, Gladstone, North Kansas City) | Paragon Inspections Online, the same Critical / Non-critical findings as Kansas City, no score. |
| Columbia / Boone County, MO (Columbia, Centralia, Ashland, Hallsville) | The county's inspection site `columbia-mo.healthinspections.us`: each routine inspection's cited Food Code sections with the inspector's comments. No score is published; each line takes the Food Code's tier for its section. |
| District Health Department #10, MI (Crawford, Kalkaska, Lake, Manistee, Mason, Mecosta, Missaukee, Newaygo, Oceana and Wexford counties: Cadillac, Ludington, Big Rapids, Manistee) | The district's Hedgerow portal `dhd10-portal.hedgerowsoftware.com`: routine inspections, each citation with the district's Priority / Priority Foundation / Core mark and the inspector's words. No score is published. |
| Monroe County, MI (Monroe, Temperance, Lambertville, Dundee) | The county's Hedgerow portal `mon-portal-prod.hedgerowsoftware.com`, read the same way. |
| Bloomington and Richfield, MN | The city's Hedgerow portal `cob-portal.hedgerowsoftware.com`: routine inspections, each citation marked Priority 1 / 2 / 3 with the inspector's words. No score is published. |
| Nevada County, CA (Grass Valley, Nevada City, Truckee, Penn Valley) | The county's Hedgerow portal `neva-portal-prod.hedgerowsoftware.com`: routine inspections, each cited form item with the county's Major / Minor mark. No score and no inspector's notes are published. Restaurants, bars and bakeries. |
| Lake County, IL (Waukegan, Gurnee, Highland Park, Libertyville) | The county's Tyler site (`il.healthinspections.us/lake`): routine inspection reports on the Illinois form, each cited provision with the county's own Priority / Priority Foundation / Core tier and the inspector's words; no score. |
| Camden County, NJ (Camden, Cherry Hill, Pennsauken, Voorhees) | The county's Tyler site (`camden-nj.healthinspections.us`): New Jersey's inspection report, the inspector's remark per cited item and the county's Satisfactory / Conditionally Satisfactory / Unsatisfactory evaluation; no score. |
| Monmouth County, NJ (Middletown, Howell, Asbury Park, Red Bank, Marlboro, Neptune) | The county Health Department's search page, town by town: each place's newest visit and its report, New Jersey's inspection form as a fillable PDF read from its form fields (the inspector's remarks and the items marked out), capped by the county's rating. About one report in five is a scanned image: those places show the county's rating alone (Satisfactory as an A, Conditionally Satisfactory as a C, Unsatisfactory as an F) with no findings, and say so. The 35 towns the county inspects; Long Branch, Freehold, Wall, Manalapan and others have their own departments. |
| Madison County, IN (Anderson, Elwood, Alexandria, Pendleton) | The county's Tyler site (`madison-in.healthinspections.us`): routine inspections, the form items each one cited with the inspector's comments; no score. |
| Geocoding | Census Bureau batch geocoder (thousands of addresses per request), Nominatim fallback for stragglers. |
| Town names where a department prints none (South Carolina) | South Carolina's facility layer leaves the town blank on about four permits in ten. Such a place takes its ZIP's town from `data/sc_zip_towns.json` (534 ZIPs): the town the department's own facilities name for that ZIP, else the US postal code place name from [GeoNames](https://www.geonames.org/) (CC BY 4.0). Built by `scripts/sc_town_rekey.py table`. |
| Town names typed several ways | Departments type a town many ways ("St. Petersburg", "St Petersburg", "Saint Petersburg"). `data/city_aliases.json` lists each such spelling and the one the town is shown under (376 towns); search finds a town under any of them. Built by `scripts/city_spellings.py`. |

### Emerald Coast backfill

WaterColor, Seaside and the surrounding Walton / Okaloosa / Bay county area
use the existing statewide DBPR source. A focused command can recover
FY2025-26 history and the current District 6 extract without changing the
statewide refresh window. See [coverage, limitations and safe review commands](docs/emerald-coast-expansion.md).

### Weekly refresh health

The refresh workflow (Sundays for every source except the midweek and Ohio
groups, Wednesdays for the midweek group: Cuyahoga County, the Virginia VDH
districts and the fourteen MyHealthDepartment jurisdictions added 2026-11-22,
Salt Lake County and Oklahoma; Thursdays for the 42 Ohio health districts,
the 22 West Virginia health departments, Wisconsin's state program,
Benton-Franklin and six more Washington counties, San Luis Obispo County,
Yavapai County AZ, DeKalb County IL, Johnson and Christian counties MO,
Jackson, McDonough / Henderson and Bureau / Putnam / Marshall counties IL,
Somerset County NJ, Taney County MO and the twenty small departments
of 2026-12-02) is
failure-tolerant: a source that errors, blocks the runner, or misses the time
budget is skipped and keeps its existing records.
Three things keep those gaps visible and self-healing:

- `data/source_freshness.json` (maintained by `--freshness-file`) records each
  source's newest shipped inspection and last-run outcome. Weekly runs look
  back from that date (bounded at 400 days for open-data APIs/CSVs, 90 for
  scraped portals) instead of a flat 8 days, so a lost week, or a source
  that publishes quarterly, is refetched the next time it answers.
- The workflow's **Report source outcomes** step renders that file into the
  run summary and raises a warning annotation for any source that failed this
  run or whose newest inspection is older than 21 days.
- The run **fails** (after committing whatever did ship) when any source
  group was blocked, errored or skipped, so a quiet gap becomes a red run
  and a notification instead of a green job that shipped nothing.

Known constraints:

| Source | Constraint |
|--------|------------|
| MyHealthDepartment portal (Dallas, Plano, Frisco, Fort Worth, Tarrant County, Portland metro, Colorado Front Range, Utah County, Yolo, Fort Bend, Arapahoe and Douglas CO, Cuyahoga, the Virginia VDH districts) | Returns 403 to every GitHub-hosted runner type (Linux, macOS and Windows, probed 2026-09-07). The weekly job therefore sends these requests through the site's own relay function, `functions/api/relay.js` (`https://dinescores.com/api/relay?url=`), which fetches from Cloudflare's network — verified reachable 2026-10-10. The job authenticates with a GitHub OIDC token it mints itself, so no secret is needed; a static `RELAY_TOKEN` Pages variable + `PORTAL_RELAY_TOKEN` repo secret, or an HTTP proxy in `PORTAL_PROXY_URL`, are the alternatives. Detail pages are also rate-banned after a few hundred per ~15 minutes; the fetcher waits the ban out (`MHD_BAN_COOLDOWN` seconds, `MHD_BAN_COOLDOWNS` per run, default 16) within the fetch deadline, works jurisdictions stalest-first, and drops anything it could not read for the next run to pick up. |
| Las Vegas (SNHD) | The district's API answers 401 to a client that makes a few hundred requests in a few minutes (GitHub runners hit it after ~60 list pages). Requests go through the relay too, the detail phase is paced (`SNHD_DETAIL_WORKERS`, `SNHD_DETAIL_DELAY`), and a 401/429 pauses every worker (`SNHD_RATE_LIMIT_WAIT`) before retrying. |
| Austin | The source dataset runs weeks behind; the report notes the source's own newest row. |
| LA County | Publishes quarterly into the same ArcGIS hub items (the title's end date rolls forward); the fetcher re-resolves the items each run and the 400-day lookback reads the whole new quarter. |
| Detroit, Fairfax County | Publish in batches with several weeks of lag; the freshness lookback picks the batches up when they land. |
| Lewisville | The city's web service keeps only its trailing 365 days, so a lapse of a year loses history for good; its host sends no intermediate certificate, so the fetcher verifies against `data/certs/lewisville_ca_bundle.pem` (certifi plus GoDaddy's public G2 intermediate) and goes red, never insecure, if that chain changes. |
| Williamson County | A snapshot file with no zip codes: about one address in seven misses the Census geocoder (highway-style Texas addresses) and ships without coordinates until a later run finds them; the 180-day re-read margin sends them back every week. |
| MyHealthDepartment search paging | The portal's default order pages unstably on same-day ties and ANY multi-day window returns one row per permit (its latest inspection), so the old weekly 7-day read lost 6-9% of each week's rows plus every Routine that earned a Follow-Up the same week (measured 2026-11-03 over 16 jurisdictions). Every plain jurisdiction is now searched in one-day windows sorted on inspectionID; a sorted query whose pages repeat a row is re-read once and then fails the window (the group goes red) instead of shipping short. |
| Maricopa County | No server-side date filter outside a reCAPTCHA-gated report that is never used or worked around: every run re-lists all ~21.7k permit pages (~52 min) before any detail page, and a deadline reached during the listing ships nothing for Phoenix that week (held, 'skipped'). Rows post ~5 days late. |
| Georgia, Louisiana (Tyler publicportals) | The search's date filter is on the FACILITY's last inspection, so windows are single days and every listed facility costs one history call; a facility inspected twice in a window is listed once and its earlier visit comes from the history. Louisiana's printable notices sit behind a ~4-request token bucket (instant 503s with Retry-After), so the narrative pass runs on one worker (~47 min a week) and is capped by `LA_PRINTABLE_MAX_PER_RUN`; LDH posts about a week late. A Georgia row carries no county: the county EH phone (`GA_ATLANTA_EH_PHONES`) is the only 'Atlanta' signal. |
| Pima County, Lubbock, Mesquite | No server-side date filter: Pima's whole facility list (5 MB) answers only sorted by id and the county publishes ~16 days late (the report notes the lag); Mesquite's list hides dates and types, so every facility's inspection list is read each week (~700 requests) and its schools ship. |
| Harris County | Only ACTIVE permits are searchable (a closed place's history is unreachable) and the search's `lastCompletedInspectionDate` can stay stuck on an earlier visit, so every window reaches 28 days back and most of a week's upserts are idempotent re-writes; coordinates are almost never published, so ~15% of records wait for a later geocoding pass. |

Run **Probe data sources** (Actions tab) to see which portals answer from
each runner type, directly and through the relay. A committed D1 seed
(`data/d1_seed*.sql.gz`) is loaded automatically by **Load D1 seeds** when
it lands on `main`.

Data hygiene: placeholder dates (NYC `1900-01-01` = not yet inspected) and
future-dated typos in source data are dropped; Chicago severity is bounded by
the official violation number ranges (1-29 risk factors, 30+ good retail
practices).

---

## Database (Cloudflare D1)

The full dataset (all restaurants + accumulated inspection history) lives in a
Cloudflare D1 SQL database, queried by the `/api/*` Pages Functions. The
embedded `data.js` remains the map's initial paint (most recent 1,000
restaurants per city); the API serves everything else and scales to hundreds
of cities.

**One-time setup (browser only, no local tools):**
1. Create an API token at dash.cloudflare.com → My Profile → API Tokens →
   Create Token → Custom token, with permissions **Account | D1 | Edit** and
   **Account | Cloudflare Pages | Read**.
2. Add two repo secrets (GitHub → Settings → Secrets and variables → Actions):
   `CLOUDFLARE_API_TOKEN` and `CLOUDFLARE_ACCOUNT_ID` (account ID is in the
   right sidebar of any domain page on the Cloudflare dashboard).
3. Run the **Setup D1 Database** workflow (GitHub → Actions → Run workflow).
   It creates the database, loads the committed seed
   (`data/d1_seed.sql.gz`, ~54k restaurants), and commits a `wrangler.toml`
   with the D1 binding — the next deploy makes the API live.
4. Verify: `https://dinescores.com/api/cities`

After setup, the weekly refresh workflow updates D1 automatically (it skips
the D1 step silently if the secrets are absent).

**API endpoints** (GET responses are cached at Cloudflare's edge for an
hour; check `X-Edge-Cache: HIT|MISS` on a response):

| Endpoint | Purpose |
|----------|---------|
| `/api/restaurants?city=Dallas` | Restaurants in a city (also `bbox=w,s,e,n`, `q=name`, `grade=F`, `limit=`) |
| `/api/restaurants/{id}/history` | Full inspection history with violations |
| `/api/cities` | City index: counts, grade breakdown, bounding boxes |

### Pipeline Fields

The pipeline computes these fields for each restaurant:

| Field | Description |
|-------|-------------|
| `risk_score` | 0-100 score based on violation severity |
| `weighted_score` | Weighted average: 60% latest + 30% 2nd + 10% 3rd inspection |
| `vetted_grade` | A (90+, no bad words), B (80-89), C (70-79), F (<70 or bad words) |
| `infractions` | Array of detected categories: pests, temp, hygiene, equipment, docs |
| `violation_summaries` | Top 5 violations with category, severity, paraphrased text, verbatim |

---

## File Reference

| File | Purpose |
|------|---------|
| `dinescores_pipeline.py` | Multi-city data pipeline (fetch + grade + emit data.js / D1 SQL) |
| `src/` | React frontend source (JSX components) |
| `src/App.jsx` | Main app: map, sidebar, filters, bottom sheet |
| `src/api.js` | D1 API client (fail-soft helpers) |
| `src/components/GradeBadge.jsx` | Grade badge + shared grade colors/labels |
| `src/components/RestaurantMap.jsx` | MapLibre GL JS map with clustering |
| `src/components/InspectionModal.jsx` | Detail modal with summaries + history |
| `src/components/FilterBar.jsx` | Near me + grade/infraction filters |
| `src/components/SearchBar.jsx` | Search box: restaurants, plus cities, metros and places (`src/areaSearch.js`) |
| `src/components/BottomSheet.jsx` | Draggable mobile results sheet |
| `src/grading.js` | Client-side grading for fallback data |
| `functions/api/` | Cloudflare Pages Functions (D1-backed API) |
| `vite.config.js` | Vite build config (outputs to public/) |
| `.github/workflows/refresh-data.yml` | Weekly automated refresh |
| `.github/workflows/setup-database.yml` | One-time D1 bulk load |
| `.github/workflows/probe-sources.yml` | Manual check of which portals answer from GitHub runners |
| `public/data.js` | Auto-generated embedded dataset |
| `data/source_freshness.json` | Per-source newest inspection + last refresh outcome (drives the lookback window and the run summary) |
| `data/king_county_address_map.json` | King County business id → stored address, so the republished feed keeps restaurant ids stable |
