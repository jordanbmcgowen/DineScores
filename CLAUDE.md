# DineScores

Restaurant health-inspection scores on a map: https://dinescores.com. The
mission: anyone in the US can tell at a glance whether the place they are
walking into is likely safe. About 62,000 restaurants are embedded in the page
(`public/data.js`, held under 24 MB); the full database and every inspection
are in Cloudflare D1. Coverage is about 100 metros and many whole
states; `docs/guide/coverage.md` lists every place with the date it was added.

## How this file works

**This file holds the rules every session needs and says where the rest is.
It must stay under 40,000 characters, or a session loads only the start of
it** (it had grown to 849,000 and about 75,000 were read; split on
2027-01-02). `tests/test_claude_md.py` fails a pull request past the limit.

- **Open the guide file for what you are about to touch before you change
  it.** Each holds the full reasoning, the measurements and the traps already
  hit. The tables below say which one; the short rules here do not replace it.
- **Look a place, function or constant up across all of it:**
  `grep -rn "Kent County" docs/guide` (or `fetch_kent_mi`, a prefix, a slug).
  Some notes cover two states, so grep rather than guess the file.
- **Write new knowledge in the guide, not here.** A new source: its note in
  `docs/guide/sources/<region>.md`, its towns in `docs/guide/coverage.md`. A
  place looked at and not built: a row in `docs/coverage-dead-ends.md`. This
  file changes only when a rule applies to nearly every session, or a guide
  file is added, and then it gets a line or two. Correct a note that has gone
  out of date in place instead of adding a second one. Keep a guide file under
  60,000 characters (one read); split it past that.
- **Older pointers still work.** "See the CLAUDE.md invariant" in a code
  comment, a doc, a scheduled task or a memory note means a note in
  `docs/guide/`: grep the place, the function or the quoted title. An
  "invariant" is a bullet that opens with a bold sentence. The notes were moved
  word for word, so "above", "below" and "next" in them mean the old order of
  one long file: grep for the thing named.

### Topics

| Before you touch | Read |
|---|---|
| A screen, page, e-mail, share card or any public wording | `docs/guide/design.md`, then `docs/design-system/README.md` |
| `src/` (map, card, search box, near me) | `docs/guide/frontend.md` |
| `functions/api/`, the edge cache, rate limits, `/api/v1`, `/mcp`, the Food Safety Report | `docs/guide/api.md`, `docs/public-api-and-mcp.md`, `docs/traffic-spike-runbook.md` |
| Restaurant, city and state pages, sitemaps, robots.txt, `functions/_lib/seo.js` | `docs/guide/site-pages.md` |
| Analytics events, contact form, `/closures/`, `/alerts/` | `docs/guide/analytics-contact-alerts.md` |
| A workflow, a refresh, a backfill, the relay | `docs/guide/workflows.md`, `docs/refresh-health.md` |
| SQL, D1, `public/data.js`, `data/source_freshness.json`, a new fetcher | `docs/guide/database-and-data-files.md` |
| Restaurant ids, merges, town names, coordinates | `docs/guide/places-ids-and-pins.md` |
| A score, a letter, follow-ups, closures, pests, inspector notes, schools | `docs/guide/grading.md`, `docs/grading-review-2026-11-27.md` |
| `jev_reader.py` | `docs/guide/jev.md` |
| Inspector comments, tests or fixtures made from real reports | `docs/guide/people-names.md` |
| Any MyHealthDepartment (MHD) tenant | `docs/guide/myhealthdepartment.md` |
| Tyler, Hedgerow / Hedgehog or Paragon portals; whether a site may be read | `docs/guide/vendor-sites.md` |
| A source-QA failure or the QA gate | `docs/source-qa.md` |
| Tests and the screen check | `docs/guide/testing.md` |

### Sources, in `docs/guide/sources/`

| File | Has notes on |
|---|---|
| `texas-dfw.md` | McKinney, Plano, Arlington, Garland, University Park, Burleson, Midlothian, Celina, Prosper, Princeton, Anna, Grand Prairie, Flower Mound, Rockwall, Rowlett (and Nacogdoches), Farmers Branch, Corinth, the InstantInspector towns |
| `texas-gulf-east.md` | Houston, Harris County, Galveston, Pearland, Sugar Land, Beaumont, Corpus Christi, Brazos, Victoria and Bell counties, Longview |
| `texas-central-west.md` | Austin, San Antonio, Williamson County, Waco, El Paso, New Braunfels, Weatherford, Abilene, Wichita Falls, San Angelo, Midland |
| `california-north.md` | Sacramento, Napa, Sonoma, Marin, Alameda, Contra Costa, San Mateo, Santa Cruz, Solano, Mendocino, Nevada County |
| `california-south-central.md` | Pasadena, Riverside, San Bernardino, Ventura, San Luis Obispo, Fresno, Merced, San Joaquin, Stanislaus |
| `pacific-northwest-alaska.md` | King County, Spokane, Snohomish, Tacoma, Kitsap, Thurston, Oregon, Alaska |
| `arizona-nevada-new-mexico.md` | Maricopa, Yavapai, Pinal, Mohave, Yuma, Washoe, Albuquerque |
| `colorado.md` | Denver, Jefferson, Boulder, the Front Range, the state library's tiers |
| `utah-idaho-montana-wyoming.md` | Salt Lake, Davis, Tooele, Summit, Southeast Utah, Idaho, Montana's state portal, Wyoming |
| `plains.md` | Iowa, Nebraska, Lincoln, Oklahoma, the Dakotas, Kansas |
| `missouri.md` | Springfield, Branson, Columbia and the county departments |
| `illinois.md` | The CDP counties, McHenry, Champaign, Lake, Kankakee |
| `indiana.md` | Indianapolis and the county departments |
| `michigan.md` | The Sword Solutions counties, Kent, Macomb, state groceries (MiSafe) |
| `wisconsin.md` | HealthSpace, DATCP (and Benton-Franklin WA), Madison |
| `ohio-west-virginia-kentucky.md` | The state form, Accela districts, Columbus, YourFoodSafety, Louisville |
| `south.md` | Alabama, Arkansas, Florida, Mississippi, the Carolinas, Tennessee |
| `maryland-virginia.md` | Montgomery MD, Fairfax, Anne Arundel, Baltimore |
| `pennsylvania-new-jersey.md` | The PDA site, Philadelphia, Pittsburgh, Erie PA, Monmouth, Sussex, Burlington |
| `new-york.md` | The state file, NYC school cafeterias, state groceries, Erie and Suffolk counties |
| `new-england.md` | Cambridge, Maine, Vermont, Dover NH, Farmington Valley CT |

Georgia and Louisiana are in `vendor-sites.md`. Each file opens with the
places whose note sits somewhere else.

## Candidate sources surveyed but not added

The lists of what was surveyed and left out, "Blocked, stale or nothing
online" included, are in `docs/guide/candidate-sources.md`. What was checked
place by place, with the next recheck date, is `docs/coverage-dead-ends.md`;
add there.

## Architecture

```
dinescores_pipeline.py  (Python, stdlib-only scrapers)
   ├─> public/data.js       embedded dataset the map loads instantly
   └─> D1 SQL               full dataset + inspection history
Cloudflare Pages builds on deploy, serves public/
   ├─ functions/api/*.js    Pages Functions backed by D1 (env.DB binding)
   └─ src/ (React+Vite)     builds INTO public/ (build output gitignored)
```

- **Pipeline**: one file, one `fetch_<place>()` per source, each normalized to
  a 0-100 `risk_score`. `jev_reader.py` has TypeSafe's Jev model read the
  violation lines; scoring stays in code. `write_data_js` merges into the
  embedded file; `write_d1_sql` emits SQL that is safe to run twice.
- **Frontend**: React 19, Vite, Tailwind, MapLibre GL. Entry `src/main.jsx`,
  `App.jsx`; map `src/components/RestaurantMap.jsx`, card `InspectionModal.jsx`.
- **Server**: `functions/` holds the JSON API, the public API and MCP server,
  the restaurant, city, closures and alerts pages, the sitemaps and the relay
  (`functions/api/relay.js`, which fetches portals that refuse GitHub's
  runners). `scripts/seo/build_seo.mjs` writes the static pages at build time.
- **Automation**: `.github/workflows/`. `refresh-data.yml` runs the sources on
  Sundays, Wednesdays and Thursdays; a daily poll reads Orange County.

## Rules that hold everywhere

The short form. The guide file named has the why and the exceptions.

**Privacy and conduct**

- People's names never ship: not on the site, in D1, in the Jev cache, or in a
  seed, test, fixture, commit or pull request. The repository is public.
  (`people-names.md`)
- No secret, token, visitor e-mail or contact message in the repository or an
  Actions log. The visitor's position never leaves the browser exactly: area
  requests are snapped to a grid (`bboxParam`). `/privacy/` describes what is
  collected: change it with the code. (`frontend.md`,
  `analytics-contact-alerts.md`)
- Never work around a reCAPTCHA, Cloudflare challenge, login or bot block, and
  never turn off TLS verification (ship the missing certificate instead). A
  site whose robots.txt turns away only named AI crawlers may be read as
  DineScores, slowly, stopping at any block. Do not add a new site that
  disallows every robot. (`vendor-sites.md`)

**Grading** (`grading.md`)

- A 90+, B 80-89, C 70-79, F under 70, on the last three inspections blended
  60 / 30 / 10. The newest visit under 70 is an F whatever the blend.
  `calculate_vetted_grade` is the source of truth and `src/grading.js` its
  mirror: change both together.
- Live pests, droppings or sewage in the text force an F; dead or trapped
  pests alone cap at C. A closure tied to an inspection is an F. An agency's
  verdict (fail, conditional pass) caps the score, never lifts it.
- A follow-up or re-inspection can lower a grade, never raise it; after an F a
  passing one counts as 70, a C. An unscored reopening after an F is the same.
- Each day counts once, at its worst; every report of a day is stored.
- Inspector notes ship whole and are graded. Never cut a violation line. Advice
  ("Corrective Actions: ...") is not a finding, and a form's pest item title
  alone must never read as a pest seen.
- Schools, hospitals, care homes and child care ship, tagged with their kind
  and graded like any restaurant.
- Never ship a visit that could not be read as a clean one, and never score a
  missing score: a failed fetch drops the inspection and holds the source's
  date; a published 0 on a 0-100 scale usually means "not scored".

**Data** (`database-and-data-files.md`, `places-ids-and-pins.md`)

- `make_restaurant_id(name, address, city)` is the join key everywhere. Never
  change its inputs, never hash an id another way, never edit
  `data/place_aliases.json`. A source's `source_id` must be the same on every
  run.
- `public/data.js` stays under 24,000,000 bytes (Cloudflare refuses a file
  over 25 MiB). Never lose coordinates in a merge.
- D1 answers one query at a time. Never run a whole-table scan or count on the
  live database: use an `export-d1.yml` artifact. Keep every query on an index
  and capped. SQL goes in through `scripts/d1_import.sh`, in statements under
  100 KB that survive being run twice. Merging a `data/d1_seed*.sql.gz` to
  `main` loads it.
- Only shipped records advance a source's date; a record dropped for a passing
  reason calls `_hold_freshness`. Register a new fetch group with
  `_record_group`.
- Never edit `data/source_freshness.json` or `public/data.js` while a
  data-refresh run is in progress.
- A town is shown under one spelling (`data/city_aliases.json`), states as two
  letters, both on output only.

**Site** (`frontend.md`, `api.md`, `site-pages.md`)

- The browser never loads the whole database. Load by area, capped.
- Every GET goes through `edgeCached`, naming the parameters it reads, and
  reads D1 through `readDb`. Nothing may answer by scanning a table.
- A busy database must never empty a page or the card, or read as "no history":
  retry, serve the stale copy, or say so.
- Don't delete `404.html` or the Google verification file in `static/`.
- `/mcp/google/v1` is frozen once submitted: changes go in a v2.

**Running things** (`workflows.md`, `myhealthdepartment.md`)

- MyHealthDepartment bans detail pages after a few hundred in 15 minutes: one
  probe per 15 minutes, never while a refresh is reading it. It refuses this
  kind of container and GitHub's runners, so its backfills run in CI through
  the relay.
- Backfills run through `refresh-data.yml` by hand with `cities`, `since_date`
  and `until_date`, in a `lane` (a to e) when the source allows one. Never put
  one source in two lanes.
- A workflow that reads or writes D1 in bulk needs the `spike-guard` job.
- A pull request that changes a fetcher needs a passing `source-qa.yml` run
  linked in its body, or `Source QA: skip (<reason>)`.

## Brand book and design system

The DineScores brand book is the standard for anything a person sees or reads
(owner, 2026-12-22). `docs/guide/design.md` has the rules, `docs/design-system/`
the files, and the Claude Design System artifact "DineScores" the newest copy.

- Where the site and the book differ, the book wins. Colors, type and spacing
  come from its tokens (`src/tokens.css`, `src/designTokens.js`, both generated
  by `scripts/design/build_tokens.py`): no color, size or icon of your own.
- A grade has one color on every surface. Color means a grade or a finding's
  severity and nothing else; teal is the logo's alone.
- Words: "grade", never "rating"; "finding", never "violation" (a search title
  may say it); A Safe, B Caution, C Warning, F Avoid; American spelling.
- An F is DineScores' grade: say a visit "failed" only when the department did.

## Workflows: refresh-data and the rest

`docs/guide/workflows.md` describes each one: `refresh-data.yml` (the weekday
lists, lanes, self-healing windows, the relay, why a run is red),
`poll-orange-county.yml`, `merge-duplicates.yml`, `load-d1-seeds.yml`,
`export-d1.yml`, `geocode-backlog.yml`, `storefront-pins.yml`,
`source-qa.yml`, `probe-sources.yml`, and the Monday health check.

Pushing to `main` deploys the site (~2 min); Pages runs `npm run build` itself.
Never commit `public/assets/` or `public/index.html`. `public/data.js` is
committed: it is data, not build output.

## Hard-won invariants (violate at your peril)

They are the bold-titled notes in `docs/guide/`: the general ones in
`database-and-data-files.md`, `places-ids-and-pins.md`, `grading.md`,
`myhealthdepartment.md` and `vendor-sites.md`, each source's own in `sources/`.

## Tests

`python3 -m unittest discover -s tests` and the `node tests/test_*.mjs` files,
none of which use the network. Run the ones for what you changed before
pushing; `docs/guide/testing.md` lists them. A change to `src/` also needs
`node scripts/ux/ui_check.mjs` (the card and map in light and dark, on a phone
and a computer). Build a fetcher's test from the live page's own answer, with
names made up.

## Local commands

```
npm run dev                      # Vite dev server :3000 (uses public/data.js)
npm run build                    # check it after src/ changes; never commit its output
python3 dinescores_pipeline.py --mode weekly --cities <slugs...> \
    --output /tmp/out.json --output-data-js public/data.js \
    --merge-existing-data-js public/data.js \
    --freshness-file data/source_freshness.json
```

Pipeline has no third-party deps. City slugs are in the `--cities`
dispatch at the bottom of the pipeline file.

## Conventions

- Work on a feature branch, PR to `main`, squash-merge. Pushing to `main`
  triggers a Pages deploy (~2 min).
- The data pipeline is stdlib-only Python; keep it that way (GitHub runner
  installs nothing).
- Each source's constants and helpers carry a prefix of their own. A second
  module-level definition of a name replaces the first for every fetcher
  that reads it (Sugar Land's first `SL_` constants would have handed Salt
  Lake County's postbacks Sugar Land's page and delay, 2026-12-11);
  `tests/test_pipeline_names.py` fails on any top-level name defined twice.
- Grades: A=90+, B=80-89, C=70-79, F=<70 on `risk_score` after weighting;
  see `src/grading.js` (frontend mirror) and `calculate_vetted_grade` (source
  of truth) — change both together.
