# Restaurant ids, merges, towns and map pins

Read before changing a name, an address, a town, an id, a merge or a geocoder.

- **The OpenStreetMap geocoder identifies itself by the site, not a
  person.** `NOMINATIM_USER_AGENT` (default `DineScores/1.0
  (+https://dinescores.com)`; a repository variable overrides it in
  `refresh-data.yml`). The source carried the owner's address until
  2026-11-25; a test keeps any address out of it.

- **Pins found after a backfill go back as coordinates only.**
  `scripts/backfill/pins_seed.py` writes one `UPDATE ... AND lat IS NULL`
  per restaurant and fills the same embedded records; re-absorbing the
  placed records instead would rebuild each restaurant's weighted score from
  the single inspection in the file. A pin more than 40 km from its town's
  other restaurants is left out (the geocoder is asked free text and the
  pipeline's own check is only the state's box). 2026-11-25: 579 of 1,085
  placed for the 2026-11-22 sources, none left out; the Census batch call
  hung for 20 minutes on that list of known misses, so the OpenStreetMap
  half was run on its own. Corpus Christi was not tried (no town on its
  records).

- **Never lose coordinates.** Geocoding can be down while sources are up;
  both merge paths coalesce lat/lng (data.js merge in `write_data_js`, D1
  upsert via `COALESCE(excluded.lat, restaurants.lat)`). Any new merge path
  must do the same.

- **Hawaii is outside CONUS; its box is the only place its pins may sit.**
  `coords_plausible` rejects everything outside the continental box except a
  state in `OUTSIDE_CONUS_BOUNDS` (HI), which is judged on its own box
  alone, both ways: a Honolulu point is wrong for a Texas record and a
  Dallas point for a Hawaii one. `src/grading.js` mirrors it (the frontend
  zeroes implausible coordinates too). Alaska has its own entry since
  Anchorage shipped (2026-11-30).

- **One restaurant, one record: a respelled place is folded, a renamed one
  only linked** (Jordan, 2026-12-25, "Merge respellings, label renames"). The
  id hashes the name, address and town as typed, so "633   Folsom St" after
  "633 Folsom St" was a second restaurant with a grade of its own: 8,871 extra
  records of 8,652 restaurants on 2026-12-24 (Florida 2,620, San Francisco
  2,118), 531 of them an old C or F beside a current A or B. The rule is
  `scripts/duplicate_places.py` (read-only; two records of one department at
  one ZIP, street address and suite, and one direction where both addresses
  have one: "200 2nd Ave" and "200 E 2nd Ave" can pair, "200 E" and "200 W"
  never; 468 such pairs on 2026-12-28, Mohave County AZ and Florida most):
  **respelled** when the names have the
  same letters and digits once spaces, punctuation, accents, "&" / "and" and
  legal suffixes are set aside, and every record of the group agrees with
  every other; **renamed** when one name starts with the other or they are 85%
  alike, never when they differ in a word or small number that names a part of
  a place (`PART_WORDS`: bar, kitchen, truck, "#2") nor when both were ever
  inspected on one day. `scripts/merge_places.py` folds the respelled ones
  weekly (`merge-duplicates.yml`): inspections move under the id
  `write_d1_sql` would give them, a report stored under both spellings is kept
  once, the kept row shows the newest visit and is graded by
  `_d1_reweight_sql`, follow-ups, low visits and alert follows move, the old
  page 301s. **`data/place_aliases.json` is what keeps it folded**:
  `make_restaurant_id` answers with the kept id for every folded one, so never
  edit or drop the file, and never hash an id without that function. The kept
  id stays the same run after run. data.js folds its own copies on the next
  write (`fold_aliased_records`). A renamed pair (7927 Forest Ln Ste B,
  Dallas: three city permits in a row) is never merged, since the department
  does not say they are one business: D1 `place_links` holds the pairs and the
  page and the card say "Earlier record at this address" on one that has gone
  18 months without a visit since the other began, else "Also at this address"
  (`src/placeLinks.js`; worked out from the dates each time, so it comes off
  by itself; of 840 past cases 3.3% were inspected again, against 14% at 12
  months: a backtest must test the first day the rule turns true). Two live
  permits under one name and suite share a record, as two spelled alike always
  did. **A feed and the feed that replaced it are one department**
  (`duplicate_places.SUCCESSORS`, 2026-12-27: Austin's open dataset and its
  portal, Sacramento's open layer and its portal). The two type a place their
  own way ("Pleasant Hill Elementary School" and "Pleasant Hill Elementary"),
  and `place_rewrite` keeps a stored id only where the new feed's spelling
  reproduces it, so 231 Austin places had a record from each feed, both on
  the map, the old one with no findings and frozen (7 showed an A, B or C
  beside an F for one visit). A pair with one record from each feed is
  folded when it is respelled, or `refiled`: close names (as `renamed`) at
  one address and a day in common, which `merge_places.same_visit` confirms
  on the saved rows (a stored visit of the old feed's source_id prefix on a
  day the new feed stored, with the same score where both carry the
  department's: Austin yes, Sacramento's layer made its scores up). A new
  feed's record can still hold old-feed rows (Sacramento's portal reader
  wrote into the layer's ids), so only its own rows count as the new feed's
  visits (`new_reports`), and two records that each hold old-feed rows of
  different facility numbers are two permits (`_facilities`: Franklin High
  School and its student store, Randalls #1850 and Randall's Shady Hollow).
  The new feed's record is kept (`choose`), and the old feed's copy of a
  shared visit goes as `'supersedes'` would have taken it under one id; its
  other visits move. Refiled pairs fold since Jordan's card pick "Merge all
  210" (2026-12-27; his 2026-12-25 pick covered respellings only, and on
  2026-12-24 he asked that nothing else be merged without his OK):
  `merge_places.FOLD_REFILED` turns them off again. Within one feed a shared day is still two permits side by side. A
  source that moves to another feed goes into `SUCCESSORS` with its
  supersedes prefix. **A merge e-mails no follower**: a letter that moves
  because records were joined is not news, so a follow with nothing waiting
  to be sent takes the new letter silently (`merge_quiet_follows`, a real
  table since d1_apply sends statements separately; the plan's report counts
  them from the follows it saves, status and letter only). Tests:
  `tests/test_duplicate_places.py`, `tests/test_merge_places.py`,
  `node tests/test_place_links.mjs`.

- **NYC places split when the city re-spells them.** The id hashes name and
  address, so "55 Water St" becoming "55 Water Street" files a new record
  and leaves the old one on the map with its last grade (1,208 CAMIS over
  2,434 records on 2026-12-03, 233 of the old copies F's).
  `scripts/nyc_dedupe.py` folds every copy into the one with the newest
  inspection by CAMIS (seed `data/d1_seed_2026-12-03_nyc_dedupe.sql.gz` plus
  data.js); a record holding several CAMIS (one address, several permits) is
  never merged. Re-run it on a fresh `export-d1.yml` (`sources` 'NYC Open
  Data') when new splits pile up. Its seed also writes each old id's
  `restaurant_redirects` row, so the old URL 301s to the merged record
  (`data/d1_seed_2026-12-07_restaurant_redirects.sql.gz` added them for the
  2026-12-03 merge). Since 2026-12-28 the seed also moves a followed copy's
  alert follow to the record kept, quietly as `merge_places` does (a letter
  that moves with the merge is told to no one), and drops the deleted
  copies' `recent_lows`; the second run (191 permits, 49 old copies showing
  F's) is `data/d1_seed_2026-12-28_nyc_dedupe.sql.gz`.

- **States are two-letter codes on output.** Portals sometimes spell the
  state out (38 VDH rows said 'VIRGINIA'), which split a town into two
  (city, state) buckets and skipped the state's coordinate box;
  `state_code()` maps names to codes in `write_data_js` (kept records heal on
  the next write) and `write_d1_sql`. A D1 row stored before that keeps its
  spelled-out state until its place is inspected again: on 2026-12-12 the
  state index still listed 'TEXAS' (19 places: Fort Worth, Frisco), 'OREGON'
  (10) and 'UTAH' (1) as states, renamed by
  `data/d1_seed_2026-12-12_a_state_codes.sql.gz` (by id, and for Texas
  through the metro index; it sorts before the town seed, whose index
  rebuild covers it). Left alone: one row each under 'PLANO' and 'CO.
  WICKLOW' (an Irish vendor at a Plano event) and two under 'KS' (a Provo
  lodge filed with a Kansas mailing address); deleting stored rows is the
  owner's call.

- **A town is shown under one spelling; its restaurants' ids still hash the
  spelling the source typed** (2026-12-12). Agencies type a town many ways:
  St. Petersburg FL was four cities on the site ('St. Petersburg' 828
  places, 'St Petersburg' 147, 'Saint Petersburg' 57, 'St.Petersburg' 6),
  Mount Pleasant SC three, Winston-Salem NC two; 376 towns, 481 extra
  spellings, 3,331 places. The search box offered each spelling as a city
  of its own and a pick showed only that spelling's places.
  `data/city_aliases.json` maps each minor spelling to the one its town is
  shown under, by state, and `canonical_city(city, state)` applies it on
  OUTPUT only: data.js `c` (new records, and kept records on every write),
  D1 `restaurants.city`. `make_restaurant_id` still gets the city as
  fetched, so no id moves and nothing redirects. That has two consequences:
  never recompute an id from a stored city (a tool that checks an id
  against the stored name, address and city must leave a row alone when
  they do not reproduce it, as `sc_town_rekey.py` and `moco_places.py` do:
  "id does not reproduce"), and a fetcher's own town table (`_sc_town`,
  `MOCO_TOWNS`, `MCMB_TOWNS` ...) still decides what is hashed. `scripts/city_spellings.py` builds the table (`table
  --write`, from data.js and the site's `/api/cities`) and the rename of
  stored rows (`seed --write`: one `UPDATE restaurants SET city = ... WHERE
  city = ... AND state = ...` per spelling, on `idx_restaurants_city`, then
  the city index rebuild; it loads twice safely; the same run folds
  `data/city_sizes.json`). Spellings are one town inside a state when their
  letters and digits agree once Saint / St, Mount / Mt, Fort / Ft, a
  leading North / N and a trailing Beach / Bch (Heights, Springs, Township,
  Junction) are read alike. The town keeps its most common tidy spelling
  (the fuller of two that differ only in punctuation: 'Winston-Salem',
  'St. Cloud'), and a name the table already uses never changes, so a
  town's page address stays put. Two spellings whose pins are over 30 km
  apart are left alone (`MAX_KM`: AR 'De Witt' 114 km from 'Dewitt', FL
  'Atlantic Bch' 218 km, LA 'Portallen' 37 km). A fold that joins or splits
  words ('Lake View' / 'Lakeview': Alabama has both) needs both spellings
  pinned within 15 km (`MAX_KM_JOINED`; the 95 such folds measured are all
  under 12 km); with no pin to compare the pair is printed and left for a
  person. Twelve folds that rule leaves alone were checked and are in the
  table by hand: eleven with no pin (Sweet Water AL, Labelle FL, Olive Hill
  KY ...) and 'S.T Augustine' FL, one place 30 km from the middle of Saint
  Augustine's 548. New York's state file shortens town names ('Saratoga
  Spgs.', 'No. Tonawanda', 'Mt. Vernon', 'N. Hempstead', 'Ger. Flats'), so
  Saratoga Springs and Mount Vernon could not be found by name; since
  2026-12-28 the table shows them in full (NY's 41 entries, renamed in D1 by
  `data/d1_seed_2026-12-28_ny_town_names.sql.gz`; 'Ft. Edward' is now shown
  as 'Fort Edward', the other way round from 2026-12-12). The ones whose
  letters differ under the rule ('No.', 'Gr.', 'Cr.', 'Val.', 'Lk.', German
  Flatts, Eastchester) are listed in `HAND_FOLDS`, which the table test
  exempts: widening the word lists folds towns elsewhere ('Lake View' and
  'Lakeview' AL are two places). The file names the town (municipality),
  not the post office: Great Neck and Manhasset are North Hempstead, Lake
  Placid is North Elba. What the table holds is kept on every rebuild. Edit the
  table by hand to show a town another way. It knows only the spellings seen so far: run `table --write` and
  `seed --write` again when new ones pile up, or after a refresh that
  started on older code wrote old spellings back. First seed:
  `data/d1_seed_2026-12-12_city_spellings.sql.gz` (481 updates). The front
  end folds spellings where it MATCHES and stays exact where it FILTERS:
  the search box finds a town however it is typed (`foldTown` in
  `src/areaSearch.js`: 'saint petersburg', 'st. petersburg', 'winston
  salem'), `/api/v1` and the MCP tools look a city up under every spelling
  of the name given (`cityVariants`, an `IN (...)` list of at most 16), and
  `/api/restaurants?city=` is still name AND state, exact.
  `scripts/seo/build_seo.mjs` folds the spellings itself, so a town is one
  city page from the first build (data.js heals only on its next write),
  and writes `public/_redirects` (build output, gitignored): each old city
  page address answers 301 to the kept one, in both slash forms (284
  addresses on 2026-12-12). Cloudflare Pages reads at most 2,000 static
  redirects (`REDIRECTS_MAX`; the towns with most places first, a warning
  for the rest), applies them before any asset and never to a Pages
  Function, which is right: city pages are static. Typos the table does
  not fold stay their own page ('St Petersbur'). Tests:
  `tests/test_city_spellings.py`, `node tests/test_area_search.mjs`, `node
  tests/test_public_api.mjs`, `node tests/test_seo.mjs`.
