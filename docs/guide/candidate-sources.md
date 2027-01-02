# Candidate sources surveyed but not added

Read before hunting for a new source, with `docs/coverage-dead-ends.md` (what
was checked place by place, and when to look again).

A 28-source live survey (per-source reports under
`docs/expansion-2026-11/`) fed the November 2026 expansion; what shipped is
in the coverage list above. Still worth building, roughly in order of
people covered per unit of work:

- Snohomish County WA and Anchorage AK shipped 2026-11-30 (see the
  EnvisionConnect invariant), as did Lake County IL and Camden County NJ
  (the Tyler "Digital Health Department" invariant) and Madison County IN.
- **More Tyler `healthinspections.us` tenants (found 2026-11-30).** A host
  that does not exist has no DNS record and a path that does not exist
  answers 404, so every US county name was tried as `<county>-<st>.` host
  and as a path, and every city over 25,000 people as a host. Live and
  not built: **Tazewell** county IL (newest report June 2026 on
  2026-12-06; the county now files on CDP's Illinois site, read since
  2026-12-22, as is Iroquois) and **Idaho North Central District** (`il.../kankakee`,
  `il.../tazewell`, `id.../idaho`: the older search.cfm template, Kankakee
  with scores), and the publicportals SPA tenants **Iroquois IL**, **Wabash IN**
  and **San Angelo TX**: all three stale (newest rows 2024-06, 2025-04,
  2026-05 on 2026-12-06; San Angelo ships from the city's own monthly
  grade list since 2026-12-12); Kankakee County shipped 2026-12-06 (its
  invariant) (Mendocino County CA shipped 2026-11-30 from its full
  reports, see its invariant). Each tenant names its own search filters: ask
  `API/index.cfm/filters` first (Madison County IN shipped 2026-11-30 that
  way, see its invariant). Dead or stale: Champaign IL (nothing after
  2025-12-30), Howard County IN (nothing in 2026), the Austin TX tenant
  (`tx.../austin`, newest row June 2025), Bucks County PA (nothing after
  March 2026), Sussex County NJ (1,894 facilities listed, no inspection
  posted on any), Fargo ND (a placeholder page), Laredo, `salem-nj` (no
  rows), Buncombe/Johnston/Wake NC (503), `dekalb` (403), Tulsa (covered by
  Oklahoma's state site), `glendale` (a fire department).
- Akron/Summit County OH ('scph') and Placer County CA ('pchd') shipped
  2026-11-27 (see the placard invariant), as did Amarillo ('aaphd')
  2026-11-22. The statewide
  'virginia' slug is NOT usable (capped, unstable paging, bucket mode lossy);
  the 33 `va-*` district sub-sites are ordinary uncapped jurisdictions and
  are what ships. Toledo ('oh_toledolucas') is
  NOT buildable: its date filter is ignored, observations are hidden and the
  printable endpoint times out.
- **Oklahoma City (816k)**: Inspect2Go, every inspection a 600 KB PDF
  (CID fonts, new parser needed), ids dense in upload order; **Tulsa
  (693k)**: Tyler ColdFusion portal with an inert date filter, inspection-id
  enumeration only, every result 'Compliant'; **Pasadena CA (138k)**: JSON
  permits + SSRS PDF reports (shipped 2026-12-28, see the Pasadena
  invariant); **Iowa statewide**: the new SAFHER (Appian)
  portal, a fragile SAIL protocol plus PDFs; **Franklin County OH** (Columbus
  itself shipped 2026-12-22 from the department's new EnvisionConnect
  portal, see the EnvisionConnect invariant): Franklin County's Accela
  carries PDFs only; its inspection
  site on decadeonline.com resets connections from a cloud container and
  from all three GitHub runner types and answers 522 through the site's
  relay (tried 2026-12-02 from a branch preview; the host was never added
  to the relay's allowlist on main), so only a machine on an ordinary
  network could read it; **Reno/Washoe**:
  Accela, ~4,000 permit pages per run. (Columbia MO shipped 2026-11-30
  without its PDFs: the Food Code section each line cites gives the tier,
  see its invariant.)
- **Blocked or empty**: Kansas statewide (KDA portal behind reCAPTCHA v3 —
  never work around it; ask KDA for an extract), Irving TX (two abandoned
  ArcGIS snapshots; the live page is behind a Cloudflare challenge),
  Carrollton TX (Akamai 403), Allen TX ('scores unavailable'; Grand Prairie
  TX, once listed here, shipped 2026-12-12), Collin and Denton county programs,
  Hays County TX, Long Beach CA (nothing online), Cleveland proper (own
  department, not on the county portal). Earlier findings stand: Boulder
  County's old set stale (the new one shipped 2026-11-30), Alameda County (shipped 2026-11-30 from its own Hedgerow portal; the ArcGIS layer is months late), Allegheny
  placards only, Hawaii's Tyler host resets connections, Albuquerque's CSV
  header-only since 2020; no machine-readable source for
  Charlotte, Milwaukee, Madison,
  Philadelphia, Baltimore, Riverside/San Bernardino. (Spokane shipped
  2026-12-24 from the Health District's yearly report file, its invariant.)
  (Tacoma / Pierce County shipped 2026-12-24 from the Health Department's
  own lookup page, see its invariant; Kansas City MO turned out to be on Paragon Inspections Online and
  shipped 2026-11-23; Denver files a report PDF per inspection on its
  Accela site and shipped 2026-12-12, see its invariant; Madison / Dane
  County's own inspection site lists every visit's findings and shipped
  the same day, see its invariant.)

### Second survey, 2026-11-22 (`docs/expansion-2026-11b/`)

The MyHealthDepartment portal's root page lists every tenant (341 slugs);
probing each one, plus five regional surveys of Texas and Montana, fed the
2026-11-22 group. `docs/expansion-2026-11b/README.md` ranks what is left;
`mhd.md` there lists the ~120 portal tenants that answer rows and are not
read yet. The ones worth building next:

- **Austin on MHD ('aph')**: shipped 2026-12-24 (the Austin-on-the-portal
  invariant below). The "1 match in 74" measured in November was the open
  dataset's address bug of the time; with the ids as they are stored now,
  43 of 47 sampled portal visits land on a stored place as typed.
- **Galveston County** (Salesforce guest endpoint, scores only; shipped
  2026-12-12), **Bell County** (Killeen/Temple: weekly PDFs, weeks
  late; shipped 2026-12-11), **Brazos County** (shipped 2026-12-11),
  **Sugar Land** (shipped 2026-12-11), **New Braunfels / Seguin /
  Nacogdoches / Rowlett** (small score-only sources; shipped 2026-12-11),
  **Little Elm / Sachse / Pilot Point / Justin** (InstantInspector HTML;
  shipped 2026-12-24 with Fannin County under the owner's standing rule on
  sites that turn away only named AI crawlers: the next invariant list).
- Hawaii statewide ('soh') and Platte County MO (Paragon,
  `mo/platteplattecity/inspect.nsf`) shipped 2026-11-27.
- 39 Ohio health districts shipped 2026-11-30 (see the Ohio form
  invariant). **Sample a tenant before configuring it:**
  `scripts/mhd_probe.py` runs the production search over ten recent days,
  counts the fields a config filters on and reads a few detail pages
  (`probe-sources.yml`, input `mhd_slugs`; through the relay, never while a
  refresh is running, since both spend the detail-page ban window). The
  2026-11-30 sample of 100 tenants found, besides Ohio: tenants whose date
  filter is ignored, the same rows answering every day, which the one-day
  windows cannot read (Lake and Geauga counties OH, St. Clair County MI,
  Grays Harbor and Columbia counties WA); tenants that show no observation
  on any page read (Mineral County and Wheeling-Ohio County WV, sixteen
  pages; Somerset County NJ, whose scores are real and which ships on
  them). Three pages are not
  enough to call a tenant empty: Allen County OH showed nothing on three
  and lines on seven of the next ten. West Virginia's county departments
  shipped the same day (see their invariant), as did Wisconsin DATCP,
  Benton-Franklin and six more Washington counties, San Luis Obispo
  County, Yavapai County AZ, DeKalb County IL and Johnson and Christian
  counties MO (theirs). Sampled and NOT built: **Cass County MO**
  (`mo-cass-county`, Belton, Raymore, Harrisonville: no score, and none of
  the 75 lines on 21 reports cites a temperature, cross-contamination,
  sanitizer or chemical section, only floors, walls, leaks and food handler
  cards, so its priority findings are either elsewhere on the page or not
  published). Jackson County IL, McDonough / Henderson and Bureau /
  Putnam / Marshall counties IL and Somerset County NJ were sampled and
  built the same day (their invariant), Taney County MO (Branson) on
  2026-12-01 (its own). Bear River UT and Joplin MO, sampled then and
  left out, shipped 2026-12-24 (the three-tenants invariant by the
  permit-list one). The sampler's `--printables` and
  `--cited-printables` open a tenant's printable reports and write their
  text with names masked; Ohio's printable endpoint times out (122 s, nine
  of nine), so an Ohio report has no second look. `--slugs @directory`
  (`mhd_slugs` '@directory' in `probe-sources.yml`) saves the portal's
  root page, the list of every tenant: on 2026-12-02 it held 342 links
  and one tenant that was not there on 2026-11-22, `nv_carsoncity`
  (Carson City NV, which also inspects Douglas County: one row in thirty
  days on 2026-12-02, a follow-up with no line and a score of 0, so it
  has only just started; sample it again in a month).
  HealthSpace's legacy county sites answer with an expired certificate
  (never read past it) and InspectHub tenants have opaque keys that cannot
  be listed.
- **Blocked, stale or nothing online** (checked 2026-11-22): Laredo (Tyler
  publicportals frozen at 2026-01-30, `inspectionsData` 500s), Odessa,
  Brownsville, McAllen/Hidalgo, Midland, Montgomery County TX, Brazoria
  County, Pasadena TX, Baytown, Port Arthur, Missouri City, San Marcos/Hays
  (login), Texarkana, Texas DSHS (publishes nothing for the areas it
  inspects), Irving, Carrollton, Allen, Mansfield; Ravalli,
  Carbon and Fergus counties MT. MHD slugs that exist and answer no rows:
  `tx-dallas-county` (Dallas County's contract cities, empty since 2025; still
  empty 2026-12-12, as are `mptx` and `tda`),
  `ut-saltlake-county`, `oh_cleveland`, `riverside-county-ca`, `long-beach`,
  `mecklenburg`, `davidson-metro`. `tx_southplains` (South Plains: Lamesa,
  Seminole) started publishing 2026-11-30, six rows in thirty days with
  scores that look like demerits: sample it again in a month. The
  portal's root page listed no other Texas tenant on 2026-12-12.
