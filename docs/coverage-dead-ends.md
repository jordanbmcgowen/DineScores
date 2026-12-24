# Coverage dead ends and places to re-check

Places DineScores does not cover yet, what was checked, and when to look
again. The coverage thread's daily run re-probes every row whose **Recheck**
date has passed, then updates the row (new Checked and Recheck dates, or
moves it to "Built" once a reader ships). Add a row whenever a place is
looked at and not built. Dates are YYYY-MM-DD.

Rules that never change: never work around a reCAPTCHA, Cloudflare
challenge, login or bot block; never disable TLS verification. Ask the
agency for an extract instead (only with Jordan's go-ahead).

| Place | Why not built | Checked | Recheck |
| --- | --- | --- | --- |
| Spokane County WA (SRHD) | Only public data is one PDF of violations (`assets.srhd.org/.../FoodReportWebsite.pdf`), last updated 2026-01-21 (covers 2025); its font has no text map, so dates need glyph decoding. Full reports by records request only. srhd.org's robots.txt (Cloudflare's managed template, the same as Iowa's SAFHER portal) lets ordinary crawlers in and names the AI crawlers to stay out: put to Jordan on 2026-12-24 with Newark, Vineland and the InstantInspector towns. | 2026-12-11 | 2027-01-11 |
| Coeur d'Alene / Panhandle Health District ID | `www2.phd1.idaho.gov/Foodsearch/foodsearch.asp` holds inspections July 2016 to spring 2022 only; nothing newer online. | 2026-12-11 | 2027-03-11 |
| Kansas statewide (KDA) | The new portal (inspections from 2026-07-06) is behind reCAPTCHA v3: never worked around. The OLD search's host (foodsafety.kda.ks.gov) no longer exists: no DNS record on 2026-12-22 (NXDOMAIN through Google's resolver; a GitHub runner could not resolve it either, `probe-sources.yml` with the `urls` input). Only a data request to KDA would give Kansas now. | 2026-12-22 | 2027-06-22 |
| Boise / Central District Health ID | Moved to Accela Citizen Access (`aca-prod.accela.com/CDH`); sampled food permits showed no completed inspections, and the site's licensee lookup (the page Tacoma-Pierce's reader uses) holds only test rows (2026-12-24). | 2026-12-24 | 2027-03-24 |
| South Central District ID (PHD5) | Hedgehog portal whose checklists list cited items only, with no count or flag: a clean visit can't be told from an unpublished one. | 2026-12-03 | 2027-03-03 |
| Idaho North Central (Lewiston, Moscow) | Tyler site ignores its date filter; newest visit seen 2026-06. | 2026-12-03 | 2027-01-03 |
| Skagit County WA (Mount Vernon) | No inspection reports online; records request only. | 2026-12-14 | 2027-03-14 |
| Whatcom County WA (Bellingham) | Search shows each visit's date, type and result word only: no score and no findings. | 2026-12-14 | 2027-03-14 |
| Newark NJ (QuickBase app) | The host's robots.txt asks ClaudeBot, GPTBot and other AI crawlers to stay out: Jordan's call. | 2026-12-14 | 2027-03-14 |
| NE Tri-County WA (Ferry, Pend Oreille, Stevens) | EnvisionConnect site econline.netchd.org resets the TLS connection from a cloud container and from GitHub's runners (again on 2026-12-24, probe run 51521182450), and answered 522 through the site's relay (2026-12-22): Cloudflare's network cannot reach it either. | 2026-12-24 | 2027-03-24 |
| Yakima Health District WA (Yakima, Union Gap, Sunnyside) | No inspection search online; reports viewed at the help desk or by records request. | 2026-12-14 | 2027-03-14 |
| Kittitas County WA (Ellensburg) | The county's food establishment inspection page now answers 404; no replacement found. | 2026-12-14 | 2027-02-14 |
| Cowlitz, Mason and Jefferson counties WA (Longview, Shelton, Port Townsend) | No official inspection search found online; food safety contacts only. | 2026-12-14 | 2027-03-14 |
| Asotin County WA (Clarkston) | data.wa.gov set tb2x-p7u5 last updated 2020-08. | 2026-12-14 | 2027-03-14 |
| Ottawa County MI (Holland, Grand Haven) | Hedgerow portal odph-portal-prod: 6 of 928 facilities show an inspection since 2025-10 (sampled 2026-12-15); too few to ship. | 2026-12-15 | 2027-02-15 |
| Berrien County MI (St. Joseph, Benton Harbor, Niles) | Hedgerow portal bchd-portal: the food inspection results need a sign-in (allowAnonymous false). | 2026-12-15 | 2027-03-15 |
| Kalamazoo County MI | No inspection search online found; complaint form only. | 2026-12-15 | 2027-03-15 |
| Saginaw County MI | Its reports left Sword Solutions (the vendor's county list no longer offers Saginaw) and the county's FAQ points to a FOIA request; nothing online. | 2026-12-16 | 2027-03-16 |
| Whitman County WA (Pullman, Colfax) | One page lists every place's visits with Washington points and cited items since 2024 (about 190 places), but only the town is given, no street (4 of 190), so places cannot be pinned or told apart from namesakes; not built. | 2026-12-16 | 2027-03-16 |
| Yakima WA | Monthly dashboard only. | 2026-12-03 | 2027-03-03 |
| Prince George's County MD (about 950,000 people) | Socrata `umjn-t2iz` stopped at 2024-01, then took new rows on 2026-12-21: 20 inspections from November 2026, nearly all in District Heights, with new establishment numbers (one inspector's area on a new system, by the look of it). Maryland's critical items per visit, results including 'Facility Closed' and 'Facility Reopened', a point per place. Too few rows to ship yet; if the county keeps posting, build it like Anne Arundel County (critical items at 5 points, closures capped, the `owner` column never read). | 2026-12-24 | 2027-01-24 |
| Ohio districts on the state's Accela site that attach no reports (Champaign, Shelby, Ottawa, Putnam, Jackson, Monroe, Vinton, Williams, Belmont, Columbiana, Morgan, Van Wert counties) | Each lists its food licences on aca-prod.accela.com/<agency> (CHAMPAIGNHD, SHELBYCHD ...) but none of eight sampled active licences carried a report file; add a district to `OHA_AGENCIES` once its licences carry 'Food_Inspection_HEA5302A_...' reports. | 2026-12-24 | 2027-02-24 |
| Ohio districts on the state's Accela site with no public food records (Trumbull, Ashland, Brown, Paulding, Wayne, Perry, Pike counties) | The agency answers (TRUMBULLCCHD, ASHLANDCHD ...) but its food licence search returns nothing, or it has no food record type. | 2026-12-24 | 2027-02-24 |
| Dayton / Montgomery County OH | `inspections.phdmc.org` (findings per inspection, two years online) drops every connection whose user agent names DineScores (from a cloud container, all three GitHub runner types and the relay: Cloudflare answers 520), while answering other clients: a block on our crawler, left alone (2026-12-22). Ask the department to allow it, or for an extract. | 2026-12-22 | 2027-03-22 |
| Cleveland OH (city) | The Department of Public Health posts no results online (its HealthSpace site is gone; records through GovQA). Cuyahoga County's suburbs are covered. | 2026-12-22 | 2027-06-22 |
| Youngstown OH (city) | Youngstown City Health District posts no results online. Mahoning County's suburbs are covered (YourFoodSafety). | 2026-12-22 | 2027-06-22 |
| Holmes County OH | On YourFoodSafety (`yourfoodsafety.com/holmes/`), but last uploaded 2026-01-14. | 2026-12-22 | 2027-03-22 |
| Erie County PA (Erie) | The county's own search (public.eriecountypa.gov) answers "An error occurred while trying to retrieve data"; an OpenGov transparency report lists each inspection's date, compliance and violation counts only (no findings). PDA's site names the county as a jurisdiction but carries none of its places. Counts-only candidate. | 2026-12-22 | 2027-02-22 |
| Toledo / Lucas County OH | MHD tenant ignores its date filter, hides observations, printable endpoint times out. | 2026-11-22 | 2027-02-22 |
| Ohio counties on no known site (Ashtabula, Jefferson, Scioto outside Portsmouth, Darke, Mercer, Auglaize, Preble, Defiance, Fulton, Fayette, Logan, Hardin, Hocking, Gallia, Meigs, Adams) | Not on the MyHealthDepartment portal, the state's Accela site, YourFoodSafety or CDP; web searches find no inspection search or report list on their departments' sites (a local paper reprints some monthly). | 2026-12-24 | 2027-06-24 |
| Lake, Geauga counties OH; St. Clair County MI; Grays Harbor, Columbia counties WA | MHD tenants ignore the date filter (same rows every day). | 2026-11-30 | 2027-02-28 |
| Mineral County and Wheeling-Ohio County WV | MHD tenants publish no observation on any report. | 2026-11-30 | 2027-02-28 |
| Bear River UT (Logan) | MHD reports mostly empty; library sentences instead of findings. Needs a bigger sample. | 2026-11-30 | 2027-01-30 |
| Cass County MO, Joplin MO | MHD lines lack priority findings (Cass) or are half empty (Joplin). | 2026-11-30 | 2027-02-28 |
| Carson City NV (MHD `nv_carsoncity`) | Tenant just started (one row in thirty days). | 2026-12-02 | 2027-01-02 |
| Ottawa County MI (Hedgehog `odph`) | Only 7 of 928 facilities inspected so far. | 2026-12-06 | 2027-01-06 |
| District 2 MI (Hedgehog `mid2`) | Every checklist empty. | 2026-12-06 | 2027-02-06 |
| Mid-Michigan District (Clinton, Gratiot, Montcalm) | 80% of routine visits have empty checklists and no flag. | 2026-12-06 | 2027-03-06 |
| Genesee County MI (Flint) | FetchGIS map (public.fetchgis.com, map genFoodEH). Its data is ArcGIS-style FeatureServer layers on app.fetchgis.com/geoservices/genFoodEH/ehFood (facilities, inspections, violations), but those answer an empty reply without the map app's session; the app is a 2 MB script with its own login flow. Not worth reverse-engineering yet. | 2026-12-12 | 2027-02-12 |
| Oklahoma City, Tulsa (city sites) | Covered by Oklahoma's state site. | 2026-11-30 | none |
| Pasadena CA | The inspection site is a Blazor app (a live connection per visitor, no plain requests); the old JSON permits and SSRS reports are gone. | 2026-12-11 | 2027-03-11 |
| Laredo TX | Tyler publicportals frozen at 2026-01-30; `inspectionsData` answers 500. | 2026-12-11 | 2027-03-11 |
| Odessa / Ector County TX | The inspection portal answers 404, and its EnvisionConnect press-agent host (agency ECT) has not answered since 2026-10-15. | 2026-12-12 | 2027-03-12 |
| Irving TX | Live page behind a Cloudflare challenge; the ArcGIS layers are abandoned snapshots. | 2026-12-11 | 2027-03-11 |
| Pearland TX | www.pearlandtx.gov answers an Akamai "Access Denied" 403 to a cloud container and its GIS host does not answer: a bot block, not worked around. | 2026-12-12 | 2027-03-12 |
| South Plains TX (Lamesa, Seminole; MHD `tx_southplains`) | Started publishing 2026-11-30: 6 rows in 30 days, scores that look like demerits. Sample again once there are a month of rows. | 2026-12-12 | 2027-01-12 |
| Texas MHD slugs `mptx`, `tda`, `tx-dallas-county` | Slugs exist and answered no rows in 30 days. | 2026-12-12 | 2027-03-12 |
| Ennis TX | `ennistx.gov/FoodInspectionsScore` lists name, score and date only: no address, so a place cannot be placed or told from a namesake. | 2026-12-12 | 2027-03-12 |
| Kingsville TX | Scores posted in two-week batches with names only, no addresses. | 2026-12-12 | 2027-03-12 |
| Coppell TX | Its inspections page lists no scores. (Its robots.txt was logged as asking ClaudeBot to stay out; read by groups it only keeps the named AI crawlers out of /admin-type paths, like everyone else: the site is not closed.) | 2026-12-24 | 2027-06-24 |
| Eagle Pass TX | SmartGov lists permits only, no inspections. | 2026-12-12 | 2027-06-12 |
| Kendall County TX (Boerne) | Inspect2Go portal answers only signed-in users (no public portal). Never signed in. | 2026-12-12 | 2027-03-12 |
| Marshall TX | Inspect2Go tenant (marshall.inspect2go33.com) answers only signed-in users; no public portal. Never signed in. | 2026-12-12 | 2027-03-12 |
| Hunt County TX (Greenville) | The county's food inspection page lists nothing. | 2026-12-12 | 2027-03-12 |
| Little Elm, Sachse, Pilot Point, Justin TX | InstantInspector pages; the vendor's robots.txt asks AI crawlers to stay out. Jordan's call. | 2026-12-12 | none |
| North Richland Hills TX | Its CivicPlus archive answers a Cloudflare "Attention Required" block page: not worked around. | 2026-12-12 | 2027-03-12 |
| Cleburne TX | Monthly score PDFs, but the city's site answers a Cloudflare 403: not worked around. | 2026-12-12 | 2027-03-12 |
| Terrell TX | The city's site answers a Cloudflare "Just a moment..." challenge: not worked around. | 2026-12-12 | 2027-03-12 |
| Wylie TX | Yearly score PDFs, but robots.txt disallows the whole site. | 2026-12-12 | 2027-06-12 |
| Duncanville TX | The food score page went away with the city's site move; the last scores seen were from February 2024. | 2026-12-12 | 2027-06-12 |
| Grayson County TX (Sherman, Denison) | The county's grade directory PDF lists letters with no inspection dates; monthly lists appear only in the newspaper. | 2026-12-12 | 2027-03-12 |
| Kerrville TX | Monthly letter-grade PDFs ('Restaurant-Scores---202303---March', document 42444) in the city's Document Center, but the folder listing is reachable only through `/Admin/` paths robots.txt disallows, and site search is disallowed too. Walking document ids 49553-49800 (filed 2026-10-16 to 12-10, one every 10 s) found no score report in that time, so they are not posted monthly now or are replaced in place. | 2026-12-12 | 2027-03-12 |
| Wharton TX | The city's code enforcement page says the Texas Department of State Health Services inspects its food places, and DSHS publishes no results online (reports only on written request). | 2026-12-12 | 2027-06-12 |
| The Colony TX | One monthly PDF of names and scores with no addresses. | 2026-12-12 | 2027-03-12 |
| Waxahachie TX | Nothing online. | 2026-12-12 | 2027-06-12 |
| Granbury TX | News releases naming places, no addresses or scores table. | 2026-12-12 | 2027-06-12 |
| Brownsville, McAllen, Edinburg, Harlingen, Hidalgo County TX | Nothing online. | 2026-12-12 | 2027-06-12 |
| Euless TX | The city's site answers an Akamai 403 to a cloud container: not worked around. | 2026-12-12 | 2027-03-12 |
| Texarkana TX | No scores posted; inspection records only through the MyGov request system. | 2026-12-12 | 2027-06-12 |
| Cibolo TX | Letter grades with no inspection dates. | 2026-12-12 | 2027-03-12 |
| Cedar Hill TX | The city's inspection page lists no scores. | 2026-12-12 | 2027-06-12 |
| Lufkin / Angelina County TX | Scores appear only in the newspaper. | 2026-12-12 | 2027-06-12 |
| Mansfield TX | Inspections live in the OpenGov permitting portal; no public score list. | 2026-12-12 | 2027-06-12 |
| Missouri City TX | The city's site answers a Cloudflare challenge and its robots.txt disallows ClaudeBot. | 2026-12-12 | 2027-06-12 |
| Murphy TX | Lists names and the month only: no scores or addresses. | 2026-12-12 | 2027-03-12 |
| Palestine TX | The city's site answers a Cloudflare 'Attention Required' block page to a script: not worked around. | 2026-12-12 | 2027-03-12 |
| Brenham TX | The city's report card (a JSON file) lists facility, date and score only: no address, so a place cannot be placed or told from a namesake (like Ennis and Kingsville). | 2026-12-12 | 2027-03-12 |
| Allen TX | Scores stopped with the city's move to EnerGov; inspections now show Pass / Fail only. | 2026-12-12 | 2027-03-12 |
| DeSoto TX | Publishes each place's risk level only, no scores. | 2026-12-12 | 2027-06-12 |
| Copperas Cove TX | The 2025 score file holds January to April only, and the documents are listed only through `/Admin/` paths robots.txt disallows. | 2026-12-12 | 2027-03-12 |
| Kaufman TX | Newest score posting is from May 2019. | 2026-12-12 | 2027-06-12 |
| Highland Village TX | The score PDF link answers 404; the last copy seen was from January 2024. | 2026-12-12 | 2027-03-12 |
| Pharr TX | The inspections page says "coming soon". | 2026-12-12 | 2027-03-12 |
| Weatherford TX | The city's site answers a Cloudflare challenge: not worked around. | 2026-12-12 | 2027-03-12 |
| Lancaster TX | Inspected by Dallas County, which posts nothing (the MHD `tx-dallas-county` slug is empty). | 2026-12-12 | 2027-06-12 |
| Port Arthur TX | Posts a few random inspections, not a list. | 2026-12-12 | 2027-06-12 |
| Royse City, Seagoville TX | Score lists with names and scores but no address on any row, so a place cannot be told from its namesakes or pinned. | 2026-12-12 | 2027-06-12 |
| Del Rio, Big Spring, Marble Falls, Schertz, Addison, Conroe TX | No score list or reports found online (each city's site and a web search). | 2026-12-12 | 2027-06-12 |
| Kilgore, Paris / Lamar County, Mineral Wells, Brownwood, Plainview, Weslaco, Corsicana, Stephenville, Sulphur Springs, Gainesville, Red Oak, Alamo Heights TX | No score list or reports found online (each city's site and a web search). | 2026-12-12 | 2027-06-12 |
| Kyle, Buda / Hays County TX | Scores appear only in the newspaper. | 2026-12-12 | 2027-06-12 |
| Lake Jackson, Lockhart, Alice TX | No score list online; Alice's Vertex portal lists permits only. | 2026-12-12 | 2027-06-12 |
| Rockport, Fulton / Aransas County TX | The county's score page answers an Incapsula (Imperva) bot challenge: not worked around. | 2026-12-12 | 2027-03-12 |
| Mission, Bastrop, Uvalde, Bay City, El Campo, Athens, Jacksonville, Henderson, Pampa, Hereford, Decatur TX | No score list or reports found online (each city's site and a web search). | 2026-12-12 | 2027-06-12 |
| Baytown TX | EnerGov self-service lists permits and their status only, no score list. | 2026-12-12 | 2027-06-12 |
| Pasadena TX | The city's food page lists no scores. | 2026-12-12 | 2027-06-12 |
| Montgomery County TX, Live Oak County TX | Scores appear only in the newspaper. | 2026-12-12 | 2027-06-12 |
| Brazoria County TX | Permitting pages only, no inspection list. | 2026-12-12 | 2027-06-12 |
| Pecos TX | The newest grade list posted is from December 2022. | 2026-12-12 | 2027-06-12 |
| Fannin County TX (Bonham) | Monthly letter lists with no inspection dates. | 2026-12-12 | 2027-03-12 |
| Hunt County TX (Commerce, Quinlan, Caddo Mills) | The Food Service Scores page on the county's new site lists no report; the old host's monthly PDFs (`newtools.cira.state.tx.us/upload/page/3707/`) end in June 2025 and are linked nowhere. | 2026-12-12 | 2027-03-12 |
| Cameron County TX (unincorporated, San Benito area) | Environmental Health's food pages cover permits only; no score list or reports online. | 2026-12-12 | 2027-06-12 |
| Jefferson County TX (Nederland, Port Neches, Groves) | Environmental Control's food page covers permits only; reports are posted in each establishment, not online. | 2026-12-12 | 2027-06-12 |
| Wilson, Chambers, Scurry, Starr and Madison counties TX (Floresville, Mont Belvieu, Anahuac, Snyder, Rio Grande City, Madisonville) | No score list or reports found online (the county sites and a web search). | 2026-12-12 | 2027-06-12 |
| Andrews County TX | Its PHIMS site (`tx.phims.org/Andrews/Result.aspx`) is the software McHenry County IL ships from since 2026-12-24 (`fetch_mchenry`: the 20-row name search read in full by splitting it), but its report is the Texas form, which that reader does not parse. About 18,000 people; a second report parser is the whole job. | 2026-12-24 | 2027-06-24 |
| Helotes TX | Scanned monthly summaries, no addresses, newest from 2021. | 2026-12-12 | 2027-06-12 |
| Levelland, Donna, Clute, Beeville, Dumas, Trophy Club, San Benito, Universal City TX | No score list or reports found online (each city's site and a web search). | 2026-12-12 | 2027-06-12 |
| Corinth TX, 2023 and 2024 | Corinth ships from 2025 on; the older yearly files answer 404 on the city's site, and the legacy archive that holds them disallows every robot. | 2026-12-12 | none |
| Alvin TX | Posts scorecards on the door only; the MyGov portal lists permits. | 2026-12-12 | 2027-06-12 |
| Converse TX | The fire department inspects; SmartGov lists permits only. | 2026-12-12 | 2027-06-12 |
| Stafford, Fulshear, Windcrest, Fair Oaks Ranch TX | Permit portals (MGO Connect, GovWell, MyGovernmentOnline) or a permit page; no scores or reports. | 2026-12-12 | 2027-06-12 |
| Angleton TX | One 2024 work log (newest entry 2024-03-20); nothing since. | 2026-12-12 | 2027-03-12 |
| Leon Valley TX | 2026 request for proposals for a contracted inspector (pass / fail tags); nothing posted yet. | 2026-12-12 | 2027-03-12 |
| Manvel TX | Placards on the door only. | 2026-12-12 | 2027-06-12 |
| Fate TX | A contractor inspects; nothing posted. | 2026-12-12 | 2027-06-12 |
| Balch Springs, Glenn Heights TX | Inspected by Dallas County, which posts nothing. | 2026-12-12 | 2027-06-12 |
| Melissa TX | Inspected by Collin County, which posts nothing. | 2026-12-12 | 2027-06-12 |
| Forney, Fairview, Alton TX | Only an ordinance, a contact page or an FAQ; no scores. | 2026-12-12 | 2027-06-12 |
| Mercedes, San Juan, Palmview, Port Isabel, Medina County (Hondo), Lago Vista, Luling TX | Nothing posted online. | 2026-12-12 | 2027-06-12 |
| Gatesville, Graham, Fort Stockton, Freeport, Roanoke, Gladewater, Lake Dallas, Mexia, Roma TX | No score list or reports found online (each city's site and a web search). | 2026-12-12 | 2027-06-12 |
| Pflugerville, Grapevine, Hurst, Azle, West University Place TX | Inspected by a county or city whose source DineScores already reads. | 2026-12-12 | none |
| Sealy TX, places closed before 2026 | Sealy ships from its weekly press releases, but visits before February 2026 print no street; about 27 visits of places gone before then have none to borrow and are skipped. | 2026-12-12 | none |
| Kern County CA | The inspection map's layer needs a token; no public list or report. | 2026-12-11 | 2027-03-11 |
| Riverside County CA | Cloudflare challenge on the grading site, and on the department's document archive (weblink.rivcoeh.org, checked 2026-12-24); its MyHealthDepartment slug answered no rows in November. | 2026-12-24 | 2027-03-24 |
| Hamilton County IN (Carmel, Noblesville, Westfield) | The county's food inspection dashboard sits on its GIS host (`gis1.hamiltoncounty.in.gov`), whose robots.txt asks automated crawlers to stay out of the map services; the Records Search Portal (`portal.hamiltoncounty.in.gov`, Computronix POSSE) gives no anonymous session without its sign-in or guest logon. Fishers runs its own program (next row). | 2026-12-14 | 2027-03-14 |
| Fishers IN | The city's dashboard layer (`map.fishers.in.us`, `Restaurant_Permits_Grades`) carries a letter per permit and no inspection date, score or finding (390 permanent permits: A 354, B 9, no grade 27), like Kitsap County's. The inspections themselves sit on the city's ViewPoint Cloud site, whose robots.txt disallows everything. The city's bands are its own (A 81-100, B 71-80, C 61-70), so an undated letter would also need an owner decision. | 2026-12-14 | 2027-06-14 |
| Ingham County MI (Lansing, East Lansing) | The county's food inspection map is on FetchGIS (`public.fetchgis.com`, map `inghamFoodEH`), whose robots.txt disallows everything. Its older page says it left the Sword Solutions site (the eight Michigan counties' source) for a new platform in February 2024. | 2026-12-14 | 2027-06-14 |
| Santa Barbara, Humboldt CA | Accela; inspections need a login. | 2026-12-11 | 2027-03-11 |
| Shasta County CA (Redding) | The county's inspection search (`co.shasta.ca.us/EHI/frmPubInspViol.aspx`, an ASP.NET search by facility or street name) resets every connection from a cloud container and from GitHub's runners (probe runs 51106605206 and, on 2026-12-24, 51521182450), and answers 523 (origin unreachable) through the site's relay (2026-12-22): only an ordinary network reaches it. | 2026-12-24 | 2027-03-24 |
| Butte, Monterey CA | Both answer a cloud container again (2026-12-22). Monterey: the county's public Power BI report of inspections (app.powerbigov.us) is readable without a sign-in but stopped at 2024-07-08; its live Accela site (aca-prod.accela.com/MONTEREYEH) finds nothing in its food facility search, and a record page opens only in a session that opened the records search first (else a Cloudflare challenge, never worked around), and the permit record sampled showed no completed inspection: an Allegheny-style build whose inspection results are not yet seen. Butte: Accela BUTTECO answers; the county's own pages answer a Cloudflare block page. Re-checked 2026-12-24: the built-in food facility lookup (`GeneralProperty/PropertyLookUp.aspx?isFoodFacility=Y`, where Tacoma-Pierce posts every inspection) answers on both sites and finds nothing, whatever is searched; record pages still show no completed inspection and no attachment. | 2026-12-24 | 2027-02-24 |
| Tulare County CA (Visalia, Tulare, Porterville; about 475,000 people) | One score-only PDF for the current month, in a DAM viewer; nothing older. Re-checked 2026-12-24: the county site (`tularecountyeh.org`) now has a "food facilities inspection results" page, but its robots.txt is Cloudflare's managed template, which lets ordinary crawlers in and names the AI crawlers (ClaudeBot, GPTBot ...) to stay out: Jordan's call, the same question as Spokane's. The page was not read past its landing page. | 2026-12-24 | 2027-03-24 |
| Kings County CA | One scanned PDF per facility, latest report only (no text). | 2026-12-12 | 2027-03-12 |
| Sutter County CA | Reports listed by letter and "last 90 days", but the county site answers 403 (Akamai) to cloud containers. | 2026-12-12 | 2027-03-12 |
| Imperial County CA | Reports are e-mailed to the operator; nothing is posted online. | 2026-12-12 | 2027-06-12 |
| Madera County CA | No online reports (the 2025 grand jury found the promised system never built). | 2026-12-12 | 2027-06-12 |
| Siskiyou, Lassen, Glenn, Plumas CA | Scanned (partly handwritten) report PDFs only. | 2026-12-12 | 2027-06-12 |
| Amador County CA | Reports only at the facility or the county office. | 2026-12-12 | 2027-06-12 |
| El Dorado County CA | Hedgerow tenant stale (newest inspection 2026-06-01). | 2026-12-11 | 2027-02-11 |
| Long Beach CA | Publishes closures only. | 2026-12-11 | 2027-06-11 |
| Lake County CA (Clearlake, Lakeport) | The MHD tenant `ca-lakecounty` answers about four food rows a month, mostly retail tobacco permits, every score 0; the county's own page lists PDFs, no reports. | 2026-12-12 | 2027-03-12 |
| Gloucester County NJ | Tyler EnerGov: inspections module answers nothing publicly. | 2026-12-03 | 2027-03-03 |
| Bergen, Middlesex, Burlington and Atlantic counties NJ (Hackensack area, Piscataway, Mount Holly, Northfield; Atlantic City inspects itself) | Each county health department's pages describe its inspection program and post no results; reports go out on an OPRA request. Edison, Woodbridge and South Brunswick run their own departments, likewise with nothing online. | 2026-12-24 | 2027-06-24 |
| Warren County NJ (Phillipsburg, Hackettstown) | "Inspection reports with ratings are available upon request"; the county's site also answers a cloud container with an Akamai Access Denied page. | 2026-12-24 | 2027-06-24 |
| Hudson County NJ (Jersey City, Hoboken, Bayonne, Union City) | No inspection results found online for the city departments or the regional health commission. | 2026-12-24 | 2027-03-24 |
| Ocean County NJ (Toms River, Lakewood, Brick) | The Health Department's search (`ochd.info`) sits under a robots.txt that disallows everything. | 2026-12-13 | 2027-03-13 |
| Hamilton Township NJ (Mercer County), North Brunswick NJ | Hamilton posts each place's Satisfactory / Unsatisfactory rating on its own site, which answers a Cloudflare block page ("Attention Required") to a cloud container; North Brunswick's inspections page timed out. Trenton, Princeton and the other Mercer, Morris, Passaic, Union and Essex County towns: no results found online. | 2026-12-24 | 2027-03-24 |
| Vineland NJ | The city's inspection results page (`health.vinelandcity.org`) has a robots.txt that names AI crawlers and asks them to stay out: an owner decision, not built. | 2026-12-13 | 2027-03-13 |
| Newark NJ | The city's inspection app is a QuickBase database (`cityofnewark.quickbase.com`) whose robots.txt names ClaudeBot, GPTBot and the other AI crawlers and asks them to stay out: an owner decision, not built. Nothing was read past robots.txt. | 2026-12-14 | 2027-03-14 |
| Long Branch, Freehold, Wall, Manalapan and the other Monmouth County NJ towns with their own health departments | Not on the county's search page ("No results found."); no town site with inspections found yet. | 2026-12-14 | 2027-03-14 |
| St. Louis County MO (Clayton, Chesterfield, Florissant; about a million people) | The county's website (`stlouiscountymo.gov`) holds the inspection report search at `/st-louis-county-departments/public-health/food-and-restaurants/inspection-reports/` and answers 403 with a Cloudflare challenge on every path, robots.txt included, to a cloud container (2026-12-03, 12-14) and to a GitHub runner (2026-12-24, probe run 51521182450). Never worked around; the search's own backend was never seen. Ask the county for an extract or to let the reader in (Jordan's call). | 2026-12-24 | 2027-03-24 |
| St. Charles MO, Jefferson County MO | citizenserve reports behind reCAPTCHA. | 2026-12-06 | 2027-06-06 |
| Jefferson City MO | Laserfiche Cloud portal (portal.laserfiche.com, repo r-49e9e584, folder 280353): one "Violation Report" a month, about 36 routine inspections with each finding's PRIORITY / CORE tier, clean visits listed too. The page-text service answers, but the folder listing that names each month's document sits behind a Cloudflare challenge (403 "Just a moment" from a cloud container and from all three GitHub runner types, 2026-12-12), and so does the PDF download. Never worked around; ask the city for a direct link or a feed. | 2026-12-12 | 2027-01-12 |
| Independence MO | Nothing online. | 2026-12-03 | 2027-06-03 |
| Audrain County MO (Mexico) | Listed as closed to crawlers: its robots.txt is Squarespace's standard file, one group that names the AI crawlers and `*` together and disallows only /config, /search, /api and the like, so the report pages are open. The monthly Food Establishment Reports (pages to March 2026, .docx files since) list each visit's name, date, the department's 0-100 score and its findings, with no address and no town: a place cannot be told from its namesakes or put on the map. Not built. | 2026-12-24 | 2027-06-24 |
| Dunklin County MO (Kennett) | A page per place (about 720) links one DHSS form MO 580-1814 PDF per visit, but the PDFs carry only the blank form's text: the filled-in entries are an image. Candidate for image reading, not the text reader. | 2026-12-21 | 2027-06-21 |
| Shannon County MO (Eminence) | Restaurant, store, school and lodging pages link one PDF per visit (about 130 for restaurants), but every PDF sampled is a scan with no text. Candidate for image reading. | 2026-12-21 | 2027-06-21 |
| Douglas County MO (Ava) | dchd.org posts inspection reports as scanned PDFs and JPEG images: no text to read (a candidate for image reading). | 2026-12-22 | 2027-06-22 |
| Miller County MO (Eldon, Tuscumbia) | No inspection results found online. | 2026-12-22 | 2027-06-22 |
| Butler County MO (Poplar Bluff) | The Health Department's site carries program information only, no inspection results. | 2026-12-22 | 2027-06-22 |
| Webster County MO (Marshfield) | No inspection results found online. | 2026-12-22 | 2027-06-22 |
| Texas County MO (Houston) | No inspection results found online. | 2026-12-22 | 2027-06-22 |
| Benton County MO (Warsaw) | No inspection results found online. | 2026-12-22 | 2027-06-22 |
| Minnesota outside Minneapolis and Bloomington | Nothing published (re-checked for Duluth, Rochester and St. Cloud; on 2026-12-24 for Saint Paul, Hennepin County's suburbs, Ramsey County's suburbs, Brooklyn Park, Edina and Minnetonka: their pages describe licensing and inspections and link no results). | 2026-12-24 | 2027-06-24 |
| Allen County IN (Fort Wayne) | Cloudflare 403. | 2026-12-03 | 2027-03-03 |
| Howard County IN, Bucks County PA, Sussex County NJ | Tyler tenants with nothing recent. (Champaign IL moved to a Tyler EnerGov portal and ships, below.) | 2026-12-22 | 2027-05-30 |
| Wabash IN | Tyler tenant stale (newest rows 2024 to mid-2026). San Angelo's Tyler tenant is stale too, but the city's own grade list ships (below); Tazewell and Iroquois IL moved to CDP's Illinois site and ship (below). | 2026-12-22 | 2027-03-06 |
| Nebraska statewide (Tyler shell) | Search answers 500 / no rows. | 2026-12-03 | 2027-03-03 |
| Fargo, Bismarck ND | Nothing readable online. | 2026-12-03 | 2027-06-03 |
| Florida schools, bars, care homes (Department of Health food hygiene) | The DOH inspection search is a Caspio embed whose host's robots.txt disallows every robot (not read, as with other hosts that ask robots to stay out); it shows results with no score either. Florida's restaurants ship from DBPR. | 2026-12-12 | 2027-06-12 |
| Baltimore County MD | Only a list of licensed facilities online, no inspection results. | 2026-12-12 | 2027-06-12 |
| Harford County MD | Posts a monthly PDF of inspections; a percentage score only since October 2026 (one month so far). The October report reads as text: 97 visits, 48 Comprehensive ones with a score, which on the site's bands would be A 11, B 23, C 7, F 6. Buildable once a second month shows the layout holds; how the percentage maps to a grade is Jordan's call (13% F on one month). | 2026-12-12 | 2027-01-12 |
| Suffolk County NY: inspections of 2026 | The county posts one table of cited violations a year on ArcGIS Online, each spring for the year before; 2024 and 2025 ship (`fetch_suffolk`). Its live lookup (`health.suffolkcountyny.gov/foodinspectionlookup`) answers a Cloudflare challenge and the old `eco.suffolkcountyny.gov` host is gone. When the 2026 table appears the weekly refresh reports it and names the run that loads it. | 2026-12-13 | 2027-02-15 |
| Howard County MD | Inspections sit in Accela Citizen Access behind its sign-in page. Not probed further. | 2026-12-12 | 2027-06-12 |
| St. Mary's County MD | Inspection reports by records request only; nothing online. | 2026-12-12 | 2027-06-12 |
| Frederick County MD | The health department posts no inspection results online; the local newspaper prints monthly lists the department sends it. No dataset, portal or report archive found. | 2026-12-12 | 2027-06-12 |
| Carroll County MD | Inspection reports by Maryland Public Information Act request only; nothing online. | 2026-12-12 | 2027-06-12 |
| Wicomico (Salisbury), Allegany (Cumberland) and Garrett counties MD | Each posts its food inspections on `<county>.envhealth.info`, one vendor's Blazor Server app (no robots.txt). It is not closed to us: a headless browser loads it from a cloud container in about five seconds (it needs a real browser, the data comes over a SignalR connection), and an inspection opens cold at `/Inspection_DetailView_WEB/<id>`. What stops it is that no view shows an address: an establishment is a name, permit number, owner, category and risk level (639, 416 and 329 places), an inspection is a name, date, type, result and the Maryland critical items observed. With no street or town a place cannot be put on the map or told from a namesake (as in Whitman County WA). Buildable only if the departments add the address, or publish a permit list with addresses to join on the permit number. | 2026-12-24 | 2027-06-24 |
| Charles County MD (Waldorf, La Plata) | The monthly inspection list the department posted from 2019 (`charlescountyhealth.org/inspections/`) answers 404 and its food page lists applications only; `charles.envhealth.info` (the same vendor as Wicomico's) answers 403 "Web App - Unavailable". | 2026-12-12 | 2027-03-12 |
| Washington County MD (Hagerstown) | The health department posts no inspection results (forms and annual counts only); a local news site prints monthly write-ups from reports it requests. | 2026-12-12 | 2027-06-12 |
| Worcester (Ocean City) and Calvert counties MD | Inspection reports by Maryland Public Information Act request only; nothing online. | 2026-12-12 | 2027-06-12 |
| Cecil and Queen Anne's counties MD | Each department's food page describes the program and its forms; no inspection results, dataset or portal found. | 2026-12-12 | 2027-06-12 |
| Highland Park TX | Publishes nothing (scores page empty, archive holds minutes only). | 2026-12-10 | 2027-06-10 |
| Connecticut outside Chatham and Farmington Valley | Fairfield: monthly scanned PDFs; Naugatuck Valley and Northeast District: scanned reports (candidates for reading images). Stamford's relaunched page (2026-10-30) answers Akamai's "Access Denied" to a script, robots.txt included: a bot block, never worked around. Newtown lists each place's class and last date only. Hartford, New Haven and Bridgeport post nothing current. | 2026-12-22 | 2027-02-22 |
| Massachusetts outside Cambridge | Every town tried as a Tyler host and path; no Socrata sets. | 2026-12-03 | 2027-06-03 |
| New Hampshire's 15 self-inspecting towns (Manchester, Nashua, Concord ...) | Publish nothing. | 2026-12-07 | 2027-06-07 |
| Charlotte (outside the state set), Milwaukee legacy | No machine-readable source found (Charlotte and Milwaukee are covered by the NC and HealthSpace sources). | 2026-11-02 | 2027-02-02 |
| Kalamazoo County MI | The county's site (`kalcounty.gov`) answered a Cloudflare "you have been blocked" page (403) to a cloud container. Not retried. | 2026-12-14 | 2027-03-14 |
| Berrien County MI (Hedgehog `bchd`) | The portal lists facilities but no inspections on them yet (mid-rollout). | 2026-12-14 | 2027-03-14 |
| Saginaw County MI | No public inspection search, dataset or report found on the county's site. | 2026-12-14 | 2027-03-14 |
| Lake County IN (Gary, Hammond, East Chicago) | Nothing official found online: no county or city inspection search, dataset or report. | 2026-12-14 | 2027-03-14 |
| St. Joseph County IN (South Bend, Mishawaka) | No inspection search, dataset or report online; the Health Department gives reports out through its JustFOIA records portal on request. | 2026-12-14 | 2027-03-14 |
| Elkhart County IN (Elkhart, Goshen) | No inspection search, dataset or report online; reports on request only. | 2026-12-14 | 2027-03-14 |
| Clark County IN (Jeffersonville, Clarksville) | No inspection search, dataset or report online; reports on request only. | 2026-12-14 | 2027-03-14 |
| Johnson County IN (Greenwood, Franklin) | Monthly PDFs in the county's document center are scans (handwritten and typed forms, OCR text only); the Daily Journal's weekly list is a newspaper's, not read. A candidate for image reading. | 2026-12-14 | 2027-03-14 |
| Grant County IN (Marion) | One PDF per visit on in.gov, but every one sampled is a scanner image with no text. A candidate for image reading. | 2026-12-14 | 2027-03-14 |
| Delaware County IN (Muncie) | The Health Department's page points to the Muncie Star Press for inspection results; nothing posted by the county. | 2026-12-14 | 2027-03-14 |
| Vigo County IN (Terre Haute) | Weekly results go to local TV and newspapers (WTHI, MyWabashValley); no county search, dataset or report found. | 2026-12-14 | 2027-03-14 |
| Southwest Utah (St. George, Cedar City) | The district's Tyler site is a payment portal only; no inspection results. | 2026-12-14 | 2027-03-14 |
| Coconino County AZ (Flagstaff) | Rating lists only, and coconino.az.gov answers a Cloudflare managed challenge to a script (even robots.txt), from a cloud container and from a GitHub runner (2026-12-24): never worked around. Ask the county for an extract (Jordan's call). | 2026-12-24 | 2027-03-24 |
| Cochise County AZ (Sierra Vista, Douglas, Bisbee) | No inspection search on the county's site (the Inspections page now redirects to Licenses). (Its robots.txt, the same template as Coppell's, keeps the named AI crawlers out of /admin-type paths only: not closed, there is just nothing to read.) | 2026-12-24 | 2027-06-24 |
| Las Cruces / Doña Ana County NM | The New Mexico Environment Department posts nothing online; the only list is the Las Cruces New Mexican's weekly column, a newspaper's, not read. | 2026-12-22 | 2027-06-22 |
| Santa Fe NM | The New Mexico Environment Department posts nothing online; the only list is the Santa Fe New Mexican's weekly inspections column, a newspaper's, not read. | 2026-12-22 | 2027-06-22 |
| TriCounty Health Department UT (Vernal, Roosevelt) | A Survey123 layer of food inspections (658 since 2025-07, item IN / OUT with comments, no score), but the establishment name is blank on 657 of them and the address is often a town name alone: there is nothing to say which place was inspected. Not buildable unless the department starts filling in the name. | 2026-12-22 | 2027-03-22 |
| Phelps-Maries, Pulaski and Cape Girardeau counties MO (Rolla, Waynesville, St. Robert, Cape Girardeau, Jackson) and other Missouri counties on webapp.sanswrite.com/mo_doh/<county> | A public portal per county with every establishment and its inspection reports since 2012 (Priority / Core violations), but webapp.sanswrite.com's robots.txt disallows everything for every crawler. Not read; asking the departments for an extract is Jordan's call. | 2026-12-22 | 2027-06-22 |
| Jefferson City MO | The city's "Food Establishment Inspection Reports" page is a Revize document center with no category or document posted. | 2026-12-22 | 2027-03-22 |
| Wasatch County UT (Heber City) | On the MyHealthDepartment portal (slug `wchd`): sample it through CI and the relay before adding a config. | 2026-12-21 | 2027-01-21 |
| Suburban Cook County IL (Cook County Department of Public Health: Schaumburg, Cicero, Arlington Heights, Palatine, Orland Park) | No online inspection lookup found; the department takes complaints only. Evanston, Skokie and Stickney Township inspect on their own and were not checked one by one. | 2026-12-22 | 2027-03-22 |
| DuPage County IL (Naperville, Aurora, Wheaton) | Accela (aca-prod.accela.com/DUPAGE; the old eco.dupagehealth.org now redirects there) lists 9,286 food permits with name, address and status, but a permit's page shows neither inspections nor attachments. The built-in food facility page (the one Tacoma-Pierce and Solano County ship from) opens by permit number through the licensee lookup (licence type 'Food Facility'), but every one of 554 visits at 60 sampled places reads score 0 and "No major violations observed", follow-ups included: visit dates and types only, no findings. | 2026-12-24 | 2027-06-24 |
| Will, Kane and Winnebago counties IL (Joliet, Aurora, Elgin, Rockford) | Nothing online: reports on request or by FOIA (Kane answers through NextRequest). | 2026-12-22 | 2027-06-22 |
| Buncombe County NC (Asheville) | Its Tyler site (buncombe-nc.healthinspections.us) answers 503 to a cloud container, to all three GitHub runner types (probe run 50982923333) and through the site's relay (2026-12-22): the site is down for everyone, not refusing us. The county's North Carolina CDP page lists nothing. | 2026-12-22 | 2027-01-22 |
| Chelan-Douglas Health District WA (Wenatchee, East Wenatchee, Chelan) | No inspection search or results online; reports by records request only. | 2026-12-24 | 2027-03-24 |
| Rural Nevada (DPBH Environmental Health: Elko, Fallon, Winnemucca, Ely, Pahrump; not Las Vegas, Reno or Carson City) | The state program posts no inspection results; reports by written request only. | 2026-12-24 | 2027-06-24 |
| Nebraska outside Omaha, Lincoln and Grand Island (Department of Agriculture: Bellevue, Papillion, Kearney, Norfolk, Fremont, North Platte, Hastings, Scottsbluff) | Every inspection is in the department's OnBase public viewer (`ecmp.nebraska.gov/agr-fspav`, custom query 711: date, name, owner, street, town; no robots.txt), but each report is a scanned image PDF with no text layer: reading it needs image reading (OCR), which the stdlib pipeline cannot do. The listing alone has no score or finding. Passed to the hardest-gaps thread. | 2026-12-24 | 2027-03-24 |
| Macon County IL (Decatur) | The department's "Food Inspection Reports" page is empty; reports go out by FOIA (a TV station's monthly write-ups come from such requests). | 2026-12-24 | 2027-03-24 |
| Rock Island County IL (Moline, Rock Island, East Moline) | The county inspects only unincorporated areas and posts no results; the three cities have their own inspectors and post nothing. | 2026-12-24 | 2027-03-24 |

## Built after being listed here

| Place | Built | Note |
| --- | --- | --- |
| Albuquerque NM | 2026-12-07 | Info Connect CSV (the old CSV was header-only). |
| Baltimore City MD | 2026-12-06 | Report PDFs. |
| Fresno County CA | 2026-12-07 | Report PDFs. |
| New Hampshire statewide | 2026-12-07 | Salesforce guest site. |
| Reno / Washoe County NV | 2026-12-11 | Accela permit export plus one report PDF per inspection. |
| Beaumont TX | 2026-12-11 | ArcGIS case layer (moved service) plus one report PDF per case. |
| Bell County TX | 2026-12-11 | The district's weekly report PDFs (Killeen, Temple, Belton, Harker Heights). |
| Victoria County TX | 2026-12-11 | The weekly report PDFs, found by document id (Victoria, Cuero, Yoakum, Port Lavaca). |
| Brazos County TX | 2026-12-11 | The district's Inspect2Go report PDFs (Bryan, College Station, Navasota). |
| San Mateo County CA | 2026-12-11 | The county's Salesforce search, read through its guest Apex class. |
| Contra Costa County CA | 2026-12-11 | The county's postback search plus one report PDF per visit. |
| Sugar Land TX | 2026-12-11 | The city's quarterly score tables, every quarter since 2024. |
| New Braunfels TX | 2026-12-11 | City restaurant map layer, scores only. |
| Seguin TX | 2026-12-11 | ArcGIS layer of scores, dated by each inspection's EnerGov record. |
| Rowlett TX | 2026-12-11 | The city's Google Sheet of scores, a tab per year since 2023. |
| Nacogdoches TX | 2026-12-11 | The city's published Google Sheet: each place's latest demerits. |
| Burleson TX | 2026-12-12 | The city's Inspect2Go portal: one report PDF per visit, the inspector's comments by item. |
| Flower Mound TX | 2026-12-12 | The town's monthly score report PDF: each place's last four scores. |
| Grand Prairie TX | 2026-12-12 | The city's letter-grade list on healthinspections.us: each place's latest visit, dated (frozen since April 2026). |
| Mobile County AL | 2026-12-12 | The Health Department's score map layer (ArcGIS Online): one row per permit with its last four scores, folded into places; scores only. Was listed here as "app only". |
| Rockwall TX | 2026-12-12 | The city's inspection map layer: a letter grade per routine inspection since 2020 (report PDFs behind a firewall, not read). |
| Farmers Branch TX | 2026-12-12 | The city's public Power BI score report (routine inspections since 2025-02, scores only). |
| Santa Cruz County CA | 2026-12-12 | The county's Laserfiche document archive: one EHS 224 report PDF per routine visit (the MHD tenant and the county's results page were empty). |
| San Angelo TX | 2026-12-12 | The city's monthly grade list PDF (each area's latest visit; February to November 2026 read). |
| Midland TX | 2026-12-12 | The Health Department's Inspect2Go portal (live since February 2026): one report PDF per routine visit, the inspector's words by item. |
| Anna TX | 2026-12-12 | The city's Inspect2Go portal (Burleson's software, visits since March 2021): one report PDF per routine visit, the inspector's words by item. |
| Longview TX | 2026-12-12 | The city's monthly and weekly letter-grade report PDFs (Laserfiche archive): letters only, graded at the middle of each band like Rockwall (Jordan's call, 2026-12-12). |
| Rosenberg TX | 2026-12-12 | The city's score table: each place's latest visit, scores only. |
| Greenville TX | 2026-12-12 | The city's score table (the county's page lists nothing): each place's latest visit, scores only. |
| Fredericksburg / Gillespie County TX | 2026-12-12 | The health division's report site: every routine visit since 2022 with the inspector's words by item. |
| Huntsville TX | 2026-12-12 | The city's monthly routine and re-inspection lists (PDF): the score and findings of every visit since December 2025, dated to the month. |
| Midlothian TX | 2026-12-12 | The city's cumulative score report PDF (every visit since 2023). |
| Celina TX | 2026-12-12 | The city's Inspector A score page (current and previous visit). |
| Prosper TX | 2026-12-12 | The town's monthly Development Services report PDFs: a score per visit since December 2022, dated to the month. |
| Mount Pleasant TX | 2026-12-12 | The city's two score list PDFs (each place's latest visit; visits since December 2024). |
| Galveston County TX | 2026-12-12 | The Health District's Salesforce search (scores only), every ZIP each week, cut answers split by street; history back to 2016. |
| Denver CO | 2026-12-12 | The city's Accela site: an export of every food facility record plus one report PDF per inspection (filed since October 2024). Was listed here as "no machine-readable source". |
| San Patricio County TX | 2026-12-12 | The county's monthly report PDF (Bell and Victoria's layout), replaced each month: history builds from the runs. |
| Princeton TX | 2026-12-12 | The city's score report PDFs since 2021; rows with no address matched to a place by name. |
| Corinth TX | 2026-12-12 | The city's yearly score PDF (2025 on). |
| Hardin County TX | 2026-12-12 | The county's monthly free-text report PDFs since January 2025, dated to the month. |
| Madison / Dane County WI | 2026-12-12 | Public Health Madison & Dane County's own inspection site (publichealthmdc.com/HealthInspections): every visit's findings since late 2021, read through its search postbacks. Was listed here as "no machine-readable source". |
| Ogden / Weber and Morgan counties UT | 2026-12-12 | The Weber-Morgan Health Department's Paragon reports (the department's search page frames them): every visit since 2025 with the Food Code section and the inspector's words. |
| Macomb County MI | 2026-12-12 | The Health Department's inspection result pages: each place's latest routine visit with its priority and priority foundation violations (core violations and the inspector's words are not published). Read with no cookies: the server leaks the last page's date through the session. |
| Jefferson County CO | 2026-12-12 | Jeffco Public Health's citizen portal (citizenportal.jeffco.us): every licence's inspections with the inspector's words and a Priority / Priority Foundation / Core mark on each row. Was listed here as an AMANDA portal titled "Results Pre-2019": that is a second tab, the food search page is current. One open establishment or inspection per token. |
| Pinal County AZ | 2026-12-13 | The county's own inspection search (app1.pinal.gov): a rolling twelve months, listed by rating class, and a page per inspection with the form's grid, each Food Code citation and the inspector's words. Needs Improvement caps at a C, Unacceptable at an F. |
| Suffolk County NY (Long Island) | 2026-12-13 | Suffolk County GIS's yearly restaurant violation tables on ArcGIS Online (2024 and 2025): every Sanitary Code section cited on every visit with the inspector's words, graded on the county's form items. Clean visits and scores are not published; the newest year loads by hand each spring. |
| Davis County UT (Layton, Bountiful, Farmington) | 2026-12-14 | The Health Department's Accela site: every licensee's report PDFs (filed since April 2025), one per inspection, with the department's sentence and the inspector's words by form item. Home kitchen and mobile permits ship nothing. |
| Tippecanoe County IN (Lafayette, West Lafayette) | 2026-12-14 | The Health Department's own inspection pages (www3.tippecanoe.in.gov/HealthFood): every open food service and retail market, its visits since July 2025 with the county's Priority / Priority Foundation / Core counts, and the inspector's narrative by form item. Scored on the county's counts. Purdue's dining halls are inspected by the university and are not there. |
| Vanderburgh County IN (Evansville) | 2026-12-14 | The Health Department's two weekly report PDFs (every visit with its count; every finding with the county's P / Pf / C and the inspector's words), joined by place inside the week. Visits from September 2026; the older weeks print no counts. |
| Monmouth County NJ (Middletown, Howell, Asbury Park, Red Bank) | 2026-12-14 | The county's search page town by town (each place's newest visit) and its form F-35 report PDFs, read from their form fields. About a fifth are scans: those places ship on the county's rating alone, with a note saying so. |
| Monroe County IN (Bloomington) | 2026-12-14 | The Health Department's food inspection dashboard layer on ArcGIS Online: every visit since April 2025 with the county's Priority / Priority Foundation / Core counts, scored on them; no findings (each visit's report PDF is on a SharePoint site whose robots.txt disallows everything, so it is only linked). Not read yet: a Survey123 form layer with each cited item (stopped October 2025) and a 2011-2025 history layer on an older form. |
| Porter County IN (Valparaiso, Portage, Chesterton) | 2026-12-14 | The Health Department's monthly report PDFs on in.gov (one table a month since March 2026, a row per finding with the county's P / PF / C and the inspector's words). The older two-file months are not read. |
| Hendricks County IN (Avon, Brownsburg, Plainfield, Danville) | 2026-12-14 | The Health Department's establishment pages (hcapps.co.hendricks.in.us/DataWarehouse), town by town, and one report PDF per visit on the state's 410 IAC 7-26 form: each cited provision with the county's P / Pf / C and the inspector's words. Reports since about April 2025; the older 7-24 form is not read. |
| Floyd County IN (New Albany, Floyds Knobs, Georgetown) | 2026-12-14 | The Health Department's year pages on in.gov (retail and school kitchens), one State Form 57480 report PDF per visit since late July 2025: the form's grid and each citation with the county's P / PF / Core (2025 reports print the item only) and the inspector's words. The older Crystal Reports layout is not read. |
| Iowa statewide (old site, to 2026-10-14) | 2026-12-14 | iowa.safefoodinspection.com, the vendor's site Vermont uses: every licensed establishment by class and latest-visit date, one report PDF per inspection with the 57-item grid and each cited provision's P / PF / C and observation. Frozen since the state moved to SAFHER on 2026-10-19: loaded by hand, never weekly. |
| Iowa statewide (SAFHER) | 2026-12-21 | Appian portal read as DineScores (Jordan's call, 2026-12-14); report PDFs for visits since 2026-10-19. |
| Mohave County AZ | 2026-12-21 | The department's monthly rating PDFs; ratings graded at band middle (Jordan's call, 2026-12-14). |
| Yuma County AZ | 2026-12-21 | The ratings map layer on the county's ArcGIS server, each permit's latest rating. |
| Tooele County UT | 2026-12-21 | The Health Department's CDP lookup; critical counts per visit, lines by section. |
| Summit County UT (Park City) | 2026-12-21 | The Health Department's inspection map layer: score and cited sections per inspection. |
| Grundy County MO (Trenton) | 2026-12-22 | A Google Doc per establishment, linked from the Health Department's Wix page. |
| Morgan County IN (Martinsville) | 2026-12-22 | The Health Department's Inspect2Go portal: each place's visits and a report PDF with the inspector's words by item; the risk factor grid is read from its coloured boxes. |
| Nineteen Illinois county health departments (Springfield, Peoria, Bloomington-Normal, Madison and St. Clair counties, Pekin, Danville, Galesburg, Quincy, Morris, Sterling, Dixon and more) | 2026-12-22 | CDP's Illinois public site (public.cdpehs.com/ILENVPBL), North Carolina's application: a date-filtered table per department and a details page per visit with every cited line. The site lists no tenants; each department's page token was found by search. |
| Champaign-Urbana / Champaign County IL | 2026-12-22 | The Public Health District's Tyler EnerGov self-service portal: its public API lists inspections by day and serves each report PDF (the Illinois form with P / Pf / C marks per citation). |
| Allegheny County / Pittsburgh PA | 2026-12-22 | Listed as placards only (WPRDC). The county moved to Accela Citizen Access in August 2025 and files every inspection report PDF on the permit record (risk-rated violations, placard). Reports before August 2025 are migrated Oracle Reports PDFs not read yet. |
| Mahoning, Greene and Sandusky counties OH | 2026-12-22 | Found by asking YourFoodSafety's host for every Ohio county: each county's AJAX search gives every inspection with its cited sections, Ohio's critical mark and the inspector's words. |
| Farmington Valley Health District CT | 2026-12-22 | A page per town lists each place's 2025-system rating (A / B / C / U) and history; shipped as the band middle, like Mohave County's ratings. |
| Columbus OH (Columbus Public Health) | 2026-12-22 | Listed as unreachable: the old PressAgent host no longer resolves. The department moved to an EnvisionConnect ECO portal (col-eco-prod.envisionconnect.com) in November 2026, read like Snohomish County's: every licence, every inspection with critical / non-critical lines and the inspector's words. |
| Buffalo / Erie County NY | 2026-12-22 | Listed as unreadable (`www.healthspace.com` answered 403 on 2026-12-12). It answers a cloud container and GitHub's runners again: the Department of Health's HealthSpace views list every facility, its inspections and each cited item with the inspector's words. The bare `healthspace.com` host still has an expired certificate and is never read. |
| Branch-Hillsdale-St. Joseph MI | 2026-12-22 | Listed as not answering a cloud container: its portal (eh.bhsj.org) answers now and is a Hedgerow tenant on the agency's own host, read like Kent County's with the rows' hasInfractions flag. |
| Florida groceries, convenience stores and bakeries (FDACS) | 2026-12-22 | Listed as refusing a cloud container (and a sign-in page to GitHub's runners). It answers the site's relay: read through it, county by county and day by day, with each visit's report PDF (Jordan's ask to try the relay on the remaining dead ends). |
| McHenry County IL (Crystal Lake, McHenry, Woodstock) | 2026-12-24 | Listed as unreadable: a name search with no date filter and a row cap. The search box is a LIKE pattern, so a window is read in full by splitting any search that comes back full (20 rows) until none is; each visit's report PDF (the Illinois form, its entries stored as form objects) gives the findings with the department's P / Pf / C and the inspector's words. |
| Franklin County OH (outside Columbus) | 2026-12-24 | The Ohio Department of Health's Accela site (aca-prod.accela.com/FRANKLINCPH): each inspection's report PDF on the licence, reports from 2026-05-19 on; with Warren, Clark, Washington, Erie, Crawford and Noble counties. Clark County's own page had said its new system had no public link yet. |
| Alaska outside Anchorage (DEC) | 2026-12-24 | adec.safefoodinspection.com (the vendor's site; dec.alaska.gov is behind DataDome and is not read): one report PDF per visit, routine visits since 2025. |
| Tacoma / Pierce County WA | 2026-12-24 | Listed twice, as "no machine-readable source" and as "per-inspection PDFs need an id no public page shows". The department's "Search for a Restaurant Inspection" page lists every food permit (a search with every field empty, then the grid's own CSV), each facility page lists its visits with an inspection id, and the page's own script turns that id into the report link (`GET_INSP_DOCHandler.ashx?AltId=<permit>&InspId=<id>`), which opens with no session: Washington's inspection report with the points and the inspector's words. |
| Lincoln County MO (Troy) | 2026-12-24 | Listed as closed to crawlers: its robots.txt is Squarespace's standard file, one group naming the AI crawlers and `*` together with only /config, /search, /api and the like disallowed, so the inspections page is open. The page links an InspectHub listing; each inspection's report is a flattened PDF form whose entries are form objects (McHenry County's reader) and whose ticked buttons are filled dots. |
| San Joaquin County CA (Stockton, Tracy, Manteca, Lodi) | 2026-12-24 | Listed as "the public search answers no rows". The department files its reports in the county's public document archive (Laserfiche WebLink, lfweb.sjgov.org/EHD), found by searching the web for a report's own wording: one file per permit and year, searched by program element and the day it last changed, each page's text one request. Reports are filed up to a year after the visit. |
| Solano County CA (Vallejo, Fairfield, Vacaville) | 2026-12-24 | Listed as "Accela with no public inspections". The site has the built-in food facility page Tacoma-Pierce ships from (each visit's date, type and major violations in the inspector's words; no report file), and the licensee lookup's export (licence type 'Business') gives every facility's licence number. Major violations only. |
| Stanislaus County CA (Modesto, Turlock, Ceres) | 2026-12-24 | Listed as "scanned reports only". The department replaced that archive with an inspection site of its own (secure.stancounty.com/foodinspections), whose pages read a JSON API: every inspection since January 2024 with the inspector's words, a major mark on each violation and a closed flag. Found by searching the web for the department again. |
| Thurston County WA (Olympia, Lacey, Tumwater) | 2026-12-24 | Listed as stale (newest row 2026-09-30 on 2026-12-03). The county's lookup page was current again three weeks later: sixteen weeks of inspections with Washington points, cited items and the inspector's notes, typed by hand. Half its entries give no town; the county's own address points supply town, ZIP and pin. |
