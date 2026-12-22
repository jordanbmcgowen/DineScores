# Traffic spike runbook

What to do before and during a sudden rush of visitors (a story, a viral
post, a TV mention). Written 2026-12-15 from a review of the backend and a
week of Cloudflare and D1 analytics. The short version: the static site and
the CDN will hold; the one thing that can fall over is D1, which answers one
query at a time.

## What gets pressured, in order

1. **D1 (the database).** Every page view that misses the edge cache becomes
   a D1 query, and D1 runs them one after another. A query that takes a
   second makes everything behind it wait; when the queue is long enough D1
   answers "overloaded" and the page shows an error. A week of data (Dec 8
   to 15): D1 was busy about 3% of the time on average and 7% in its worst
   hour, so there is room for roughly 10 to 15 times today's traffic before
   it saturates. Read replication (below) multiplies that.
2. **Cache misses.** Each Cloudflare data center keeps its own copy of an API
   answer or restaurant page, keyed on the full URL. A link shared on Facebook
   arrives with a different `fbclid` per visitor, so before 2026-12-15 each
   click on a shared link was a fresh D1 read. A burst of visitors to the same
   brand-new page all asked D1 at once.
3. **Search typing.** The search box is the one thing the cache can't help
   much: every pause in typing is a new query. Name searches read an index
   now (about 1 ms), but a nationwide `name LIKE '%x%'` scan (750k+ rows, about
   a second) still ran 16 times on Dec 14, most likely when D1 was busy: any
   error from the index query fell back to the scan. That fallback now only happens when the index is
   missing.
4. **The pipeline.** The weekly refresh, the storefront and geocode jobs and
   seed loads all write to or scan the same D1. During a spike they compete
   with visitors. Since 2026-12-15 they wait on their own (the spike guard,
   below).
5. **Rate limiting.** The API's per-IP limit lives in each isolate's memory,
   so it slows a runaway script but doesn't stop a distributed one. The WAF
   rule below does.
6. **Outside services.** Map tiles come from OpenFreeMap (free, no key, no
   quota, but one provider); the public API's `near?address=` asks the Census
   geocoder. Neither can be fixed during a spike; both fail soft.

Not a worry: static pages, `data.js` and the map's JavaScript are served by
Cloudflare Pages for free with no request limit. Cost: Workers Paid includes
10M function requests and 25B D1 rows read a month; a spike of a million
visitors adds a few dollars.

## One-time settings (done 2026-12-15)

Both were set in the Cloudflare dashboard on 2026-12-15. What they are, and
how to undo them:

### 1. D1 read replication (on)

Workers & Pages > D1 > the DineScores database > Settings > **Enable Read
Replication**. Free (billing is the same rows read and written). D1 then keeps
read-only copies in six regions and sends each read to the nearest one, so
reads stop queuing behind each other and behind the weekly writes.

The site's code already asks for it (`readDb(env)` in
`functions/api/_utils.js`, `withSession('first-unconstrained')`): until the
setting is on, every read still goes to the primary as before, so turning it on
needs no deploy. A copy can be a few seconds behind the primary, which is fine
for data that changes once a week. Writes (the contact form, the pipeline) go
to the primary as always.

Or by API, with a token that has D1:Edit:

```sh
curl -X PUT "https://api.cloudflare.com/client/v4/accounts/<ACCOUNT_ID>/d1/database/<DATABASE_ID>" \
  -H "Authorization: Bearer $TOKEN" -H "Content-Type: application/json" \
  -d '{"read_replication": {"mode": "auto"}}'
```

To turn it off, the same call with `"mode": "disabled"` (copies stop within 24
hours; the code is safe either way).

### 2. One rate limiting rule (live)

Security > WAF > Rate limiting rules, "API per-IP limit (traffic spike)". The
zone is on the Free plan, which allows one rule with these fixed choices:

| Setting | Value |
|---|---|
| If incoming requests match | URI Path starts with `/api/` and is not `/api/relay` |
| Same characteristics | IP (counted per data center) |
| When rate exceeds | 150 requests per 10 seconds |
| Then | Block |
| For | 10 seconds |

A person using the map sends a handful of API requests a second at most
(panning, typing). 150 in 10 seconds is a script. The block lasts 10 seconds
and repeats while the script keeps going. `/mcp` is left out on purpose:
ChatGPT's and Claude's connector traffic arrives from a few shared addresses.
So is `/api/relay`: the refresh, the Orange County poll and the source audits
read the MyHealthDepartment portal and SNHD through it from one GitHub runner,
with several workers at once, and a block there would fail those reads for the run. The
relay checks its own callers (a GitHub OIDC token for this repository).
Expression: `(starts_with(http.request.uri.path, "/api/") and
http.request.uri.path ne "/api/relay")`.

Leave these off:

- **Bot Fight Mode**: it challenges MCP clients, the search engines' less
  common crawlers and the GitHub runners that use `/api/relay`.
- **Under Attack mode**: puts a challenge page in front of every visitor. Only
  for a real attack (thousands of requests a second from many addresses), and
  only for as long as it lasts.

## When a spike starts

### The background jobs wait on their own (the spike guard)

Every workflow that reads or writes D1 in bulk (refresh-data,
poll-orange-county, storefront-pins, geocode-backlog, source-qa,
audit-stuck-closures, load-d1-seeds, export-d1, setup-database) starts with a
`spike-guard` job (`.github/workflows/spike-guard.yml`, a reusable workflow
running `scripts/spike_guard.py`, stdlib, `python3 -m unittest
tests.test_spike_guard`). It asks Cloudflare's GraphQL API two numbers:
dinescores.com page loads in the last hour (Web Analytics) and the share of
the last 30 minutes D1 spent answering queries. If either is over its line,
it waits and asks again every 15 minutes; the job's real work starts once the
spike has passed. After 5 hours of spike the run fails as skipped (a red run,
so the owner is told), and the next scheduled run or a manual one catches up:
every source's window starts at its last shipped inspection. It costs no AI
tokens and nothing between runs: it only looks when a job is about to start.

| Repository variable | Default | Meaning |
|---|---|---|
| `SPIKE_PAGELOADS_PER_HOUR` | 2500 | page loads in the last hour that count as a spike (busiest hour Dec 8 to 15: 283) |
| `SPIKE_D1_BUSY` | 0.35 | share of the last 30 minutes D1 was busy (busiest 15 minutes Dec 8 to 15: 0.20) |
| `SPIKE_CHECK_MINUTES` | 15 | minutes between looks while waiting |
| `SPIKE_MAX_WAIT_MINUTES` | 300 | how long a run waits before it is skipped |
| `SPIKE_GUARD` | (unset) | `off` lets every job run whatever the traffic |

Settings > Secrets and variables > Actions > Variables. The guard reads the
analytics with the `CLOUDFLARE_ANALYTICS_TOKEN` secret if there is one
(Account Analytics: Read), else `CLOUDFLARE_API_TOKEN`. When it cannot read
them (no token, a token without analytics, Cloudflare down) it lets the job
run, with a warning in the run, so a broken guard never stops the refresh.
Run "Spike guard" by hand (Actions > Spike guard > Run workflow) to see the
two numbers now; a manual or pull request run only reports and fails if it
cannot read them.

A run waits inside its concurrency group, so the refresh, the Orange County
poll and the apply jobs queue behind it (`queue: max` keeps them all), which
is what should happen during a spike.

### Pausing by hand (fallback)

To stop the scheduled jobs from starting at all (a spike that lasts days):

```sh
for id in 240235337 380646918 440514276 435002262 447103422 438899956; do
  gh api -X PUT repos/jordanbmcgowen/DineScores/actions/workflows/$id/disable
done
```

| Id | Workflow | Why |
|---|---|---|
| 240235337 | refresh-data | the weekly D1 import |
| 380646918 | poll-orange-county | daily D1 upserts |
| 440514276 | storefront-pins | reads every restaurant from D1 daily |
| 435002262 | geocode-backlog | `lat IS NULL` scan, Tue and Fri |
| 447103422 | source-qa | Saturday audit, reads restaurant pages |
| 438899956 | audit-stuck-closures | monthly |

Don't cancel a refresh run whose "Apply to D1" step has started: the import is
one file and is safe to let finish. Don't merge pull requests that add
`data/d1_seed*.sql.gz` (they load on merge through load-d1-seeds), and don't
run export-d1 or ad-hoc queries on live D1.

Afterwards, the same loop with `/enable`, then run refresh-data by hand once
(its windows start at each source's last shipped inspection, so nothing is
lost).

### Watch

Cloudflare's GraphQL API (`https://api.cloudflare.com/client/v4/graphql`, a
token with Analytics Read; the Friday traffic review's token works). Requests
and errors by hour:

```graphql
{ viewer { zones(filter:{zoneTag:"<ZONE_ID>"}) {
  httpRequestsAdaptiveGroups(limit:48, filter:{datetime_geq:"<FROM>"}, orderBy:[datetimeHour_ASC]) {
    count dimensions { datetimeHour edgeResponseStatus }
} } } }
```

D1 busy time by hour (`sum.queryDurationMs` / 3,600,000 is the share of the
hour D1 spent answering; over about 50% is trouble):

```graphql
{ viewer { accounts(filter:{accountTag:"<ACCOUNT_ID>"}) {
  d1QueriesAdaptiveGroups(limit:48, filter:{databaseId:"<DATABASE_ID>", datetime_geq:"<FROM>"}, orderBy:[datetimeHour_ASC]) {
    dimensions { datetimeHour } sum { queryDurationMs rowsRead } count
} } } }
```

The slowest queries (group by `query`, order by `sum_queryDurationMs_DESC`,
add `quantiles { queryDurationMsP50 queryDurationMsP95 }`) say which route is
the cost. From outside, `curl -sI` a restaurant page or `/api/cities` and read
`X-Edge-Cache`: HIT and SHARED are free, MISS is one D1 read, STALE means D1
failed and a stored copy was served.

## What the code does about it (2026-12-15)

All in `functions/api/_utils.js` (`edgeCached`) and the API functions:

- **Cache keys ignore tracking tags** (`utm_*`, `fbclid`, `gclid` and the
  like; `cacheKeyUrl`) and the order of the query string, so a shared link is
  one cache entry however many people click it.
- **One build per key.** Requests for a key whose answer is being built wait
  for that build (`X-Edge-Cache: SHARED`) instead of each going to D1. Within
  one isolate; a waiter gives up after 15 s and builds its own.
- **A last good copy for every cached answer.** Each stored answer is also kept
  for 7 days under a separate key; when D1 fails (5xx), that copy is served
  (`STALE`). Before, only restaurant pages and sitemaps had this.
- **Errors are a 503 with Retry-After**, never Cloudflare's 1101 page, and are
  never cached.
- **No shape that scans the table.** `/api/restaurants`: the old `cursor=`
  whole-database sync answers 410; a grade filter needs a city, metro, box or
  name; a box is at most 12 x 8 degrees (36 x 24 until 2026-12-22; the map
  crops its view to 10 x 6 and a 4K screen's view at zoom 9 is about 7 x 4);
  a `limit` that is not a positive number is the default (`limit=-1` was no
  limit at all); a box loads at most 5,000 rows, a name search 100; a nationwide name search
  that can't use the name index answers 400 instead of scanning; and a busy
  D1 is an error, not a fallback to the scan. `/api/cities` answers 503 when
  its index can't be read instead of rebuilding it from the table.
- **Made-up query parameters are one cache entry** (2026-12-22, security
  scan). Each route's cache key keeps only the parameters it reads, so
  `?x=1`, `?x=2` ... no longer reach D1 (a sitemap shard is 50,000 rows, and
  `/sitemaps/` and `/restaurant/` are outside the WAF rule).
- **The public API and MCP cannot be used as an amplifier** (2026-12-22). A
  nationwide name search reads the name index, not the table; an MCP batch
  runs at most 5 tool calls, one after another, each counted against the
  limit; the contact form keys an IPv6 sender on its /64 (the API and MCP keep
  per-address limits: AI connectors share their providers' server networks).
- **Fewer repeated reads.** The reopened-follow-up lookup every
  `/api/restaurants` answer joins is read once per isolate per 15 minutes.

Tests: `node tests/test_edge_cache.mjs`.

## Later, if traffic stays high

- **Full-text search** (an FTS5 table for names) so typing "pizza" anywhere
  in a name is an index read, not a scan of the 30-mile box.
- **Self-hosted map tiles** (a PMTiles file on R2) if OpenFreeMap slows down.
- **A Workers Rate Limiting binding** (`API_RATE_LIMITER`, already read by
  `functions/_lib/rate_limit.js`) for a network-wide per-IP limit on `/api/v1`
  and `/mcp`.
- **Pro plan** ($25/month) if bots become the problem: more WAF rules, a
  Managed Challenge action instead of Block, longer counting windows.
