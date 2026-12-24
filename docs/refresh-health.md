# Weekly scraper health check

Every Monday morning (Central time), after the Sunday refresh, a Claude
session runs `scripts/refresh_health.py --logs` and works through what it
finds with this playbook. Anyone can run the same report by hand:

```
python3 scripts/refresh_health.py --logs            # Markdown to stdout
python3 scripts/refresh_health.py --no-github       # freshness file only, no API
```

It reads `data/source_freshness.json`, the file's last eight versions from
refresh commits (`git log`), and the last eight days of Actions runs (with
`GITHUB_TOKEN`/`GH_TOKEN`, else the `gh` CLI). The "Needs a look" list at
the top is the work queue. Tests: `python3 -m unittest tests.test_refresh_health`.

## Rules for acting on it

- **Never touch `data/source_freshness.json` or `public/data.js` while a
  `data-refresh` run is in progress.** The report lists what is running.
  Every refresh commits both with `git pull --rebase --autostash`; a merged
  edit underneath it is lost or conflicts.
- **The `data-refresh` group keeps every pending run** (`queue: max`, since
  2026-12-07). Before that a newly queued run cancelled the pending one,
  which is how the scheduled Thursday run of 2026-12-04 was lost behind a
  manual run. A dispatch can wait in the queue now; still prefer a quiet
  queue, and never dispatch two runs that read the same MyHealthDepartment
  sources back to back (they share the portal's ban windows).
- **One MHD probe per 15 minutes** (`probe-sources.yml`, `mhd_probe.py`),
  never while a refresh is reading MHD.
- **Fix PRs merge on green tests** (owner's standing instruction): a
  fetcher fix needs a test built from the live page, as the existing
  fetcher tests are.
- Owner decisions (grading rules, dropping a source, anything that changes
  what a grade means) are asked, not made.

## What each finding means and the usual fix

| Finding | Usual cause | Do |
|---|---|---|
| Refresh run **crashed** (a step other than "Fail the run if any source did not refresh" failed) | D1 import, merge or commit step broke; data may not have shipped | Read the failed step's log. A D1 import that "fails" after the marker row landed is wrangler's false failure (see `scripts/d1_import.sh`). Re-dispatch the day's list once fixed. |
| **source-alert** only | Designed: data shipped and one of THIS run's groups failed: shipping nothing twice in a row, or shipping some but failing four runs in a row (past the three-run hold give-up); in a history chunk, a source that errored and shipped nothing. Since 2026-12-24 a run never goes red for another run's source (before, 63 of 79 red runs in 12 days were that) | Work through the failing groups below. The quiet failures are warnings in each run and in this report's group list: read them too. |
| Scheduled refresh **cancelled, never started** | Replaced in the queue (before `queue: max`) or GitHub dropped it | Re-dispatch that day's list: `gh api -X POST repos/<repo>/actions/workflows/refresh-data.yml/dispatches -f ref=main -f inputs[cities]=thursday` (`midweek` for the Wednesday list; an empty `cities` is the Sunday list). |
| Scheduled run **timed out** (~350 min) | A slow source ate the deadline | Find it in the log digest's slowest sources; cap its per-run budget or move it to a quieter day. |
| A workflow fired fewer times than its cron says | GitHub skips or delays crons (this repo's start 9-11 h late) | Usually nothing. Two misses in a row: dispatch it by hand. |
| Group **error, 0 records** | The page or API changed | Capture the live page, fix the fetcher, add a test, merge, dispatch the source alone (`cities=<slug>`). Jefferson County AL's sort order flipped on 2026-12-06 this way. |
| Group **blocked** (MHD) | The portal's ban windows ran out, often after a manual MHD run the same day | Re-run the day list when nothing else reads MHD. Repeated every week: the day reads too many detail pages, split it. |
| **Poison page** ("errors on every try") | One list page 500s | Gives itself up after 3 runs. Check it is one page, not a whole day. |
| Records **unread and held** | Per-record failures | Counted holds give up after 3 runs. Look at the reason in the log; a whole class of records failing is a parser bug. |
| **Old hold** (over 45 days) | Usually a backfill's first unread record, kept as a hold | `python3 scripts/backfill/trim_holds.py "<group>"` (keeps the last 45 days of failures, gives up the rest), PR, merge between refreshes. |
| **Uncounted hold** that never moves | A deadline, budget or breaker cut, which never gives up. If it sits at the window start while later days ship, look for one record failing on every pass (MHD counts those since 2026-12-07; other fetchers may not) | The source needs more time in a run: a catch-up dispatch with only that source, or a bigger budget. A backfill hold on a source that is otherwise current can be trimmed with `trim_holds.py --source "<label>" --newest <latest>`. |
| **Latest not moving** over 3 shipping runs (treadmill) | The run reads the window but never gets past its oldest day | Find the budget or cap that cuts it (Louisiana's printable notices, 2026-12). Fix the order or raise the budget; a catch-up dispatch drains the backlog (`louisiana_notice_minutes` for Louisiana). |
| Source **older than 21 days** with no lag note | Stale source or stuck window | If the source's own site is behind, add a `_note_source_lag` note so the report stops flagging it; else treat as a treadmill. |
| **Pending queue** (Maricopa, Florida) | Designed retry queues | Only a new entry is news. |
| **Suffolk County NY: "table <year>/<n> is not loaded"** | Designed: the county posted the new year's violation table (once a year, between late January and April) and a weekly run never loads one | Dispatch the run the message names, once: `refresh-data.yml` with `cities=suffolk`, `since_date=<year>-01-01`, `until_date=<year>-12-31`, `jev_minutes` about 120. The next weekly run is quiet again. Its STALE flag the rest of the year is the yearly posting, not a fault. |
| **Jev** fell back on over 20% of lines | TypeSafe outage, quota or key | Check `TYPESAFE_API_KEY` and the jev block; the refresh fails open, so grades still ship on the regex. |
| **Source QA** run failed or flagged REVIEW (Saturday's `source-qa.yml`) | The site does not match an official file: a dropped finding, a cut line, a missing inspection, or a checker false alarm | Work through it with `docs/source-qa.md` ("Reviewing a run"): open the unit's packet in the run's artifact, fix the fetcher (with a fixture test) or the allowlist or the checker, and audit the unit again on the branch. A unit stays first in the next plan until it audits clean. |

## The Monday report

Look at the latest Source QA run too (`gh api repos/<repo>/actions/workflows/source-qa.yml/runs?per_page=1`):
its summary lists every unit audited and its verdict.

## Contact form messages

The site's contact form (`/contact/`, and the grade form at the end of
`/about/`) stores messages in D1's `contact_messages` table
(`functions/api/contact.js`). Read the new ones with the Cloudflare D1 tool,
never through a workflow: the repository is public, so a message, a sender's
email or a report link must never appear in an Actions log, a run summary,
a commit, an issue or a pull request. Each message is also e-mailed to
contactform@dinescores.com when the `CONTACT_EMAIL_TOKEN` Pages secret is
set; D1 stays the record (a message whose e-mail failed is still there).

```sql
SELECT id, created_at, topic, restaurant, report_url, email IS NOT NULL AS wants_reply,
       substr(message, 1, 1000) AS message
FROM contact_messages WHERE status = 'new' ORDER BY created_at;
```

- **grade**: open the official report link and the restaurant's DineScores
  page side by side. If DineScores shows something the report does not say
  (a line cut, a wrong date, a finding from another visit, a parser slip),
  fix it like any fetcher bug: a test from the live page, a PR, merge on
  green, then the source alone. If the grade follows the published rules
  and the sender disagrees with a rule, that is an owner decision: list it.
- **data**: a missing city goes on the source list for the next expansion; a
  data error is handled like a grade report.
- **api** and **other**: summarise for the owner.

Mark each one handled once it is dealt with or reported:
`UPDATE contact_messages SET status = 'done' WHERE id = ?` (`'owner'` for
one waiting on an owner decision or a reply). Nobody answers a sender from
here: the note lists the ones that left an email and want a reply, without
the address, and the owner replies himself. Spam goes to `'spam'`.

## The note

Post a short note in the project thread: what was fixed and merged, what was
dispatched, what is left and why (waiting on a give-up, an owner decision,
or the source itself), and how many contact messages came in and which need
the owner. Keep it under 120 words, no em dashes. Save anything a
later week needs to know to project memory (`refresh-health-check.md`).
