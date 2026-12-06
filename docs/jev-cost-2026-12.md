# What Jev costs, and the cheaper question set of 2026-12-06

Jev (TypeSafe's classification model, `jev_reader.py`) reads each distinct
violation line once and the answer is cached. This note says where its cost
comes from, what changed on 2026-12-06 to cut it, how the change was checked,
and which alternatives were weighed.

## How TypeSafe bills

System One (`POST https://api.typesafe.ai/v1/systemone`, model pinned to
`jev-1.13.0`) bills $0.042 per million input tokens and nothing for output
(https://docs.typesafe.ai/models.md). The input is the state (the violation
lines of a batch) plus every question, and each question carries its full
criteria and option list. A batch of twelve lines asked three questions each
is 36 questions, so a line's cost is set by the questions asked about it, not
by the line's own words and not by the batch size.

Question sizes (characters of criteria and options, question set `qs3`):

| Question | Characters | Share |
|---|---|---|
| category | 4,799 | 41% |
| hazard | 3,495 | 30% |
| summary | 3,497 | 30% |

The weekly run decides only hazard and summary (`JEV_DECIDE=hazard,summary`);
category has been asked and cached since October but never applied, because
it moves points on the computed-score sources.

## Where the money went

The 2026-12-06 weekly run, measured from its own counters: 17,073 new lines,
2,429 requests, 60,418,153 input tokens, about $2.54. That is 3,539 tokens and
$0.000149 a line (the hazard re-asks that confirm a pest or sewage answer
alone, about 6% of lines, are included).

New lines a week, counted from the cache files (`data/jev_judgments/`):

| ISO week | New lines | Of which history backfills |
|---|---|---|
| 42 to 44 (October) | 9,000 to 10,300 a week | none |
| 45 | 129,948 | 114,874 |
| 46, 47 | 13,013 and 9,765 | none |
| 48 | 279,312 | 251,610 |
| 49 (to Dec 6) | 426,066 | most of the 339,303 "weekly" lines are CI backfills run through `refresh-data.yml` |

So a week with no backfill costs about $1.50, and the spend at the start of
December was the history backfills of the new sources: about 600,000 new lines
between Nov 29 and Dec 6, roughly $90 at $0.000149 a line.

## What changed

1. **Ask only the questions a run decides.** In decide mode a request now
   carries only `JEV_DECIDE`'s questions. Shadow mode still asks all three.
2. **Skip the hazard question where there is no hazard to find.** Every
   hazard option but `none` needs a pest, an animal, sewage, a drain or
   plumbing failure, or a way in for pests; the criteria name them.
   `HAZARD_GATE_RE` lists those words (plus pest-control products and entry
   points such as gaps, doors and screens), and a line the regex reads as an
   F is always asked. A line that matches neither is not asked about hazards
   and decide() reads its hazard as `none` (`used['hazard'] = 'not_asked'`),
   which can never remove an F. `JEV_HAZARD_GATE=off` asks every line again.

The cache keeps working across the change: a record now lists the questions
it was asked in `n` (older records hold all three), and a line that lacks a
question a run needs is asked only that question, the answers merged into a
new record. The question wording and cache key are unchanged, so the
1,019,707 cached lines stay valid.

Measured on the live probe below: a line asked hazard and summary costs 2,019
input tokens against 3,341 with all three (40% less). Summary alone is about
1,000. With 23% of lines asked both and 77% asked summary only, a line costs
about 1,250 tokens plus the re-asks, about $0.00006 against $0.000149: **about
60% less** (estimate from the measured token counts; the next weekly run's
summary will show the actual figure).

## How it was checked

**Offline, on all 1,019,707 cached lines** (each already holds Jev's answer to
all three questions, so dropping one can be replayed without a call):

- 76.6% of lines are not asked the hazard question (76.1% of the most recent
  45%). The gate's words miss no line the regex reads as an F.
- Jev's own cached hazard answer on those lines: `none` 82.7%, below the
  confidence floor 14.1%, `conditions_only` 3.3%, a pest or sewage hazard on
  14 lines.
- On 150,000 of them, the public reading decide() makes with Jev's hazard
  answer against `none`: the F never differs; the summary phrase differs on
  0.002%, its level on 0.69%, the chips on 2.69% (`conditions_only` adds an
  Equipment chip that `none` does not). Grades and scores do not move:
  neither question touches the score.
- Reading the hazard from the regex instead of `none` was tried and was
  worse (chips 6.1%, levels 2.5%).

**Live, on TypeSafe** (`jev-probe.yml`, 2026-12-06, 240 cached lines, half
of them lines the gate asks about, each asked all three questions (A), hazard
and summary only (B) and all three again (A2)):

| | A = B (category dropped) | A = A2 (same request twice) | A = cache |
|---|---|---|---|
| hazard choice | 97.9% | 97.9% | 92.9% |
| hazard decision at the floor | 97.5% | 97.1% | |
| summary choice | 98.3% | 98.8% | 96.2% |
| summary decision at the floor | 99.6% | 98.3% | |
| public forces_f | 100.0% | 100.0% | |
| public summary | 99.6% | 99.2% | |
| public summary_severity | 100.0% | 99.6% | |
| public chips | 100.0% | 99.2% | |

Dropping the category question moves the other answers no more than asking
the same request twice does. Input tokens: A 801,778 (3,341 a line), B
484,458 (2,019 a line).

## Alternatives weighed

- **Stay on TypeSafe's Jev (chosen).** It is the cheapest per input token of
  the options, gives a calibrated confidence per answer (the 0.6 and 0.7
  floors depend on it) and already holds a million consistent readings.
- **Claude Haiku 5.5** ($0.10 per million input tokens, $0.50 output; cache
  reads at a tenth, batch at half). With the question set as a cached prefix
  and the Batch API, a line would cost roughly $0.00001 to $0.00002, below
  Jev's $0.00006 now. Not chosen: it gives no calibrated probability, so the
  confidence floors would need a new rule; its readings would differ from the
  million cached Jev readings, so the same sentence could read differently
  before and after; and it needs a new secret and a full re-validation
  (`scripts/jev_shadow.py`). Worth a side-by-side trial only if backfills of
  hundreds of thousands of lines keep coming.
- **Jev 1.14.** Same price; a new pin re-keys the whole cache, so every line
  would be read again (about $60 at the new rate). No reason yet.
- **Jev on Cloudflare Workers AI.** Same model, same price.
- **Bigger batches.** Nothing to gain: the questions repeat per line, so
  tokens per line do not fall with batch size. `LINES_PER_REQUEST` stays 12.

## Undoing it

`JEV_HAZARD_GATE=off` in `refresh-data.yml` and `poll-orange-county.yml` asks
the hazard question of every line again. Adding `category` to `JEV_DECIDE`
asks it again (and applies it). Run `jev-probe.yml` before any further change
to the questions or the pinned model.
