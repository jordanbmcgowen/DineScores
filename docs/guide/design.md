# Brand book and design system

Read before any change to a screen, a built page, an e-mail, a share card or
public wording.

Since 2026-12-22 DineScores has one brand book and design system, and it is
the standard for anything a person sees or reads: screens, built pages,
e-mails, share cards, decks and public wording (owner: "use it against all
of our future development"). It is a Claude Design System artifact titled
"DineScores" in the owner's account
(https://claude.ai/artifact/5oXPsFMHWf78jXZe7B7nsx, slug
`26e37fca-476e-4378-b9a6-a076bef5e16f`; private, so the link opens only for
the owner). **Read it before front-end or wording work**: `list_artifacts`
with type "Design System", then `read_file` on `project/README.md`,
`project/brand/7-look-and-feel.md` (grades, color, type, space, layout),
`project/brand/4-voice-and-tone.md` (words) and `project/tokens.json`;
components are in `project/components/` (`window.DineScores`). **A copy of
every file is in `docs/design-system/`** (owner, 2026-12-22: "save the
design system into the public repo as well"; start at its `README.md`,
`ABOUT.md` says what each part is), so a session with no artifact tools
reads it there. Never guess a value.

- **The book says how DineScores should be; where the site differs, the
  book wins.** Its section 8 (`project/brand/8-what-changes-from-the-site-today.md`)
  lists what the site took from it on 2026-12-22 (the refresh below) and
  what is still different. Change a grade's color for every surface at once
  (the tokens do that: map pins and donuts, tiles, chips, the card header,
  the built pages, the e-mails, the share card), never one surface alone,
  so a grade never shows in two colors.
- **The site is drawn from the book's tokens** (2026-12-22, owner: "use
  the new DineScores design system to refresh the website to match").
  `scripts/design/build_tokens.py` writes `src/tokens.css` (CSS variables,
  light on `:root`, dark on `html.dark`) and `src/designTokens.js` (the
  same values as data: `LIGHT`, `DARK`, `tokenColor`, `gradeFill`,
  `gradeInk`) from `docs/design-system/tokens.json`; never edit the two by
  hand (`--check` fails when they are stale, and `node
  tests/test_design_tokens.mjs` runs it). `tailwind.config.js` names the
  tokens (`bg-grade-c`, `text-on-dark`, `bg-page`, `bg-surface`,
  `bg-surface-raised`, `border-line`, `text-ink`, `text-ink-muted`,
  `text-brand`, `shadow-1..3`, `rounded-4xl` 32px, `xs:` 480px), each
  reading its variable, so a component is written once with no `dark:`
  pair. Tailwind's own palette (`slate-500`, `emerald-600`, `brand-600`
  ...) is not used in `src/` any more and the test fails on one. The
  map's canvas (`RestaurantMap.jsx`), the built pages
  (`functions/_lib/seo.js`) and the e-mails (`functions/_lib/alerts.js`,
  `alert_areas.js`: e-mail clients take no variables, so hex from the
  module) read `src/designTokens.js`. To change a color: the artifact,
  `docs/design-system/`, then `python3 scripts/design/build_tokens.py`.
- **New screens and components are built from the book's tokens and
  parts.** Don't add a color, a type size, an icon or a new look for a
  grade; if something is missing, build it from the tokens and add it to
  the book.
- **Words:** "grade", never "rating"; A Safe, B Caution, C Warning, F Avoid
  (`src/gradeLabels.js`); American spelling (color, center, gray).
  "Finding" (and "what they found"), never "violation" (owner, 2026-12-22):
  that is the health department's word. One exception: a page's search
  title and meta description may say "violations" (what people type into a
  search engine: the restaurant page's description). Points a department
  counts against a place read "12 penalty points" (`src/officialScore.js`;
  the `/api/v1` `official_score_kind` value stays 'violation points', an
  API name). API field names (`violations`) and the pipeline's stored
  `results` words are not reader copy and stay.
- **Grade colors stay bright and clearly apart.** White on a grade fill is
  held to 3:1, the standard for a large bold letter, not 4.5:1 (owner,
  2026-12-22: an orange darkened to reach 4.5:1 read as "too close to the
  red"). B is the one fill with dark text. Teal belongs to the logo alone.
- The book is changed in the artifact (`publish_files`, mode patch,
  `project/design-system.json` last) and `docs/design-system/` is brought
  in step in the same piece of work (copy the changed `project/` files over
  it; fonts and PNGs are not copied). The two must not differ; if they do,
  the artifact is the newer one.
