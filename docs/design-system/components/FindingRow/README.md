# FindingRow

One thing the inspector cited: a severity tag, the finding in plain English, and on tap the inspector's own words.

- The row is a button the width of the panel, at least `size-touch` tall: SeverityTag, the title in `body-strong` (16px semibold), a chevron in `ink-muted` that turns over when open. Rows are divided by 1px `line`.
- Open, it shows the inspector's full text in `body-sm` `ink` on the neutral wash (`radius-md`), under an `overline` label: "Inspector's report", or "From the inspector's notes".
- The title is the finding with code citations and item numbers taken out. A line with no words falls back to the code section's plain title; a row is never blank.

Do: list every line of the inspection, most serious first, then in the department's order.
Don't: shorten the inspector's text; it is always shown whole.

Props: `severity`, `title`, `detail`, `fromNote`, `defaultExpanded`.
