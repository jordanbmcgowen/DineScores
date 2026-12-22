# SeverityTag

The small capitalized tag before each finding that says how serious the inspector's tier is, in plain words.

- "Serious" (a Priority item): `grade-f` with `on-dark` text. "Moderate" (Priority Foundation): `grade-c` with `on-dark` text. "Minor" (Core): `ink-muted` on the neutral wash.
- The red and orange are the very same as F and C: red always means danger, orange always means warning, and there is only one of each.
- `overline` text (11px bold capitals), `radius-sm`.

Do: use these three words only, and always the word; the color is a second signal.
Don't: show the code's tier names (Priority, Pf, Core) to readers.

Props: `severity` ("CRITICAL" | "WARNING" | "INFO").
