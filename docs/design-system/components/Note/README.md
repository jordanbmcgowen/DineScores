# Note

A short notice at the top of the restaurant card about the source, not the restaurant: the department posts late, or publishes in a way that changes how its grades read.

- Neutral on purpose: `surface-raised`, `ink` text, a 1px `line` ring and an info icon in `ink-muted`. Yellow and orange are grades, so a caveat about the data never wears them.
- Opaque in both themes, because it sits on the grade header.
- `body-sm` text, `radius-lg`, `space-3` by `space-4` padding.

Do: one or two plain sentences that name the department and the date.
Don't: use a note for anything about the restaurant itself, or stack more than two.

Props: `children` (the sentence).
