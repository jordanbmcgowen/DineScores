# FilterChip

The chips that float over the map and filter it: "Low scores near me" first, then one per grade.

- Resting: `surface-raised`, `ink` label, a 1px `line` ring and `shadow-2`, so it reads over any map.
- Pressed: the whole chip takes the grade's fill and ink; the letter tile inside turns inside out (the ink as its fill, the grade color as its letter) so it still stands out. Pressed "Low scores near me" takes `grade-f`. A chip with no color of its own presses to `ink` with `surface` text.
- `size-touch` (44px) tall; `size-control` (36px) only with a mouse from 768px.
- A grade chip is a 24px letter tile plus the grade's word. On phones pass `compact` for the tile alone, so all four fit beside "Low scores near me" at 375px.

Do: keep the order Near me, A, B, C, F. Give every chip a spoken name ("Grade A: Safe") and `aria-pressed`.
Don't: add chips for issue types, or wrap the rail; it scrolls sideways on narrow screens.

Props: `grade` or `nearMe`, `active`, `compact`, `label`, `onClick`.
