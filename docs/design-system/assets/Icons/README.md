# Icons

The product's own line icons: a 24 by 24 box, 2px round strokes, no fill. Draw them at `size-icon` (20px) beside text and 16px inside a 36px control. There is no icon library and no emoji.

Single ink: every file strokes `currentColor`, which an `<img>` cannot set (it draws black). Inline the SVG and set `color`: `ink` in tiles and buttons, `ink-muted` for quiet ones (the note's info mark, a finding's chevron), the grade's own ink on a card header.

- `pests.svg`, `temperature.svg`, `hygiene.svg`, `equipment.svg`, `paperwork.svg`: the five issue tiles.
- `near-me.svg`: the "Low scores near me" chip.
- `alert.svg`, `share.svg`, `close.svg`, `directions.svg`: actions on the restaurant card.
- `chevron-down.svg`: opens a finding; turns over when open.
- `info.svg`: leads a Note.

An icon never stands alone for a meaning that matters: pair it with a word, or give the button a spoken name.
