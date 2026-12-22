# CardHeader

The top of the restaurant card. The grade owns it: the whole header is the grade's color, with the place's name, address and last scored date.

- The fill is the grade's one color (`grade-a` .. `grade-f`), the same as its pins and tiles. All text is the grade's ink at full strength: `on-dark` (white) on A, C and F, `on-light` on B. No see-through text.
- A giant letter bleeds off the top right at 12%: decoration, hidden from screen readers.
- First row: the grade pill (a glass pill holding a 24px disc with the letter, then the word) and any tags ("School", "Reopened Nov 18"). Glass is the ink's opposite at low strength (black 22% under white text, white 45% under dark text), so it reads on every grade.
- Top right: Alert, Share and close, glass buttons `size-touch` tall.
- The name in `title` (28px; `title-lg` 32px from 768px), at most three lines. Then the address, which opens directions, and "Last scored <date> · N inspections on file", both `body-sm`.
- The first box under the header overlaps it by `space-10`. That box must be opaque in both themes.

Do: keep the header to these four things.
Don't: add a summary sentence, a photo or the numeric score. Don't dim the address or the date to make a hierarchy; size already does it.

Props: `grade`, `name`, `address`, `mapsUrl`, `meta`, `tags` (strings), `buttons` (false hides them).
