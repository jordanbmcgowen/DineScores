# RestaurantRow

One place in the results list or the search suggestions: its grade, name, address and when it was last inspected.

- A 48px GradeTile, then the name in `subheading` (one line, cut with an ellipsis), the address in `body-sm` `ink-muted`, and a last line with "Inspected <date>" in `caption` plus any Tags (kind, reopened, issue types).
- The whole row is one button, at least 72px tall, on `surface` with a 1px `line` under it. Hover and the selected row take the neutral wash.
- Tapping a row opens the restaurant card and leaves the map where it is.

Do: order a list nearest first, or worst first under "Low scores near me".
Don't: add a second action inside the row, show the numeric score, or color the row by grade; the tile does that.

Props: `grade`, `name`, `address`, `inspected` (a formatted date), `tags` (strings), `selected`, `onClick`.
