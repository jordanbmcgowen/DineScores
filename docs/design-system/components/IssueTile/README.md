# IssueTile

A tile naming one kind of problem the last scored visit found: an icon, a word and a short hint. Two to a row inside a Panel.

- Five kinds: Pests, Temperature, Hygiene, Equipment, Paperwork. The icon and the word say which; every tile is the same neutral wash with an `ink` icon. Color is kept for grades and severity, so a tile never competes with either.
- Label in `label` (14px bold), hint in `caption` `ink-muted`; `radius-lg`, `space-3` padding.
- Show the tiles only when the visit has at least one, with no heading over them.

Do: keep the hint to three or four words ("Held too warm or cold").
Don't: tint tiles by kind, or add a kind the data does not carry.

Props: `type` ("pests" | "temp" | "hygiene" | "equipment" | "docs").
