# VisitBars

The track record: one bar per scored inspection, oldest to newest, in its grade's color and height. Tapping a bar shows that visit's findings below.

- Heights step by 16px: A 72, B 56, C 40, F 24. The letter sits in the middle of its bar; corners `radius-md`.
- Every bar is at full color. The one being shown has a two-tone ring (2px `surface`, then 2px `ink`) and its month goes bold in `ink`; the others' months are `caption` `ink-muted`.
- The month sits under every bar and the year only where it changes, so eight bars fit a phone.
- The tap target is the whole column, bar and label, so even a short F bar is easy to hit.
- A bar's letter is that visit's own grade, not the blended grade.

Do: show the latest scored visit by default, and show bars only when there are two or more visits.
Don't: fade the bars that are not selected, or add a sentence under the chart that repeats it.

Props: `visits` ([{date, grade}]), `selected` (a date), `onSelect`.
