# GradeTile

A square tile holding one grade letter: how a grade appears in lists, search results and anywhere off the map.

- One fill per grade with the one ink that reads on it: white (`on-dark`) on `grade-a`, `grade-c` and `grade-f`; dark (`on-light`) on `grade-b`, the one color that cannot carry white. No grade shows "–" on `grade-unrated`.
- `size="sm"` is 48px (`size-grade-tile-sm`) for lists; `size="md"` is 64px. The letter is always 0.625 of the tile, in Bricolage Grotesque 800, centered by eye through GradeLetter.
- Corners `radius-lg`. No shadow: the color is enough.

Do: always show the letter; color never carries a grade alone. Put the place's name beside the tile.
Don't: show a numeric score in or beside the tile. Departments score on scales that do not compare; the letter is the grade.

Props: `grade` ("A" | "B" | "C" | "F" | null), `size`.
