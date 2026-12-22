# Look and feel

DineScores should feel intuitive, safe, modern and clean. Each word is a set of rules.

## Intuitive

- **The letter comes first.** The grade is the biggest, boldest thing on every screen. People already know what an A and an F mean; we never make them learn a new scale.
- **One color, one meaning.** Green is A, yellow is B, orange is C, red is F, the way traffic lights and safety signs already taught everyone. Teal is the brand. Nothing else wears those colors.
- **The worse it is, the louder it is.** An F sits on top of an A on the map; a Serious finding comes before a Minor one.
- **Familiar parts.** A map, a list, a card. No new gestures, no tutorial.

## Safe

- **Readable anywhere.** Sentences and labels pass WCAG AA (4.5:1) in light and dark. Grade letters are large and bold and pass 3:1 or better against their fill. Nothing in sentences is under 12px.
- **Never color alone.** A grade always has its letter, a severity always has its word.
- **Sourced and dated.** Every grade shows when it was scored and points to the record.
- **Calm.** Nothing flashes, pulses or moves by itself. No red banners.
- **Private.** We ask for location only to show what is nearby, and say so.

## Modern

- **Phone first.** Every control is at least 44px. The map opens on where you are.
- **Fast.** The grade is on screen before anything else loads around it.
- **Friendly shapes.** Everything is round: pills, discs, soft-cornered panels. Bricolage Grotesque gives names and letters their character; Inter keeps the rest quiet.
- **Light and dark.** Both are first-class.

## Clean

- **15 colors.** If a design needs a sixteenth, it is probably breaking a rule.
- **One scale each** for type, spacing and corners. No in-between values.
- **Neutral by default.** Color is spent on grades and severity and nowhere else.
- **Say each thing once.** One main action per screen. White space is part of the design.

## Grades

- A 90 and up, B 80 to 89, C 70 to 79, F under 70, on the blend of the last three inspections. Live pests, sewage, a closure or a failed inspection make an F whatever the score.
- Show the letter, never a number, as the grade.
- Each grade has ONE color, used everywhere it appears (pin, tile, chip, bar, donut segment, card header), and one ink that reads on it:

| Grade | Fill | Ink on it | Contrast |
| --- | --- | --- | --- |
| A Safe | `grade-a` | `on-dark` (white) | 3.7:1 |
| B Caution | `grade-b` | `on-light` (dark) | 11.7:1 |
| C Warning | `grade-c` | `on-dark` (white) | 3.3:1 |
| F Avoid | `grade-f` | `on-dark` (white) | 4.8:1 |
| Unrated | `grade-unrated` | `on-dark` (white) | 4.8:1 |

- Text on a grade is white, with one exception: B. No yellow can carry white text and still be yellow, so B takes dark text.
- The four fills must be told apart at a glance, so each is bright and sits well away from its neighbors: C is clearly orange, never a brown or a red. That matters more than squeezing extra contrast out of the fill.
- The bar for white on a grade fill is 3:1, the standard for large bold text, because the letter is always large and bold. A and C sit under 4.5:1, so any words on those fills are always bold (the pressed chip, the Moderate tag, the lines on a card header).
- Where a letter disc sits ON its grade's fill (the pill on the card header, the tile in a pressed chip), turn the pair inside out: the ink as the disc, the grade color as the letter.
- Draw every grade letter in Bricolage Grotesque 800 at 0.625 of its tile or disc, through `GradeLetter` (HTML) or the measured centering in `MapPin` (SVG), so it looks centered, not merely box-centered.
- A place with no letter yet shows "–" on `grade-unrated` and is called "Unrated".

## Color

There are 15 colors, and no two do the same job. If a design needs a sixteenth, it is probably breaking a principle.

- **Grounds:** `page` behind everything; `surface` for panels, rows and sheets; `surface-raised` for anything floating over the map or a panel. `line` for 1px dividers and outlines.
- **Text:** `ink` for names, headings and body; `ink-muted` for second lines, dates and quiet icons. Both pass 4.5:1 on all three grounds in both themes. There is no third, lighter gray: if something needs to recede further, make it smaller, not paler.
- **Inverse:** an `ink` fill with `surface` text: the primary button and a pressed neutral chip. Links are `ink`, underlined.
- **Brand:** one teal, `brand`, for the shield, the wordmark's "Scores" and the selected-pin halo, and nothing else. Teal is never a button, a link, a grade or a status. Grade A is a true green so the two are never confused.
- **Findings:** a Serious tag is `grade-f`, a Moderate tag is `grade-c`, a Minor tag is the neutral wash. There is one red and one orange in the whole product.
- **Neutral wash:** 6% `ink` over the surface, for Minor tags, issue tiles, hover and the selected row. Mixed in CSS (`color-mix`), not stored as another near-white swatch.
- **Map:** `location` is the you-are-here dot and the only blue.
- Notes, tags, issue tiles and buttons are neutral. Color is spent on grades and severity and nowhere else.
- Dark theme: the grounds invert and step lighter as they rise (`page`, `surface`, `surface-raised`); the grade colors do not change.
- A few colors match by day on purpose. `surface`, `surface-raised` and `on-dark` are all white in the light theme, and `ink` and `on-light` are the same dark: the first of each pair changes at night, the fixed one never does.

## Type

- Two families, both self-hosted variable fonts: Bricolage Grotesque (`display`) for names, headings, the wordmark and every grade letter; Inter (`sans`) for everything else.
- Display: `display` 40, `title-lg` 32, `title` 28, `heading` 20, `subheading` 16. Text: `body` and `body-strong` 16, `body-sm` 14, `label` 14 bold, `caption` 12, `overline` 11 capitals.
- Reading text is 16px. Second lines are 14px. Nothing in sentences is under 12px; 11px is for capitals in tags only.
- Make hierarchy with size and weight, never with opacity or a paler gray.
- Trim one-line labels and letters to their capitals (`text-box: trim-both cap alphabetic`) so they sit on a control's middle.
- Tabular figures for dates and counts.

## Space, shape and depth

- Space on a 4px grid: `space-1` (4) to `space-6` (24), then 32, 40, 48. No in-between values.
- Everything is round. `radius-sm` (8) tags, `radius-md` (12) bars and inputs, `radius-lg` (16) tiles and notes, `radius-xl` (24) panels, `radius-2xl` (32) the card and the sheet, `radius-pill` chips, buttons and discs. A container's radius is its child's radius plus the gap between them.
- Three levels of depth: `shadow-1` resting on the page, `shadow-2` floating over the map, `shadow-3` the open card. Panels and floating controls also get a 1px `line` ring, which is what separates them at night.
- No gradients, no glows, no colored borders, no left accent stripes.

## Layout

- The map fills the screen. Over it: the brand pill (the shield alone on phones) and the search box in one row, the filter chips under it, map controls bottom right.
- Phones open at street level on the person's location; computers open wider, on the surrounding area.
- Results: a bottom sheet on phones (peek, half, full); from 768px a 400px panel floating at the map's left edge. Both `radius-2xl`, `shadow-3`.
- The restaurant card is a bottom sheet on phones and a 576px dialog from 768px. Order: CardHeader, Notes, issue tiles, one "What they found" Panel (VisitBars pick the visit, its FindingRows list below), then every inspection.
- The first box under the header overlaps it by `space-10` and must be opaque.
- Every control is `size-touch` (44px) on phones; `size-control` (36px) is for mouse layouts only.
- Pages (restaurant, city, state) are one 960px column: `BrandLockup variant="page"` and one primary Button ("Open the map") in the header, Panels below.

## Motion

- Quick and small: the card rises 24px over 0.3s on phones and scales from 0.97 over 0.2s on computers; the sheet snaps over 0.35s; color changes take 0.15s. Ease out on cubic-bezier(0.16, 1, 0.3, 1).
- Nothing moves by itself: no pulsing, breathing or looping, anywhere.
- With reduced motion on, show the end state with no transition.

## Iconography and logo

- Icons are the product's own 24px line icons with 2px round strokes, drawn inline in the text color (assets/Icons). No icon library, no emoji. An icon that carries meaning comes with a word or a spoken name.
- The logo is one mark at every size: the teal shield with the fork-check (assets/Logos). The shield and "Scores" are always the same teal; "Dine" is the text color.
- The logo links to How grades work.

## Accessibility

- Sentences and labels pass 4.5:1 in both themes. Grade letters and shapes that carry meaning pass 3:1. White on the A and C fills is the one place below 4.5:1, by choice: see the grades table above for the numbers and the rule.
- Color is never the only signal: a grade always has its letter, a severity its word, a pressed chip `aria-pressed`, the shown bar a ring and a bold date.
- Keyboard focus is a two-tone ring (2px `surface`, then 2px `ink`), visible on every ground including the grade colors.
- Every pin, chip and donut has a spoken name: "Grade A: Safe", "45 restaurants: 30 A (Safe), 9 B (Caution) ...".
- Location is read only while the page is open; nothing about where someone is gets stored or sent.
