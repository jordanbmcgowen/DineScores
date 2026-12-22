# What the site took from this book

The site was the starting point (jordanbmcgowen/DineScores at main@778db70). On December 22, 2026 the site was moved onto this system: the map, the restaurant card, the built pages (restaurant, city, state, closures, alerts, How grades work), the alert e-mails and the share card. The site's colors are now generated from `tokens.json`, so the book and the site cannot drift apart without a test failing.

## What changed on the site

- **A is one true green everywhere** (`grade-a` #12994a), bright and clear of the brand teal, with white at 3.7:1. Before, pins and tiles were a bluer green where white letters read at 2.5:1, the card header was another shade, and both sat close to the teal.
- **C is one orange everywhere** (`grade-c` #e8650a), still plainly orange, with white at 3.3:1. Before, pins and tiles were a lighter orange where white read at 2.8:1 and the card header was a second, redder shade.
- **F is one red** (#dc2626) in both themes; unrated is a darker gray so its white dash reads.
- **About 45 distinct colors became 15.** The separate card-header shades, the unused soft grade tints and the unused brand scale steps are gone.
- **Severity tags use the grade colors themselves:** Serious is the F red, Moderate the C orange. Before, they were separate pale tints.
- **Issue tiles, notes and tags are neutral.** Before, tiles were tinted red, blue, violet and amber, notes were amber, and the "Reopened" tag was green.
- **Secondary text is one darker gray** (`ink-muted`). The old slate-500 and slate-400 failed contrast on the page ground and in small labels.
- **No see-through text.** The card header's address and date are full strength, not 80 to 90% opacity.
- **Teal is the logo's alone.** Links are underlined `ink` and the primary button is an `ink` pill. Teal #0d9488 on white reads at 3.7:1, too low for small text, and as a button it competed with the grades.
- **The logo is the same teal by day and by night** (#0d9488). Before, the shield lightened at night, where its white check read at only 2.5:1, and "Scores" lightened further. The map's brand pill is the same dark pill by day and by night (it used to turn white at night).
- **Type is on one scale** (11, 12, 14, 16, 20, 28, 32, 40). Before, there were sizes at 9.5, 10, 10.5, 11.5, 12.5, 13, 14.5, 19, 30 and 34px.
- **Controls are 44px on phones.** Chips were 40px and the card's Alert, Share and close buttons 36px; Alert and Share are icons under 480px so the grade pill keeps its room.
- **Radii are on one scale** (8, 12, 16, 24, 32). The card and sheet went from 28 to 32.
- **Visit bars stay at full color**; the ones not shown are no longer faded to 70%.
- **Map pin letters and donut counts are in the brand's display face**, measured so the letters sit centered; before, they were drawn in each device's system font.
- **The built pages share the app's palette, fonts and dark-mode choice.** Before, they used system fonts and their own colors, and followed only the device setting. A reader who picks dark on the map now gets dark pages, and each page has its own light and dark button.
- **The share card** was rendered again with the grade colors and the one teal.

## Still different, on purpose

- **E-mails use the reader's system font.** Mail apps do not load web fonts reliably. Their colors are the book's.
- **A grade letter in a small tile is 15px** (0.625 of a 24px tile, the pin rule), which is not a step of the type scale. Letters follow the tile, text follows the scale.
- **The big inspection tally on How grades work scales with the screen** (38 to 60px) instead of sitting on one step.
- **Favicons and app icons are unchanged.** They were already the one teal.
