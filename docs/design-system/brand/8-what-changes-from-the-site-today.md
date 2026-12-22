# What changes from the site today

The site was the starting point (jordanbmcgowen/DineScores at main@778db70). Adopting this system changes:

- **A is one true green everywhere** (`grade-a` #12994a), bright and clear of the brand teal, with white at 3.7:1. Today pins and tiles are a bluer green where white letters read at 2.5:1, the card header is another shade, and both sit close to the teal.
- **C is one orange everywhere** (`grade-c` #e8650a), still plainly orange, with white at 3.3:1. Today pins and tiles are a lighter orange where white reads at 2.8:1 and the card header is a second, redder shade.
- **F is one red** (#dc2626) in both themes; unrated is a darker gray so its white dash reads.
- **About 45 distinct colors become 15.** The separate card-header shades, the unused soft grade tints and the unused brand scale steps go.
- **Severity tags use the grade colors themselves:** Serious is the F red, Moderate the C orange. Today they are separate pale tints.
- **Issue tiles, notes and tags are neutral.** Today tiles are tinted red, blue, violet and amber, notes are amber, and the "Reopened" tag is green.
- **Secondary text is one darker gray** (`ink-muted`). Today's slate-500 and slate-400 fail contrast on the page ground and in small labels.
- **No see-through text.** The card header's address and date are full strength, not 80 to 90% opacity.
- **Teal is the logo's alone.** Links become underlined `ink` and the primary button an `ink` pill. Teal #0d9488 on white reads at 3.7:1, too low for small text, and as a button it competed with the grades.
- **The logo is the same teal by day and by night** (#0d9488). Today the shield lightens at night, where its white check reads at only 2.5:1, and "Scores" lightens further. The map's brand pill is the same dark pill by day and by night (today it turns white at night).
- **Type is on one scale** (11, 12, 14, 16, 20, 28, 32, 40). Today there are sizes at 9.5, 10, 10.5, 11.5, 12.5, 13, 14.5, 19, 30 and 34px.
- **Controls are 44px on phones.** Today chips are 40px and the card's Alert, Share and close buttons are 36px; Alert and Share become icons under 480px so the grade pill keeps its room.
- **Radii are on one scale** (8, 12, 16, 24, 32). The card and sheet go from 28 to 32.
- **Visit bars stay at full color**; the ones not shown are no longer faded to 70%.
- **Map pin letters are in the brand's display face**, measured so they sit centered; today they are drawn in each device's system font.
- **The built pages share the app's palette, fonts and dark-mode toggle.** Today they use system fonts and their own colors, and follow only the device setting.
- The share card and favicons are unchanged; the share card should be rendered again with the new grade colors.
