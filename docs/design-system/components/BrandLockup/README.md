# BrandLockup

The DineScores logo as the product shows it: the teal shield with the fork-check, and the two-tone wordmark.

- `variant="pill"`: the map header from 640px. Always a dark pill, by day and by night: it carries `data-theme="dark"` itself, so `surface`, `ink` and `brand` resolve to their night values inside it. `size-touch` tall, a 1px `line` ring and `shadow-2`.
- `variant="shield"`: phones, where there is room for the shield alone. The same pill as a 44px disc.
- `variant="page"`: page headers. "Dine" in `ink`; the shield and "Scores" in `brand`.
- `variant="mark"`: the shield alone, with no pill, disc or other background behind it. For tight spots on a plain ground: an app bar, a footer, an avatar, a watermark on a share card. 32px by default (`size` sets it, never under 24px), inside a 44px tap target. Same teal on light and dark grounds.
- The shield and "Scores" are always the same teal, `brand`, the only teal there is. The wordmark is Bricolage Grotesque 800, tracking -0.02em.
- It links to How grades work (`/about/`) unless you pass `href`.

Do: use the one mark at every size, favicons included.
Don't: put the bare mark on a photo, a map or a grade color (use the pill or the disc there), draw a simpler small mark, recolor the white check, add a tagline inside the lockup, or set "DineScores" in one color.

Props: `variant` ("pill" | "shield" | "page" | "mark"), `size` (mark only), `href`.
