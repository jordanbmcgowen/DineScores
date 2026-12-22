# Panel

The rounded section that holds each part of the restaurant card below the header, and any grouped content on a page.

- `surface`, `radius-xl`, a 1px `line` ring and `shadow-1`. Padding `space-4` on phones, `space-5` from 768px. Panels stack `space-3` apart on `page`.
- An optional heading row: the title in `heading`, and on the right a short aside in `body-sm` `ink-muted` (the visit date, or the trend).

Do: one subject per panel. "What they found" holds the visit bars and that visit's findings together.
Don't: nest panels, or give one a colored border or a left accent stripe.

Props: `title`, `aside`, `children`.
