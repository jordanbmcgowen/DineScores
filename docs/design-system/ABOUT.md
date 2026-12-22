# About this folder

This is the DineScores brand book and design system: why DineScores exists,
how it sounds, how it looks, and the tokens and parts to build it with.
Start with [README.md](README.md).

- `README.md` and `brand/`: the brand book (mission, voice and tone, key
  statements, the tests we hold ourselves to, look and feel).
- `tokens.json` and `tokens.css`: colors, type, spacing, radii, sizes and
  shadows. `tokens.css` is generated from `tokens.json`.
- `components/`: the parts, as one script (`bundle.js`, `window.DineScores`),
  one stylesheet (`bundle.css`), their types (`index.d.ts`) and a guideline
  and live preview for each.
- `assets/`: the logo and icon drawings. The PNG icons and share cards are
  in `static/` and `docs/brand/`.
- `design-system.json`: the index the Claude Design System page reads.

The fonts are not copied here. They are Bricolage Grotesque Variable and
Inter Variable, from the `@fontsource-variable` packages the site already
installs.

The book is edited as a Claude Design System (the owner's "DineScores"
design system), where its pages and previews can be seen live. This folder
is a copy of those files, brought in step whenever the book changes. If the
two ever differ, the Claude Design System is the newer one.
