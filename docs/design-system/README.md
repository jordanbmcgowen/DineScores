DineScores makes restaurant health inspections something everyone can use. This is its brand book and design system in one place: why we exist, who we are, how we sound, how we look, and how we check that we are living up to it.

## The brand on one page

| | |
| --- | --- |
| **Mission** | Make every health inspection easy to understand, so fewer people get sick. |
| **Vision** | Cut food-related illness in half by 2030. |
| **Promise** | One grade you can trust. |
| **Tagline** | Every health inspection, one simple grade. |
| **Who it is for** | Anyone deciding where to eat, for themselves and the people they feed. |
| **Personality** | Clear. Calm. Straight. On your side. |
| **It should feel** | Intuitive, safe, modern, clean. |

**In one sentence:** DineScores turns public restaurant health inspections into one simple letter grade, so anyone can decide where to eat with confidence.

## What we believe

1. Public information should be usable by the public.
2. Simple is not soft.
3. Facts, not opinions.
4. One standard for everyone.
5. Show the work.
6. This is about people's health.

## How to use this book

- **Writing anything** (a screen, a post, an email, a pitch): read Voice and tone, and lift lines from Key statements as written.
- **Designing anything:** read Look and feel, then build with the tokens in `tokens.json` and the components in `components/` (`window.DineScores`). Grades use `grade-a`, `grade-b`, `grade-c`, `grade-f` with `on-dark` or `on-light`; text is `ink` or `ink-muted`; teal (`brand`) belongs to the logo and never signals a grade; the primary button is `ink`.
- **Deciding anything:** run the six tests in Holding ourselves to it. A Stop on any test means it does not ship.
- This book describes DineScores as it should be. Where the live site differs, the book wins. The site was moved onto it on December 22, 2026, and its colors are generated from `tokens.json`; the last section lists what changed and the few things still different on purpose.

## For Claude and other agents

This is the standard for everything DineScores makes: the site, its pages and emails, and any design, deck or post.

- **Use what is here.** Colors, type, spacing, radii and shadows come from `tokens.css` (`--grade-a`, `--ink`, `--space-4` and so on). Parts come from `components/` (`window.DineScores`). Logos and icons come from Assets. Don't invent a color, a size, an icon or a new look for a grade.
- **Words follow Voice and tone.** Say "grade", never "rating". A is Safe, B is Caution, C is Warning, F is Avoid, and no other words stand in for them.
- **Check before you hand over.** Run the six tests in Holding ourselves to it and say which, if any, came out Fix.
- **If something is missing,** build it from the tokens, and say what you added so it can be put in this book.

## Sections

1. Why we exist: the problem, the stakes, mission, vision, promise and beliefs (`brand/1-why-we-exist.md`)
2. Who we serve (`brand/2-who-we-serve.md`)
3. Personality (`brand/3-personality.md`)
4. Voice and tone (`brand/4-voice-and-tone.md`)
5. Key statements (`brand/5-key-statements.md`)
6. Holding ourselves to it: commitments, the six tests, what we watch (`brand/6-holding-ourselves-to-it.md`)
7. Look and feel: grades, color, type, shape, layout, motion (`brand/7-look-and-feel.md`)
8. What the site took from this book (`brand/8-what-changes-from-the-site-today.md`)
