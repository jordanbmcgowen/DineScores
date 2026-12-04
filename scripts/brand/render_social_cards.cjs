// Renders the link-preview cards from social-card.html:
//   static/og-image.png             1200x630, dinescores.com's og:image
//   docs/brand/github-social-preview.png  1280x640, the repository's social
//     preview (GitHub has no API for it: Settings > General > Social preview).
// Needs `npm install` (the fonts come from @fontsource-variable) and
// Playwright with Chromium. Run from the repository root:
//   node scripts/brand/render_social_cards.cjs
// The restaurant count is written in social-card.html; update it there
// (data/city_sizes.json has the database total). No state count on the card:
// coverage is heading for all 50 (Jordan, 2026-12-04).
const path = require('path');
const { chromium } = require('playwright');

const ROOT = path.resolve(__dirname, '..', '..');
const JOBS = [
  { out: 'docs/brand/github-social-preview.png', w: 1280, h: 640, gh: true },
  { out: 'static/og-image.png', w: 1200, h: 630, gh: false },
];

(async () => {
  const browser = await chromium.launch();
  for (const job of JOBS) {
    const page = await browser.newPage({ viewport: { width: job.w, height: job.h }, deviceScaleFactor: 1 });
    const url = `file://${path.join(__dirname, 'social-card.html')}?w=${job.w}&h=${job.h}${job.gh ? '&gh=1' : ''}`;
    await page.goto(url);
    await page.evaluate(() => document.fonts.ready);
    const loaded = await page.evaluate(() => [...document.fonts].filter(f => f.status === 'loaded').map(f => f.family));
    if (!loaded.includes('Bricolage') || !loaded.includes('InterV')) {
      throw new Error(`fonts did not load (${loaded.join(', ') || 'none'}): run npm install first`);
    }
    await page.locator('#card').screenshot({ path: path.join(ROOT, job.out) });
    console.log(`wrote ${job.out} (${job.w}x${job.h})`);
    await page.close();
  }
  await browser.close();
})();
