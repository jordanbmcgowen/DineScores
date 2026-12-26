/**
 * Two records at one address whose names are close but not the same ("I Love
 * Pho Noodle Soup Grill", then "I Luv Pho Noodle Soup & Grill"): most often a
 * restaurant that came back under a new permit or name. The department does
 * not say so, so they are never merged; each page says the other exists, and
 * a record nobody has inspected for 18 months while a newer one took over is
 * called an earlier record (Jordan, 2026-12-25). In past data 3% of those
 * were inspected again; the label is worked out from the dates each time, so
 * it then comes off by itself.
 *
 * The pairs are D1's place_links, rebuilt weekly by scripts/merge_places.py.
 * Shared by the restaurant page and the map card.
 * Tests: node tests/test_place_links.mjs.
 */
export const EARLIER_AFTER_DAYS = 548;   // scripts/duplicate_places.py QUIET_DAYS

const day = s => (/^\d{4}-\d{2}-\d{2}/.test(String(s || '')) ? String(s).slice(0, 10) : '');

function quiet(last, now) {
  const t = Date.parse(`${day(last)}T00:00:00Z`);
  return Number.isFinite(t) && (now - t) / 86400000 >= EARLIER_AFTER_DAYS;
}

/** Whether a record last inspected on `last` ended before the other began. */
export function isEarlier(last, otherFirst, now = Date.now()) {
  return !!day(last) && !!day(otherFirst) && day(last) < day(otherFirst) && quiet(last, now);
}

/**
 * What to say on a record last inspected on `last`. links: [{ id, name, date
 * (its latest inspection), first (this record's first), otherFirst (its
 * first) }]. { newer: the record that took over from this one, or null;
 * others: the rest, newest first, each with `earlier` }.
 */
export function describeLinks(last, links, now = Date.now()) {
  const sorted = (links || []).filter(l => l && l.id && l.name)
    .sort((a, b) => day(b.date).localeCompare(day(a.date)));
  const newer = sorted.find(l => isEarlier(last, l.otherFirst, now)) || null;
  return {
    newer,
    others: sorted.filter(l => l !== newer).map(l => ({ ...l, earlier: isEarlier(l.date, l.first, now) })),
  };
}
