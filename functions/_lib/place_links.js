/**
 * Records at one address under close names (src/placeLinks.js), and records
 * folded into another (restaurant_redirects). Both read by primary key and
 * fail soft: a database without the table, or a busy one, means no note.
 */
import { esc, displayName, restaurantPath, formatDate } from './seo.js';
import { describeLinks } from '../../src/placeLinks.js';

const LINKS_MAX = 5;

/** The records linked to `id`, for describeLinks. */
export async function readPlaceLinks(db, id) {
  try {
    const { results } = await db.prepare(
      `SELECT l.first_day, l.other_first_day, r.id, r.name, r.vetted_grade, r.weighted_score,
              r.inspection_date, r.source
         FROM place_links l JOIN restaurants r ON r.id = l.other_id
        WHERE l.restaurant_id = ? LIMIT ${LINKS_MAX}`
    ).bind(id).all();
    return (results || []).map(r => ({
      id: r.id,
      name: displayName(r.name),
      grade: ['A', 'B', 'C', 'F'].includes(r.vetted_grade) ? r.vetted_grade : null,
      score: Number.isFinite(r.weighted_score) ? r.weighted_score : null,
      date: r.inspection_date || '',
      source: r.source || '',
      first: r.first_day || '',
      otherFirst: r.other_first_day || '',
      path: restaurantPath(r.id, r.name),
    }));
  } catch {
    return [];
  }
}

/** The stored row an old id was folded into, or null. */
export async function mergedInto(db, id) {
  try {
    return await db.prepare(
      'SELECT r.* FROM restaurant_redirects x JOIN restaurants r ON r.id = x.new_id WHERE x.old_id = ?'
    ).bind(id).first() || null;
  } catch {
    return null;
  }
}

/** The page's note, '' when nothing is linked. `ev(link)` gives a link's
 * analytics attributes. */
export function placeLinksHtml(row, links, ev = () => '', now = Date.now()) {
  const { newer, others } = describeLinks(row?.inspection_date, links, now);
  const a = l => `<a href="${esc(l.path)}"${ev(l)}>${esc(l.name)}</a>`;
  const when = l => `last inspected ${esc(formatDate(l.date, l.source))}${l.grade ? ` (grade ${esc(l.grade)})` : ''}`;
  const parts = [];
  if (newer) {
    parts.push(`<p><strong>Earlier record at this address.</strong> The health department has a newer record here under a similar name: ${a(newer)}, ${when(newer)}.</p>`);
  }
  for (const l of others) {
    parts.push(`<p>Also at this address: ${a(l)}, ${l.earlier ? 'an earlier record' : 'a separate record'} with a similar name, ${when(l)}.</p>`);
  }
  return parts.length ? `<aside class="card">${parts.join('')}</aside>` : '';
}
