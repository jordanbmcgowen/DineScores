/**
 * /api/alerts/unsubscribe?t=<token>: the List-Unsubscribe address of every
 * alert e-mail. A POST (RFC 8058 one-click, sent by the mail app) deletes the
 * address and every follow; a GET (a mail app that opens the link instead)
 * goes to the alerts page, which asks before stopping anything.
 */
import { addressByToken, dropAddress, TOKEN_RE, withTables } from '../../_lib/alerts.js';

export async function onRequest({ request, env }) {
  const token = new URL(request.url).searchParams.get('t') || '';
  const valid = TOKEN_RE.test(token);
  if (request.method === 'GET' || request.method === 'HEAD') {
    return new Response(null, {
      status: 303,
      headers: { Location: valid ? `/alerts/#t=${token}` : '/alerts/', 'Cache-Control': 'no-store', 'Referrer-Policy': 'no-referrer' },
    });
  }
  if (request.method !== 'POST') return new Response('Method not allowed', { status: 405, headers: { Allow: 'GET, POST' } });
  if (!valid || !env || !env.DB) return new Response('Not found', { status: 404, headers: { 'Cache-Control': 'no-store' } });
  try {
    await withTables(env.DB, async () => {
      const address = await addressByToken(env.DB, token);
      if (address) await dropAddress(env.DB, address.id);
    });
  } catch {
    return new Response('Try again later', { status: 503, headers: { 'Cache-Control': 'no-store', 'Retry-After': '300' } });
  }
  return new Response('Unsubscribed. DineScores will not email you again.\n', {
    status: 200, headers: { 'Content-Type': 'text/plain; charset=utf-8', 'Cache-Control': 'no-store' },
  });
}
