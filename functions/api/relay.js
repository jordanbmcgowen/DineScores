/**
 * GET/POST /api/relay?url=<https://portal/...> — an egress hop for the
 * inspection portals that refuse GitHub Actions runner ranges
 * (inspections.myhealthdepartment.com answers 403, the Southern Nevada
 * Health District API 401s runners after a few dozen pages, and Marion
 * County IN and Oklahoma drop the connection). The weekly
 * refresh (.github/workflows/refresh-data.yml) sends those requests here and
 * this function fetches them from Cloudflare's network, passing the portal's
 * own status and body straight back so the pipeline's 403/429 retry ladders,
 * its circuit breaker and its detail-ban cooldowns behave exactly as they do
 * on a direct request.
 *
 * Who may call it: a GitHub Actions job of THIS repository, proven by a
 * GitHub-signed OIDC token (header X-Relay-Token). The job mints the token
 * itself (`id-token: write`), so nothing has to be configured anywhere: no
 * repository secret, no Pages variable. Optionally a static RELAY_TOKEN
 * Pages variable is accepted too, for runs outside Actions. Only the
 * allowlisted portal hostnames can be fetched; everything else is refused,
 * so a leaked URL is not an open proxy.
 *
 * Deploys with the site like every other Pages Function. Not wrapped in
 * edgeCached on purpose: every call must reach the portal.
 */
import { allowedRepo, verifyGithubToken } from '../_lib/github_oidc.js';

const ALLOWED_HOSTS = new Set([
  'inspections.myhealthdepartment.com',
  'www.southernnevadahealthdistrict.org',
  // Both drop TCP connections from GitHub's runners (ConnectTimeout on every
  // request, 2026-12-02 to 12-11) and answer at once from anywhere else:
  // Marion County Public Health's licence map (Indianapolis) and the
  // Oklahoma State Department of Health's inspection search.
  'hhcwebfood.hhcorp.org',
  'www.phin.state.ok.us',
  // Hosts that refused a cloud container (and some GitHub's runners) in the
  // coverage survey, tried through the relay on 2026-12-22 (Jordan's ask):
  // NE Tri-County WA's EnvisionConnect site, Franklin County OH's
  // decadeonline pages, Buncombe County NC's Tyler site and Florida
  // FDACS's food permit search.
  'econline.netchd.org',
  'www.decadeonline.com',
  'buncombe-nc.healthinspections.us',
  'foodpermit.fdacs.gov',
  'co.shasta.ca.us',
]);

// The audience the pipeline asks for (RELAY_OIDC_AUDIENCE in
// dinescores_pipeline.py — change both together). The token check itself
// is shared with the alert sender: functions/_lib/github_oidc.js.
const AUDIENCE = 'dinescores-portal-relay';

// Hop-by-hop and Cloudflare-added headers that must not be replayed upstream.
const STRIP_REQUEST_HEADERS = [
  'x-relay-token', 'host', 'cf-connecting-ip', 'cf-ipcountry', 'cf-ray',
  'cf-visitor', 'cf-worker', 'x-forwarded-for', 'x-forwarded-proto',
  'x-real-ip', 'connection', 'keep-alive', 'transfer-encoding', 'upgrade',
  'accept-encoding', 'cf-ew-via', 'cdn-loop',
];

const deny = (status, message) =>
  new Response(`${message}\n`, { status, headers: { 'content-type': 'text/plain', 'cache-control': 'no-store' } });

async function authorize(request, env) {
  const presented = request.headers.get('x-relay-token') || '';
  if (!presented) return 'missing X-Relay-Token';
  if (env.RELAY_TOKEN && presented === env.RELAY_TOKEN) return null;
  try {
    // An overridden repository name needs its own id (and drops the default
    // owner pin), so a rename can never silently pair a new name with an old id.
    const { repo, repoId, ownerId } = allowedRepo(env);
    if (!repoId) return 'relay misconfigured: RELAY_ALLOWED_REPO needs RELAY_ALLOWED_REPO_ID';
    await verifyGithubToken(presented, { audience: AUDIENCE, repo, repoId, ownerId });
    return null;
  } catch (e) {
    return `token rejected: ${e.message}`;
  }
}

export async function onRequest({ request, env }) {
  const denied = await authorize(request, env);
  if (denied) return deny(403, denied);

  const raw = new URL(request.url).searchParams.get('url');
  if (!raw) return deny(400, 'missing url parameter');
  let target;
  try {
    target = new URL(raw);
  } catch {
    return deny(400, 'malformed url parameter');
  }
  if (target.protocol !== 'https:') return deny(400, 'only https targets are allowed');
  if (!ALLOWED_HOSTS.has(target.hostname)) return deny(403, `host not allowed: ${target.hostname}`);

  const headers = new Headers(request.headers);
  for (const h of STRIP_REQUEST_HEADERS) headers.delete(h);

  const hasBody = !['GET', 'HEAD'].includes(request.method);
  const body = hasBody ? await request.arrayBuffer() : undefined;
  // Redirects are followed by hand, and only while they stay on the
  // allowlisted hosts over https: 'follow' would let an allowed host's
  // redirect carry the relay to any address on the internet.
  let upstream;
  let url = target;
  let method = request.method;
  for (let hop = 0; ; hop++) {
    try {
      upstream = await fetch(url.toString(), {
        method,
        headers,
        body: method === request.method ? body : undefined,
        redirect: 'manual',
      });
    } catch (e) {
      // 502 rather than a thrown error: the caller treats it as a failed
      // fetch and retries, which is the correct handling either way.
      return deny(502, `upstream fetch failed: ${e}`);
    }
    if (![301, 302, 303, 307, 308].includes(upstream.status)) break;
    const location = upstream.headers.get('location');
    if (!location || hop >= 3) return deny(502, 'upstream redirect not followed');
    let next;
    try {
      next = new URL(location, url);
    } catch {
      return deny(502, 'upstream redirect malformed');
    }
    if (next.protocol !== 'https:' || !ALLOWED_HOSTS.has(next.hostname)) {
      return deny(502, `upstream redirect to a host that is not allowed: ${next.hostname}`);
    }
    if (upstream.status === 303 || ((upstream.status === 301 || upstream.status === 302) && method === 'POST')) {
      method = 'GET';
    }
    url = next;
  }

  // Pass the portal's status through untouched. Cookies are dropped so one
  // caller's session never leaks to the next; the body is re-framed by the
  // runtime, so the upstream's encoding/length headers must go too.
  const out = new Headers(upstream.headers);
  for (const h of ['set-cookie', 'transfer-encoding', 'content-encoding', 'content-length']) out.delete(h);
  out.set('cache-control', 'no-store');
  out.set('x-relay-upstream-status', String(upstream.status));
  return new Response(upstream.body, { status: upstream.status, headers: out });
}
