/**
 * GitHub Actions OIDC tokens: proof that a request comes from a workflow of
 * THIS repository. The portal relay (functions/api/relay.js, audience
 * 'dinescores-portal-relay') and the alert sender
 * (functions/api/alerts/dispatch.js, audience 'dinescores-alerts') accept
 * them. The job mints the token itself (`id-token: write`), so nothing is
 * configured anywhere.
 *
 * The repository whose workflows may call: forks mint tokens with their own
 * `repository` claim, so this is what keeps the hop private. The numeric ids
 * are checked as well: names can be re-registered after an account rename or
 * deletion, ids cannot (GitHub's own guidance for OIDC subject checks).
 * Override both with RELAY_ALLOWED_REPO and RELAY_ALLOWED_REPO_ID if the
 * repository ever moves.
 */

export const GITHUB_ISSUER = 'https://token.actions.githubusercontent.com';
const GITHUB_JWKS_URL = `${GITHUB_ISSUER}/.well-known/jwks`;
export const DEFAULT_ALLOWED_REPO = 'jordanbmcgowen/DineScores';
export const DEFAULT_ALLOWED_REPO_ID = '1163315559';
export const DEFAULT_ALLOWED_OWNER_ID = '244274424';

let jwksCache = { keys: null, fetchedAt: 0 };

/** Forget the cached keys (tests). */
export function resetJwksCache() {
  jwksCache = { keys: null, fetchedAt: 0 };
}

async function githubKeys() {
  if (jwksCache.keys && Date.now() - jwksCache.fetchedAt < 6 * 3600 * 1000) return jwksCache.keys;
  const r = await fetch(GITHUB_JWKS_URL, { cf: { cacheTtl: 3600 } });
  if (!r.ok) throw new Error(`jwks ${r.status}`);
  const { keys } = await r.json();
  jwksCache = { keys, fetchedAt: Date.now() };
  return keys;
}

function b64urlDecode(s) {
  s = s.replace(/-/g, '+').replace(/_/g, '/');
  s += '='.repeat((4 - (s.length % 4)) % 4);
  const bin = atob(s);
  const out = new Uint8Array(bin.length);
  for (let i = 0; i < bin.length; i++) out[i] = bin.charCodeAt(i);
  return out;
}

/** The repository a token must name, from the env overrides. */
export function allowedRepo(env = {}) {
  const repo = env.RELAY_ALLOWED_REPO || DEFAULT_ALLOWED_REPO;
  const repoId = env.RELAY_ALLOWED_REPO_ID || (env.RELAY_ALLOWED_REPO ? '' : DEFAULT_ALLOWED_REPO_ID);
  const ownerId = env.RELAY_ALLOWED_REPO ? '' : DEFAULT_ALLOWED_OWNER_ID;
  return { repo, repoId, ownerId };
}

/**
 * Verify a GitHub Actions OIDC token: RS256 signature against GitHub's
 * published keys, issuer, audience, validity window, and the repository
 * claim. Returns the payload or throws.
 */
export async function verifyGithubToken(token, { audience, repo, repoId, ownerId }) {
  const parts = String(token || '').split('.');
  if (parts.length !== 3) throw new Error('malformed token');
  const header = JSON.parse(new TextDecoder().decode(b64urlDecode(parts[0])));
  const payload = JSON.parse(new TextDecoder().decode(b64urlDecode(parts[1])));
  if (header.alg !== 'RS256') throw new Error('unexpected alg');

  let keys = await githubKeys();
  let jwk = keys.find(k => k.kid === header.kid);
  if (!jwk) {
    // Key rotation: refetch once before giving up.
    resetJwksCache();
    keys = await githubKeys();
    jwk = keys.find(k => k.kid === header.kid);
    if (!jwk) throw new Error('unknown kid');
  }
  const key = await crypto.subtle.importKey(
    'jwk', jwk, { name: 'RSASSA-PKCS1-v1_5', hash: 'SHA-256' }, false, ['verify']);
  const ok = await crypto.subtle.verify(
    'RSASSA-PKCS1-v1_5', key, b64urlDecode(parts[2]),
    new TextEncoder().encode(`${parts[0]}.${parts[1]}`));
  if (!ok) throw new Error('bad signature');

  const now = Math.floor(Date.now() / 1000);
  if (payload.iss !== GITHUB_ISSUER) throw new Error('bad issuer');
  const aud = Array.isArray(payload.aud) ? payload.aud : [payload.aud];
  if (!audience || !aud.includes(audience)) throw new Error('bad audience');
  if (typeof payload.exp !== 'number' || payload.exp < now - 60) throw new Error('expired');
  if (typeof payload.nbf === 'number' && payload.nbf > now + 60) throw new Error('not yet valid');
  if ((payload.repository || '').toLowerCase() !== String(repo || '').toLowerCase()) {
    throw new Error('wrong repository');
  }
  // GitHub sends these claims as strings; compare as strings.
  if (!repoId || String(payload.repository_id ?? '') !== String(repoId)) {
    throw new Error('wrong repository id');
  }
  if (ownerId && String(payload.repository_owner_id ?? '') !== String(ownerId)) {
    throw new Error('wrong repository owner id');
  }
  return payload;
}
