/**
 * POST /api/alerts/dispatch: send the grade-change e-mails due
 * (functions/_lib/alerts.js, dispatchAlerts). Called by
 * .github/workflows/send-alerts.yml after each refresh and once a day, with
 * a GitHub Actions OIDC token of this repository (audience
 * 'dinescores-alerts', header X-Alerts-Token; functions/_lib/github_oidc.js),
 * so the addresses never leave Cloudflare and nothing is configured. Answers
 * counts only: the repository and its run logs are public.
 */
import { allowedRepo, verifyGithubToken } from '../../_lib/github_oidc.js';
import { dispatchAlerts, withTables } from '../../_lib/alerts.js';
import { dispatchAreas } from '../../_lib/alert_areas.js';

export const ALERTS_AUDIENCE = 'dinescores-alerts';

const json = (status, data) => new Response(JSON.stringify(data), {
  status, headers: { 'Content-Type': 'application/json; charset=utf-8', 'Cache-Control': 'no-store' },
});

export async function authorize(request, env) {
  const presented = request.headers.get('x-alerts-token') || '';
  if (!presented) return 'missing X-Alerts-Token';
  try {
    const { repo, repoId, ownerId } = allowedRepo(env);
    if (!repoId) return 'misconfigured: RELAY_ALLOWED_REPO needs RELAY_ALLOWED_REPO_ID';
    await verifyGithubToken(presented, { audience: ALERTS_AUDIENCE, repo, repoId, ownerId });
    return null;
  } catch (e) {
    return `token rejected: ${e.message}`;
  }
}

export async function onRequest({ request, env }) {
  if (request.method !== 'POST') return json(405, { error: 'POST only' });
  const denied = await authorize(request, env);
  if (denied) return json(403, { error: denied });
  if (!env.DB) return json(503, { error: 'no database' });
  try {
    const counts = await withTables(env.DB, () => dispatchAlerts(env, env.DB));
    // the weekly area e-mails; a failure there never loses the grade alerts' counts
    try {
      Object.assign(counts, await dispatchAreas(env, env.DB));
      counts.remaining += counts.area_remaining;
      counts.capped = counts.capped || counts.area_capped;
    } catch (e) {
      console.error('area dispatch failed:', String(e && e.message || e).split('\n')[0].slice(0, 200));
      counts.area_error = true;
    }
    return json(200, counts);
  } catch (e) {
    console.error('alert dispatch failed:', String(e && e.message || e).split('\n')[0].slice(0, 200));
    return json(503, { error: 'dispatch failed' });
  }
}
