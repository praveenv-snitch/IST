// Snitch IST Engine - serves the HTML that ist_engine.py publishes to Workers KV (key "index.html").
// Optional password: `npx wrangler secret put SITE_PASSWORD` (any username, that password).
// On-time refresh: Cloudflare cron triggers (wrangler.toml, 11:00 + 15:00 IST) start the GitHub workflow,
// because GitHub's own schedule often runs late. Needs `npx wrangler secret put GH_TOKEN`
// (fine-grained token, this repo only, "Actions: Read and write") and GH_REPO = "owner/repo" in wrangler.toml [vars].
export default {
  async fetch(request, env) {
    const url = new URL(request.url);
    if (url.pathname !== "/" && url.pathname !== "/index.html") {
      return new Response("Not found", { status: 404 });
    }

    if (env.SITE_PASSWORD) {
      const auth = request.headers.get("Authorization") || "";
      let pass = "";
      if (auth.startsWith("Basic ")) {
        try { pass = atob(auth.slice(6)).split(":").slice(1).join(":"); } catch (e) { pass = ""; }
      }
      if (pass !== env.SITE_PASSWORD) {
        return new Response("Authentication required", {
          status: 401, headers: { "WWW-Authenticate": 'Basic realm="Snitch IST Engine", charset="UTF-8"' },
        });
      }
    }

    const html = await env.IST.get("index.html", { type: "stream" });
    if (!html) {
      return new Response("IST Engine has not been published yet - run ist_engine.py (or the GitHub Action).",
        { status: 503, headers: { "Content-Type": "text/plain; charset=utf-8" } });
    }
    return new Response(html, {
      headers: {
        "Content-Type": "text/html; charset=utf-8",
        "Cache-Control": "no-store",
        "X-Robots-Tag": "noindex, nofollow",
      },
    });
  },

  // Cron trigger -> GitHub workflow_dispatch (the workflow does the Snowflake pull + KV publish)
  async scheduled(event, env, ctx) {
    if (!env.GH_TOKEN || !env.GH_REPO) {
      console.log("IST refresh trigger skipped: GH_TOKEN secret or GH_REPO var not set");
      return;
    }
    const res = await fetch(`https://api.github.com/repos/${env.GH_REPO}/actions/workflows/refresh.yml/dispatches`, {
      method: "POST",
      headers: {
        "Authorization": "Bearer " + env.GH_TOKEN,
        "Accept": "application/vnd.github+json",
        "X-GitHub-Api-Version": "2022-11-28",
        "User-Agent": "istengine-worker",
      },
      body: JSON.stringify({ ref: env.GH_REF || "main", inputs: { refresh_only: "true" } }),
    });
    if (res.status !== 204) throw new Error(`workflow dispatch failed (${res.status}): ${await res.text()}`);
    console.log("IST refresh dispatched for cron", event.cron);
  },
};
