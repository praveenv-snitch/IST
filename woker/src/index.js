// Snitch IST Engine - serves the HTML that ist_engine.py publishes to Workers KV (key "index.html").
// Optional password: `npx wrangler secret put SITE_PASSWORD` (any username, that password).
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
};
