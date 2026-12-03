// OPTIONAL: sirf tab use karo jab AI Studio me "CORS error" aaye.
// Cloudflare Workers me naya Worker banao, ye code paste karo, Deploy karo.
// Phir index.html ke upar wale  window.__L2R={api:"..."}  me apna worker URL daalo
// (jaise https://l2r-api.tumhara-naam.workers.dev)

const UPSTREAM = "https://gbstudyselectionway.pages.dev";
// Yahan apni AI Studio app ka link/domain daalo (jahan se site khulti hai)
const ALLOWED = ["https://YOUR-APP-LINK.run.app"];

export default {
  async fetch(req) {
    const origin = req.headers.get("origin") || "";
    const ok = ALLOWED.includes(origin);
    const cors = {
      "access-control-allow-origin": ok ? origin : "null",
      "access-control-allow-methods": "GET,HEAD,OPTIONS",
      "access-control-allow-headers": "accept,range",
      "vary": "origin",
    };
    if (req.method === "OPTIONS") return new Response(null, { status: 204, headers: cors });
    if (!ok || (req.method !== "GET" && req.method !== "HEAD"))
      return new Response("Not found", { status: 404, headers: cors });

    const u = new URL(req.url);
    const r = await fetch(UPSTREAM + u.pathname + u.search, {
      headers: { accept: req.headers.get("accept") || "*/*", range: req.headers.get("range") || "" },
    });
    const h = new Headers(r.headers);
    Object.entries(cors).forEach(([k, v]) => h.set(k, v));
    h.set("cache-control", "no-store");
    return new Response(r.body, { status: r.status, headers: h });
  },
};
