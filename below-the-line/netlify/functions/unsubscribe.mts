/**
 * Unsubscribe function.
 * Stores unsubscribed emails in Netlify Blobs; send_weekly_email.py skips them.
 *
 * GET  shows a confirm button and changes nothing. Corporate mail scanners
 *      (Safe Links, Mimecast) open every link in a message, and used to
 *      unsubscribe readers silently.
 * POST unsubscribes. Gmail and Yahoo send this directly for the
 *      List-Unsubscribe-Post one-click header (RFC 8058).
 *
 * Links carry sig = HMAC-SHA256(UNSUBSCRIBE_SECRET, lowercased email), first 32
 * hex chars, so nobody can unsubscribe an address they don't receive mail at.
 * Links in emails sent before signing existed have no sig; those still work
 * through the confirm button (a same-origin form POST).
 */
import { createHmac, timingSafeEqual } from "node:crypto";
import { getStore } from "@netlify/blobs";
import type { Config } from "@netlify/functions";

const SITE_ORIGIN = "https://mungbeans.io";

export function signEmail(secret: string, email: string): string {
  return createHmac("sha256", secret).update(email.toLowerCase().trim()).digest("hex").slice(0, 32);
}

function validSig(email: string, sig: string | null): boolean {
  const secret = Netlify.env.get("UNSUBSCRIBE_SECRET");
  if (!secret || !sig) return false;
  const expected = Buffer.from(signEmail(secret, email));
  const given = Buffer.from(sig);
  return expected.length === given.length && timingSafeEqual(expected, given);
}

function html(body: string, status = 200): Response {
  return new Response(body, {
    status,
    headers: { "Content-Type": "text/html; charset=utf-8", "Cache-Control": "no-store" },
  });
}

export default async (req: Request) => {
  const url = new URL(req.url);
  const email = (url.searchParams.get("email") || "").toLowerCase().trim();
  const sig = url.searchParams.get("sig");

  if (!email || !/^[^\s@]+@[^\s@]+\.[^\s@]+$/.test(email)) {
    return html(errorPage("No valid email address in this link."), 400);
  }

  if (req.method === "GET" || req.method === "HEAD") {
    return html(confirmPage(url.pathname + url.search));
  }

  if (req.method !== "POST") {
    return new Response("Method not allowed", { status: 405 });
  }

  // Signed links (new emails, one-click) are accepted from anywhere. Unsigned
  // links from older emails are accepted only from our own confirm form.
  const sameOriginForm = req.headers.get("origin") === SITE_ORIGIN;
  if (!validSig(email, sig) && !sameOriginForm) {
    return html(errorPage("This unsubscribe link isn't valid. Reply to any mungbeans.io email and we'll remove you."), 403);
  }

  const store = getStore("unsubscribes");
  await store.set(email, new Date().toISOString());

  const wantsHtml = (req.headers.get("accept") || "").includes("text/html");
  return wantsHtml ? html(successPage()) : Response.json({ ok: true });
};

export const config: Config = {
  path: "/.netlify/functions/unsubscribe",
};

const STYLE = `body { background: #0f0f1a; color: #e0e0e0; font-family: -apple-system, BlinkMacSystemFont, 'Segoe UI', Roboto, sans-serif; display: flex; justify-content: center; align-items: center; min-height: 100vh; margin: 0; }
    .box { text-align: center; max-width: 400px; padding: 40px; }
    h1 { color: #e2b714; font-family: monospace; font-size: 32px; }
    p { line-height: 1.6; color: #aaa; }
    a { color: #e2b714; }
    button { background: #e2b714; color: #0f0f1a; border: 0; border-radius: 4px; padding: 10px 18px; font-size: 15px; cursor: pointer; }`;

function escapeAttr(s: string): string {
  return s.replace(/&/g, "&amp;").replace(/"/g, "&quot;").replace(/</g, "&lt;");
}

function confirmPage(action: string): string {
  return `<!DOCTYPE html>
<html>
<head>
  <meta charset="utf-8">
  <meta name="viewport" content="width=device-width, initial-scale=1.0">
  <meta name="robots" content="noindex">
  <title>Unsubscribe — mungbeans.io</title>
  <style>${STYLE}</style>
</head>
<body>
  <div class="box">
    <h1>m</h1>
    <p>Stop the weekly mungbeans.io email?</p>
    <form method="post" action="${escapeAttr(action)}">
      <button type="submit">Unsubscribe</button>
    </form>
    <p style="font-size:14px;"><a href="https://mungbeans.io">← Back to mungbeans.io</a></p>
  </div>
</body>
</html>`;
}

function successPage(): string {
  return `<!DOCTYPE html>
<html>
<head>
  <meta charset="utf-8">
  <meta name="viewport" content="width=device-width, initial-scale=1.0">
  <title>Unsubscribed — mungbeans.io</title>
  <style>${STYLE}</style>
</head>
<body>
  <div class="box">
    <h1>m</h1>
    <p>You've been unsubscribed.</p>
    <p style="font-size:14px; color:#666;">You won't receive any more emails from mungbeans.io.</p>
    <p><a href="https://mungbeans.io">← Back to mungbeans.io</a></p>
  </div>
</body>
</html>`;
}

function errorPage(message: string): string {
  return `<!DOCTYPE html>
<html>
<head>
  <meta charset="utf-8">
  <title>Error — mungbeans.io</title>
  <style>${STYLE}</style>
</head>
<body>
  <div class="box">
    <p>${message}</p>
    <p><a href="https://mungbeans.io">← Back to mungbeans.io</a></p>
  </div>
</body>
</html>`;
}
