// REST + WebSocket client. All control goes through intents; no CAT strings in the browser.
let csrf = "";
export const setCsrf = (t) => { csrf = t; };

export async function api(path, method = "GET", body) {
  const r = await fetch(path, {
    method,
    credentials: "same-origin",
    headers: { "Content-Type": "application/json", "X-CSRF-Token": csrf },
    body: body ? JSON.stringify(body) : undefined,
  });
  const text = await r.text();
  let data = null;
  try { data = text ? JSON.parse(text) : null; } catch { /* plain-text error */ }
  if (!r.ok) throw new Error(data?.error || text || r.statusText);
  return data;
}

// A request whose body is raw bytes (a picture to transmit): the JSON helper above would stringify it.
export async function apiRaw(path, bytes, method = "POST") {
  const r = await fetch(path, { method, credentials: "same-origin", headers: { "Content-Type": "application/octet-stream", "X-CSRF-Token": csrf }, body: bytes });
  const text = await r.text();
  let data = null;
  try { data = text ? JSON.parse(text) : null; } catch { /* plain-text error */ }
  if (!r.ok) throw new Error(data?.error || text || r.statusText);
  return data;
}

export class RadioSocket {
  constructor(handlers) {
    this.h = handlers; this.n = 0; this.pending = new Map(); this.closed = false; this.retry = 1000;
    this.timer = null; this.probe = null; this.waiting = false; this.heard = 0;
    // Coming back to the page (or the network coming back): check the link now. A background tab's timers are slowed down, and a
    // connection that died while the computer slept can look open for a long time.
    const wake = () => { if (!document.hidden) this.wake(); };
    document.addEventListener("visibilitychange", wake);
    addEventListener("online", wake);
    addEventListener("pageshow", wake);
    this.connect();
  }
  connect() {
    clearTimeout(this.timer); this.waiting = false;
    const proto = location.protocol === "https:" ? "wss" : "ws";
    const ws = (this.ws = new WebSocket(`${proto}://${location.host}/ws`));
    const limit = setTimeout(() => { if (ws.readyState === 0) this.drop(ws); }, 10000);          // an attempt that never answers
    ws.onopen = () => { clearTimeout(limit); this.retry = 1000; this.h.onStatus?.(true); };
    ws.onmessage = (e) => {
      this.heard++;
      const m = JSON.parse(e.data);
      if (m.t === "ack") {
        const p = this.pending.get(m.id); this.pending.delete(m.id);
        if (p) m.ok ? p.resolve(m.result) : p.reject(new Error(m.error));
      } else this.h.onMessage?.(m);
    };
    ws.onclose = (e) => { clearTimeout(limit); this.lost(e); };
  }
  lost(e) {
    this.h.onStatus?.(false);
    for (const p of this.pending.values()) p.reject(new Error("disconnected"));
    this.pending.clear();
    if (e.code === 4401) { this.closed = true; return this.h.onAuthLost?.(); }
    if (e.code === 4403) { this.closed = true; return this.h.onKicked?.(e.reason); }
    if (!this.closed) { this.waiting = true; this.timer = setTimeout(() => this.connect(), (this.retry = Math.min(this.retry * 1.6, 8000))); }
  }
  // Give up on a socket without waiting for the browser to report it closed, and connect again at once.
  drop(ws) {
    if (this.ws !== ws || this.closed) return;
    ws.onopen = ws.onmessage = ws.onclose = null;
    ws.close();
    this.lost({ code: 1006 });
    this.connect();
  }
  wake() {
    if (this.closed) return;
    if (this.waiting) return this.connect();
    const ws = this.ws;
    if (ws.readyState !== 1 || this.probe) return;
    const before = this.heard;
    ws.send(JSON.stringify({ id: 0, type: "alive" }));          // with an id, so that the server replies
    this.probe = setTimeout(() => { this.probe = null; if (this.heard === before) this.drop(ws); }, 5000);
  }
  send(type, args = {}) {
    if (this.ws.readyState !== 1) return Promise.reject(new Error("not connected"));
    const id = ++this.n;
    return new Promise((resolve, reject) => {
      this.pending.set(id, { resolve, reject });
      this.ws.send(JSON.stringify({ id, type, ...args }));
    });
  }
  // fire-and-forget (heartbeats)
  ping(type) { if (this.ws.readyState === 1) this.ws.send(JSON.stringify({ type })); }
  close() { this.closed = true; this.ws.close(); }
}
