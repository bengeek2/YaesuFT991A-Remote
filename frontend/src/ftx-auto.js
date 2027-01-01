// FT8 / FT4 helpers for working more than one station: the queue of callers, Auto CQ and the search for a clear transmit frequency. No page and no network in here: the FT8 tab
// (components/ftx.js) tells the operator object what happened and it calls back with what to do next.
import { GRID, parseMessage } from "./ftx-qso.js";

// ------------------------------------------------------------------ distance
export function gridLatLon(grid) {
  const g = String(grid || "").toUpperCase();
  if (!GRID.test(g)) return null;
  const A = 65, lon = (g.charCodeAt(0) - A) * 20 + +g[2] * 2 - 180, lat = (g.charCodeAt(1) - A) * 10 + +g[3] - 90;
  if (g.length >= 6) return [lat + (g.charCodeAt(5) - A) / 24 + 1 / 48, lon + (g.charCodeAt(4) - A) / 12 + 1 / 24];
  return [lat + 0.5, lon + 1];
}

export function distanceKm(a, b) {
  const p = gridLatLon(a), q = gridLatLon(b);
  if (!p || !q) return null;
  const r = Math.PI / 180, h = Math.sin((q[0] - p[0]) * r / 2) ** 2 + Math.cos(p[0] * r) * Math.cos(q[0] * r) * Math.sin((q[1] - p[1]) * r / 2) ** 2;
  return 12742 * Math.asin(Math.min(1, Math.sqrt(h)));
}

// ------------------------------------------------------------------ queue
export const ORDERS = { first: "First heard", strong: "Strongest", weak: "Weakest", far: "Farthest", near: "Nearest" };
const STALE_S = 180;                                     // a station not heard calling for this long has gone
const DONE_S = 600;                                      // one just worked is not taken again for this long (unless it still wants our RR73)

export function createQueue(myGrid) {
  let list = [];
  const worked = new Map();                              // call -> when the contact was logged
  const gaveUp = new Map();                              // call -> when we stopped trying: not taken again for calling the same way
  const q = {
    get list() { return list; },
    has: (call) => list.some((e) => e.call === call),
    remove(call) { list = list.filter((e) => e.call !== call); },
    clear() { list = []; },
    giveUp(call, now) { gaveUp.set(call, now); q.remove(call); },
    markWorked(call, now) { worked.set(call, now); q.remove(call); },
    wasWorked: (call, now) => worked.has(call) && now - worked.get(call) < DONE_S,
    // a decode addressed to us: d = { text, snr, parity, f }
    add(d, now) {
      const m = parseMessage(d.text);
      if (!m.from || ["73", "rr73", "rrr", "text", "other", "cq"].includes(m.kind)) return false;
      if (q.wasWorked(m.from, now) && m.kind !== "rreport") return false;
      if (gaveUp.has(m.from) && now - gaveUp.get(m.from) < DONE_S && m.kind === "grid") return false;
      const old = list.find((e) => e.call === m.from);
      const grid = m.kind === "grid" ? m.payload.toUpperCase() : old?.grid || "";
      const e = { call: m.from, grid, km: distanceKm(myGrid(), grid), text: d.text, snr: d.snr, parity: d.parity, f: d.f, first: old ? old.first : now, heard: now };
      if (old) list[list.indexOf(old)] = e; else list.push(e);
      return true;
    },
    // any other decode: a queued station now calling somebody else (or CQ) is no longer waiting for us
    overheard(d, my) {
      const m = parseMessage(d.text);
      if (m.from && m.to !== my && (m.kind === "cq" || m.to)) q.remove(m.from);
    },
    prune(now) { list = list.filter((e) => now - e.heard <= STALE_S); },
    sorted(order) {
      const km = (e, none) => (e.km == null ? none : e.km);
      const by = { first: (a, b) => a.first - b.first, strong: (a, b) => b.snr - a.snr, weak: (a, b) => a.snr - b.snr,
        far: (a, b) => km(b, -1) - km(a, -1), near: (a, b) => km(a, 1e9) - km(b, 1e9) }[order] || (() => 0);
      return [...list].sort((a, b) => by(a, b) || a.first - b.first);
    },
  };
  return q;
}

// ------------------------------------------------------------------ operator
// host: { slotLen(), canRun() (transmit enabled and in control), autoNext(), order(), pendingActive(), work(entry), callCq(afterBreak), idle() }
export function createOperator(host, queue) {
  let engaged = "", autoCq = false, settleAt = 0, cqAt = 0;
  const slotEnd = (t, ahead) => (Math.floor(t / host.slotLen()) + ahead) * host.slotLen() + 0.3;
  function next(t, afterBreak = false) {
    settleAt = cqAt = 0;
    queue.prune(t);
    if (!host.canRun()) return;
    const e = (autoCq || host.autoNext()) ? queue.sorted(host.order())[0] : null;
    if (e) { engaged = e.call; queue.remove(e.call); host.work(e); }
    else if (autoCq) host.callCq(afterBreak);
    else host.idle();
  }
  const op = {
    get engaged() { return engaged; },
    get autoCq() { return autoCq; },
    get resumeAt() { return cqAt; },
    setAutoCq(on) { autoCq = !!on; cqAt = 0; },
    // a message was accepted by the Pi
    sent(text) {
      const m = parseMessage(text);
      settleAt = cqAt = 0;
      engaged = m.kind === "cq" ? "" : m.to || "";
      if (engaged) queue.remove(engaged);
    },
    // the contact in hand is over (logged or not)
    finished(t) { if (engaged) { engaged = ""; next(t); } },
    // the Pi has sent the message as often as it was told to, without anything new from us
    exhausted(t) {
      if (engaged) settleAt = slotEnd(t, 2);                      // let their next slot be decoded first: they may repeat their last message
      else if (autoCq) cqAt = slotEnd(t, 3);                      // listen through one slot of each parity before calling again
    },
    // one batch of decodes of one slot: heard() queues the callers, then (after the contact logic has seen the station in hand) kick() takes one up if nobody is being worked
    heard(items, parity, my, t) {
      for (const it of items) {
        const m = parseMessage(it.text);
        if (m.to === my) { if (m.from !== engaged) queue.add({ text: it.text, snr: it.snr, parity, f: it.f }, t); }
        else queue.overheard(it, my);
      }
      queue.prune(t);
    },
    kick(t) { if (!engaged && queue.list.length && (autoCq || host.autoNext()) && host.canRun()) next(t); },
    take(call, t) {                                               // the operator picked one from the queue
      const e = queue.list.find((x) => x.call === call);
      if (!e) return;
      settleAt = cqAt = 0; engaged = e.call; queue.remove(e.call); host.work(e);
    },
    tick(t) {
      if (settleAt && t >= settleAt) { settleAt = 0; if (!host.pendingActive()) { queue.giveUp(engaged, t); engaged = ""; next(t); } }
      else if (cqAt && t >= cqAt) next(t, true);              // the listening break is over
    },
    stop() { engaged = ""; autoCq = false; settleAt = cqAt = 0; },
  };
  return op;
}

// ------------------------------------------------------------------ what was in use
// Which 50 Hz segments (60 of them, 0..3000 Hz) carried a signal in one slot's waterfall rows, decoded or not. Each segment takes the loudest of its four columns in every row,
// averaged over the slot: noise alone comes to about 18 and stays under 24, a signal of -19 dB is about 33. (30 gave false alarms on the air.)
export const BUSY_LEVEL = 33;
export function busySegments(rows) {
  return Array.from({ length: 60 }, (_, s) => {
    let sum = 0;
    for (const r of rows) sum += Math.max(r[4 * s], r[4 * s + 1], r[4 * s + 2], r[4 * s + 3]);
    return rows.length > 0 && sum / rows.length >= BUSY_LEVEL;
  });
}

// ------------------------------------------------------------------ clear frequency
// rows: recent waterfall rows (Uint8Array of 240 columns, 12.5 Hz each, 0 = noise floor, 6 per dB) heard in slots of OUR transmit parity, grouped per slot: [[row, ...], ...]
// decodes: audio frequencies of stations decoded in those slots. mine / other: busySegments of the last slot of our parity (yellow) and of the other one (blue). Returns { f, busy } (busy = the level found in the gap) or null when nothing has been heard yet.
export function suggestFrequency(slotRows, decodes, width, mine = [], other = []) {
  if (!slotRows.length && !decodes.length) return null;
  const COL = 12.5, level = new Float64Array(240);
  for (const rows of slotRows) {                                  // the average over each slot, and the busiest slot of each column
    for (let c = 0; c < 240; c++) {
      let s = 0;
      for (const r of rows) s += r[c];
      level[c] = Math.max(level[c], rows.length ? s / rows.length : 0);
    }
  }
  for (const f of decodes) for (let c = Math.max(0, Math.floor((f - 5) / COL)); c <= Math.min(239, Math.floor((f + width + 5) / COL)); c++) level[c] = Math.max(level[c], 128);
  const GUARD = 25, LOW = 200, QUIET = 30, HIGH_HZ = 2400;          // QUIET: a gap at or under this level is open; among open gaps the lowest wins
  let best = null;
  for (let f = LOW; f <= 2700 - width; f += 10) {
    let peak = 0, sum = 0, n = 0;
    for (let c = Math.floor((f - GUARD) / COL); c <= Math.floor((f + width + GUARD) / COL); c++) { peak = Math.max(peak, level[c]); sum += level[c]; n++; }
    // Below HIGH_HZ first: the lowest clear gap, else the lowest blue one (in use only in the other slots). Above it only when there is neither, clear before blue again.
    // With nothing open: the quietest, still leaning low (1000 Hz higher counts as 10 levels, under 2 dB, busier).
    const used = (segments) => { for (let k = Math.floor(f / 50); k <= Math.floor((f + width - 1) / 50); k++) if (segments[k]) return true; return false; };
    const tier = (f + width > HIGH_HZ ? 2 : 0) + (used(other) ? 1 : 0);
    const score = peak <= QUIET && !used(mine) ? tier * 1e4 + f : 1e6 + peak + sum / n + (f - LOW) / 100;
    if (!best || score < best.score) best = { f, busy: Math.round(peak), score };
  }
  return { f: best.f, busy: best.busy };
}
