// milad-net gate — VLESS over WebSocket (path /gate) for Render.com free web services.
// TLS is terminated by Render / Cloudflare; we listen on plain HTTP $PORT.
// Quotas live in Cloudflare D1 behind the "mn-db" worker (API_URL); /api/* and /sub/* are forwarded there.
'use strict';
const http = require('http');
const net = require('net');
const dgram = require('dgram');
const { WebSocketServer } = require('ws');

const PORT = Number(process.env.PORT) || 10000;
const API_URL = (process.env.API_URL || 'https://mn-db.miladkiani500.workers.dev').replace(/\/+$/, '');
const METER_KEY = process.env.METER_KEY || '';
const WS_PATH = process.env.WS_PATH || '/gate';
const FLUSH_MS = 5000;
const CACHE_MS = 30000;
const KEEPALIVE_URL = process.env.KEEPALIVE_URL || process.env.RENDER_EXTERNAL_URL || '';

/* ---------------- quota bookkeeping (in memory, synced to D1) ---------------- */
const users = new Map(); // uuid -> {quota, base, pending, at, conns:Set}

async function api(path, opts = {}) {
  const r = await fetch(API_URL + path, {
    ...opts,
    headers: { 'content-type': 'application/json', 'x-meter-key': METER_KEY, ...(opts.headers || {}) },
    signal: AbortSignal.timeout(10000),
  });
  return { status: r.status, body: await r.json().catch(() => ({})) };
}

async function getUser(uuid) {
  let u = users.get(uuid);
  if (u && Date.now() - u.at < CACHE_MS) return u;
  try {
    const { status, body } = await api('/internal/check/' + uuid);
    if (status === 404) { if (u) killUser(u); users.delete(uuid); return null; }
    if (!body.ok) return u || null;
    if (!u) { u = { quota: 0, base: 0, pending: 0, at: 0, conns: new Set() }; users.set(uuid, u); }
    u.quota = body.quota_bytes; u.base = Math.max(u.base, body.used_bytes); u.at = Date.now();
    return u;
  } catch (_) { return u || null; } // API unreachable: keep serving known users
}

function addUsage(u, n) {
  u.pending += n;
  if (u.base + u.pending >= u.quota) { flush(); killUser(u); return false; }
  return true;
}

function killUser(u) { for (const c of u.conns) c(); }

let flushing = false;
async function flush() {
  if (flushing) return;
  const items = [];
  for (const [uuid, u] of users) if (u.pending > 0) { items.push({ uuid, bytes: u.pending }); u.base += u.pending; u.pending = 0; }
  if (!items.length) return;
  flushing = true;
  try {
    const { body } = await api('/internal/usage', { method: 'POST', body: JSON.stringify({ items }) });
    for (const r of (body.items || [])) {
      const u = users.get(r.uuid);
      if (u) { u.base = Math.max(u.base, r.used_bytes); u.quota = r.quota_bytes; if (u.base >= u.quota) killUser(u); }
    }
  } catch (_) {
    for (const i of items) { const u = users.get(i.uuid); if (u) { u.base -= i.bytes; u.pending += i.bytes; } }
  } finally { flushing = false; }
}
setInterval(() => {
  flush();
  for (const [k, u] of users) if (!u.conns.size && !u.pending && Date.now() - u.at > 10 * CACHE_MS) users.delete(k);
}, FLUSH_MS).unref();

/* ---------------- VLESS ---------------- */
function uuidStr(a) {
  const h = Buffer.from(a).toString('hex');
  return `${h.slice(0, 8)}-${h.slice(8, 12)}-${h.slice(12, 16)}-${h.slice(16, 20)}-${h.slice(20)}`;
}

function parseVless(b) {
  if (b.length < 24) throw new Error('short header');
  const version = b[0];
  const uuid = uuidStr(b.subarray(1, 17));
  let i = 18 + b[17];
  const cmd = b[i++];
  if (cmd !== 1 && cmd !== 2) throw new Error('unsupported command');
  const port = b.readUInt16BE(i); i += 2;
  const atype = b[i++];
  let addr;
  if (atype === 1) { addr = Array.from(b.subarray(i, i + 4)).join('.'); i += 4; }
  else if (atype === 2) { const l = b[i++]; addr = b.subarray(i, i + l).toString(); i += l; }
  else if (atype === 3) {
    const p = []; for (let k = 0; k < 8; k++) p.push(b.readUInt16BE(i + 2 * k).toString(16));
    addr = p.join(':'); i += 16;
  } else throw new Error('bad address type');
  return { version, uuid, udp: cmd === 2, port, addr, rest: b.subarray(i) };
}

function decodeEarly(s) {
  if (!s) return null;
  try { const b = Buffer.from(s.replace(/-/g, '+').replace(/_/g, '/'), 'base64'); return b.length ? b : null; } catch (_) { return null; }
}

function handleWs(ws, req) {
  let state = 'new'; // new -> pending -> open -> closed
  let user = null, remote = null, udp = null, header = null;
  const queue = [];
  const close = () => {
    if (state === 'closed') return;
    state = 'closed';
    if (user) user.conns.delete(close);
    try { remote && remote.destroy(); } catch (_) {}
    try { udp && udp.close(); } catch (_) {}
    try { ws.terminate(); } catch (_) {}
  };
  ws.on('close', close);
  ws.on('error', close);

  const sendBack = (chunk) => {
    if (state === 'closed') return;
    if (!addUsage(user, chunk.length)) return;
    if (header) { chunk = Buffer.concat([header, chunk]); header = null; }
    if (ws.readyState === 1) ws.send(chunk);
  };

  const onData = async (data) => {
    const chunk = Buffer.isBuffer(data) ? data : Buffer.from(data);
    if (state === 'open') {
      if (!addUsage(user, chunk.length)) return;
      if (udp) return udp.feed(chunk);
      if (remote) { if (!remote.write(chunk)) { ws._socket && ws._socket.pause(); remote.once('drain', () => ws._socket && ws._socket.resume()); } }
      return;
    }
    if (state === 'pending') { queue.push(chunk); return; }
    if (state !== 'new') return;
    state = 'pending';
    let h;
    try { h = parseVless(chunk); } catch (_) { return close(); }
    user = await getUser(h.uuid);
    if (state === 'closed') return;
    if (!user || user.base + user.pending >= user.quota) return close();
    user.conns.add(close);
    header = Buffer.from([h.version, 0]);
    addUsage(user, chunk.length);

    if (h.udp) {
      if (h.port !== 53) return close();
      udp = dnsRelay(h.addr, sendBack, close);
      state = 'open';
      if (h.rest.length) udp.feed(h.rest);
      for (const q of queue.splice(0)) udp.feed(q);
      return;
    }
    remote = net.connect({ host: h.addr, port: h.port });
    remote.setNoDelay(true);
    remote.setTimeout(300000, close);
    remote.on('connect', () => {
      if (state === 'closed') return;
      state = 'open';
      if (h.rest.length) remote.write(h.rest);
      for (const q of queue.splice(0)) remote.write(q);
    });
    remote.on('data', (d) => {
      sendBack(d);
      if (ws.bufferedAmount > 4 * 1024 * 1024) { remote.pause(); const t = setInterval(() => { if (state === 'closed' || ws.bufferedAmount < 1024 * 1024) { clearInterval(t); remote.resume(); } }, 50); }
    });
    remote.on('end', close);
    remote.on('error', close);
    remote.on('close', close);
  };

  ws.on('message', (d) => { onData(d).catch(close); });
  const early = decodeEarly(req.headers['sec-websocket-protocol']);
  if (early) onData(early).catch(close);
}

// VLESS UDP (DNS only): stream of [len16][payload]
function dnsRelay(addr, sendBack, close) {
  const sock = dgram.createSocket(net.isIPv6(addr) ? 'udp6' : 'udp4');
  let buf = Buffer.alloc(0);
  sock.on('message', (msg) => { const l = Buffer.alloc(2); l.writeUInt16BE(msg.length); sendBack(Buffer.concat([l, msg])); });
  sock.on('error', close);
  return {
    feed(chunk) {
      buf = Buffer.concat([buf, chunk]);
      while (buf.length >= 2) {
        const len = buf.readUInt16BE(0);
        if (buf.length < 2 + len) break;
        sock.send(buf.subarray(2, 2 + len), 53, addr);
        buf = buf.subarray(2 + len);
      }
    },
    close() { try { sock.close(); } catch (_) {} },
  };
}

/* ---------------- HTTP: forward /api and /sub to the D1 worker ---------------- */
async function forward(req, res) {
  try {
    const body = ['GET', 'HEAD'].includes(req.method) ? undefined : await new Promise((ok, no) => {
      const parts = []; req.on('data', c => parts.push(c)); req.on('end', () => ok(Buffer.concat(parts))); req.on('error', no);
    });
    const headers = {};
    for (const k of ['content-type', 'x-admin-key', 'authorization', 'accept', 'user-agent']) if (req.headers[k]) headers[k] = req.headers[k];
    const r = await fetch(API_URL + req.url, { method: req.method, headers, body, signal: AbortSignal.timeout(20000) });
    const out = Buffer.from(await r.arrayBuffer());
    const h = { 'cache-control': 'no-store' };
    for (const k of ['content-type', 'profile-title', 'subscription-userinfo']) { const v = r.headers.get(k); if (v) h[k] = v; }
    res.writeHead(r.status, h); res.end(out);
  } catch (e) {
    res.writeHead(502, { 'content-type': 'application/json' }); res.end(JSON.stringify({ ok: false, error: 'upstream' }));
  }
}

const server = http.createServer((req, res) => {
  if (req.url.startsWith('/api/') || req.url.startsWith('/sub/')) return forward(req, res);
  if (req.url === '/healthz') { res.writeHead(200); return res.end('ok'); }
  res.writeHead(200, { 'content-type': 'text/html; charset=utf-8' });
  res.end('<!doctype html><meta charset="utf-8"><title>OK</title><p style="font-family:system-ui">OK</p>');
});
server.keepAliveTimeout = 65000;

const wss = new WebSocketServer({ noServer: true, perMessageDeflate: false, maxPayload: 16 * 1024 * 1024, handleProtocols: () => false });
server.on('upgrade', (req, socket, head) => {
  if (!req.url.startsWith(WS_PATH)) { socket.destroy(); return; }
  wss.handleUpgrade(req, socket, head, (ws) => handleWs(ws, req));
});

server.listen(PORT, () => console.log('listening on', PORT, 'api', API_URL, 'meter key', METER_KEY ? 'set' : 'MISSING'));

// keep the free instance awake (Render sleeps after 15 min without inbound traffic)
if (KEEPALIVE_URL) setInterval(() => { fetch(KEEPALIVE_URL.replace(/\/+$/, '') + '/healthz').catch(() => {}); }, 10 * 60 * 1000).unref();

process.on('SIGTERM', async () => { await flush().catch(() => {}); process.exit(0); });
process.on('uncaughtException', (e) => console.error('uncaught', e && e.message));
process.on('unhandledRejection', () => {});
