// milad-net gate v2 — control plane only. Data path: Render/Cloudflare -> Caddy (Go) -> Xray-core VLESS-WS (Go).
// This process: supervises caddy + xray, syncs users (UUIDs) from the mn-db worker (D1), reads per-user traffic
// from the Xray Stats API (gRPC), pushes it to D1, and removes exhausted users. No proxy bytes pass through Node.
'use strict';
const { spawn, execFile } = require('child_process');
const fs = require('fs');
const path = require('path');
const http2 = require('http2');

const DIR = __dirname;
const BIN = path.join(DIR, 'bin');
const RUN = path.join(DIR, 'run');
const PORT = Number(process.env.PORT) || 10000;
const API_URL = (process.env.API_URL || 'https://mn-db.miladkiani500.workers.dev').replace(/\/+$/, '');
const METER_KEY = process.env.METER_KEY || '';
const WS_PATH = process.env.WS_PATH || '/gate';
const XRAY_PORT = Number(process.env.XRAY_PORT) || 10001;
const XAPI_PORT = Number(process.env.XRAY_API_PORT) || 10085;
const TAG = 'vless-ws';
const METER_MS = Number(process.env.METER_MS) || 2000;
const SYNC_MS = Number(process.env.SYNC_MS) || 20000;
const KEEPALIVE_URL = process.env.KEEPALIVE_URL || process.env.RENDER_EXTERNAL_URL || '';
const log = (...a) => console.log(new Date().toISOString().slice(11, 19), ...a);

fs.mkdirSync(RUN, { recursive: true });

/* ------------------------------ state ------------------------------ */
const live = new Map();   // uuid -> {quota, used}  users currently configured in xray
const pending = new Map(); // uuid -> bytes not yet pushed to D1
const cut = new Map();    // uuid -> polls with traffic after removal (exhausted but still connected)
let xray = null, caddy = null, stopping = false, xrayReady = false;

/* ------------------------------ helpers ------------------------------ */
async function api(p, opts = {}) {
  const r = await fetch(API_URL + p, {
    ...opts,
    headers: { 'content-type': 'application/json', 'x-meter-key': METER_KEY, ...(opts.headers || {}) },
    signal: AbortSignal.timeout(10000),
  });
  return { status: r.status, body: await r.json().catch(() => ({})) };
}

function xrayConfig(uuids) {
  return {
    log: { loglevel: 'warning', access: 'none', dnsLog: false },
    api: { tag: 'api', listen: '127.0.0.1:' + XAPI_PORT, services: ['HandlerService', 'StatsService'] },
    stats: {},
    policy: {
      levels: { 0: { handshake: 4, connIdle: 300, uplinkOnly: 1, downlinkOnly: 1, statsUserUplink: true, statsUserDownlink: true } },
      system: {},
    },
    dns: { servers: ['1.1.1.1', '8.8.8.8'], queryStrategy: 'UseIPv4' },
    inbounds: [{
      tag: TAG, listen: '127.0.0.1', port: XRAY_PORT, protocol: 'vless',
      settings: { clients: uuids.map(id => ({ id, email: id, level: 0 })), decryption: 'none' },
      streamSettings: { network: 'ws', wsSettings: { path: WS_PATH }, sockopt: { tcpNoDelay: true } },
    }],
    outbounds: [
      { tag: 'direct', protocol: 'freedom', settings: {}, streamSettings: { sockopt: { domainStrategy: 'UseIPv4', tcpNoDelay: true, tcpKeepAliveIdle: 60 } } },
      { tag: 'block', protocol: 'blackhole' },
    ],
    routing: {
      domainStrategy: 'AsIs',
      rules: [
        { type: 'field', ip: ['geoip:private'], outboundTag: 'block' },     // never reach Render's internal network
        { type: 'field', port: '25,465,587', outboundTag: 'block' },          // no SMTP abuse
      ],
    },
  };
}

function writeConfig() {
  const f = path.join(RUN, 'xray.json');
  fs.writeFileSync(f, JSON.stringify(xrayConfig([...live.keys()])));
  return f;
}

/* ------------------------------ processes ------------------------------ */
function startCaddy() {
  caddy = spawn(path.join(BIN, 'caddy'), ['run', '--config', path.join(DIR, 'Caddyfile'), '--adapter', 'caddyfile'], {
    env: { ...process.env, PORT: String(PORT), API_URL, WS_PATH, XRAY_PORT: String(XRAY_PORT), XDG_DATA_HOME: RUN, XDG_CONFIG_HOME: RUN, HOME: RUN },
    stdio: ['ignore', 'inherit', 'inherit'],
  });
  caddy.on('exit', (c) => { log('caddy exited', c); caddy = null; if (!stopping) setTimeout(startCaddy, 1000); });
}

function startXray() {
  const f = writeConfig();
  xrayReady = false;
  const p = spawn(path.join(BIN, 'xray'), ['run', '-c', f], { env: { ...process.env, XRAY_LOCATION_ASSET: BIN }, stdio: ['ignore', 'inherit', 'inherit'] });
  xray = p;
  p.on('exit', (c) => {
    log('xray exited', c);
    if (xray === p) { xray = null; xrayReady = false; if (!stopping) setTimeout(startXray, 1000); }
  });
  setTimeout(() => { if (xray === p) xrayReady = true; }, 800);
  log('xray started with', live.size, 'users');
}

async function restartXray(reason) {
  log('restarting xray:', reason);
  await meter().catch(() => {});
  const old = xray; xray = null; xrayReady = false;
  cut.clear();
  if (old) { old.removeAllListeners('exit'); old.kill('SIGTERM'); await new Promise(r => setTimeout(r, 300)); }
  startXray();
}

function xrayCli(args, timeout = 8000) {
  return new Promise((ok, no) => execFile(path.join(BIN, 'xray'), args, { timeout, env: { ...process.env, XRAY_LOCATION_ASSET: BIN } },
    (e, so, se) => e ? no(new Error((se || e.message).toString().slice(0, 300))) : ok(so)));
}

async function addUsers(ids) {
  for (let i = 0; i < ids.length; i += 200) {
    const chunk = ids.slice(i, i + 200);
    const f = path.join(RUN, 'adu.json');
    fs.writeFileSync(f, JSON.stringify({ inbounds: [{ tag: TAG, protocol: 'vless', port: XRAY_PORT, settings: { clients: chunk.map(id => ({ id, email: id, level: 0 })), decryption: 'none' } }] }));
    await xrayCli(['api', 'adu', '-s', '127.0.0.1:' + XAPI_PORT, f]);
  }
}
async function removeUsers(ids) {
  for (let i = 0; i < ids.length; i += 200) await xrayCli(['api', 'rmu', '-s', '127.0.0.1:' + XAPI_PORT, '-tag=' + TAG, ...ids.slice(i, i + 200)]);
}

/* ------------------------------ Xray stats over gRPC (h2c), hand-encoded protobuf ------------------------------ */
let h2 = null;
function h2conn() {
  if (h2 && !h2.closed && !h2.destroyed) return h2;
  h2 = http2.connect('http://127.0.0.1:' + XAPI_PORT);
  h2.on('error', () => { try { h2.destroy(); } catch (_) {} h2 = null; });
  h2.unref();
  return h2;
}
function pbString(field, s) { const b = Buffer.from(s); return Buffer.concat([Buffer.from([(field << 3) | 2]), varint(b.length), b]); }
function varint(n) { const o = []; n = BigInt(n); do { let b = Number(n & 0x7fn); n >>= 7n; if (n) b |= 0x80; o.push(b); } while (n); return Buffer.from(o); }
function readVarint(b, i) { let r = 0n, s = 0n; for (;;) { const x = b[i++]; r |= BigInt(x & 0x7f) << s; s += 7n; if (!(x & 0x80)) return [r, i]; } }
function parseStats(buf) { // QueryStatsResponse { repeated Stat stat = 1; } Stat { string name = 1; int64 value = 2; }
  const out = []; let i = 0;
  while (i < buf.length) {
    let tag; [tag, i] = readVarint(buf, i); const f = Number(tag >> 3n), wt = Number(tag & 7n);
    if (wt !== 2) { if (wt === 0) [, i] = readVarint(buf, i); else break; continue; }
    let len; [len, i] = readVarint(buf, i); const end = i + Number(len);
    if (f === 1) {
      let name = '', value = 0, j = i;
      while (j < end) {
        let t; [t, j] = readVarint(buf, j); const ff = Number(t >> 3n), ww = Number(t & 7n);
        if (ww === 2) { let l; [l, j] = readVarint(buf, j); if (ff === 1) name = buf.subarray(j, j + Number(l)).toString(); j += Number(l); }
        else if (ww === 0) { let v; [v, j] = readVarint(buf, j); if (ff === 2) value = Number(v); }
        else break;
      }
      out.push({ name, value });
    }
    i = end;
  }
  return out;
}
function queryStats(pattern, reset) {
  return new Promise((ok, no) => {
    const msg = Buffer.concat([pbString(1, pattern), reset ? Buffer.from([0x10, 1]) : Buffer.alloc(0)]);
    const frame = Buffer.alloc(5 + msg.length); frame.writeUInt32BE(msg.length, 1); msg.copy(frame, 5);
    let req;
    try {
      req = h2conn().request({ ':method': 'POST', ':path': '/xray.app.stats.command.StatsService/QueryStats', 'content-type': 'application/grpc', te: 'trailers' });
    } catch (e) { return no(e); }
    const parts = []; let status = null;
    req.setTimeout(5000, () => { req.close(); no(new Error('stats timeout')); });
    req.on('trailers', (t) => { status = t['grpc-status']; });
    req.on('response', (h) => { if (h['grpc-status'] !== undefined) status = h['grpc-status']; });
    req.on('data', (d) => parts.push(d));
    req.on('end', () => {
      if (status && status !== '0') return no(new Error('grpc-status ' + status));
      const b = Buffer.concat(parts); const msgs = []; let i = 0;
      while (i + 5 <= b.length) { const l = b.readUInt32BE(i + 1); msgs.push(b.subarray(i + 5, i + 5 + l)); i += 5 + l; }
      ok(msgs.length ? parseStats(msgs[0]) : []);
    });
    req.on('error', no);
    req.end(frame);
  });
}

/* ------------------------------ sync + metering ------------------------------ */
let syncing = false;
async function syncUsers() {
  if (syncing) return; syncing = true;
  try {
    const { status, body } = await api('/internal/users');
    if (status !== 200 || !body.ok) throw new Error('users ' + status);
    const want = new Map();
    for (const u of body.users || []) {
      const id = String(u.uuid).toLowerCase();
      if (/^[0-9a-f-]{36}$/.test(id) && u.used_bytes + (pending.get(id) || 0) < u.quota_bytes) want.set(id, { quota: u.quota_bytes, used: u.used_bytes });
    }
    const add = [...want.keys()].filter(id => !live.has(id));
    const del = [...live.keys()].filter(id => !want.has(id));
    for (const [id, v] of want) live.set(id, v);
    for (const id of del) live.delete(id);
    if (xray && xrayReady) {
      if (add.length) await addUsers(add).catch(e => log('adu failed', e.message));
      if (del.length) { await removeUsers(del).catch(e => log('rmu failed', e.message)); for (const id of del) cut.set(id, 0); }
    }
    if (add.length || del.length) log('sync: +' + add.length, '-' + del.length, '=', live.size);
    return true;
  } catch (e) { log('sync error', e.message); return false; } finally { syncing = false; }
}

let metering = false;
async function meter() {
  if (metering || !xray || !xrayReady) return; metering = true;
  try {
    const stats = await queryStats('user>>>', true);
    const seen = new Map();
    for (const s of stats) {
      const m = s.name.match(/^user>>>([0-9a-f-]{36})>>>traffic>>>(up|down)link$/);
      if (m && s.value > 0) seen.set(m[1], (seen.get(m[1]) || 0) + s.value);
    }
    let needRestart = false;
    for (const [id, n] of seen) {
      pending.set(id, (pending.get(id) || 0) + n);
      if (cut.has(id)) { const k = cut.get(id) + 1; cut.set(id, k); if (k >= 2) needRestart = true; } // restart after 2 polls (~4 s) with traffic post-removal
    }
    // local check first: cut immediately without waiting for D1
    const over = [];
    for (const [id, u] of live) if (u.used + (pending.get(id) || 0) >= u.quota) over.push(id);
    await push();
    for (const [id, u] of live) if (u.used >= u.quota && !over.includes(id)) over.push(id);
    if (over.length) {
      for (const id of over) { live.delete(id); cut.set(id, 0); }
      await removeUsers(over).catch(e => log('rmu failed', e.message));
      log('quota reached, removed', over.length);
    }
    for (const [id] of cut) if (!seen.has(id) && !over.includes(id)) cut.delete(id); // idle -> nothing to cut
    if (needRestart) await restartXray('exhausted user still connected');
  } catch (e) { if (!/ECONNREFUSED/.test(e.message)) log('meter error', e.message); } finally { metering = false; }
}

async function push() {
  const items = [...pending].filter(([, b]) => b > 0).slice(0, 200).map(([uuid, bytes]) => ({ uuid, bytes }));
  if (!items.length) return;
  for (const i of items) pending.delete(i.uuid);
  try {
    const { status, body } = await api('/internal/usage', { method: 'POST', body: JSON.stringify({ items }) });
    if (status !== 200 || !body.ok) throw new Error('usage ' + status);
    for (const r of body.items || []) { const u = live.get(r.uuid); if (u) { u.used = r.used_bytes; u.quota = r.quota_bytes; } }
  } catch (e) {
    for (const i of items) pending.set(i.uuid, (pending.get(i.uuid) || 0) + i.bytes); // retry next round
    log('push error', e.message);
  }
}

/* ------------------------------ main ------------------------------ */
(async () => {
  log('gate v2 (xray+caddy) port', PORT, 'api', API_URL, 'meter key', METER_KEY ? 'set' : 'MISSING');
  startCaddy();
  // first user list (bounded wait so a cold start never hangs)
  await Promise.race([syncUsers(), new Promise(r => setTimeout(r, 6000))]);
  startXray();
  setInterval(() => { meter(); }, METER_MS).unref();
  setInterval(() => { syncUsers(); }, SYNC_MS).unref();
  if (KEEPALIVE_URL) setInterval(() => { fetch(KEEPALIVE_URL.replace(/\/+$/, '') + '/healthz').catch(() => {}); }, 10 * 60 * 1000).unref();
  setInterval(() => {}, 1 << 30); // keep the event loop alive
})();

async function shutdown() {
  stopping = true;
  await meter().catch(() => {});
  await push().catch(() => {});
  try { xray && xray.kill('SIGTERM'); } catch (_) {}
  try { caddy && caddy.kill('SIGTERM'); } catch (_) {}
  process.exit(0);
}
process.on('SIGTERM', shutdown);
process.on('SIGINT', shutdown);
process.on('uncaughtException', (e) => log('uncaught', e && e.message));
process.on('unhandledRejection', (e) => log('unhandled', e && e.message));
