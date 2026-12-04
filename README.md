# mn-gate v2 — Xray-core VLESS-WS gate (Render free)

Data path: Cloudflare -> Render -> **Caddy** (:$PORT) -> **Xray-core** VLESS over WebSocket (path `/gate`, 127.0.0.1:10001). Both are Go binaries downloaded at build time by `setup.sh`.
`server.js` is control plane only (no proxy bytes): supervises caddy+xray, pulls active UUIDs from mn-db `/internal/users` every 20 s (Xray API adu/rmu),
reads per-user traffic from the Xray Stats API every 2 s, pushes it to D1 (`/internal/usage`), removes exhausted UUIDs and restarts Xray if an exhausted user keeps a live connection.
Caddy also serves `/healthz` and forwards `/api/*` and `/sub/*` to `API_URL`.

Render (Node runtime): Build `npm install` (postinstall runs setup.sh), Start `node server.js`. Docker runtime: use the Dockerfile.
Env: `METER_KEY` (secret), `API_URL`. Optional: `WS_PATH`, `METER_MS`, `SYNC_MS`, `KEEPALIVE_URL`.
