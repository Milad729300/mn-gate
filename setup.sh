#!/bin/sh
# Build step (runs from "npm install" postinstall on Render's Node runtime, or from the Dockerfile).
# Downloads static Xray-core + Caddy binaries into ./bin. No Node code is in the data path.
set -e
XRAY_VER=${XRAY_VER:-v26.11.9}
CADDY_VER=${CADDY_VER:-2.11.9}
cd "$(dirname "$0")"; mkdir -p bin
case "$(uname -m)" in
  x86_64|amd64) XA=64; CA=amd64 ;;
  aarch64|arm64) XA=arm64-v8a; CA=arm64 ;;
  *) echo "unsupported arch $(uname -m)"; exit 1 ;;
esac
if [ ! -x bin/xray ] || ! bin/xray version | grep -q "${XRAY_VER#v}"; then
  echo "downloading xray $XRAY_VER ($XA)"
  curl -fsSL --retry 3 --connect-timeout 15 -m 180 -o /tmp/xray.zip "https://github.com/XTLS/Xray-core/releases/download/$XRAY_VER/Xray-linux-$XA.zip"
  (cd bin && rm -f xray && (command -v unzip >/dev/null && unzip -o -q /tmp/xray.zip xray geoip.dat || python3 -c "import zipfile;z=zipfile.ZipFile('/tmp/xray.zip');[z.extract(n) for n in ('xray','geoip.dat')]") && chmod +x xray)
fi
if [ ! -x bin/caddy ] || ! bin/caddy version | grep -q "$CADDY_VER"; then
  echo "downloading caddy $CADDY_VER ($CA)"
  curl -fsSL --retry 3 --connect-timeout 15 -m 180 "https://github.com/caddyserver/caddy/releases/download/v$CADDY_VER/caddy_${CADDY_VER}_linux_$CA.tar.gz" | tar -xz -C bin caddy
  chmod +x bin/caddy
fi
bin/xray version | head -1; bin/caddy version
