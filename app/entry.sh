#!/bin/bash
# Render free web service entrypoint: unpack the private watcher code (secret file), keep sb_cloud alive, self-ping to avoid the 15-min idle spin-down.
export PORT=${PORT:-10000}
mkdir -p /workspace && [ -f /etc/secrets/code.b64 ] && base64 -d /etc/secrets/code.b64 | tar xz -C /workspace --strip-components=1 2>/dev/null
ls /workspace > /tmp/ws.txt
( while true; do sleep 480; [ -n "$RENDER_EXTERNAL_URL" ] && curl -s -m 30 "$RENDER_EXTERNAL_URL/health" >/dev/null 2>&1; done ) &
while true; do
  python3 -u /app/sb_cloud.py
  echo "$(date '+%F %T') sb_cloud exited rc=$? -> restart in 2 s"; sleep 2
done
