#!/usr/bin/env bash
set -euo pipefail

if [[ -z "${GATEWAY_URL:-}" && -f ".env" ]]; then
  GATEWAY_URL="$(grep -E '^GATEWAY_URL=' .env | head -n1 | cut -d '=' -f2-)"
fi
GATEWAY_URL="${GATEWAY_URL:-}"
if [[ -z "$GATEWAY_URL" ]]; then
  echo "GATEWAY_URL is required (set env var or add GATEWAY_URL in .env)"
  exit 1
fi
REPLICA_URLS_RAW="${REPLICA_URLS:-http://localhost:5001,http://localhost:5002,http://localhost:5003}"
IFS=',' read -r -a REPLICA_URLS <<< "$REPLICA_URLS_RAW"

echo "Leader:"
curl -s "$GATEWAY_URL/leader"
echo ""

echo "Replica status summary:"
for url in "${REPLICA_URLS[@]}"; do
  echo "-- $url --"
  curl -s "$url/status" || echo "unreachable"
  echo ""
done

echo "Committed log count:"
curl -s "$GATEWAY_URL/committed-log" | sed -n 's/.*"count":\([0-9][0-9]*\).*/count=\1/p'

echo "Gateway connect/disconnect in last 60s:"
if command -v docker >/dev/null 2>&1 && docker ps --format '{{.Names}}' | grep -qx 'gateway'; then
  echo -n "connected="
  docker logs gateway --since 60s 2>&1 | grep -c 'client connected' || true
  echo -n "disconnected="
  docker logs gateway --since 60s 2>&1 | grep -c 'client disconnected' || true
else
  echo "connected=n/a"
  echo "disconnected=n/a"
fi
