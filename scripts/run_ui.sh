#!/usr/bin/env bash
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
ROOT_DIR="$(cd "$SCRIPT_DIR/.." && pwd)"

FRONTEND_PORT="${FRONTEND_PORT:-8080}"
DASHBOARD_PORT="${DASHBOARD_PORT:-8090}"
GATEWAY_URL="${GATEWAY_URL:-}"
WS_URL="${WS_URL:-}"

if [[ -z "$WS_URL" && -n "$GATEWAY_URL" ]]; then
  WS_URL="${GATEWAY_URL/http:\/\//ws:\/\/}"
  WS_URL="${WS_URL/https:\/\//wss:\/\/}"
fi

PYTHON_CMD=""
if command -v python3 >/dev/null 2>&1; then
  PYTHON_CMD="python3"
elif command -v python >/dev/null 2>&1; then
  PYTHON_CMD="python"
else
  echo "python3/python is required to serve frontend and dashboard"
  exit 1
fi

cleanup() {
  if [[ -n "${FRONTEND_PID:-}" ]]; then
    kill "$FRONTEND_PID" >/dev/null 2>&1 || true
  fi
  if [[ -n "${DASHBOARD_PID:-}" ]]; then
    kill "$DASHBOARD_PID" >/dev/null 2>&1 || true
  fi
}

trap cleanup EXIT INT TERM

(
  cd "$ROOT_DIR/frontend"
  "$PYTHON_CMD" -m http.server "$FRONTEND_PORT" --bind 0.0.0.0
) >/tmp/miniraft-frontend.log 2>&1 &
FRONTEND_PID=$!

(
  cd "$ROOT_DIR/dashboard"
  "$PYTHON_CMD" -m http.server "$DASHBOARD_PORT" --bind 0.0.0.0
) >/tmp/miniraft-dashboard.log 2>&1 &
DASHBOARD_PID=$!

echo "Frontend running at:  http://localhost:${FRONTEND_PORT}"
echo "Dashboard running at: http://localhost:${DASHBOARD_PORT}"
echo ""

if [[ -n "$GATEWAY_URL" ]]; then
  echo "Use these URLs with your gateway:"
  if [[ -n "$WS_URL" ]]; then
    echo "Frontend:  http://localhost:${FRONTEND_PORT}/?api=${GATEWAY_URL}&ws=${WS_URL}"
  else
    echo "Frontend:  http://localhost:${FRONTEND_PORT}/?api=${GATEWAY_URL}"
  fi
  echo "Dashboard: http://localhost:${DASHBOARD_PORT}/?api=${GATEWAY_URL}"
else
  echo "Tip: set GATEWAY_URL to prefill the frontend/dashboard API endpoints."
  echo "Example: GATEWAY_URL=https://your-gateway.loca.lt ./scripts/run_ui.sh"
fi

echo ""
echo "Logs:"
echo "  /tmp/miniraft-frontend.log"
echo "  /tmp/miniraft-dashboard.log"
echo ""
echo "Press Ctrl+C to stop both servers."

wait