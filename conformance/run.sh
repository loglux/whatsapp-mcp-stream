#!/usr/bin/env bash
# Runs the official MCP conformance suite against this server.
# Needs `npm run build` and `npm ci --prefix conformance` first.
#   CONFORMANCE_URL  test an already running server instead of starting one
#   CONFORMANCE_BIN  use another copy of the suite (the weekly latest check)
#   CONFORMANCE_OUT  directory for the server log and per-check results
set -euo pipefail
cd "$(dirname "$0")/.."

bin=${CONFORMANCE_BIN:-$PWD/conformance/node_modules/.bin/conformance}
out=${CONFORMANCE_OUT:-$(mktemp -d)}
url=${CONFORMANCE_URL:-}
mkdir -p "$out"

if [ -z "$url" ]; then
  health=http://localhost:3001/healthz
  if curl -fs -m 2 -o /dev/null "$health"; then
    echo "Port 3001 is taken; set CONFORMANCE_URL to test that server." >&2
    exit 1
  fi
  data=$(mktemp -d)
  SESSION_DIR="$data/session" MEDIA_DIR="$data/media" \
    node --no-deprecation dist/index.js --http >"$out/server.log" 2>&1 &
  server=$!
  trap 'kill "$server" 2>/dev/null || true; wait "$server" 2>/dev/null || true; rm -rf "$data"' EXIT
  for _ in $(seq 60); do
    curl -fs -m 2 -o /dev/null "$health" && break
    sleep 1
  done
  curl -fsS -m 2 -o /dev/null "$health" || { cat "$out/server.log" >&2; exit 1; }
  url=http://localhost:3001/mcp
fi

status=0
for revision in 2025-11-25 2026-07-28; do
  echo "::group::MCP $revision"
  "$bin" server --url "$url" --requirements "$revision" \
    --expected-failures "conformance/expected-$revision.yml" \
    -o "$out/$revision" || status=1
  echo "::endgroup::"
done
echo "Results: $out"
exit $status
