#!/usr/bin/env bash
# scripts/load.sh — short load test against a running instance.
# Usage: ./scripts/load.sh [port] [requests] [concurrency]
# Prefers `hey`; falls back to `k6` with an embedded script.
set -euo pipefail

PORT="${1:-8821}"
N="${2:-200}"
C="${3:-20}"
URL="http://127.0.0.1:${PORT}/api/events"
BODY='{"id":1,"type":"edit","title":"Load","domain":"en.wikipedia.org"}'

if command -v hey >/dev/null 2>&1; then
	hey -z 10s -n "$N" -c "$C" -m POST -T application/json -d "$BODY" "$URL"
elif command -v k6 >/dev/null 2>&1; then
	SCRIPT="$(mktemp /tmp/k6-load-XXXXXX.js)"
	cat >"$SCRIPT" <<EOF
import http from "k6/http";
import { check } from "k6";
export const options = { vus: ${C}, duration: "10s" };
export default function () {
  const res = http.post("${URL}", '${BODY}', { headers: { "Content-Type": "application/json" } });
  check(res, { "202 accepted": (r) => r.status === 202 });
}
EOF
	k6 run "$SCRIPT"
	rm -f "$SCRIPT"
else
	echo "load: install hey (go install github.com/rakyll/hey@latest) or k6" >&2
	exit 1
fi