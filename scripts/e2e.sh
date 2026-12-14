#!/usr/bin/env bash
# E2E proof vs the reference Node server: clone restless, build, run
# demo, run the Python e2e tests + demo against it.
set -euo pipefail
cd "$(dirname "$0")/.."
WORK="$(mktemp -d)"
trap 'kill ${DEMO_PID:-} 2>/dev/null || true; rm -rf "$WORK"' EXIT
git clone --depth 1 https://github.com/GeltraxGT/restless "$WORK/restless"
(cd "$WORK/restless" && npm ci && npm run build)
(cd "$WORK/restless" && npm run demo > "$WORK/demo.log" 2>&1) &
DEMO_PID=$!
for i in $(seq 1 50); do
  curl -sf http://127.0.0.1:4731/ >/dev/null && break || sleep 0.5
done
curl -sf http://127.0.0.1:4731/ >/dev/null || { cat "$WORK/demo.log"; exit 1; }
RESTLESS_E2E_URL=ws://127.0.0.1:4731/restless \
  PYTHONPATH=src python3 -m unittest tests.test_e2e -v
python3 examples/demo.py
