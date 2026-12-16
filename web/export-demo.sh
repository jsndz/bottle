#!/usr/bin/env bash
set -euo pipefail

# Refresh web/data/traces.json and web/data/snapshot.json from a live local Bottle run.
# Start Bottle with: sudo $(which go) run . --enable-proxy
# Apply the example: go run ./cmd/bottlectl apply -f example/app.json

BASE_URL="${1:-http://127.0.0.1:8080}"
OUT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/data" && pwd)"

mkdir -p "$OUT_DIR"
curl -fsS "${BASE_URL}/viz/traces" -o "${OUT_DIR}/traces.json"
curl -fsS "${BASE_URL}/viz/snapshot" -o "${OUT_DIR}/snapshot.json"
echo "Updated ${OUT_DIR}/traces.json and ${OUT_DIR}/snapshot.json from ${BASE_URL}"
