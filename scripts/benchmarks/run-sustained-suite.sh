#!/usr/bin/env bash
# Wave 6 (KA-6) Reproducible Sustained Multi-Regime Scientific Benchmark Harness.
# Integrates scripts/ka6_host_interference_sampler.py with scripts/benchmarks/sustained_scientific_runner.py.
# Supports --profile full (15-30 min sustained soak) and --profile verify (automated gate verification).
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
PROFILE="${MAGRATHEA_BENCH_PROFILE:-verify}"
ENDPOINT="${MAGRATHEA_S3_ENDPOINT:-http://127.0.0.1:8080}"
ACCESS_KEY="${MAGRATHEA_ACCESS_KEY:-admin}"
SECRET_KEY="${MAGRATHEA_SECRET_KEY:-change-me-local}"
SERVER_PID="${MAGRATHEA_SERVER_PID:-0}"
STORAGE_ROOT="${MAGRATHEA_STORAGE_ROOT:-}"
JSON_OUT="${1:-$ROOT/docs/benchmarks/sustained-benchmark-manifest.json}"
MD_OUT="${2:-$ROOT/docs/benchmarks/sustained-benchmark-report.md}"
INTERFERENCE_OUT="${3:-$ROOT/target/benchmarks/host-interference.tsv}"

mkdir -p "$(dirname "$JSON_OUT")" "$(dirname "$MD_OUT")" "$(dirname "$INTERFERENCE_OUT")"
STOP_FILE="$(dirname "$INTERFERENCE_OUT")/sampler.stop"
rm -f "$STOP_FILE"

python3 "$ROOT/scripts/ka6_host_interference_sampler.py" \
  --output "$INTERFERENCE_OUT" \
  --interval 2 \
  --stop-file "$STOP_FILE" &
SAMPLER_PID=$!
trap 'touch "$STOP_FILE" 2>/dev/null || true; wait "$SAMPLER_PID" 2>/dev/null || true' EXIT

if [[ "$PROFILE" == "full" ]]; then
  WINDOWS=15
  OPS_PER_WINDOW=2000
  COLD_OBJECTS=256
  CARD_STEPS="10000,100000,500000,1000000"
  POLICY_OPS=200
else
  WINDOWS=4
  OPS_PER_WINDOW=160
  COLD_OBJECTS=32
  CARD_STEPS="250,1000,2500"
  POLICY_OPS=24
fi

python3 "$ROOT/scripts/benchmarks/sustained_scientific_runner.py" \
  --endpoint "$ENDPOINT" \
  --access-key "$ACCESS_KEY" \
  --secret-key "$SECRET_KEY" \
  --server-pid "$SERVER_PID" \
  --storage-root "$STORAGE_ROOT" \
  --windows "$WINDOWS" \
  --ops-per-window "$OPS_PER_WINDOW" \
  --cold-objects "$COLD_OBJECTS" \
  --cardinality-steps "$CARD_STEPS" \
  --policy-ops "$POLICY_OPS" \
  --json-out "$JSON_OUT" \
  --markdown-out "$MD_OUT"

touch "$STOP_FILE"
wait "$SAMPLER_PID" || true
