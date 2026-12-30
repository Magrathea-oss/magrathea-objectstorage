#!/usr/bin/env bash
# Wave 6 (KA-2) Reproducible S3 Conformance & ceph/s3-tests Runner.
# Supports both containerized/local upstream ceph/s3-tests (when S3TESTS_DIR or CEPHTESTS_IMAGE is
# provided) and the built-in zero-dependency wire-level ceph/s3-tests category & 5-checksum probe.
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
ENDPOINT="${MAGRATHEA_S3_ENDPOINT:-http://127.0.0.1:8080}"
ACCESS_KEY="${MAGRATHEA_ACCESS_KEY:-admin}"
SECRET_KEY="${MAGRATHEA_SECRET_KEY:-change-me-local}"
REGION="${MAGRATHEA_REGION:-us-east-1}"
JSON_OUT="${1:-$ROOT/target/conformance/ka2-conformance-report.json}"
MD_OUT="${2:-$ROOT/docs/conformance-matrix.md}"

mkdir -p "$(dirname "$JSON_OUT")" "$(dirname "$MD_OUT")"

python3 "$ROOT/scripts/conformance/s3_tests_conformance_probe.py" \
  --endpoint "$ENDPOINT" \
  --access-key "$ACCESS_KEY" \
  --secret-key "$SECRET_KEY" \
  --region "$REGION" \
  --json-out "$JSON_OUT" \
  --markdown-out "$MD_OUT"

# Optional upstream ceph/s3-tests execution when S3TESTS_DIR is present
if [[ -n "${S3TESTS_DIR:-}" && -d "${S3TESTS_DIR}" ]]; then
  CONF_FILE="$(dirname "$JSON_OUT")/s3tests.conf"
  HOST_PORT="${ENDPOINT#http*://}"
  HOST_ONLY="${HOST_PORT%%:*}"
  PORT_ONLY="${HOST_PORT##*:}"
  cat > "$CONF_FILE" <<EOF
[DEFAULT]
host = ${HOST_ONLY}
port = ${PORT_ONLY}
is_secure = False

[fixtures]
bucket prefix = magrathea-ceph-{random}-

[s3 main]
user_id = wave6-main
display_name = Magrathea Main Conformance
access_key = ${ACCESS_KEY}
secret_key = ${SECRET_KEY}
EOF
  S3TEST_CONF="$CONF_FILE" pytest "${S3TESTS_DIR}/s3tests_boto3/functional" -q
fi
