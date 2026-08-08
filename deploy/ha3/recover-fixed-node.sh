#!/usr/bin/env bash
set -euo pipefail

usage() {
  cat >&2 <<'EOF'
Usage: MAGRATHEA_RECOVERY_CONFIRM=<A|B|C> recover-fixed-node.sh <A|B|C>

Destroys and reconstructs exactly one fixed node volume. The surviving two-node
quorum must be healthy. Set the normal Compose S3 credential variables before
running because Docker Compose validates the complete deployment configuration.

Optional post-repair checksum proof:
  MAGRATHEA_RECOVERY_BUCKET=<bucket>
  MAGRATHEA_RECOVERY_KEY=<key>
  MAGRATHEA_RECOVERY_SHA256=<hex>
EOF
  exit 2
}

NODE="${1:-}"
[[ "$NODE" =~ ^[ABC]$ ]] || usage
[[ "${MAGRATHEA_RECOVERY_CONFIRM:-}" == "$NODE" ]] || {
  echo "Refusing destructive recovery: set MAGRATHEA_RECOVERY_CONFIRM=$NODE" >&2
  exit 2
}

command -v docker >/dev/null 2>&1 || { echo "docker is required" >&2; exit 2; }
command -v curl >/dev/null 2>&1 || { echo "curl is required" >&2; exit 2; }
command -v python3 >/dev/null 2>&1 || { echo "python3 is required" >&2; exit 2; }

declare -A SERVICE=( [A]=magrathea-a [B]=magrathea-b [C]=magrathea-c )
declare -A VOLUME=( [A]=magrathea-ha3-node-a [B]=magrathea-ha3-node-b [C]=magrathea-ha3-node-c )
declare -A ADMIN_PORT=( [A]=9101 [B]=9102 [C]=9103 )
declare -A ID=(
  [A]=11111111-1111-4111-8111-111111111111
  [B]=22222222-2222-4222-8222-222222222222
  [C]=33333333-3333-4333-8333-333333333333
)

COMPOSE=(docker compose -f docker-compose.yml)
service="${SERVICE[$NODE]}"
volume="${VOLUME[$NODE]}"
admin="http://127.0.0.1:${ADMIN_PORT[$NODE]}"

healthy_survivors=0
for candidate in A B C; do
  [[ "$candidate" == "$NODE" ]] && continue
  port="${ADMIN_PORT[$candidate]}"
  if curl --fail --silent --max-time 3 "http://127.0.0.1:$port/admin/health" >/dev/null; then
    healthy_survivors=$((healthy_survivors + 1))
  fi
done
[[ "$healthy_survivors" -eq 2 ]] || {
  echo "Both surviving Admin listeners must be healthy before destructive recovery" >&2
  exit 1
}

echo "Stopping fixed node $NODE with a graceful SIGTERM window..."
"${COMPOSE[@]}" stop --timeout 45 "$service"
"${COMPOSE[@]}" rm --force "$service"
"${COMPOSE[@]}" rm --force ha3-secrets-init

docker volume inspect "$volume" >/dev/null
echo "Deleting empty-replacement target volume $volume..."
docker volume rm "$volume"
docker volume create "$volume" >/dev/null
docker run --rm --network none --volume "$volume:/data" alpine:3.21 \
  sh -ec 'chown 10001:10001 /data && chmod 700 /data'

echo "Starting fixed identity ${ID[$NODE]} on an empty persistent root..."
"${COMPOSE[@]}" up --detach --no-deps "$service"

deadline=$((SECONDS + ${MAGRATHEA_RECOVERY_TIMEOUT_SECONDS:-300}))
while (( SECONDS < deadline )); do
  if payload="$(curl --fail --silent --max-time 3 "$admin/admin/backend-status" 2>/dev/null)"; then
    if printf '%s' "$payload" | python3 -c '
import json, sys
node, expected = sys.argv[1:3]
cluster = json.load(sys.stdin).get("cluster", {})
members = cluster.get("members", {})
repairs = cluster.get("repairs", {})
convergence = cluster.get("convergence", {})
ok = (
    cluster.get("localNodeId") == expected
    and cluster.get("quorum", {}).get("available") is True
    and members.get(node, {}).get("serving") is True
    and convergence.get("placementScanComplete") is True
    and repairs.get("backlog") == 0
    and cluster.get("degraded") is False
)
raise SystemExit(0 if ok else 1)
' "$NODE" "${ID[$NODE]}"; then
      break
    fi
  fi
  sleep 2
done

(( SECONDS < deadline )) || {
  echo "Node $NODE did not converge before the recovery deadline" >&2
  "${COMPOSE[@]}" logs --tail=200 "$service" >&2 || true
  exit 1
}

if [[ -n "${MAGRATHEA_RECOVERY_BUCKET:-}" || -n "${MAGRATHEA_RECOVERY_KEY:-}" \
      || -n "${MAGRATHEA_RECOVERY_SHA256:-}" ]]; then
  [[ -n "${MAGRATHEA_RECOVERY_BUCKET:-}" && -n "${MAGRATHEA_RECOVERY_KEY:-}" \
      && "${MAGRATHEA_RECOVERY_SHA256:-}" =~ ^[0-9a-fA-F]{64}$ ]] || {
    echo "Set bucket, key, and a 64-character SHA-256 together" >&2
    exit 2
  }
  command -v aws >/dev/null 2>&1 || { echo "aws CLI is required for checksum proof" >&2; exit 2; }
  tmp="$(mktemp)"
  trap 'rm -f "$tmp"' EXIT
  AWS_ACCESS_KEY_ID="$MAGRATHEA_S3_ACCESS_KEY" \
  AWS_SECRET_ACCESS_KEY="$MAGRATHEA_S3_SECRET_KEY" \
  AWS_CA_BUNDLE="${AWS_CA_BUNDLE:-$PWD/deploy/ha3/runtime/pki/ca/ca.crt}" \
  aws --endpoint-url "https://127.0.0.1:${MAGRATHEA_S3_PORT:-19443}" \
      s3api get-object --bucket "$MAGRATHEA_RECOVERY_BUCKET" \
      --key "$MAGRATHEA_RECOVERY_KEY" "$tmp" >/dev/null
  actual="$(sha256sum "$tmp" | awk '{print $1}')"
  [[ "${actual,,}" == "${MAGRATHEA_RECOVERY_SHA256,,}" ]] || {
    echo "Post-recovery checksum mismatch: expected $MAGRATHEA_RECOVERY_SHA256, got $actual" >&2
    exit 1
  }
fi

echo "Fixed node $NODE reconstructed from the surviving quorum; placement scan and repairs converged."
