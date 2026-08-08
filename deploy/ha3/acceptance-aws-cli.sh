#!/usr/bin/env bash
set -euo pipefail

for command in docker aws python3 sha256sum curl; do
  command -v "$command" >/dev/null 2>&1 || { echo "$command is required" >&2; exit 2; }
done
: "${MAGRATHEA_S3_ACCESS_KEY:?set MAGRATHEA_S3_ACCESS_KEY}"
: "${MAGRATHEA_S3_SECRET_KEY:?set MAGRATHEA_S3_SECRET_KEY}"

ROOT="${MAGRATHEA_HA3_ACCEPTANCE_ROOT:-target/ep10/production-ha}"
FIXTURES="$ROOT/fixtures"
EVIDENCE="$ROOT/evidence/aws-cli"
mkdir -p "$FIXTURES" "$EVIDENCE"
exec > >(tee "$EVIDENCE/acceptance.log") 2>&1

PORT="${MAGRATHEA_S3_PORT:-19443}"
ENDPOINT="https://127.0.0.1:$PORT"
CA="${AWS_CA_BUNDLE:-$PWD/deploy/ha3/runtime/pki/ca/ca.crt}"
export AWS_ACCESS_KEY_ID="$MAGRATHEA_S3_ACCESS_KEY"
export AWS_SECRET_ACCESS_KEY="$MAGRATHEA_S3_SECRET_KEY"
export AWS_DEFAULT_REGION="${AWS_DEFAULT_REGION:-us-east-1}"
export AWS_CA_BUNDLE="$CA"
export AWS_EC2_METADATA_DISABLED=true
COMPOSE_FILE="${MAGRATHEA_COMPOSE_FILE:-docker-compose.yml}"
COMPOSE=(docker compose -f "$COMPOSE_FILE")
ADMIN_A="${MAGRATHEA_ADMIN_PORT_A:-9101}"
ADMIN_B="${MAGRATHEA_ADMIN_PORT_B:-9102}"
ADMIN_C="${MAGRATHEA_ADMIN_PORT_C:-9103}"

aws_s3() {
  aws --endpoint-url "$ENDPOINT" --no-cli-pager --cli-connect-timeout 5 \
      --cli-read-timeout 300 s3api "$@"
}

generate_fixture() {
  local path="$1" size="$2" seed="$3"
  python3 - "$path" "$size" "$seed" <<'PY'
from pathlib import Path
import hashlib, sys
path, size, seed = Path(sys.argv[1]), int(sys.argv[2]), int(sys.argv[3])
path.parent.mkdir(parents=True, exist_ok=True)
h = hashlib.sha256()
with path.open('wb') as out:
    offset = 0
    while offset < size:
        n = min(65536, size - offset)
        block = bytes(((offset + i) * 31 + seed * 17) & 0xff for i in range(n))
        out.write(block); h.update(block); offset += n
path.with_suffix(path.suffix + '.sha256').write_text(h.hexdigest() + '\n')
PY
}

assert_checksum() {
  local expected_path="$1" actual_path="$2"
  local expected actual
  expected="$(sha256sum "$expected_path" | awk '{print $1}')"
  actual="$(sha256sum "$actual_path" | awk '{print $1}')"
  [[ "$expected" == "$actual" ]] || {
    echo "checksum mismatch: $expected_path=$expected $actual_path=$actual" >&2
    exit 1
  }
}

assert_tampered_crc64_rejected() {
  local bucket="$1" key="security/tampered-crc64.bin" status amz authorization
  python3 - "$MAGRATHEA_S3_ACCESS_KEY" "$MAGRATHEA_S3_SECRET_KEY" "$PORT" \
      "$bucket" "$key" > "$EVIDENCE/tampered-crc64.headers" <<'PY'
import datetime, hashlib, hmac, sys
access, secret, port, bucket, key = sys.argv[1:]
region, host, payload = "us-east-1", f"127.0.0.1:{port}", "STREAMING-UNSIGNED-PAYLOAD-TRAILER"
path = f"/{bucket}/{key}"
now = datetime.datetime.now(datetime.timezone.utc)
amz, day = now.strftime("%Y%m%dT%H%M%SZ"), now.strftime("%Y%m%d")
signed = "host;x-amz-content-sha256;x-amz-date"
canonical = f"PUT\n{path}\n\nhost:{host}\nx-amz-content-sha256:{payload}\nx-amz-date:{amz}\n\n{signed}\n{payload}"
scope = f"{day}/{region}/s3/aws4_request"
to_sign = f"AWS4-HMAC-SHA256\n{amz}\n{scope}\n{hashlib.sha256(canonical.encode()).hexdigest()}"
def hm(key_bytes, value):
    return hmac.new(key_bytes, value.encode(), hashlib.sha256).digest()
signing = hm(hm(hm(hm(("AWS4" + secret).encode(), day), region), "s3"), "aws4_request")
signature = hmac.new(signing, to_sign.encode(), hashlib.sha256).hexdigest()
print(amz)
print(f"AWS4-HMAC-SHA256 Credential={access}/{scope}, SignedHeaders={signed}, Signature={signature}")
PY
  printf '8\r\ntampered\r\n0\r\nx-amz-checksum-crc64nvme:AAAAAAAAAAA=\r\n\r\n' \
      > "$EVIDENCE/tampered-crc64.body"
  amz="$(head -n 1 "$EVIDENCE/tampered-crc64.headers")"
  authorization="$(tail -n 1 "$EVIDENCE/tampered-crc64.headers")"
  status="$(curl --silent --show-error --cacert "$CA" --output "$EVIDENCE/tampered-crc64.xml" \
      --write-out '%{http_code}' --request PUT "$ENDPOINT/$bucket/$key" \
      --header "Host: 127.0.0.1:$PORT" --header "x-amz-date: $amz" \
      --header 'x-amz-content-sha256: STREAMING-UNSIGNED-PAYLOAD-TRAILER' \
      --header 'Content-Encoding: aws-chunked' \
      --header 'x-amz-decoded-content-length: 8' \
      --header 'x-amz-trailer: x-amz-checksum-crc64nvme' \
      --header "Authorization: $authorization" \
      --data-binary "@$EVIDENCE/tampered-crc64.body")"
  [[ "$status" == 400 ]] && grep -Eq '<[Cc]ode>BadDigest</[Cc]ode>' \
      "$EVIDENCE/tampered-crc64.xml" || {
    echo "tampered CRC64NVME trailer did not fail as BadDigest" >&2; exit 1;
  }
  if aws_s3 head-object --bucket "$bucket" --key "$key" >/dev/null 2>&1; then
    echo "checksum-rejected object became visible" >&2; exit 1
  fi
}

admin_payload() {
  curl --fail --silent --max-time 4 "http://127.0.0.1:$1/admin/backend-status"
}

wait_converged() {
  local port="$1" expected="$2" deadline=$((SECONDS + ${MAGRATHEA_ACCEPTANCE_TIMEOUT_SECONDS:-300}))
  while (( SECONDS < deadline )); do
    if payload="$(admin_payload "$port" 2>/dev/null)" && printf '%s' "$payload" | python3 -c '
import json, sys
expected = sys.argv[1]
c = json.load(sys.stdin).get("cluster", {})
ok = (c.get("localNodeId") == expected
      and c.get("quorum", {}).get("available") is True
      and c.get("convergence", {}).get("placementScanComplete") is True
      and c.get("repairs", {}).get("backlog") == 0
      and c.get("degraded") is False)
raise SystemExit(0 if ok else 1)
' "$expected"; then
      printf '%s\n' "$payload" > "$EVIDENCE/admin-$port.json"
      return
    fi
    sleep 2
  done
  echo "Admin status on $port did not converge" >&2
  exit 1
}

wait_all() {
  wait_converged "$ADMIN_A" 11111111-1111-4111-8111-111111111111
  wait_converged "$ADMIN_B" 22222222-2222-4222-8222-222222222222
  wait_converged "$ADMIN_C" 33333333-3333-4333-8333-333333333333
}

service_for_request() {
  local marker="$1" line address ip service
  sleep 1
  line="$("${COMPOSE[@]}" logs --no-color --no-log-prefix s3-load-balancer \
      | grep -F "$marker" | tail -n 1)"
  address="$(printf '%s' "$line" | sed -n 's/.*upstream=\([^ ]*\).*/\1/p')"
  case "$address" in
    127.0.0.1:19001) printf '%s\n' magrathea-a; return ;;
    127.0.0.1:19002) printf '%s\n' magrathea-b; return ;;
    127.0.0.1:19003) printf '%s\n' magrathea-c; return ;;
  esac
  ip="${address%:*}"
  for service in magrathea-a magrathea-b magrathea-c; do
    candidate="$(docker inspect -f '{{range .NetworkSettings.Networks}}{{.IPAddress}}{{end}}' \
        "$("${COMPOSE[@]}" ps -q "$service")")"
    if [[ "$candidate" == "$ip" ]]; then
      printf '%s\n' "$service"
      return
    fi
  done
  echo "cannot map request marker $marker from NGINX line: $line" >&2
  exit 1
}

start_service() {
  local service="$1" container
  container="$("${COMPOSE[@]}" ps -aq "$service")"
  [[ -n "$container" ]] || { echo "missing container for $service" >&2; exit 1; }
  docker start "$container" >/dev/null
}

restart_and_wait() {
  local service="$1"
  start_service "$service"
  wait_all
}

generate_fixture "$FIXTURES/core-a.bin" 6291579 50
generate_fixture "$FIXTURES/core-b.bin" 7340189 51
generate_fixture "$FIXTURES/multipart-part-1.bin" 5242897 61
generate_fixture "$FIXTURES/multipart-part-2.bin" 5243003 62
generate_fixture "$FIXTURES/multipart-part-3.bin" 1048613 63
generate_fixture "$FIXTURES/recovery-segment-01.bin" 4194419 71
generate_fixture "$FIXTURES/recovery-segment-02.bin" 6291571 72
generate_fixture "$FIXTURES/recovery-segment-03.bin" 8388731 73

"${COMPOSE[@]}" ps > "$EVIDENCE/compose-ps-initial.txt"
wait_all

# REQ-CLUSTER-050: signed core lifecycle through one endpoint and one failed ingress.
echo "Starting REQ-CLUSTER-050 core lifecycle acceptance"
core_bucket=prod-ha-core-archive
core_a=customers/acme/2026/core-a.bin
core_b=customers/acme/2026/core-b.bin
aws_s3 create-bucket --bucket "$core_bucket" >/dev/null
core_a_etag="$(aws_s3 put-object --bucket "$core_bucket" --key "$core_a" \
    --body "$FIXTURES/core-a.bin" --query ETag --output text)"
head_size="$(aws_s3 head-object --bucket "$core_bucket" --key "$core_a" \
    --query ContentLength --output text)"
[[ "$head_size" == 6291579 ]]
aws_s3 list-objects-v2 --bucket "$core_bucket" --query 'Contents[].Key' --output text \
    | grep -Fx "$core_a"
aws_s3 get-object --bucket "$core_bucket" --key "$core_a" "$EVIDENCE/core-a-before.bin" >/dev/null
assert_checksum "$FIXTURES/core-a.bin" "$EVIDENCE/core-a-before.bin"
assert_tampered_crc64_rejected "$core_bucket"

failed_core_service="$(service_for_request "/$core_bucket/$core_a")"
echo "REQ-CLUSTER-050 stopping upload ingress $failed_core_service"
"${COMPOSE[@]}" stop --timeout 45 "$failed_core_service"
aws_s3 get-object --bucket "$core_bucket" --key "$core_a" "$EVIDENCE/core-a-during-loss.bin" >/dev/null
assert_checksum "$FIXTURES/core-a.bin" "$EVIDENCE/core-a-during-loss.bin"
core_b_etag="$(aws_s3 put-object --bucket "$core_bucket" --key "$core_b" \
    --body "$FIXTURES/core-b.bin" --query ETag --output text)"
restart_and_wait "$failed_core_service"

aws_s3 delete-object --bucket "$core_bucket" --key "$core_a" >/dev/null
if aws_s3 head-object --bucket "$core_bucket" --key "$core_a" >/dev/null 2>&1; then
  echo "deleted core object remained visible" >&2; exit 1
fi
listed="$(aws_s3 list-objects-v2 --bucket "$core_bucket" --query 'Contents[].Key' --output text)"
[[ "$listed" == "$core_b" ]]
"${COMPOSE[@]}" restart magrathea-a magrathea-b magrathea-c
wait_all
persisted_etag="$(aws_s3 head-object --bucket "$core_bucket" --key "$core_b" --query ETag --output text)"
[[ "$persisted_etag" == "$core_b_etag" ]]
aws_s3 get-object --bucket "$core_bucket" --key "$core_b" "$EVIDENCE/core-b-after-restart.bin" >/dev/null
assert_checksum "$FIXTURES/core-b.bin" "$EVIDENCE/core-b-after-restart.bin"

# A single-segment S3 request must never expose an HTML 500.
status_and_type="$(curl --silent --output "$EVIDENCE/single-segment.body" \
    --write-out '%{http_code} %{content_type}' --cacert "$CA" "$ENDPOINT/index.html")"
[[ "$status_and_type" == 403\ application/xml* \
    || "$status_and_type" == 404\ application/xml* ]]

# REQ-CLUSTER-051: cross-ingress multipart state and payload continuity.
echo "Starting REQ-CLUSTER-051 multipart continuity acceptance"
mp_bucket=prod-ha-multipart-archive
mp_key=exports/2026/quarterly-ledger.bin
aws_s3 create-bucket --bucket "$mp_bucket" >/dev/null
upload_id="$(aws_s3 create-multipart-upload --bucket "$mp_bucket" --key "$mp_key" \
    --query UploadId --output text)"
etag1="$(aws_s3 upload-part --bucket "$mp_bucket" --key "$mp_key" --upload-id "$upload_id" \
    --part-number 1 --body "$FIXTURES/multipart-part-1.bin" --query ETag --output text)"
etag2="$(aws_s3 upload-part --bucket "$mp_bucket" --key "$mp_key" --upload-id "$upload_id" \
    --part-number 2 --body "$FIXTURES/multipart-part-2.bin" --query ETag --output text)"
parts="$(aws_s3 list-parts --bucket "$mp_bucket" --key "$mp_key" --upload-id "$upload_id")"
printf '%s' "$parts" | python3 -c '
import json,sys
parts=json.load(sys.stdin)["Parts"]
assert [(p["PartNumber"],p["Size"]) for p in parts] == [(1,5242897),(2,5243003)]
'
failed_mp_service="$(service_for_request "partNumber=2")"
echo "REQ-CLUSTER-051 stopping part ingress $failed_mp_service"
"${COMPOSE[@]}" stop --timeout 45 "$failed_mp_service"
etag3="$(aws_s3 upload-part --bucket "$mp_bucket" --key "$mp_key" --upload-id "$upload_id" \
    --part-number 3 --body "$FIXTURES/multipart-part-3.bin" --query ETag --output text)"
python3 - "$EVIDENCE/complete.json" "$etag1" "$etag2" "$etag3" <<'PY'
import json,sys
json.dump({"Parts":[{"ETag":sys.argv[i+2],"PartNumber":i+1} for i in range(3)]},open(sys.argv[1],'w'))
PY
multipart_etag="$(aws_s3 complete-multipart-upload --bucket "$mp_bucket" --key "$mp_key" \
    --upload-id "$upload_id" --multipart-upload "file://$PWD/$EVIDENCE/complete.json" \
    --query ETag --output text)"
cat "$FIXTURES"/multipart-part-{1,2,3}.bin > "$EVIDENCE/multipart-expected.bin"
aws_s3 get-object --bucket "$mp_bucket" --key "$mp_key" "$EVIDENCE/multipart-actual.bin" >/dev/null
assert_checksum "$EVIDENCE/multipart-expected.bin" "$EVIDENCE/multipart-actual.bin"
[[ "$(aws_s3 head-object --bucket "$mp_bucket" --key "$mp_key" --query ETag --output text)" == "$multipart_etag" ]]
[[ "$(aws_s3 list-multipart-uploads --bucket "$mp_bucket" --query 'length(Uploads || `[]`)' --output text)" == 0 ]]
mp_list="$(aws_s3 list-objects-v2 --bucket "$mp_bucket" --query 'Contents[].Key' --output text)"
[[ "$mp_list" == "$mp_key" ]]
if aws_s3 get-object --bucket "$mp_bucket" \
    --key ".magrathea-internal/multipart/$upload_id/part-1" "$EVIDENCE/internal.bin" >/dev/null 2>&1; then
  echo "internal multipart part was publicly readable" >&2; exit 1
fi
if aws_s3 complete-multipart-upload --bucket "$mp_bucket" --key "$mp_key" \
    --upload-id "$upload_id" --multipart-upload "file://$PWD/$EVIDENCE/complete.json" >/dev/null 2>&1; then
  echo "repeated multipart completion unexpectedly succeeded" >&2; exit 1
fi
restart_and_wait "$failed_mp_service"
"${COMPOSE[@]}" restart magrathea-a magrathea-b magrathea-c
wait_all
[[ "$(aws_s3 head-object --bucket "$mp_bucket" --key "$mp_key" --query ETag --output text)" == "$multipart_etag" ]]
aws_s3 get-object --bucket "$mp_bucket" --key "$mp_key" "$EVIDENCE/multipart-after-restart.bin" >/dev/null
assert_checksum "$EVIDENCE/multipart-expected.bin" "$EVIDENCE/multipart-after-restart.bin"

# REQ-CLUSTER-052: destroy every B root, read through A/C, then reconstruct fixed B.
echo "Starting REQ-CLUSTER-052 empty-volume recovery acceptance"
recovery_bucket=prod-ha-recovery-archive
aws_s3 create-bucket --bucket "$recovery_bucket" >/dev/null
for part in 01 02 03; do
  aws_s3 put-object --bucket "$recovery_bucket" \
      --key "recovery/contracts/segment-$part.bin" \
      --body "$FIXTURES/recovery-segment-$part.bin" >/dev/null
done
wait_all
"${COMPOSE[@]}" stop --timeout 45 magrathea-b
"${COMPOSE[@]}" rm --force magrathea-b
"${COMPOSE[@]}" rm --force ha3-secrets-init
docker volume rm magrathea-ha3-node-b
docker volume create magrathea-ha3-node-b >/dev/null
docker run --rm --network none --volume magrathea-ha3-node-b:/data alpine:3.21 \
    sh -ec 'chown 10001:10001 /data && chmod 700 /data'
for part in 01 02 03; do
  aws_s3 get-object --bucket "$recovery_bucket" \
      --key "recovery/contracts/segment-$part.bin" "$EVIDENCE/recovery-$part-during-loss.bin" >/dev/null
  assert_checksum "$FIXTURES/recovery-segment-$part.bin" "$EVIDENCE/recovery-$part-during-loss.bin"
done
"${COMPOSE[@]}" up --detach --no-deps magrathea-b
wait_all

"${COMPOSE[@]}" stop --timeout 45 magrathea-b
if "${COMPOSE[@]}" run --rm --no-deps \
    -e MAGRATHEA_CLUSTER_NODE_ID=C magrathea-b > "$EVIDENCE/wrong-identity.log" 2>&1; then
  echo "rebuilt B accepted C identity" >&2; exit 1
fi
start_service magrathea-b
wait_all

"${COMPOSE[@]}" stop --timeout 45 magrathea-a
for part in 01 02 03; do
  etag="$(aws_s3 head-object --bucket "$recovery_bucket" \
      --key "recovery/contracts/segment-$part.bin" --query ETag --output text)"
  [[ -n "$etag" ]]
  aws_s3 get-object --bucket "$recovery_bucket" \
      --key "recovery/contracts/segment-$part.bin" "$EVIDENCE/recovery-$part-after-rebuild.bin" >/dev/null
  assert_checksum "$FIXTURES/recovery-segment-$part.bin" "$EVIDENCE/recovery-$part-after-rebuild.bin"
done
aws_s3 put-object --bucket "$recovery_bucket" --key recovery/contracts/post-rebuild.bin \
    --body "$FIXTURES/core-a.bin" >/dev/null
start_service magrathea-a
wait_all

"${COMPOSE[@]}" ps > "$EVIDENCE/compose-ps-final.txt"
"${COMPOSE[@]}" logs --no-color > "$EVIDENCE/compose.log"
for port in "$ADMIN_A" "$ADMIN_B" "$ADMIN_C"; do
  admin_payload "$port" > "$EVIDENCE/admin-$port-final.json"
done
cat > "$EVIDENCE/result.txt" <<EOF
requirements=REQ-CLUSTER-050,REQ-CLUSTER-051,REQ-CLUSTER-052
validationMode=packaged-ha-aws-cli
endpoint=$ENDPOINT
coreAETag=$core_a_etag
coreBETag=$core_b_etag
multipartETag=$multipart_etag
result=passed
EOF

echo "Fixed HA3 packaged AWS CLI acceptance passed for REQ-CLUSTER-050..052."
