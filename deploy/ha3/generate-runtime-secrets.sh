#!/usr/bin/env bash
set -euo pipefail

ROOT="${1:-$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)/runtime}"
CA_DIR="$ROOT/pki/ca"
SECURITY_DIR="$ROOT/security"
umask 077
mkdir -p "$CA_DIR" "$SECURITY_DIR"

command -v openssl >/dev/null 2>&1 || {
  echo "openssl is required" >&2
  exit 2
}

CA_KEY="$CA_DIR/ca.key"
CA_CERT="$CA_DIR/ca.crt"
if [[ ! -s "$CA_KEY" || ! -s "$CA_CERT" ]]; then
  openssl req -x509 -newkey rsa:3072 -sha256 -nodes -days 3650 \
    -subj '/CN=Magrathea fixed HA3 internal CA' \
    -keyout "$CA_KEY" -out "$CA_CERT"
fi

issue_certificate() {
  local node="$1" identity="$2" service="$3" plane="$4"
  local node_dir="$ROOT/pki/nodes/$node"
  local key="$node_dir/$plane.key" csr="$node_dir/$plane.csr"
  local cert="$node_dir/$plane.crt" ext="$node_dir/$plane.ext"
  mkdir -p "$node_dir"
  if [[ -s "$key" && -s "$cert" ]]; then
    return
  fi
  cat > "$ext" <<EOF
basicConstraints=critical,CA:FALSE
keyUsage=critical,digitalSignature,keyEncipherment
extendedKeyUsage=serverAuth,clientAuth
subjectAltName=URI:urn:magrathea:node:$identity,DNS:$identity,DNS:$service,DNS:localhost,IP:127.0.0.1
EOF
  openssl req -new -newkey rsa:3072 -sha256 -nodes \
    -subj "/CN=Magrathea $node $plane" -keyout "$key" -out "$csr"
  openssl x509 -req -sha256 -days 825 -in "$csr" \
    -CA "$CA_CERT" -CAkey "$CA_KEY" -CAcreateserial \
    -extfile "$ext" -out "$cert"
  rm -f "$csr"
}

issue_certificate A 11111111-1111-4111-8111-111111111111 magrathea-a control
issue_certificate A 11111111-1111-4111-8111-111111111111 magrathea-a data
issue_certificate B 22222222-2222-4222-8222-222222222222 magrathea-b control
issue_certificate B 22222222-2222-4222-8222-222222222222 magrathea-b data
issue_certificate C 33333333-3333-4333-8333-333333333333 magrathea-c control
issue_certificate C 33333333-3333-4333-8333-333333333333 magrathea-c data

LB_DIR="$ROOT/pki/load-balancer"
mkdir -p "$LB_DIR"
if [[ ! -s "$LB_DIR/tls.key" || ! -s "$LB_DIR/tls.crt" ]]; then
  cat > "$LB_DIR/tls.ext" <<'EOF'
basicConstraints=critical,CA:FALSE
keyUsage=critical,digitalSignature,keyEncipherment
extendedKeyUsage=serverAuth
subjectAltName=DNS:localhost,DNS:s3-load-balancer,IP:127.0.0.1
EOF
  openssl req -new -newkey rsa:3072 -sha256 -nodes \
    -subj '/CN=Magrathea fixed HA3 S3 endpoint' \
    -keyout "$LB_DIR/tls.key" -out "$LB_DIR/tls.csr"
  openssl x509 -req -sha256 -days 825 -in "$LB_DIR/tls.csr" \
    -CA "$CA_CERT" -CAkey "$CA_KEY" -CAcreateserial \
    -extfile "$LB_DIR/tls.ext" -out "$LB_DIR/tls.crt"
  rm -f "$LB_DIR/tls.csr"
fi

MASTER_KEY="$SECURITY_DIR/s3-master.key"
if [[ ! -s "$MASTER_KEY" ]]; then
  openssl rand -base64 32 > "$MASTER_KEY"
fi

rm -f "$ROOT"/pki/nodes/*/*.ext "$LB_DIR/tls.ext"
chmod 600 "$CA_KEY" "$MASTER_KEY" "$ROOT"/pki/nodes/*/*.key "$LB_DIR/tls.key"
chmod 644 "$CA_CERT" "$ROOT"/pki/nodes/*/*.crt "$LB_DIR/tls.crt"

cat <<EOF
Generated fixed-HA3 runtime material beneath:
  $ROOT

Keep ca.key offline after certificate issuance. The node certificates and shared
S3 master key are deployment secrets and must not be committed.
EOF
