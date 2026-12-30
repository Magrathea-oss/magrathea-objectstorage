#!/usr/bin/env bash
# Builds a deterministic, air-gapped offline installation bundle (airgap-install.tar.zst)
# containing the native server binary (when built), unified `magrathea` native CLI (when built),
# portable JVM fallback JARs, YAML storage policy/device/disk-set catalogs, systemd unit
# (Raspberry Pi / Linux NAS ready), Helm chart, Grafana dashboard, and SHA-256 verification manifest.
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
OUT_DIR="${1:-$ROOT/target/airgap}"
STAGE="$OUT_DIR/magrathea-airgap-bundle"
ARCHIVE="$OUT_DIR/airgap-install.tar.zst"

rm -rf "$STAGE" "$ARCHIVE" "$ARCHIVE.sha256"
mkdir -p "$STAGE/bin" "$STAGE/lib" \
  "$STAGE/config/storage-policies" \
  "$STAGE/config/storage-devices" \
  "$STAGE/config/disk-sets" \
  "$STAGE/deploy"

if [[ -x "$ROOT/bootstrap-application/target/magrathea-objectstorage" ]]; then
  cp "$ROOT/bootstrap-application/target/magrathea-objectstorage" "$STAGE/bin/magrathea-objectstorage"
  chmod +x "$STAGE/bin/magrathea-objectstorage"
fi
if [[ -f "$ROOT/bootstrap-application/target/bootstrap-application-0.3.0-SNAPSHOT.jar" ]]; then
  cp "$ROOT/bootstrap-application/target/bootstrap-application-0.3.0-SNAPSHOT.jar" "$STAGE/lib/magrathea-objectstorage.jar"
fi
if [[ -x "$ROOT/magrathea-cli/target/magrathea" ]]; then
  cp "$ROOT/magrathea-cli/target/magrathea" "$STAGE/bin/magrathea"
  chmod +x "$STAGE/bin/magrathea"
else
  cp "$ROOT/scripts/magrathea" "$STAGE/bin/magrathea"
  chmod +x "$STAGE/bin/magrathea"
fi
if [[ -f "$ROOT/magrathea-cli/target/magrathea-cli-0.3.0-SNAPSHOT.jar" ]]; then
  cp "$ROOT/magrathea-cli/target/magrathea-cli-0.3.0-SNAPSHOT.jar" "$STAGE/lib/magrathea-cli.jar"
fi

cp "$ROOT"/storage-engine-reactive-infrastructure/src/main/resources/storage-policies/*.yaml "$STAGE/config/storage-policies/"
cp "$ROOT"/storage-engine-reactive-infrastructure/src/main/resources/storage-devices/*.yaml "$STAGE/config/storage-devices/"
cp "$ROOT"/storage-engine-reactive-infrastructure/src/main/resources/disk-sets/*.yaml "$STAGE/config/disk-sets/"

cp -R "$ROOT/deploy/helm" "$STAGE/deploy/"
cp -R "$ROOT/deploy/grafana" "$STAGE/deploy/"
if [[ -d "$ROOT/deploy/systemd" ]]; then
  cp -R "$ROOT/deploy/systemd" "$STAGE/deploy/"
fi

cat > "$STAGE/install-airgap.sh" <<'EOF'
#!/usr/bin/env bash
set -euo pipefail
BUNDLE_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
(cd "$BUNDLE_DIR" && sha256sum -c SHA256SUMS)
INSTALL_PREFIX="${INSTALL_PREFIX:-/opt/magrathea-objectstorage}"
mkdir -p "$INSTALL_PREFIX"
cp -R "$BUNDLE_DIR"/* "$INSTALL_PREFIX/"
echo "Installed verified air-gapped Magrathea Object Storage bundle into $INSTALL_PREFIX"
if [[ -x "$INSTALL_PREFIX/bin/magrathea-objectstorage" ]]; then
  echo "  Native server binary: $INSTALL_PREFIX/bin/magrathea-objectstorage (zero JVM required)"
fi
if [[ -x "$INSTALL_PREFIX/bin/magrathea" ]]; then
  echo "  Unified CLI binary:   $INSTALL_PREFIX/bin/magrathea"
fi
EOF
chmod +x "$STAGE/install-airgap.sh"

(
  cd "$STAGE"
  find bin lib config deploy install-airgap.sh -type f | LC_ALL=C sort | xargs sha256sum > SHA256SUMS
)

if command -v zstd >/dev/null 2>&1; then
  tar --sort=name --mtime='UTC 2026-12-30' -cf - -C "$OUT_DIR" magrathea-airgap-bundle | zstd -q -19 -o "$ARCHIVE"
else
  tar -czf "$OUT_DIR/airgap-install.tar.gz" -C "$OUT_DIR" magrathea-airgap-bundle
  ARCHIVE="$OUT_DIR/airgap-install.tar.gz"
fi

sha256sum "$ARCHIVE" > "$ARCHIVE.sha256"
echo "Air-gap bundle ready: $ARCHIVE"
