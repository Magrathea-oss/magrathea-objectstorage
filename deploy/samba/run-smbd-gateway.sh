#!/usr/bin/env bash
set -euo pipefail

# Launches a real Samba 4.25.4 smbd daemon loading native/samba-vfs-magrathea/magrathea.so
# (vfs_magrathea, SMB_VFS_INTERFACE_VERSION=53) backed by Magrathea's SambaVfsBinarySocketServer.
#
# Works both unprivileged (e.g., port 1445 as current UNIX user via pdbedit) and privileged (port 445).

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_ROOT="$(cd "${SCRIPT_DIR}/../.." && pwd)"

export MAGRATHEA_VFS_MODULE_PATH="${MAGRATHEA_VFS_MODULE_PATH:-${REPO_ROOT}/native/samba-vfs-magrathea/magrathea.so}"
export MAGRATHEA_SMB_RUNTIME_DIR="${MAGRATHEA_SMB_RUNTIME_DIR:-/tmp/magrathea-smbd-gateway}"
export MAGRATHEA_SMB_WORKGROUP="${MAGRATHEA_SMB_WORKGROUP:-WORKGROUP}"
export MAGRATHEA_SMB_BIND_INTERFACE="${MAGRATHEA_SMB_BIND_INTERFACE:-127.0.0.1}"
export MAGRATHEA_SMB_PORT="${MAGRATHEA_SMB_PORT:-1445}"
export MAGRATHEA_SMB_LOG_LEVEL="${MAGRATHEA_SMB_LOG_LEVEL:-1}"
export MAGRATHEA_SHARE_NAME="${MAGRATHEA_SHARE_NAME:-s3share}"
export MAGRATHEA_GATEWAY_HOST="${MAGRATHEA_GATEWAY_HOST:-127.0.0.1}"
export MAGRATHEA_GATEWAY_PORT="${MAGRATHEA_GATEWAY_PORT:?MAGRATHEA_GATEWAY_PORT is required (Magrathea SambaVfsBinarySocketServer TCP port)}"
export MAGRATHEA_BUCKET="${MAGRATHEA_BUCKET:?MAGRATHEA_BUCKET is required}"
export MAGRATHEA_GATEWAY_PRINCIPAL="${MAGRATHEA_GATEWAY_PRINCIPAL:-samba-gw-1}"
export MAGRATHEA_GATEWAY_CREDENTIAL="${MAGRATHEA_GATEWAY_CREDENTIAL:?MAGRATHEA_GATEWAY_CREDENTIAL is required}"
export MAGRATHEA_SUBJECT_ID="${MAGRATHEA_SUBJECT_ID:-alice}"
export MAGRATHEA_SUBJECT_SECRET="${MAGRATHEA_SUBJECT_SECRET:?MAGRATHEA_SUBJECT_SECRET is required}"
export MAGRATHEA_TIMEOUT_MS="${MAGRATHEA_TIMEOUT_MS:-25000}"

SMB_USER="${MAGRATHEA_SMB_USER:-$(id -un)}"
SMB_PASS="${MAGRATHEA_SMB_PASSWORD:-}"

if [[ ! -f "${MAGRATHEA_VFS_MODULE_PATH}" ]]; then
  echo "Building ${MAGRATHEA_VFS_MODULE_PATH} ..."
  make -C "${REPO_ROOT}/native/samba-vfs-magrathea" magrathea.so
fi

for sub in staging lock state cache pid private ncalrpc ncalrpc/np logs; do
  mkdir -p "${MAGRATHEA_SMB_RUNTIME_DIR}/${sub}"
  chmod 0700 "${MAGRATHEA_SMB_RUNTIME_DIR}/${sub}"
done

SMB_CONF="${MAGRATHEA_SMB_RUNTIME_DIR}/smb.conf"
envsubst < "${SCRIPT_DIR}/smb.conf.template" > "${SMB_CONF}"

if [[ -n "${SMB_PASS}" ]]; then
  printf '%s\n%s\n' "${SMB_PASS}" "${SMB_PASS}" | /usr/sbin/pdbedit -s "${SMB_CONF}" -a -t -u "${SMB_USER}" >/dev/null 2>&1 || true
fi

echo "Starting Samba smbd (${MAGRATHEA_SMB_BIND_INTERFACE}:${MAGRATHEA_SMB_PORT}) share=[${MAGRATHEA_SHARE_NAME}] bucket=[${MAGRATHEA_BUCKET}] -> gateway ${MAGRATHEA_GATEWAY_HOST}:${MAGRATHEA_GATEWAY_PORT}"
exec /usr/sbin/smbd -F --debug-stdout -s "${SMB_CONF}"
