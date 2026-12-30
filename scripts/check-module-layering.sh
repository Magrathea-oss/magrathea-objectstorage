#!/usr/bin/env bash
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"

failures=0

check_absent_dependency() {
  local module="$1"
  local forbidden="$2"
  local pom="$ROOT/$module/pom.xml"
  if [[ ! -f "$pom" ]]; then
    echo "ERROR: Missing POM: $module/pom.xml" >&2
    failures=$((failures + 1))
    return
  fi
  if python3 - "$pom" "$forbidden" <<'PY'
import fnmatch
import sys
import xml.etree.ElementTree as ET
pom, forbidden = sys.argv[1], sys.argv[2]
ns = {'m': 'http://maven.apache.org/POM/4.0.0'}
root = ET.parse(pom).getroot()
for dep in root.findall('./m:dependencies/m:dependency', ns):
    artifact = dep.findtext('m:artifactId', default='', namespaces=ns).strip()
    if fnmatch.fnmatchcase(artifact, forbidden):
        sys.exit(0)
sys.exit(1)
PY
  then
    echo "ERROR: $module must not depend on infrastructure module $forbidden" >&2
    failures=$((failures + 1))
  fi
}

check_absent_dependency "object-store-reactive-application" "object-store-reactive-infrastructure"
check_absent_dependency "object-store-reactive-application" "object-store-reactive-repository-storage-engine-infrastructure"
check_absent_dependency "storage-engine-reactive-application" "storage-engine-reactive-infrastructure"

check_absent_production_dependency() {
  local module="$1"
  local forbidden="$2"
  local pom="$ROOT/$module/pom.xml"
  if python3 - "$pom" "$forbidden" <<'PY'
import fnmatch
import sys
import xml.etree.ElementTree as ET
pom, forbidden = sys.argv[1], sys.argv[2]
ns = {'m': 'http://maven.apache.org/POM/4.0.0'}
root = ET.parse(pom).getroot()
dependencies = root.findall('./m:dependencies/m:dependency', ns)
dependencies += root.findall('./m:profiles/m:profile/m:dependencies/m:dependency', ns)
for dep in dependencies:
    artifact = dep.findtext('m:artifactId', default='', namespaces=ns).strip()
    scope = dep.findtext('m:scope', default='compile', namespaces=ns).strip()
    if scope not in {'test', 'provided', 'system', 'import'} and fnmatch.fnmatchcase(artifact, forbidden):
        sys.exit(0)
sys.exit(1)
PY
  then
    echo "ERROR: $module must not have production dependency $forbidden" >&2
    failures=$((failures + 1))
  fi
}

check_present_production_dependency() {
  local module="$1"
  local required="$2"
  local pom="$ROOT/$module/pom.xml"
  if ! python3 - "$pom" "$required" <<'PY'
import sys
import xml.etree.ElementTree as ET
pom, required = sys.argv[1], sys.argv[2]
ns = {'m': 'http://maven.apache.org/POM/4.0.0'}
root = ET.parse(pom).getroot()
for dep in root.findall('./m:dependencies/m:dependency', ns):
    artifact = dep.findtext('m:artifactId', default='', namespaces=ns).strip()
    scope = dep.findtext('m:scope', default='compile', namespaces=ns).strip()
    if artifact == required and scope not in {'test', 'provided', 'system', 'import'}:
        sys.exit(0)
sys.exit(1)
PY
  then
    echo "ERROR: $module must have production dependency $required" >&2
    failures=$((failures + 1))
  fi
}

# EP-10, KA-3 & KA-4 domain layers cannot point to cluster application, generated protocol, frameworks, or infrastructure.
check_absent_production_dependency "table-store-domain" '*'
check_absent_production_dependency "identity-access-domain" '*'
for forbidden in \
  '*-infrastructure' \
  '*-adapter' \
  'object-store-*' \
  'storage-engine-*' \
  'cluster-*' \
  'spring-*' \
  'ratis-*'; do
  check_absent_production_dependency "table-store-application" "$forbidden"
  check_absent_production_dependency "identity-access-application" "$forbidden"
done
for forbidden in \
  '*-adapter' \
  'object-store-*' \
  'storage-engine-*' \
  'table-store-*' \
  'cluster-*' \
  'spring-*' \
  'ratis-*'; do
  check_absent_production_dependency "identity-access-infrastructure" "$forbidden"
done
for module in object-store-domain storage-engine-domain; do
  for forbidden in \
    storage-engine-cluster-application \
    storage-engine-fault-injection-application \
    'cluster-*' \
    '*-infrastructure' \
    'protobuf-*' \
    'grpc-*' \
    'ratis-*' \
    'testcontainers*'; do
    check_absent_production_dependency "$module" "$forbidden"
  done
done

# The shared fault-injection application contract is pure and transport-neutral.
check_absent_production_dependency "storage-engine-fault-injection-application" '*'

# The cluster application is transport-neutral. The protocol is an independent internal
# transport contract and must not point back into domain, application, adapter, or infrastructure modules.
for forbidden in \
  cluster-protocol \
  cluster-control-ratis-infrastructure \
  cluster-data-grpc-infrastructure \
  '*-infrastructure' \
  'protobuf-*' \
  'grpc-*' \
  'ratis-*' \
  'testcontainers*'; do
  check_absent_production_dependency "storage-engine-cluster-application" "$forbidden"
done
for forbidden in \
  'object-store-*' \
  'storage-engine-*' \
  cluster-control-ratis-infrastructure \
  cluster-data-grpc-infrastructure \
  'spring-*' \
  'ratis-*' \
  'testcontainers*'; do
  check_absent_production_dependency "cluster-protocol" "$forbidden"
done

# Intended EP-10 directions: infrastructure may implement cluster-application ports;
# only the gRPC infrastructure consumes generated protocol; bootstrap composes infrastructure;
# and the existing Object Store-to-Storage Engine ACL remains the S3 integration boundary.
check_present_production_dependency "storage-engine-cluster-application" "storage-engine-domain"
check_present_production_dependency "cluster-control-ratis-infrastructure" "storage-engine-cluster-application"
check_present_production_dependency "cluster-data-grpc-infrastructure" "storage-engine-cluster-application"
check_present_production_dependency "cluster-data-grpc-infrastructure" "storage-engine-fault-injection-application"
check_present_production_dependency "cluster-data-grpc-infrastructure" "cluster-protocol"
check_present_production_dependency "object-store-reactive-repository-storage-engine-infrastructure" "storage-engine-cluster-application"
check_present_production_dependency "bootstrap-application" "cluster-control-ratis-infrastructure"
check_present_production_dependency "bootstrap-application" "cluster-data-grpc-infrastructure"

# ADR 0107 section 3: the control codec (ControlPlaneCodec) maps application records to and
# from the versioned expiry protocol messages, so the control Ratis module may consume the
# generated protocol. It must not point at the gRPC data-plane infrastructure.
check_present_production_dependency "cluster-control-ratis-infrastructure" "cluster-protocol"
check_absent_production_dependency "cluster-control-ratis-infrastructure" "cluster-data-grpc-infrastructure"
check_absent_production_dependency "cluster-data-grpc-infrastructure" "cluster-control-ratis-infrastructure"
check_absent_production_dependency "object-store-reactive-repository-storage-engine-infrastructure" "cluster-protocol"
check_absent_production_dependency "object-store-reactive-repository-storage-engine-infrastructure" "cluster-control-ratis-infrastructure"
check_absent_production_dependency "object-store-reactive-repository-storage-engine-infrastructure" "cluster-data-grpc-infrastructure"
for forbidden in storage-engine-cluster-application 'cluster-*' webdav-reactive-api-adapter 'samba-vfs-gateway-*' timemachine-reactive-api-adapter s3tables-reactive-api-adapter sync-control-reactive-api-adapter magrathea-cli 'table-store-*'; do
  check_absent_production_dependency "s3-reactive-api-adapter" "$forbidden"
done

# G10, G11, ADR 0136, KA-3 & KA-5: S3, WebDAV, Samba VFS, Time Machine, S3 Tables, and Sync Control adapters
# are strict peer siblings and must never depend on one another or on cluster/engine internals.
check_absent_production_dependency "magrathea-cli" '*'
for forbidden in s3-reactive-api-adapter s3tables-reactive-api-adapter webdav-reactive-api-adapter 'samba-vfs-gateway-*' timemachine-reactive-api-adapter 'table-store-*' 'storage-engine-*' 'cluster-*' '*-infrastructure'; do
  check_absent_production_dependency "sync-control-reactive-api-adapter" "$forbidden"
done
for forbidden in s3-reactive-api-adapter sync-control-reactive-api-adapter webdav-reactive-api-adapter 'samba-vfs-gateway-*' timemachine-reactive-api-adapter 'object-store-*' 'storage-engine-*' 'cluster-*' '*-infrastructure'; do
  check_absent_production_dependency "s3tables-reactive-api-adapter" "$forbidden"
done
for forbidden in s3-reactive-api-adapter s3tables-reactive-api-adapter storage-engine-cluster-application 'storage-engine-*' 'cluster-*' 'samba-vfs-gateway-*' timemachine-reactive-api-adapter; do
  check_absent_production_dependency "webdav-reactive-api-adapter" "$forbidden"
done
for forbidden in 'object-store-*' 'storage-engine-*' 'cluster-*' 'spring-*' 'ratis-*' 'testcontainers*'; do
  check_absent_production_dependency "samba-vfs-gateway-protocol" "$forbidden"
done
for forbidden in s3-reactive-api-adapter s3tables-reactive-api-adapter webdav-reactive-api-adapter timemachine-reactive-api-adapter storage-engine-cluster-application 'storage-engine-*' 'cluster-*'; do
  check_absent_production_dependency "samba-vfs-gateway-grpc-adapter" "$forbidden"
done
for forbidden in s3-reactive-api-adapter s3tables-reactive-api-adapter webdav-reactive-api-adapter 'samba-vfs-gateway-*' storage-engine-cluster-application 'storage-engine-*' 'cluster-*'; do
  check_absent_production_dependency "timemachine-reactive-api-adapter" "$forbidden"
done
check_absent_production_dependency "cluster-protocol" "samba-vfs-gateway-*"
check_absent_production_dependency "cluster-data-grpc-infrastructure" "samba-vfs-gateway-*"
check_absent_production_dependency "cluster-control-ratis-infrastructure" "samba-vfs-gateway-*"
check_absent_production_dependency "cluster-protocol" "timemachine-reactive-api-adapter"
check_absent_production_dependency "cluster-data-grpc-infrastructure" "timemachine-reactive-api-adapter"
check_absent_production_dependency "cluster-control-ratis-infrastructure" "timemachine-reactive-api-adapter"

for module in object-store-reactive-repository-application storage-engine-reactive-repository-application; do
  for forbidden in \
    object-store-reactive-infrastructure \
    object-store-reactive-repository-storage-engine-infrastructure \
    storage-engine-reactive-infrastructure; do
    check_absent_dependency "$module" "$forbidden"
  done
done

scan_source="$ROOT/bootstrap-application/src/main/java/com/example/magrathea/bootstrap/MagratheaApplication.java"
if [[ ! -f "$scan_source" ]]; then
  echo "ERROR: Missing bootstrap application source: $scan_source" >&2
  failures=$((failures + 1))
else
  for package_root in \
    '"com.example.magrathea.bootstrap"' \
    '"com.example.magrathea.objectstore"' \
    '"com.example.magrathea.objectstorage"' \
    '"com.example.magrathea.reactive"' \
    '"com.example.magrathea.storageengine"' \
    '"com.example.magrathea.admin"'; do
    if ! grep -Fq "$package_root" "$scan_source"; then
      echo "ERROR: MagratheaApplication component scan must explicitly include $package_root" >&2
      failures=$((failures + 1))
    fi
  done
  if grep -Fq '"com.example.magrathea"' "$scan_source"; then
    echo 'ERROR: MagratheaApplication must not use broad top-level scan "com.example.magrathea"' >&2
    failures=$((failures + 1))
  fi
fi

check_source_contains() {
  local relative_path="$1"
  local expected="$2"
  local file="$ROOT/$relative_path"
  if [[ ! -f "$file" ]]; then
    echo "ERROR: Missing source file: $relative_path" >&2
    failures=$((failures + 1))
    return
  fi
  if ! grep -Fq "$expected" "$file"; then
    echo "ERROR: $relative_path must contain: $expected" >&2
    failures=$((failures + 1))
  fi
}

# Storage Engine is authoritative for default and explicit single-node product runtimes.
# Legacy in-memory repositories are isolated behind a test-only profile so they cannot
# compete with durable repository beans or silently create a non-durable deployment.
check_source_contains \
  bootstrap-application/src/main/resources/application.properties \
  'spring.profiles.default=storage-engine'
for in_memory_repo in \
  bootstrap-application/src/test/java/com/example/magrathea/reactive/infrastructure/adapter/persistence/InMemoryReactiveS3ObjectRepository.java \
  bootstrap-application/src/test/java/com/example/magrathea/reactive/infrastructure/adapter/persistence/InMemoryReactiveBucketRepository.java \
  bootstrap-application/src/test/java/com/example/magrathea/reactive/infrastructure/adapter/persistence/InMemoryReactiveMultipartUploadRepository.java; do
  check_source_contains "$in_memory_repo" '@Profile("legacy-in-memory-test")'
done

for storage_engine_repo in \
  object-store-reactive-repository-storage-engine-infrastructure/src/main/java/com/example/magrathea/objectstorage/repository/storageengine/adapter/StorageEngineReactiveS3ObjectRepository.java \
  object-store-reactive-repository-storage-engine-infrastructure/src/main/java/com/example/magrathea/objectstorage/repository/storageengine/adapter/StorageEngineReactiveBucketRepository.java \
  object-store-reactive-repository-storage-engine-infrastructure/src/main/java/com/example/magrathea/objectstorage/repository/storageengine/adapter/StorageEngineReactiveMultipartUploadRepository.java; do
  check_source_contains "$storage_engine_repo" '@Profile("storage-engine & !cluster")'
done

check_source_contains \
  bootstrap-application/src/main/java/com/example/magrathea/bootstrap/ObjectStoreBackendStatusConfig.java \
  'magrathea.object-store.backend=in-memory conflicts with active storage-engine profile'
check_source_contains \
  bootstrap-application/src/main/java/com/example/magrathea/bootstrap/ObjectStoreBackendStatusConfig.java \
  'magrathea.object-store.backend=storage-engine requires the storage-engine Spring profile'

if [[ "$failures" -ne 0 ]]; then
  exit 1
fi

echo "Module layering guard passed."
