# Fixed A/B/C HA3 S3 operations

Status: validated operator runbook for the fixed-membership production path (`REQ-CLUSTER-050..052`). Packaged AWS CLI and WebTestClient acceptance pass on the production Docker bridge and the real-TCP host-network fallback. This runbook does **not** describe dynamic membership or arbitrary node replacement. A replacement process must retain the declared A, B, or C UUID.

## Deployment boundary

The packaged topology is:

- three isolated JVM containers (`magrathea-a`, `magrathea-b`, `magrathea-c`) with stable configurable bridge addresses;
- separate persistent volumes for identity, Ratis, object, temporary, runtime, and Storage Engine data beneath each node mount;
- Ratis control traffic on internal TCP `18000`;
- streaming replica and health traffic on internal gRPC/mTLS TCP `18443`;
- one TLS-terminating S3 endpoint at `https://<host>:19443` through NGINX, using passive upstream failure detection and bounded retry;
- trusted-network Admin listeners bound only to loopback at `9101`, `9102`, and `9103`.

Ratis remains the reference, generation, deletion-tombstone, multipart-session, and repair authority. Internal gRPC transports immutable replica payloads and UUID-bound health probes; it is not a public object API.

## Prerequisites

- Docker Engine with Compose v2;
- OpenSSL;
- AWS CLI v2 for S3 acceptance and recovery checksum proof;
- at least three failure-independent production storage devices (named Docker volumes are only the packaged local demonstration);
- externally managed backups of the S3 master key and internal CA.

Choose a private bridge subnet that does not overlap the deployment host or routed networks. The fixed defaults are `172.30.53.0/24`, A `.11`, B `.12`, C `.13`, and NGINX `.10`; override `MAGRATHEA_CLUSTER_IPV4_SUBNET` and the four `MAGRATHEA_*_IPV4` variables together when necessary. Stable addresses let NGINX retain an offline fixed member during destructive reconstruction while passive connection failure redirects requests to survivors.

Choose non-default S3 credentials. Compose refuses to render when either credential is absent:

```bash
export MAGRATHEA_S3_ACCESS_KEY='replace-with-an-access-key'
export MAGRATHEA_S3_SECRET_KEY='replace-with-a-long-random-secret'
export AWS_ACCESS_KEY_ID="$MAGRATHEA_S3_ACCESS_KEY"
export AWS_SECRET_ACCESS_KEY="$MAGRATHEA_S3_SECRET_KEY"
export AWS_DEFAULT_REGION=us-east-1
export AWS_CA_BUNDLE="$PWD/deploy/ha3/runtime/pki/ca/ca.crt"
```

Generate the initial mTLS material and shared S3 key. The generated directory is ignored by Git:

```bash
deploy/ha3/generate-runtime-secrets.sh
```

For an enterprise installation, issue the same UUID URI/DNS identities from the organization's CA instead. Keep `deploy/ha3/runtime/pki/ca/ca.key` offline after issuance. Back up `deploy/ha3/runtime/security/s3-master.key`; loss of that key makes protected credentials and SSE-S3 data unrecoverable. The HA3 secret initializer copies this shared key as owner-only mode 0600 and every node mounts it read-only. The loader must not attempt a metadata write when those permissions are already safe. Cluster-profile rotation remains unavailable; do not remount the file writable or rotate one node independently.

## Start and validate

Build and start all packaged services:

```bash
export SOURCE_DATE_EPOCH="$(git show -s --format=%ct HEAD)"
export OCI_REVISION="$(git rev-parse HEAD)"
export OCI_SOURCE='https://github.com/example/magrathea-objectstorage'
docker compose up --build --detach
```

Wait for the load balancer and inspect each live Admin report:

```bash
docker compose ps
curl --fail http://127.0.0.1:9101/admin/backend-status | python3 -m json.tool
curl --fail http://127.0.0.1:9102/admin/backend-status | python3 -m json.tool
curl --fail http://127.0.0.1:9103/admin/backend-status | python3 -m json.tool
```

A converged report has:

- `cluster.mode = fixed-ha3`;
- `cluster.membershipAuthority = ratis`;
- three serving members with the fixed UUIDs;
- `cluster.quorum.available = true`;
- `cluster.convergence.placementScanComplete = true`;
- `cluster.repairs.backlog = 0`;
- `cluster.readyForSupportedReads = true` and `readyForSupportedWrites = true`;
- `cluster.degraded = false`.

Run the full packaged AWS CLI acceptance (including checksum-trailer rejection, failure, restart, multipart, and empty-volume recovery) when destructive validation is intended:

```bash
MAGRATHEA_S3_ACCESS_KEY="$MAGRATHEA_S3_ACCESS_KEY" \
MAGRATHEA_S3_SECRET_KEY="$MAGRATHEA_S3_SECRET_KEY" \
  deploy/ha3/acceptance-aws-cli.sh
```

Perform a signed core lifecycle only through the load-balanced endpoint:

```bash
endpoint=https://127.0.0.1:19443
bucket=ha3-production-proof
key=fixtures/recovery/exact.bin
fixture=/path/to/exact.bin

aws --endpoint-url "$endpoint" s3api create-bucket --bucket "$bucket"
aws --endpoint-url "$endpoint" s3api put-object --bucket "$bucket" --key "$key" --body "$fixture"
aws --endpoint-url "$endpoint" s3api head-object --bucket "$bucket" --key "$key"
aws --endpoint-url "$endpoint" s3api list-objects-v2 --bucket "$bucket"
aws --endpoint-url "$endpoint" s3api get-object --bucket "$bucket" --key "$key" /tmp/ha3-download.bin
sha256sum "$fixture" /tmp/ha3-download.bin
```

## Opt-in fixed-HA3 soak validation

The production Compose defaults bound each JVM node to 768 MiB memory, 2 CPUs, 512
PIDs, and `-Xmx512m`; NGINX is separately bounded to 128 MiB, 1 CPU, and 128 PIDs.
Overrides exist for capacity investigation, but an accepted `REQ-CLUSTER-055` standard
run uses the defaults. This destructive validation starts from empty node volumes, runs
for 900 seconds, and gracefully stops/restarts B after 300 seconds while eight workers
issue signed mixed operations only through the TLS endpoint.

Install the root Node dependencies required by Maven documentation generation, export
source identity without exposing runtime credentials, and select the opt-in profile:

```bash
npm ci
export MAGRATHEA_SOURCE_REVISION="$(git rev-parse HEAD)"
export MAGRATHEA_SOURCE_MANIFEST_SHA256="$(git ls-files -z | \
  sort -z | xargs -0 sha256sum | sha256sum | awk '{print $1}')"
JAVA_HOME=/usr/lib/jvm/java-21-openjdk \
  mvn -B -Dcucumber.report.skip=true -Pha3-packaged-soak \
  -pl bootstrap-application -am verify --no-transfer-progress
```

Require the selected Cucumber scenario to pass, then inspect
`target/ep10/production-ha/evidence/ha3-soak/result.json` and `summary.md`. Retain the
manifest, resource samples, Cucumber JSON, Failsafe XML, all three final Admin reports,
and redacted Compose logs. Never retain the access key, secret key, runtime PKI, raw
container environment, or object bodies. The manifest disclaimer is mandatory: this is
a bounded regression/capacity observation, not production sizing or comparative evidence.

## One-node failure and graceful maintenance

A normal Compose stop sends SIGTERM. Spring's graceful web shutdown stops new S3 admission before the low-phase cluster runtime closes its repair workers, replica server, and voter. The service has a 45-second stop grace period.

```bash
docker compose stop --timeout 45 magrathea-b
```

The same S3 endpoint remains in use; do not reconfigure the client to a node listener. Confirm signed GET and PUT operations through port `19443`, then observe `degraded=true`, B `serving=false`, and quorum still available on A or C:

```bash
aws --endpoint-url https://127.0.0.1:19443 s3api get-object \
  --bucket "$bucket" --key "$key" /tmp/ha3-during-loss.bin
curl --fail http://127.0.0.1:9101/admin/backend-status | python3 -m json.tool
```

Restart the same fixed node and wait for `degraded=false`, a completed placement scan, and zero repair backlog:

```bash
docker compose up --detach --no-deps magrathea-b
```

## Multipart ingress failover

Multipart state is consensus-owned, while each part payload uses the same quorum-durable replica path as an internal reserved object. Internal part keys are hidden from S3 listing and direct access. Consequently, initiation, part upload, listing, completion, and abort may reach different ingress nodes through the one endpoint.

Use standard AWS CLI multipart commands. Persist the returned upload ID and part ETags outside a failed client process. Stop one node after at least one part, then upload another part and complete or abort against the same endpoint. Completion is successful only after the final object publication and multipart terminal state commit; restart verification must compare exact bytes.

## Destructive empty-volume reconstruction

Before recovery, prove that both surviving Admin listeners are healthy and that the target node is the **only** unavailable failure domain. The recovery script deliberately deletes the entire target volume, including identity, Ratis, object, temporary, and runtime roots. On restart, the declared fixed UUID is recreated, Ratis catches the empty voter up from the surviving quorum, and anti-entropy reconstructs missing replica obligations.

Example for C, with optional end-to-end checksum proof:

```bash
export MAGRATHEA_RECOVERY_CONFIRM=C
export MAGRATHEA_RECOVERY_BUCKET="$bucket"
export MAGRATHEA_RECOVERY_KEY="$key"
export MAGRATHEA_RECOVERY_SHA256="$(sha256sum "$fixture" | awk '{print $1}')"
deploy/ha3/recover-fixed-node.sh C
```

The script fails closed unless:

1. both survivors answer Admin health;
2. the destructive confirmation matches the target;
3. the rebuilt process reports the exact fixed UUID;
4. authoritative quorum is available;
5. a placement scan completes;
6. repair backlog reaches zero and the cluster is no longer degraded;
7. the optional S3 download checksum matches.

Do not run two node-volume recoveries concurrently. Fixed A/B/C reconstruction is not dynamic membership, identity replacement, or an expansion procedure.

## Shutdown and evidence

```bash
docker compose down                 # preserve node volumes
docker compose down --volumes       # destructive: erase all cluster and secret volumes
```

For an incident record, preserve:

- `docker compose ps` and container image digests;
- all three `/admin/backend-status` responses with timestamps;
- `docker compose logs --no-color`;
- NGINX access logs showing one client endpoint and selected upstreams;
- source and downloaded SHA-256 checksums;
- node volume inventory and backup references;
- the exact recovery command and confirmation target.

The accepted bridge evidence was produced on `192.168.5.157` with Docker 29.7.1 and Compose 5.4.0 from clean revision `7f033341ad65b8743be404cf4556f732c499c227` and image `sha256:571bec7825c5ea56756ac7ea7fc9298f8acacfbb1e687cb6162acc12fff69990`. Independent corroboration on `192.168.5.161` with Docker 29.1.3 and Compose 2.40.3 used clean revision `3548ec6ae22c82c30091af941eace8ac40022c9f` and image `sha256:9d7ce7cb057484f19522a3aad626ccd772f2a2b1615b575df352fc9a05f166ec`. Both packaged runners passed complete clean-volume runs on both hosts. The initial WebTestClient bridge attempt is retained as regression evidence: Docker DNS withdrawal caused one NGINX `502` after reconstruction. Stable member addresses and startup-time upstream resolution removed that failure; the accepted reruns contain no unresolved upstream, `no live upstreams`, or HTTP 502 event.

The accepted `REQ-CLUSTER-055` soak ran on `.161` from revision
`26a9db35044279d7d8e1f98f3201db43be8edb82`, tracked-source manifest SHA-256
`10ac12332ad889735e9f774d68ce18677963103a8d977baa6da89b22481a02b6`, and image
`sha256:4b23073d7e52a57bfb26811e99281fd7feef04dd143b70eeccd7d51c35921738`.
It completed 3,240 cycles / 4,455 signed request attempts, exact-checksummed 45
acknowledged writes, and returned B plus all Admin reports to convergence, with zero
retry, corruption, terminal failure, OOM kill, or unexpected restart. The observed C
peak of 794,925,465 bytes is close to the 805,306,368-byte limit; preserve that fact in
capacity reviews and do not infer longer-duration headroom or sizing guidance. A
subsequent clean-volume full AWS CLI `REQ-CLUSTER-050..052` run also passed under the
same limits, including multipart and destructive empty-B reconstruction.

## Declared limitations

This deployment supports fixed A/B/C identities only. It does not claim dynamic join/remove, arbitrary topology expansion, cross-region replication, automatic CA rotation, online KMS rotation, or vulnerability cleanliness. Dependency-Check status remains unknown unless a separate credentialed assessment succeeds.
