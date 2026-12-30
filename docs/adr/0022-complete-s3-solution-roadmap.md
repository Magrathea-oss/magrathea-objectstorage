# ADR 0022: Complete S3 Solution Roadmap

Date: 2026-07-09

## Status

Proposed

## Context

Magrathea currently has a validated single-node S3-compatible subset with
semantic tests for ETags, range reads, conditional reads, object tagging, selected
multipart behavior, single-node bucket/object operations, storage-engine
filesystem reliability, and modeled distributed-readiness internals. This is not
yet a complete S3 solution.

The remaining work must stay evidence-driven: route inventory, generated API
lists, config storage, and status-code smoke checks do not prove semantic S3
compatibility. Every new claim needs production behavior plus semantic tests in
the agreed validation modes.

## Decision

Complete S3 compatibility will be sequenced by blocker risk and dependency order:

1. **EP-1 Security and identity first**: SigV4 authentication, credential store,
   deny-by-default authorization, bucket policy/ACL/PublicAccessBlock
   enforcement, audit events, and real server-side encryption.
2. **EP-2 Metadata durability closure**: promote the storage-engine metadata
   families (bucket registry, multipart state, per-object config, tags, ACLs,
   and bucket configuration) from restart-simulation evidence to full
   process/Spring restart Cucumber validation.
3. **EP-3 Streaming and multipart completion**: bounded-memory GetObject/Range
   reads, streaming multipart part persistence, real multipart assembly, and
   restart-safe multipart completion.
4. **S3-P1/S3-P2 core semantics**: complete list semantics, CopyObject edge
   cases, DeleteObjects mixed-result semantics, conditional writes, and
   storage-engine parity for object/bucket CRUD.
5. **Versioning and delete markers**: version IDs, latest-version resolution,
   delete markers, versioned reads/deletes/lists, and interaction with multipart.
6. **Enforcement/background behavior**: lifecycle execution, replication,
   notifications, inventory/analytics/metrics generation, object-lock/legal-hold
   enforcement, and retention expiry.
7. **Distributed production readiness**: executed multi-node membership,
   placement, quorum read/write, metadata/manifest replication, healing,
   rebalance, and node-failure e2e validation.
8. **External compatibility certification**: AWS CLI, boto3, MinIO `mc`, rclone,
   Ceph s3-tests, and Iceberg/Spark/Trino workloads.

## Consequences

- EP-1 was the immediate first implementation track. Without SigV4 and
  authorization, Magrathea must not be exposed to untrusted networks and cannot
  honestly claim production S3 compatibility. EP-2 metadata durability then
  closed for the declared storage-engine scope. At the 2026-07-10 status update,
  EP-3 streaming and multipart completion was the next blocker. The 2026-10-26
  checkpoint below records the later declared local EP-3 scope as validated; the
  broader S3 semantics in decision item 4 remain the next open compatibility
  blocker. This does not close production, distributed, or external-certification
  requirements.
- Requirements must be authored before implementation. The first executable
  requirement source for this roadmap is
  `s3-reactive-api-adapter/src/test/features/requirements/phase-ep1-security-identity.feature`.
- Unsupported/config-only behavior remains explicitly tagged until production
  behavior and semantic validation exist.
- Admin/storage-engine APIs remain separate from S3 object semantics and must not
  become a parallel object API.

## Security evidence correction

EP-1 remains `@partial`; the historical EP-1 closure claim below is superseded.
The shared `REQ-SEC-005/006/007` scenarios do not currently establish the
claimed S3 bucket-policy, object-ACL/PublicAccessBlock, or actual bucket-owner
preconditions: their two runner glues use preconfigured security rules or test
properties rather than creating and reading those S3 resources. `REQ-SEC-008`
reopens an audit sink, not an application process. `REQ-SEC-009/017` inspect an
optional ciphertext copy written by the encryption filter before the storage
chain, not the bytes committed by the selected storage backend. These six
requirements remain `@partial` until their stated observable workflows and
agreed client modes are validated. Existing narrower evidence for signature
verification, deny-by-default rules, encryption operations, and sink reopen is
not invalidated, but it does not establish the broader scenarios. See
[`docs/test-report.md`](../test-report.md) for the source audit.

## Canonical roadmap closure checkpoint (2026-12-30; ADRs 0136 & 0137)

This evidence checkpoint supersedes the dated October 2026 counts below while preserving ADR 0022's `Proposed` master-roadmap framing, sequencing rules, and explicit external-certification boundary. See [ADR 0136](0136-canonical-roadmap-closure-local-eventing-abac-inventory-and-ha3-soak.md), [ADR 0137](0137-sb27-operational-telemetry-prewarmed-pools-and-ha3-v2-soak-closure.md), generated [`docs/api-coverage.md`](../api-coverage.md), and [`docs/test-report.md`](../test-report.md).

| Decision item | Current evidence-based status and limits (2026-12-30) |
|---|---|
| 1. EP-1 security and identity | `@implemented-and-validated` for both `production` (fail-closed) and `developer` (homelab auto-bootstrap) profiles (ADR 0134): SigV4 single-chunk/streaming/presigned auth, full IAM & Bucket Policy condition engine, Bucket ABAC tag-based runtime authorization (`?abac`, ADR 0136), encrypted access-key store, tamper-evident hash-chained file audit, streaming 64 KiB SSE-S3/SSE-C, additive local key-ring rotation (`REQ-SEC-019`), and pluggable Vault Transit KMS port. External OIDC/LDAP/Kerberos federation remains future KA-4 scope (`SB-41`). |
| 2. EP-2 metadata durability | `@implemented-and-validated` across Spring context and full-JVM restart suites for all bucket/object/multipart/security/versioning/locking/table/inventory metadata families, plus opt-in policy durability profiles (`PolicyDurabilityEnforcer`, ADR 0133). Strict physical power-loss fault injection (`REQ-FS-007/008`, `SB-11`) remains separately scoped. |
| 3. EP-3 streaming and multipart completion | `@implemented-and-validated` including zero-copy multipart manifest stitching (ADR 0132), ranged `UploadPartCopy`, server-side large-stream multipart switching for WebDAV/SMB, and bounded streaming `SelectObjectContent` (CSV/JSON, ADR 0133). |
| 4. S3-P1/S3-P2 core semantics | Out of **111** official S3 operations in `docs/api-coverage.md`, **`97`** are `@implemented-and-validated`, **`0`** are `@partial`, **`14`** external AWS Cloud-only operations (`Accelerate`, `Analytics`, `Metrics`, `IntelligentTiering`) are `@config-only`, and **`0`** are `pending-evidence`. Single-node and storage-engine CRUD (`PutObject`, `GetObject`, `HeadObject`, `DeleteObject`), cursor-paginated listings (`ListObjects`, `ListObjectsV2`, `ListObjectVersions`, `ListMultipartUploads`), conditional writes/copies (`ADR 0126`), static website hosting (`ADR 0127`), full CORS (`ADR 0128`), and bencoded BitTorrent v1 `GetObjectTorrent` (`ADR 0136`) are validated. |
| 5. Versioning and delete markers | `@implemented-and-validated` (ADR 0125): durable multi-versioning, delete-marker creation/removal, version-specific `GetObject`/`DeleteObject`/`CopyObject`/tagging, and versioned `ListObjectVersions` cursor pagination. |
| 6. Enforcement and background behavior | `@implemented-and-validated` for local self-hosted execution: versioned lifecycle expiration & incomplete-multipart abort (ADR 0129), WORM Object Lock Governance/Compliance retention & Legal Hold, local Bucket Notification HTTP/HTTPS webhooks & event-sink buckets, Bucket ABAC runtime authorization, live `journal` & `inventory` S3 Metadata Tables, and `CSV`/`JSON` Bucket Inventory reports with MD5 `manifest.json` & `manifest.checksum` (ADR 0136). Inter-cluster/remote-site replication remains future `SB-41` scope. |
| 7. Distributed production readiness | Fixed-HA3 `REQ-CLUSTER-050..055` and `057` are **all `@implemented-and-validated`**, `PARANOID_MODE` v2 (`DEDUP,COMPRESS,CRYPT,ERASURE_CODING`, Schema-4, `SNAPSHOT_VERSION_11`) has distributed Ratis cluster parity (ADR 0135), and `SB-27` operational reports + live JVM MXBean telemetry are active across single-node and cluster modes (ADR 0137). Under predeclared `ha3-soak-bounded-jvm-v2` (`2.0.0`, SHA-256 `02e64ec7b7de1ab86e7b3783172cfcb4eba86a575bbbf06d68f7bf2f517acc6d`), the 900-second 8-worker signed soak (`PhaseEp10ProductionHaSoakCucumberIT`, clean revision `7b96d57acabaad76918b56b7f1b1c3b083a23978`, `result.json` SHA-256 `418f51900fb46d68221201ee67ad2e829a82e0d847d6cd323ea12bdfdabbbea5`) passed **13/13 acceptance criteria** (`3,240` cycles, `5,403` requests, `0` retries, `0` corruptions, **`992/992` retained objects byte-for-byte SHA-256 verified**, p50 `15 ms` / p95 `88 ms` / p99 `180 ms`, Node B convergence `8.195 s <= 60 s`, max cgroup memory growth `1.114x <= 1.50x`, min host headroom `88.90% >= 25%`, retained task growth `+10 / -14 / +4 <= 16`). Modeled Phase-6 planners (`REQ-DIST-001..006`) remain `@implemented-not-e2e-validated`; dynamic membership (`SB-16`) and broad partition chaos (`SB-17`) remain future tracks. |
| 8. Supply chain, UI, multi-protocol & external certification | 22-module OWASP Dependency-Check scan (`0` unsuppressed findings across 141 dependencies; `REQ-QUAL-003/004`), 21-production-module CycloneDX JSON/XML SBOMs (`REQ-SUPPLY-001`), product-owner Dark UI visual acceptance (`REQ-ADMIN-049`, `SB-24`), `SB-27` operational report providers & cluster Admin UI, and unified WebDAV (`G10`) + Samba VFS (`G11`) adapters (`ADR 0121/0123/0124`) are validated. Complete third-party external `s3-tests`/SDK conformance certification (`SB-34`) remains a separate future track. |

## Historical roadmap status checkpoint (2026-10-26; superseded by the 2026-10-27 checkpoint below)

This evidence checkpoint does not change the ADR's `Proposed` status, decision
order, or scope. Shared Gherkin and generated `docs/api-coverage.md` remain the
status sources; the test report records runner results and their boundaries.

| Decision item | Current evidence-based status and limits |
|---|---|
| EP-1 security and identity | `@implemented-and-validated` for the declared local built-in scope: shared secured-mode WebTestClient and AWS CLI/e2e scenarios plus backing-service specs. This does not include external identity federation or establish complete production S3 compatibility. |
| EP-2 metadata durability | `@implemented-and-validated` for declared storage-engine metadata restart workflows, with separate explicit default-in-memory restart-exemption scenarios. Application-context/process restart evidence is not sudden power-loss durability. |
| EP-3 streaming and multipart completion | `@implemented-and-validated` for the declared local staged-pipeline, bounded streaming, cancellation, and multipart workflows. `REQ-PIPELINE-017` is limited to one-stripe, output-only reconstruction; it does not imply distributed repair publication, daemons, rebalance, cleanup, or chaos. |
| S3-P1/S3-P2 core semantics | The 111-operation matrix has 23 `@implemented-and-validated`, 22 `@partial`, 1 `@config-only`, and 65 pending-evidence operations. REQ-S3-006-E now validates `GetBucketTagging`'s `NoSuchTagSet` error on unconfigured/deleted bucket tag sets through both client modes; `GetBucketTagging` and the related bucket-tagging operation rows remain partial. REQ-S3-006-F validates exact two-tag `PutBucketTagging` replacement through WebTestClient and AWS CLI on separate one-node storage-engine roots; the operation remains partial because matching single-node tagging requirements and broader compatibility are not closed. REQ-S3-011 validates storage-engine `GetObjectAttributes` ETag/ObjectSize readback, REQ-S3-012 separately validates `StorageClass=STANDARD` readback, and REQ-S3-013 validates the HTTP 404 `NoSuchKey` outcome for a missing object and REQ-S3-014 validates HTTP 404 `NoSuchBucket` for a missing bucket; all four REQ-S3-011..014 shared scenarios run in both client modes. `GetObjectAttributes` remains partial because broader attributes and matching requirements are not closed. REQ-S3-010 ListObjectsV2 passes shared paging/token scenarios in both client modes and remains partial. The single-node storage-engine adapter seeks an ordered current-reference index range and returns at most `maxKeys + 1` candidates; the cluster adapter inherits a full-bucket-stream sort. This bounds single-node page traversal/retention, not process memory for the O(N) current-reference index; runtime resource certification, shared cross-listener token-key configuration, broader compatibility, and cluster paging remain open. `DeleteObjects` has shared versionless success/Quiet evidence, including a mixed existing/absent-key batch, but remains partial because version selection and per-key error results are unsupported. REQ-S3-009-A/B/C/D/E/H/K validate exact narrow CORS outcomes through both client modes, joining previously validated F/G/I/J/L outcomes; the complete-contract REQ-S3-009-M remains `@partial @validation-pending` and is excluded from both Phase-5 runners until the full credentialed-browser, all-method/header workflow is implemented. The generated operation matrix therefore keeps `PutBucketCors` partial despite exact scenario-level closures. REQ-S3-015 validates the legacy `GetBucketLifecycle` direct-`Prefix` response and `DeleteBucketLifecycle` clear outcome through the same WebTestClient/AWS CLI storage-engine scenario; REQ-S3-016 separately validates the deprecated legacy `PutBucketLifecycle` write followed by legacy and modern readback through both modes. The `GetBucketLifecycle`, `PutBucketLifecycle`, and `DeleteBucketLifecycle` operation rows remain partial; these stored-configuration outcomes do not claim broader lifecycle support or enforcement. The subset does not complete S3 semantics or storage-engine parity. |
| Versioning and delete markers | REQ-S3-007-A and `ListObjectVersions` remain partial; REQ-S3-007-B is config-only. Separately, Object Lock configuration REQ-S3-007-C remains partial. No object-version history, delete-marker lifecycle, or suspended-versioning behavior is established. |
| Enforcement and background behavior | REQ-S3-007-F/G/H validate only narrow Prefix-filtered expiration for current objects in unversioned, unlocked buckets; H covers date-only UTC-midnight `Expiration.Date`. All three remain partial. Other lifecycle filters, transitions, versioned/noncurrent objects, retention enforcement, and background capabilities are not established by these scenarios. |
| Distributed production readiness | EP-10 remains partial. REQ-CLUSTER-055 packaged 900-second HA acceptance still needs an authorized reserved window; bounded mechanism and S3 outcomes do not substitute for its acceptance workflow. |
| External compatibility certification | No complete third-party compatibility certification is recorded. Selected AWS CLI scenarios validate only their declared shared-feature subsets and are not certification. |

## Roadmap status checkpoint (2026-10-28; REQ-S3-010 ListObjectsV2 Prefix filtering)

This evidence-only update does not change ADR status (`Proposed`), decision order, or scope. One shared Phase-5 Business Need now validates ListObjectsV2 Prefix filtering, Prefix echo, sorted keys, page count/max keys, and a complete page without a continuation token. It covers only this named outcome; REQ-S3-010 remains `@partial` and the API matrix remains partial for ListObjectsV2.

| Decision item | Latest evidence-based status and limits |
|---|---|
| S3-P1/S3-P2 core semantics | The scenario uses bucket `reports-prefix-archive`, Prefix `reports/2026-02/`, and `max-keys=10`; it returns exactly the two matching keys in sorted order and echoes the requested Prefix. No production source changed. Cluster full-stream sorting, the process-wide O(N) current-reference index, broader pagination semantics, and runtime resource certification remain open. |
| Gherkin and generated evidence | Canonical Dockerfile source export reports 893 scenarios / 49 shared feature files. Explicit scenario-status audit records 589 exact `@implemented-and-validated` closures / 777 non-smoke definitions, 188 open definitions, and zero conflicts; Phase-5 is 61/80 and single-node is 67/157. These are declared statuses, not pass rates. The generated API matrix remains 20 implemented-and-validated / 25 partial / 1 config-only / 65 pending-evidence; ListObjectsV2 remains partial. |
| Validation boundary | The shared 11-step scenario passes through WebTestClient and AWS CLI, and post-root Cucumber JSON confirms exact tags and all 11 steps passing in both modes. The first full-reactor attempt failed four stale API-matrix freshness assertions; after canonical export, the local dirty-tree JDK 21 reactor passes all 19 projects in 41:35. Its 256 Surefire reports contain 11,733 testcase children (1,873 non-skipped / 9,860 skipped; zero test failures/errors); 11 Maven summaries total 8,058 tests, with zero XML/Maven identity-reconciliation residual. One ERROR-level Netty `ResourceLeakDetector` warning appeared during the existing Phase-4 observability integration test; its cause and relation to the Prefix change are unknown. Exact receipts and hashes are in [`docs/test-report.md`](../test-report.md). The canonical Dockerfile `builder` attempt stopped on host `ENOSPC` during skipped-test Maven packaging, before producing an image; no runtime was started. |
| Remaining roadmap scope | EP-10 remains partial; REQ-CLUSTER-055 still needs an authorized reserved 900-second HA acceptance window. OWASP Dependency-Check still needs an authorized `NVD_API_KEY`; human decisions remain outstanding for `PARANOID_MODE`, Admin night-palette visual review, and browser-to-Admin authentication. No complete third-party compatibility certification is recorded. |

This remains local dirty-tree evidence only—not clean-source, hosted-CI, packaged-runtime/Failsafe, security-scan, HA-soak, storage-engine parity, power-loss, release, or production acceptance. The generated docs and focused/root receipts are described in [`docs/test-report.md`](../test-report.md). The ADR remains `Proposed`; roadmap order and full-solution scope are unchanged.

## Roadmap status checkpoint (2026-10-28; PUTHDR-009–011 opaque SSE-header metadata retention)

This evidence-only checkpoint does not change ADR status (`Proposed`), decision order, or scope. REQ-SINGLENODE-PUTHDR-009–011 close only opaque SSE-related header metadata retention and HEAD projection on the unsecured single-node in-memory backend. They do not validate encryption, SSE-C key behavior, or KMS invocation; `PutObject` remains partial.

| Decision item | Latest evidence-based status and limits |
|---|---|
| S3-P1/S3-P2 core semantics | The three PUTHDR scenarios carry exact scenario-level `@implemented-and-validated` status for their named header-retention outcomes. No encryption support, storage-engine parity, broad PutObject compatibility, or broader S3 compatibility is implied. |
| Gherkin and generated evidence | Canonical Dockerfile source export reports 892 scenarios / 49 shared feature files. The explicit-status audit records 588 exact closures / 776 non-smoke definitions, 188 open definitions, and zero conflicts; Phase-5 is 60/79 and the single-node surface is 67/157. These are declared statuses, not pass rates. The API matrix continues to mark PutObject partial. |
| Validation boundary | The post-wording WebTestClient runner passes the three scenarios in 5/5, 5/5, and 6/6 steps. The local dirty-tree JDK 21 full reactor passes all 19 projects in 41:43 after an earlier ReqCluster046 convergence timeout; a focused diagnostic passes, but the first timeout's cause remains unknown. Focused class/Maven totals are 284/40 and 279/35, respectively (244 non-skipped in both); the five skipped-case difference remains unreconciled. Exact receipts, hashes, and the post-root focused-report provenance caveat are in [`docs/test-report.md`](../test-report.md). |
| Remaining roadmap scope | EP-10 remains partial; REQ-CLUSTER-055 still needs an authorized reserved 900-second HA acceptance window. OWASP Dependency-Check still needs an authorized `NVD_API_KEY`; human decisions remain outstanding for `PARANOID_MODE`, Admin night-palette visual review, and browser-to-Admin authentication. No complete third-party compatibility certification is recorded. |

This local dirty-tree evidence does not establish clean-source, hosted-CI, packaged-runtime/Failsafe, security-scan, HA-soak, encryption, power-loss, release, or production acceptance. It does not change the roadmap sequence or overall S3 scope.

## Roadmap status checkpoint (2026-10-28; PUTHDR-003–007 checksum-header retention)

This evidence-only update does not change ADR status (`Proposed`), decision order, or scope. Five single-node PUTHDR scenarios covering opaque checksum-header retention and named HEAD/GET projections now have exact `@implemented-and-validated` status after all five WebTestClient steps passed in each. The scenarios do not verify checksum bytes, are not AWS CLI-runner validation, and do not establish storage-engine parity or broad PutObject compatibility. The API matrix continues to mark `PutObject` partial.

| Decision item | Latest evidence-based status and limits |
|---|---|
| S3-P1/S3-P2 core semantics | REQ-SINGLENODE-PUTHDR-003–007 close only the five named single-node in-memory header-retention/projection outcomes. Content-MD5 mismatch verification is separately covered by PUTHDR-008. Checksum integrity for these opaque fixtures, broad checksum semantics, backend parity, and full PutObject compatibility remain open. |
| Gherkin and generated evidence | Canonical Dockerfile source export reports 892 scenarios in 49 shared feature files. The explicit status audit records 585 exact closures / 776 non-smoke definitions, 191 open definitions, and zero conflicts; Phase-5 is 60/79 and the single-node surface is 64/157. These are status declarations, not pass rates. `PutObject` remains partial. |
| Validation boundary | The local dirty-tree JDK 21 full reactor passes all 19 projects in 41:31. Its 256 fresh Surefire reports contain 11,730 testcase children (1,871 non-skipped / 9,859 skipped, zero failures/errors); 11 Maven module summaries total 8,055 tests (1,871 non-skipped), with zero XML/Maven identity-reconciliation residual. Post-root Cucumber JSON confirms all five WebTestClient scenarios pass 5/5 steps with exact status. Receipts and hashes are in [`docs/test-report.md`](../test-report.md). |
| Remaining roadmap scope | EP-10 remains partial; REQ-CLUSTER-055 still needs an authorized reserved 900-second HA acceptance window. OWASP Dependency-Check still needs an authorized `NVD_API_KEY`; human decisions remain outstanding for `PARANOID_MODE`, Admin night-palette visual review, and browser-to-Admin authentication. No complete third-party compatibility certification is recorded. |

This is local dirty-tree evidence only—not clean-source, hosted-CI, packaged-runtime/Failsafe, security-scan, HA-soak, checksum-byte integrity for these fixtures, storage-engine parity, power-loss, release, or production acceptance. Detailed runner, root, export, status-audit, and source-check receipts are in [`docs/test-report.md`](../test-report.md).

## Roadmap status checkpoint (2026-10-28; REQ-SINGLENODE-EXT-005 mixed DeleteObjects results)

This evidence-only update does not change ADR status (`Proposed`), decision
order, or scope. It records the Quiet=false companion to the already validated
Quiet=true mixed-result scenario. Both shared Business Need scenarios use one
versionless key and one key selecting `never-created-version`; they require a
per-key `NoSuchVersion`, preserve the selected-version target's exact current
bytes, and delete only the versionless key. Quiet=true suppresses the successful
`Deleted` result but not the error; Quiet=false reports both the successful
entry and the error. WebTestClient and AWS CLI each pass all 11 scenario steps
in both modes. No production source changed, and these outcomes do not implement
object-version history or full DeleteObjects semantics; the API matrix remains
partial for DeleteObjects.

| Decision item | Latest evidence-based status and limits |
|---|---|
| S3-P1/S3-P2 core semantics | REQ-SINGLENODE-EXT-005 now has exact scenario-level closures for unavailable selected-version fail-closed behavior and mixed versionless-success/selected-version-error results under both Quiet settings. These are limited to the single-node in-memory backend; version history, delete markers, broad S3 compatibility, and storage-engine parity remain open. |
| Gherkin and generated evidence | Canonical Dockerfile source export reports 892 scenarios in 49 shared feature files. The explicit status audit records 580 exact closures / 776 non-smoke definitions, 196 open definitions, and zero conflicts; Phase-5 is 60/79 and the single-node surface is 59/157. These are declared statuses, not pass rates. The generated API matrix continues to mark DeleteObjects partial. |
| Validation boundary | The local dirty-tree JDK 21 reactor passes all 19 projects in 41:21. Its 256 fresh Surefire reports contain 11,730 testcase children (1,871 non-skipped / 9,859 skipped, zero failures/errors); 11 Maven module summaries total 8,055 tests (1,871 non-skipped), with zero XML/Maven identity-reconciliation residual. Post-root Cucumber JSON confirms all 11 steps pass in both client modes for the Quiet=false scenario. Exact receipts and hashes are in the [test report](../test-report.md). |
| Remaining roadmap scope | EP-10 remains partial; REQ-CLUSTER-055 still needs an authorized reserved 900-second HA acceptance window. OWASP Dependency-Check still needs an authorized `NVD_API_KEY`; human decisions remain outstanding for `PARANOID_MODE`, Admin night-palette visual review, and browser-to-Admin authentication. No complete third-party compatibility certification is recorded. |

This is local dirty-tree evidence only—not clean-source, hosted-CI,
packaged-runtime/Failsafe, security-scan, HA-soak, power-loss, release, or
production acceptance. Detailed runner, root, export, status-audit, and source
check receipts are in [`docs/test-report.md`](../test-report.md).

## Roadmap status checkpoint (2026-10-28; refreshed after PUTHDR-017/018, PUTHDR-001, and PUTHDR-008)

This evidence checkpoint does not change ADR status (`Proposed`), decision order, or scope. PUTHDR-017/018 validate only that unsupported object-level `?lock` and `?archive` PUT query forms return HTTP 501 / `NotImplemented` and preserve current bytes through WebTestClient; they do not implement Object Lock or archive transitions. PUTHDR-001 validates acceptance of the exact arbitrary value `StorageClass=PARANOIC_MODE` and byte preservation through WebTestClient and AWS CLI on the single-node in-memory backend. PUTHDR-008 validates the named Content-MD5 mismatch rejection as `BadDigest`, preservation of committed bytes, and request-only checksum metadata filtering. These outcomes do not establish storage-engine parity, durability, or broad PutObject compatibility; the 111-operation matrix remains 20 `@implemented-and-validated`, 25 `@partial`, 1 `@config-only`, and 65 pending-evidence operations, with `PutObject` still partial. PUTHDR-001 also does not close the separate user-held `PARANOID_MODE` decision/slice.

| Decision item | Latest evidence-based status and limits |
|---|---|
| S3-P1/S3-P2 core semantics | These shared PUTHDR scenarios carry exact `@implemented-and-validated` status only for their named single-node in-memory outcomes. PUTHDR-017/018 reject unsupported query subresources before generic PutObject can overwrite data; PUTHDR-001 accepts `PARANOIC_MODE` and reads back exact bytes; PUTHDR-008 maps checksum mismatch/invalidity to `BadDigest` / `InvalidDigest`, preserves original bytes, and filters request-only `Content-MD5`. No storage-engine, cluster, full Object Lock/archive, or broad compatibility claim follows. Previously validated narrow CORS, lifecycle, website, tagging, CRUD, and header outcomes retain their individual limits. |
| Gherkin and generated evidence | Canonical Dockerfile source export reports 889 scenarios in 49 shared feature files. The explicit status audit records 773 non-smoke definitions, 577 exact closures, 196 open definitions, and zero conflicts; Phase-5 is 60/79 and the single-node surface is 56/154. These are declared scenario tags, not pass rates. The generated API matrix remains 20 implemented-and-validated / 25 partial / 1 config-only / 65 pending-evidence. |
| Validation and reactive boundary | The local dirty-tree JDK 21 full reactor passes all 19 projects in 40:45; its 256 fresh Surefire reports contain 11,718 testcase children (1,865 non-skipped / 9,853 skipped), zero failures/errors, and zero XML/Maven identity-reconciliation residual. Post-root Cucumber JSON confirms the new PUTHDR-017/018 fail-closed outcomes and the previous promoted CRUD/header scenarios in their applicable client modes. Focused PUTHDR-001 class/Maven totals retain an unexplained eight-test/eight-skip discrepancy. The source-reviewed reactive inventory records 13,269 scopes / 37,252 outbound events; RX-00 remains partial, runtime validation false, and next-wave readiness false. Exact receipts and limits are in the [test report](../test-report.md). |
| Remaining roadmap scope | EP-10 remains partial; REQ-CLUSTER-055 still needs an authorized reserved 900-second HA acceptance window. OWASP Dependency-Check still needs an authorized `NVD_API_KEY`; the user-held `PARANOID_MODE`, Admin night-palette visual review, and browser-to-Admin authentication decisions remain outstanding. No complete third-party compatibility certification is recorded. |

This checkpoint is local dirty-tree evidence only. It does not claim clean-source, hosted-CI, packaged-runtime/Failsafe, security-scan, HA-soak, durable storage-engine checksum/storage-class behavior, Object Lock/archive support, power-loss, release, or production acceptance. The ADR remains `Proposed`; roadmap order and full-solution scope are unchanged. Detailed focused-runner, full-reactor, Cucumber JSON, source-export, status-audit, and source-hygiene receipts are recorded in [`docs/test-report.md`](../test-report.md).

## Roadmap status checkpoint (2026-10-27; refreshed after REQ-S3-009-O and post-O validation)

This evidence checkpoint supersedes the dated S3-P1/S3-P2 counts above but does not change ADR status (`Proposed`), decision order, or scope. Canonical Dockerfile `documentation-source-export` reports 873 scenarios in 48 feature files. The explicit scenario-tag audit records 757 non-smoke definitions (365 Business Needs / 392 Abilities), 551 exact `@implemented-and-validated` closures (231 / 320), 206 open definitions, and zero status conflicts. The four-file Phase-5 S3 scope is 51/69; the single-node backend surface is 40/149. The 111-operation S3 matrix remains 23 `@implemented-and-validated`, 22 `@partial`, 1 `@config-only`, and 65 pending-evidence operations. The reactive syntax inventory records 13,211 scopes / 37,086 outbound events; RXB-S3-CORS binds 67 targeted scopes after manual re-review, but runtime validation remains false and RX-00 remains partial.

| Decision item | Latest evidence-based status and limits |
|---|---|
| S3-P1/S3-P2 core semantics | REQ-S3-017 validates nested `IndexDocument/Suffix` and `ErrorDocument/Key` readback/deletion; REQ-S3-018 validates `RedirectAllRequestsTo/HostName=www.example.org` and `Protocol=https` readback/deletion through shared Phase-5 WebTestClient and AWS CLI examples (13/13 steps each, separate one-node storage-engine roots). The website operation rows remain partial; neither scenario validates hosting/routing, actual HTTP redirects, or broad compatibility. REQ-S3-009-A/B/C/D/E/H/K/N/O validate narrow CORS outcomes through both client modes; the post-O root JSON records 21 CORS executions / 235 passing steps per runner, with M excluded. D validates `AllowedHeaders: *` echo, N validates case-insensitive `x-amz-*` matching/echo, and O validates the pinned explicit-origin credential and exposed-header response example. `S3CorsHandler` matches exact or single-wildcard allowed headers, echoes requested header tokens, and only emits credentials for explicit response origins; these outcomes do not establish browser credential execution or complete CORS support. REQ-S3-009-M remains `@partial @validation-pending` for the full credentialed-browser, all-method/header, and pinned S3 conformance contract; both Phase-5 runners exclude it until its full workflow is implemented. `PutBucketCors` consequently remains partial; the narrow scenario closures do not declare operation-level compatibility. REQ-S3-015/016 lifecycle projection/readback outcomes remain partial and do not establish expiration enforcement. Other narrow outcomes and their limits are retained in the detailed test report. |
| Validation boundary | Fresh current-source JDK 21 `mvn -B --no-transfer-progress -Djava.io.tmpdir="$TMPDIR" test` passes all 19 reactor projects after REQ-S3-009-O: `target/root-test-post-req-s3-009-o-cors-jdk21-20261027-r1.log` (SHA-256 `ec8cf433e8717968d9523454c7c3aea8d04721d200f591469061bdd42828d00b`), audit `target/root-test-post-req-s3-009-o-cors-jdk21-20261027-r1-audit.json`. Its 255 fresh Surefire reports contain 11,620 testcase children (1,830 non-skipped / 9,790 skipped; zero failures/errors); Maven summaries total 7,982 (1,830 / 6,152), and duplicate-identity reconciliation has zero residual. Both root Cucumber JSON reports contain 21 selected CORS executions / 235 passing steps with M excluded. Canonical Docker source export reports 873 scenarios / 48 feature files and byte-matches tracked outputs; the Dockerfile `builder` skips tests and is not runtime acceptance. Exact receipts, hashes, extracted-output comparisons, and audit are in the [test report](../test-report.md). No clean-source, hosted-CI, packaged-runtime/Failsafe, security-scan, HA-soak, power-loss, release, or production acceptance is claimed. |
| Distributed production readiness and certification | EP-10 remains partial; REQ-CLUSTER-055 still needs an authorized reserved 900-second HA acceptance window. No complete third-party compatibility certification is recorded. |

The refreshed explicit-tag audit is `target/gherkin-status-audit-post-req-s3-009-o-cors-20261027-r1.json` (SHA-256 `58fe99728936a4054e8524e456d86ca4f011ec650e89807b79b98e81ffba7b2d`); it records 551 exact closures / 757 non-smoke definitions (231 Business Needs / 320 Abilities), 206 open definitions, and zero status conflicts. Canonical Docker export receipt `target/doc-export-req-s3-009-o-cors-20261027-r1.build.log` (SHA-256 `91d684a2b0be9f33143089cd24b4f6a7461a1929bc4849b24ea3151e29588501`) generated the refreshed appendix, API matrix and reactive inventory; their hashes and current CORS source-review identity are recorded in the [test report](../test-report.md). The post-O root receipt and structured audit above prove all 19 projects pass and test-count reconciliation has zero residual. This checkpoint is evidence-only, keeps `PutBucketCors` and website operations partial, and does not alter ADR status (`Proposed`), decision order, or scope.

## Roadmap status checkpoint (2026-10-27; refreshed after REQ-S3-019 and repository capability validation)

This later evidence checkpoint supersedes the aggregate counts in the earlier 2026-10-27 checkpoint above. It does not change ADR status (`Proposed`), decision order, or scope.

| Decision item | Current evidence-based status and limits |
|---|---|
| S3-P1/S3-P2 core semantics | The 111-operation matrix remains 23 `@implemented-and-validated`, 22 `@partial`, 1 `@config-only`, and 65 pending-evidence operations; `PutObject` remains partial. Shared REQ-S3-019-A/B/C/D validates `If-None-Match: *` create-once, `If-Match` compare-and-swap with stale-writer rejection, absent-destination rejection, and exactly-one-winner concurrent create. WebTestClient and AWS CLI each pass all 46 scenario steps against separate one-node storage-engine roots and explicit YAML catalogs. These exact scenarios do not establish broad PutObject compatibility, cluster/backend parity, or cross-process concurrency. The internal `REQ-REPO-COND-001` Ability separately validates that `ReactiveObjectService` rejects conditional writes before consuming request bytes when its in-memory test repository lacks the atomic conditional-write port, preserving the committed ETag and body; it is not external S3 evidence and does not prove support in other repositories. |
| Gherkin status and generated outputs | Canonical Dockerfile `documentation-source-export` reports 878 definitions in 49 feature files. The explicit scenario-tag audit records 762 non-smoke definitions (369 Business Needs / 393 Abilities), 556 exact `@implemented-and-validated` declarations (235 / 321), 206 open definitions, and zero conflicts. The four-file Phase-5 S3 scope is 55/73; the single-node backend surface is 40/149. These are declarations, not a pass rate. The generated appendix, operation matrix and reactive inventory are byte-identical to the Docker export; the matrix status remains conservative. |
| Validation boundary | The post-change JDK 21 full Maven `test` reactor passes all 19 projects in 39:54: `target/root-test-post-repo-cond-001-jdk21-20261027-r1.log` (SHA-256 `8b62c88ea98564b9cf9ea3fdb5448d34ac3dd8eb5db2e2b7082e2a42b9807bec`), with structured audit `target/root-test-post-repo-cond-001-jdk21-20261027-r1-audit.json`. The 256 fresh Surefire XML reports contain 11,645 testcase children (1,839 non-skipped / 9,806 skipped; zero failures/errors); Maven module summaries separately total 7,991 (1,839 / 6,152), and the XML/Maven identity reconciliation residual is zero. Exact scenario reports and count reconciliation are documented in the [test report](../test-report.md). |
| Distributed readiness and runtime review | EP-10 remains partial; REQ-CLUSTER-055 still requires an authorized reserved 900-second HA acceptance window. The reactive inventory remains RX-00 partial (13,239 scopes / 37,181 outbound events); runtime validation remains false. No clean-source, hosted-CI, packaged-runtime/Failsafe, security-scan, HA-soak, power-loss, release, or production acceptance is claimed. |

The refreshed parser audit is `target/gherkin-status-audit-post-repo-cond-001-20261027-r1.json` (SHA-256 `785fa6784f5623871bd47aeab22d20e5be4a90c1d44877fb8d1714d304a33eaa`). Canonical Dockerfile source export build receipt `target/doc-export-conditional-write-repository-capability-20261027-r1.build.log` (SHA-256 `f2c9eb081b950c6f15c29e299073597f5ab506c23d15a190ca627e24ac0bdb2d`) generated the current appendix, API matrix, and reactive inventory; their hashes are recorded in the [test report](../test-report.md). This checkpoint preserves the distinction between exact conditional-write scenario closures and the still-partial PutObject operation, and does not promote backend parity or overall S3 completion.

**REQ-S3-011 storage-engine GetObjectAttributes checkpoint (2026-10-26):** the shared Phase-5 Business Need requests ETag and ObjectSize for `attributes-archive/reports/attributes.txt`, verifies the exact PutObject ETag is preserved and the object is 20 bytes, and runs against separate one-node storage-engine roots with YAML catalogs. WebTestClient and AWS CLI each pass the same 9-step scenario; the post-change JDK 21 full-reactor run passes all 19 projects. The narrow scenario is `@implemented-and-validated`; the 111-operation `GetObjectAttributes` matrix entry remains partial. This does not validate checksum fields, non-standard storage classes, multipart parts, encryption, version selection, or broad AWS compatibility. Focused/root receipts, Cucumber JSON, generated-output comparisons, and dirty-tree evidence boundaries are in the [test report](../test-report.md).

**REQ-S3-012 storage-engine GetObjectAttributes StorageClass checkpoint (2026-10-26):** the shared Business Need requests `StorageClass` for a stored object and verifies `STANDARD` through WebTestClient and AWS CLI, each with 7/7 passing steps and one-node storage-engine catalogs. This closes only the selected `STANDARD` outcome; non-standard storage-class mapping and broader GetObjectAttributes semantics remain open. The 111-operation matrix still marks the operation partial. The Dockerfile source export and subsequent 19-project JDK 21 reactor run pass; the inherited status audit reports 537 exact closures / 741 roadmap definitions. The test report retains the failed setup-root attempt and the first stale-generated-matrix root attempt as well as successful receipts. No ADR status, decision order, or scope changes.

**REQ-S3-016 legacy PutBucketLifecycle checkpoint (2026-10-27):** the shared Phase-5 Business Need uses the deprecated AWS CLI `put-bucket-lifecycle` operation (and the shared S3 lifecycle PUT request shape in WebTestClient) to store one enabled `tmp/` expiration rule with 30 days, then reads the rule using both legacy `GetBucketLifecycle` and current `GetBucketLifecycleConfiguration`. The direct legacy `Prefix` and modern `Filter/Prefix` representations each match the configured rule. The two one-node storage-engine examples use separate filesystem roots and the declared YAML catalogs; each passes all 11 scenario steps. No production source change was needed; only runner glue was added. The `PutBucketLifecycle` matrix row is `partial`, not complete. The canonical Dockerfile export reports 868 scenarios / 48 files, and the refreshed parser audit `target/gherkin-status-audit-post-req-s3-016-put-legacy-lifecycle-20261027-r2.json` records 540 exact scenario-level closures / 752 non-smoke definitions. The JDK 21 full reactor passes all 19 projects in 39:04; 255 fresh Surefire reports contain 11,600 testcase children (1,820 non-skipped / 9,780 skipped; zero failures/errors), while Maven summaries separately total 7,970 (1,820 / 6,150), with the 3,630 difference reconciled per module to duplicate identities minus repeated executed identities and zero residual. The 111-operation matrix is 23 implemented-and-validated / 19 partial / 1 config-only / 68 pending. The lifecycle operation family remains partial, and the scenario establishes neither expiration enforcement nor broader S3 compatibility. Focused evidence and report-rollup limits are in the [test report](../test-report.md). This checkpoint does not change ADR status, decision order, or scope.

**REQ-S3-015 legacy lifecycle operations checkpoint (2026-10-27):** the shared S3 `GET /{bucket}?lifecycle` request shape backs both AWS `GetBucketLifecycle` and `GetBucketLifecycleConfiguration`; the tested legacy CLI model expects direct `Prefix`, while the current configuration model expects `Filter/Prefix`. The S3 adapter now emits both representations from one stored prefix, and the shared one-node storage-engine WebTestClient/AWS CLI scenario verifies legacy read, legacy delete, and modern post-delete absence (13/13 steps per mode). The canonical Dockerfile source export reports 867 scenarios / 48 files; the 19-project JDK 21 reactor passes after regenerating stale documentation and rebinding the manually reviewed lifecycle source scopes. The 111-operation matrix remains 23 implemented-and-validated / 18 partial / 1 config-only / 69 pending; both legacy operation rows are partial, and broader lifecycle compatibility and enforcement remain open. The source-bound lifecycle review stays runtime-pending; no RX-00 completion, new route, lifecycle-enforcement, or power-loss claim follows. Receipts and limitations are in the [test report](../test-report.md). This checkpoint does not change ADR status, decision order, or scope.

**REQ-S3-006-E bucket-tag absence checkpoint (2026-10-26):** `GetBucketTagging` now returns HTTP 404 `NoSuchTagSet` when a bucket has no non-empty tag set, including after `DeleteBucketTagging`. The shared storage-engine scenario passes all 16 steps in WebTestClient and AWS CLI; the updated single-node scenario passes 14 WebTestClient steps and 15 AWS CLI steps. The production handler change closes only this exact S3 response outcome; single-node tagging and the `GetBucketTagging`/`DeleteBucketTagging` operation rows remain partial. Focused RED/GREEN and root receipts, the unexplained initial ReqCluster032 fork exit, generated-output evidence, and local-evidence boundaries are in the [test report](../test-report.md). This checkpoint does not alter ADR status, order, or scope.

**REQ-S3-009-L missing CORS configuration checkpoint (2026-10-26):** the shared CORS Business Need verifies that `GetBucketCors` on `cors-unconfigured-bucket` returns HTTP 404 with `NoSuchCORSConfiguration`; WebTestClient and AWS CLI each pass all four steps, and the subsequent JDK 21 full reactor passes all 19 projects. This exact configuration-not-found outcome is `@implemented-and-validated`; `GetBucketCors` and the broader CORS API remain partial. The test report records runner JSON, generated-output and full-reactor evidence, and dirty-tree limits. This checkpoint does not alter ADR status, decision order, or scope.

**REQ-S3-010 pagination checkpoint (2026-10-26):** the shared Phase-5 scenarios pass ordered resumption, zero-key pages, unissued-token rejection, and tampered-token rejection in WebTestClient and AWS CLI. Tokens are HMAC-SHA256 cursors bound to version, bucket, prefix, and last key; a process-local random key is used when no secret is configured, so cross-listener/restart continuation requires shared configured key material. The single-node filesystem repository now uses `S3ObjectManifestReferenceStore.findByBucketPage` to seek the ordered current-reference map by bucket/prefix/cursor and return at most `maxKeys + 1` candidates; the full-bucket `findByBucket` path also walks its ordered map range. The maintainer-facing feature validates lookahead, examined-entry bounds, cursor resumption, internal-prefix filtering, and unsigned UTF-8 ordering. The cluster repository has no page override and inherits the default that sorts a complete bucket stream. Page candidate traversal/retention is bounded for the single-node path, but its process-wide current-reference map still uses O(N) memory; runtime resource certification, cluster paging, broader compatibility, and cross-listener/restart token configuration remain open. REQ-S3-010 therefore remains `@partial`. Receipts, the stale-appendix failed attempt and successful post-export JDK 21 full-reactor rerun, generated-document comparison, reactive-boundary review, status audit, and scope limits are recorded in [`docs/test-report.md`](../test-report.md). This checkpoint does not alter ADR status, decision order, or scope, and does not promote any status tag.

## Initial EP-1 scope

The first EP-1 slice is deliberately narrow and blocking:

- reject anonymous S3 requests in secured mode;
- accept correctly signed SigV4 requests for a configured access key;
- reject unknown access keys, bad signatures, stale dates, and payload-hash
  mismatches;
- deny by default when no policy/ACL grants the action;
- enforce bucket policy, ACL, PublicAccessBlock, and expected-owner checks for a
  representative object read/write path;
- emit durable audit events for allow/deny decisions without leaking secret keys
  or object bodies;
- prove SSE stores encrypted bytes at rest, not only metadata headers.

Status update (2026-07-10): EP-1 is `@implemented-and-validated` for the
declared local built-in scope. All current EP-1 WebTestClient and AWS CLI/e2e
scenarios are wired through a Spring Security Reactive backbone
(`SecurityWebFilterChain`, SigV4 `ServerAuthenticationConverter`, reactive
authentication/authorization managers, and S3 XML security handlers). Anonymous,
unknown-key, bad-signature, stale-date, and payload-hash-mismatch requests are
rejected; valid keys are accepted; authenticated principals without an allow rule
are denied by default; explicit deny overrides allow; PublicAccessBlock blocks
public ACL reads; expected bucket owner mismatch denies the request; durable
redacted audit is recorded; and an SSE-S3 encrypted-at-rest inspection slice
passes. Additional EP-1 service specs validate encrypted durable access-key
storage with revocation, durable policy reload, file-backed tamper-evident audit
logging, and durable local key-management material. ADR 0062 later removed the
unrequested per-event audit fsync while preserving reload and integrity behavior. Future external identity
federation (OIDC/LDAP/Kerberos/STS) remains KA-4 scope rather than an EP-1
blocker.

## EP-2 status update

Status update (2026-07-10): EP-2 is `@implemented-and-validated` for the declared
storage-engine metadata durability scope. Object tags and object ACL metadata have
WebTestClient restart-simulation Cucumber coverage in `PhaseEp2MetadataDurabilityCucumberTest`,
alongside the combined bucket/object/multipart metadata scenario. `PhaseEp2MetadataDurabilityFullRestartCucumberTest`
adds full Spring stop/start evidence for bucket registry, multipart upload state,
legal hold, object lock configuration, retention, object encryption, object restore
state, object tags, object ACL metadata, CORS, notification, bucket object-lock,
inventory-table, journal-table, ABAC, metadata, metadata-table, and the combined
bucket/object-tag/object-ACL/multipart metadata scenario. REQ-DUR-001 through
REQ-DUR-005 are now `@implemented-and-validated` for storage-engine mode; the
remaining EP-2 scenarios are explicit in-memory-profile exemption checks rather
than storage-engine durability gaps. Object ACLs are persisted in a durable
storage-root sidecar (`metadata/s3-object-acls`) through the S3 adapter boundary.

## Roadmap evidence checkpoint (2026-10-27; REQ-S3-006 object tagging)

This evidence-only checkpoint does not change ADR status (`Proposed`), decision
order, or scope. Shared REQ-S3-006-G/H validate the ten-tag replacement limit
and malformed-XML rejection with preservation of committed object tags; both S3
client modes validate G, while H is WebTestClient-only. REQ-S3-006-J validates
duplicate-key rejection and preservation of the committed tag in both modes.
REQ-S3-006-K validates 128/256 Unicode-code-point key/value boundaries, rejects
overlong components as `InvalidTag`, and preserves the committed boundary tag;
WebTestClient and AWS CLI each pass both examples. JavaSpec RED failed both
length-overflow examples as expected and GREEN passed all five subject examples.
REQ-S3-006-I records that version-specific Put/Get/DeleteObjectTagging requests
return `NotImplemented` and leave current-object tags unchanged; it remains
`@not-implemented` and does not claim object-version support. The explicit-tag
audit records 883 definitions / 49 files, 560 exact closures, and zero status
conflicts; this is declaration coverage, not a pass rate. The 111-operation
matrix conservatively records 20 implemented-and-validated, 25 partial, 1
config-only, and 65 pending-evidence operations; all three object-tagging
operation rows remain partial. The post-K local JDK 21 full reactor passes all 19 projects in 40:15; 256 fresh
Surefire reports contain 11,669 testcase children (1,854 non-skipped), zero
failures/errors, and XML/Maven identity reconciliation residual zero. The
current explicit-tag audit records 883 definitions / 49 files, 560 exact
closures, and zero status conflicts; this is declaration coverage, not a pass
rate. These results are not clean-source, hosted-CI, packaged-runtime, HA-soak,
power-loss, release, or production acceptance. Detailed scenario receipts,
generated-output hashes, and XML/Maven reconciliation are recorded in
`docs/test-report.md`.

## Roadmap evidence checkpoint (2026-10-27; REQ-S3-006-L bucket-tag limits)

This evidence-only checkpoint does not change ADR status (`Proposed`), decision
order, or scope. The shared REQ-S3-006-L Business Need validates the exact S3
bucket-tag outcomes: 50 tags with 128/256 Unicode-code-point key/value
boundaries, `InvalidTag` for a 51st tag or overlong component, and preservation
of the committed 50-tag set. WebTestClient and AWS CLI each pass three examples
and 30 steps against separate one-node storage-engine roots. The scenario is
`@implemented-and-validated` only for those limits and preservation outcomes;
the `PutBucketTagging`, `GetBucketTagging`, and `DeleteBucketTagging` operation
rows remain partial, and broad S3 compatibility is not claimed. The 111-operation
matrix remains 20 implemented-and-validated / 25 partial / 1 config-only / 65
pending-evidence.

The post-L explicit scenario audit records 884 definitions / 49 feature files,
116 protocol-smoke scenarios, 768 non-smoke definitions, 561 exact
`@implemented-and-validated` declarations, 207 open definitions, and zero status
conflicts. Phase-5 S3 is 60/79; single-node coverage is 40/149. These are
declarations, not a pass rate. The JDK 21 full reactor passes all 19 projects
in 40:26; 256 fresh Surefire reports contain 11,687 testcase children (1,860
non-skipped / 9,827 skipped, zero failures/errors), and XML/Maven identity
reconciliation has zero residual. `docs/test-report.md` records the incomplete
first attempt, focused cluster diagnostic, successful full-reactor retry,
runner JSON, source export, and validation boundaries. The Dockerfile builder
target is checked against this refreshed report; its receipt is under
`target/doc-builder-post-req-s3-006-l-bucket-tag-limits-20261027-r2.build.log`.
Builder packaging is documentation/UI package evidence, not runtime acceptance.
No clean-source, hosted-CI, packaged-runtime/Failsafe, security-scan, HA-soak,
power-loss, release, or production acceptance is claimed.

## Roadmap evidence checkpoint (2026-10-28; single-node CRUD 004/005)

This evidence-only checkpoint leaves ADR status `Proposed` and does not change
roadmap order or scope. Four existing Business Need scenarios for
REQ-SINGLENODE-CRUD-004/005 now carry `@implemented-and-validated`: WebTestClient
and AWS CLI each validate `StorageClass=STANDARD` PutObject readback and
slash-containing object-key put/read/list/delete on the single-node in-memory
backend. This is an exact development/test backend outcome, not durability,
storage-engine parity, or broad S3 compatibility; no production code changed.
The generated API matrix still marks `PutObject` partial and remains 20
implemented-and-validated / 25 partial / 1 config-only / 65 pending-evidence.

The post-promotion explicit-status audit reports 884 definitions, 116
protocol-smoke and 768 non-smoke; 565 exact closures, 203 open definitions, and
zero conflicts. Phase-5 S3 is 60/79 and the single-node surface is 44/149. The
JDK 21 reactor passes all 19 projects in 40:29; 256 fresh Surefire reports
contain 11,687 testcase children (1,860 non-skipped / 9,827 skipped, zero
failures/errors) and XML/Maven reconciliation residual zero. These counts are
recorded in `docs/test-report.md`; they are local dirty-tree evidence, not
clean-source, hosted-CI, packaged-runtime/Failsafe, security-scan, HA-soak,
power-loss, release, or production acceptance. The Dockerfile builder target
is checked after this report refresh at
`target/doc-builder-post-singlenode-crud-004-005-promotions-20261028-r1.build.log`;
its Maven package skips tests and is documentation/UI packaging evidence only.

## Roadmap evidence checkpoint (2026-10-28; single-node CRUD-010 overwrite)

This evidence-only checkpoint leaves ADR status `Proposed` and does not change
roadmap order or scope. The shared Business Need now requires exact GetObject
bytes and HeadObject user metadata after replacing a stored object, removal of
superseded metadata, and successful DeleteObject unreachability. WebTestClient
and AWS CLI each pass all 17 scenario steps for the single-node in-memory
development/test backend. No production code changed; runner glue makes the
metadata assertions executable in both modes. This does not establish
storage-engine parity, durability, or broad PutObject compatibility, and the
111-operation matrix continues to mark PutObject partial.

The post-promotion audit reports 885 definitions / 116 protocol-smoke / 769
non-smoke, 567 exact scenario closures / 202 open definitions, and zero status
conflicts; Phase-5 S3 is 60/79 and the single-node surface is 46/150. The local
JDK 21 reactor passes all 19 projects in 40:46; 256 fresh Surefire reports
contain 11,689 testcase children (1,861 non-skipped / 9,828 skipped, zero
failures/errors) and XML/Maven identity reconciliation residual zero. These
are dirty-tree local declarations and execution evidence, not clean-source,
hosted-CI, packaged-runtime/Failsafe, security-scan, HA-soak, power-loss,
release, or production acceptance. The Dockerfile builder receipt after this
report refresh is `target/doc-builder-post-singlenode-crud-010-overwrite-metadata-20261028-r1.build.log`; it skips tests and validates documentation/UI packaging only.

## Roadmap evidence checkpoint (2026-10-28; single-node PUTHDR-002 metadata)

This evidence-only checkpoint leaves ADR status `Proposed` and does not alter
roadmap order or scope. The shared Business Need validates the exact
`x-amz-meta-project=magrathea` PutObject/HeadObject outcome through WebTestClient
and AWS CLI against the single-node in-memory development/test backend. No
production code changed; this closes neither storage-engine metadata behavior
nor broader PutObject compatibility, and the API matrix continues to mark
PutObject partial.

The explicit-status audit reports 886 definitions / 116 protocol-smoke / 770
non-smoke, 569 exact scenario closures / 201 open definitions, and zero status
conflicts; Phase-5 S3 remains 60/79 and single-node coverage is 48/151. The
local JDK 21 reactor passes all 19 projects in 40:44; 256 fresh Surefire reports
contain 11,712 testcase children (1,862 non-skipped / 9,850 skipped, zero
failures/errors) and XML/Maven identity reconciliation residual zero. The full
validation boundary and the unexplained focused-runner roll-up discrepancy are
recorded in `docs/test-report.md`. The Dockerfile builder receipt after this
report refresh is `target/doc-builder-post-singlenode-puthdr-002-user-metadata-20261028-r1.build.log`; it skips tests and validates documentation/UI packaging only.

## Roadmap evidence checkpoint (2026-10-28; single-node PUTHDR-014 version-ID absence)

This evidence-only checkpoint leaves ADR status `Proposed` and does not alter
roadmap order or scope. The shared Business Need confirms that a successful
PutObject omits its version identifier while versioning is disabled, as observed
through both WebTestClient and AWS CLI on the single-node in-memory backend. It
does not establish versioning-enabled history or broader S3 versioning support;
bucket versioning configuration remains config-only and PutObject remains
partial. No production code changed.

The explicit-status audit reports 887 definitions / 116 protocol-smoke / 771
non-smoke, 571 exact scenario closures / 200 open definitions, and zero status
conflicts; Phase-5 S3 remains 60/79 and the single-node surface is 50/152. The
local JDK 21 reactor passes all 19 projects in 40:32; 256 fresh Surefire reports
contain 11,714 testcase children (1,863 non-skipped / 9,851 skipped, zero
failures/errors) and XML/Maven reconciliation residual zero. The dirty-tree
validation boundary and focused-runner roll-up discrepancy are recorded in
`docs/test-report.md`. The Dockerfile builder receipt after this report refresh
is `target/doc-builder-post-singlenode-puthdr-014-version-id-20261028-r1.build.log`; it skips tests and validates documentation/UI packaging only.

## Roadmap evidence checkpoint (2026-10-28; DeleteObjects selected-version fail-closed outcome)

This evidence-only checkpoint leaves ADR status `Proposed` and does not change
roadmap order or scope. The shared REQ-SINGLENODE-EXT-005 Business Need now
validates a batch selecting `never-created-version` for an existing object:
WebTestClient and AWS CLI each receive HTTP 200 with a per-key
`NoSuchVersion` error containing the key and VersionId, including when
`Quiet=true`, then read back the unchanged current bytes. The scenario alone is
`@implemented-and-validated` on the single-node in-memory backend. It does not
implement version history or establish versioning support, storage-engine
parity, durability, or broad DeleteObjects compatibility; the API matrix keeps
DeleteObjects partial.

The refreshed explicit-status audit records 890 definitions / 116
protocol-smoke / 774 non-smoke, 578 exact closures / 196 open definitions, and
zero conflicts; Phase-5 is 60/79 and the single-node surface is 57/155. These
are declared status counts, not pass rates. The local dirty-tree JDK 21 reactor
passes all 19 projects in 41:41; 256 fresh Surefire reports contain 11,722
testcase children (1,867 non-skipped / 9,855 skipped, zero failures/errors),
and XML/Maven identity reconciliation has zero residual. Canonical Docker
source export generated 890 scenarios from 49 shared feature files. Detailed
runner, source-export, final-check, and documentation-builder receipts and
limits are in `docs/test-report.md`. The Dockerfile builder target skips tests
and is documentation/UI packaging evidence only; no clean-source, hosted-CI,
packaged-runtime/Failsafe, security-scan, HA-soak, power-loss, release, or
production acceptance is claimed.

## Roadmap evidence checkpoint (2026-10-28; mixed versionless/selected-version DeleteObjects batch)

This evidence-only checkpoint leaves ADR status `Proposed` and does not change
the roadmap order or scope. The shared REQ-SINGLENODE-EXT-005 Business Need
now tests one `Quiet=true` DeleteObjects batch containing a versionless key and
a second key selecting `never-created-version`. WebTestClient and AWS CLI each
pass all 11 steps: the selected-version entry returns a per-key `NoSuchVersion`
error despite Quiet suppression, the successful versionless deletion entry is
suppressed, the versionless key is removed, and exact current bytes for the
selected-version key survive. The scenario is explicitly
`@implemented-and-validated` only for this single-node in-memory behavior; no
production source changed. It does not implement object-version history,
versioning, storage-engine parity, durability, or broad DeleteObjects
compatibility; the API matrix keeps DeleteObjects partial.

The refreshed explicit-status audit records 891 definitions / 116
protocol-smoke / 775 non-smoke, 579 exact closures / 196 open definitions, and
zero conflicts; Phase-5 remains 60/79 and the single-node surface is 58/156.
These are status declarations, not pass rates. The local dirty-tree JDK 21
reactor passes all 19 projects in 41:18; 256 fresh Surefire reports contain
11,726 testcase children (1,869 non-skipped / 9,857 skipped, zero
failures/errors), with zero XML/Maven identity-reconciliation residual.
Canonical Docker source export generated 891 scenarios from 49 shared feature
files. Focused and post-root runner JSON, root-test, status-audit, generated
document, packaging, and evidence-boundary details are in
`docs/test-report.md`. No clean-source, hosted-CI, packaged-runtime/Failsafe,
security-scan, HA-soak, power-loss, release, or production acceptance is
claimed.
