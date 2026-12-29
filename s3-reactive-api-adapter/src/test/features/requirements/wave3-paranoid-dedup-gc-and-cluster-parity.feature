@wave3-storage-and-cluster-parity @adr-0135
Feature: PARANOID_MODE v2 Windowed Transform Composition, Dedup GC Fence, and Distributed Ratis Cluster Parity

  @REQ-WAVE3-001 @functional-requirement @non-functional-requirement @implemented-and-validated
  Scenario: S3 HTTP PARANOID_MODE v2 composes DEDUP, COMPRESS, CRYPT, and ERASURE_CODING with Schema-4 manifests and v1 upgrade compatibility
    Given a live S3 server booted with storage-engine and a paranoid-mode-v1 policy catalog
    When the client uploads a reference object to "wave3-paranoid" under "paranoid-mode-v1" and upgrades the catalog to 4-step "paranoid-mode-v2"
    And the client uploads two multi-window objects sharing duplicate 64 KiB windows under "paranoid-mode-v2"
    Then the v2 manifests are persisted at Schema-4 with deduplicated EC shard reuse on disk
    And both the legacy Schema-3 v1 object and the deduplicated Schema-4 v2 objects download byte-for-byte via HTTP GET

  @REQ-WAVE3-002 @functional-requirement @non-functional-requirement @implemented-and-validated
  Scenario: Concurrent deduplicated upload pins shared transformed shards against garbage collection reclamation
    Given an obsolete PARANOID_MODE v2 manifest whose transformed EC shards are pinned by an in-flight deduplicating upload
    When garbage collection executes concurrently while the in-flight upload commits a second referencing manifest
    Then garbage collection defers deleting the pinned shards during the race and preserves full HTTP GET readability of the committed object

  @REQ-WAVE3-003 @functional-requirement @non-functional-requirement @implemented-and-validated
  Scenario: Live 3-voter mTLS Ratis cluster enforces linearizable conditional writes, S3 Bucket and Object Versioning, and bucket deletion guards
    Given a live 3-voter mTLS Ratis S3 cluster booted under "storage-engine,cluster"
    When the client enables S3 Bucket Versioning on "cluster-parity-bucket" and uploads two conditional object versions followed by a delete marker
    Then a competing If-None-Match "*" upload and a stale If-Match upload are rejected linearizably with HTTP 412 PreconditionFailed
    And unversioned GET returns HTTP 404 while versioned GET by historical versionId returns the exact committed payload and DeleteBucket returns HTTP 409 BucketNotEmpty until all versions are removed

  @REQ-WAVE3-004 @functional-requirement @non-functional-requirement @implemented-and-validated
  Scenario: Ratis consensus commits dynamic voter membership transitions with topologyEpoch fencing and compacts terminal repair history across snapshots
    Given the live 3-voter mTLS Ratis control plane with active and terminal repair jobs
    When consensus commits a dynamic voter join and decommission advancing topologyEpoch and executes terminal repair history compaction followed by a snapshot
    Then stale-epoch publications are fenced with STALE_TOPOLOGY_EPOCH and terminal SUCCEEDED or OBSOLETE repair jobs are pruned while active obligations survive snapshot reload
