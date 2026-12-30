@wave2 @scalability @lsm @range-get @cluster-membership
Ability: Wave 2 Core Scalability — O(1) RAM LSM Metadata Index, Sub-20ms Secondary Search, Stripe-Targeted Range GET, and Dynamic Weighted Cluster Membership
  Magrathea Object Storage indexes 1,000,000+ object keys inside a strict -Xmx512m JVM heap
  using a pure-Java 21 NIO LSM-Tree with sub-20ms secondary metadata search, serves partial
  Range GET requests on 256 MiB Post-Quantum PARANOID_MODE objects by reading only the
  intersecting windows/shards from disk, and expands/shrinks live clusters (3 -> 4 -> 3)
  with heterogeneous disk capacity weights without downtime.

  @REQ-WAVE2-001 @functional-requirement @non-functional-requirement @implemented-and-validated
  Scenario: Indexing 1,000,000 keys inside a forked -Xmx512m JVM flushes prefix-compressed SSTables, survives restart, and answers secondary metadata searches in under 20 ms
    Given a forked JVM hard-capped at "-Xmx512m" opening a pure-Java LSM reference and secondary index
    When the forked JVM indexes 1000000 object keys across tags, Parquet content-types, storage classes, sizes, and timestamps and restarts the index from disk
    Then the forked "-Xmx512m" JVM completes without OutOfMemoryError with retained heap below 320 MiB and compacted SSTables on disk
    And secondary searches by exact tag, "application/parquet" content-type, byte-size range, and modified-time range each complete in under 20 ms with exact matching keys

  @REQ-WAVE2-002 @functional-requirement @non-functional-requirement @implemented-and-validated
  Scenario: Partial and suffix Range GET on a 256 MiB Post-Quantum PARANOID_MODE object reads proportional disk bytes rather than the entire file
    Given a 268435456-byte multi-window object stored under Post-Quantum "PARANOID_MODE" with physical disk-read byte accounting
    When an S3 client requests a 65536-byte Parquet footer suffix Range "bytes=-65536" and a 65536-byte cross-window interior Range "bytes=134184960-134250495"
    Then both HTTP 206 Partial Content responses match the exact plaintext slices bit-for-bit
    And the physical bytes read from disk for each 64 KiB Range GET are at most 12 MiB out of the 256 MiB logical object

  @REQ-WAVE2-003 @functional-requirement @non-functional-requirement @implemented-and-validated
  Scenario: Live cluster expands 3 to 4 voters with heterogeneous 1TB vs 4TB capacity weights and drains back to 3 voters via /admin/cluster/membership without downtime
    Given a live 3-voter Ratis and mTLS gRPC cluster "A,B,C" with weight 100 and a running 4th mTLS node "D" with weight 400
    When the administrator joins voter "D" with capacityWeight 400 via POST "/admin/cluster/membership", writes live replicated objects, decommissions "D", drains obligations, and removes "D"
    Then weighted placement assigns the 400-weight capacity tier at least 2.4x more placements than a 100-weight tier while keeping live objects 100% readable across the 3 -> 4 -> 3 transitions and SNAPSHOT_VERSION_12 restart
