# ADR 0141: Pure-Java NIO LSM/SSTable Metadata Index (`O(1)` RAM), Secondary `< 20 ms` Metadata Search, Stripe-Targeted `Range GET`, and Dynamic Capacity-Weighted Cluster Membership (`N >= 3`)

- **Status:** Accepted
- **Date:** 2026-12-30
- **Supersedes / Extends:** Extends ADR 0040, ADR 0095, ADR 0107, ADR 0135, ADR 0139, ADR 0140

## Context

To scale competitively against Ceph, SeaweedFS, GarageHQ, RustFS, and MinIO Enterprise on multi-million-object buckets, multi-hundred-MiB/GiB analytical Parquet files under Post-Quantum `PARANOID_MODE`, and expandable heterogeneous clusters without sacrificing GraalVM `native-musl` portability:

1. **Unbounded Heap Reference Index:** Holding millions of `Reference` aggregates and `Long` size boxes in heap-resident `ConcurrentSkipListMap` / `ConcurrentHashMap` structures causes `O(N)` heap growth (`~1 GiB` per million keys), preventing million-object buckets under `-Xmx512m`.
2. **Bucket-Wide Metadata Search Latency:** Console and analytical workflows filtering by tag, `Content-Type` (e.g. `application/parquet`), `StorageClass`, byte-size range, or modification timestamp previously required `O(N)` `ListObjectsV2` traversal.
3. **Full-Object Read Amplification on Partial `Range GET`:** Analytical query engines (DuckDB, PyIceberg, Trino, Spark) read small Parquet footers (`Range: bytes=-65536`) and column-chunk slices. Reconstructing and decrypting non-intersecting stripes or Schema-4 windows wastes disk I/O and CPU.
4. **Dynamic Cluster Scaling & Heterogeneous Disk Capacities (`N >= 3`):** ADR 0135 introduced consensus Ratis membership opcodes (`JOIN_VOTER`, `DECOMMISSION_VOTER`, `REMOVE_VOTER`, `REPLACE_VOTER`), while runtime gRPC peer admission, EC placement planners, capacity weighting (`1 TB` + `4 TB` nodes/disks), drain-gated rebalance, and the Admin Control Plane surface (`/admin/cluster/membership`) remained fixed to uniform 3-node assumptions.

## Decision

1. **Pure-Java 21 NIO LSM-Tree Ordered Disk Index (`OrderedDiskReferenceIndex` & `OrderedDiskReferenceMap`):**
   - Implement a 100% pure-Java 21 NIO (`FileChannel` + `ByteBuffer` + `CRC32C`, zero JNI/C++, zero `ReentrantLock`) LSM-Tree in `object-store-reactive-repository-storage-engine-infrastructure`:
     - Append-only `CRC32C`-framed WAL (`lsm.wal`) truncated upon MemTable flush;
     - Bounded unsigned-UTF-8 `ConcurrentSkipListMap` MemTable (`S3ObjectKeyOrder` byte order) flushing to immutable `16 KiB` front-coded prefix-compressed SSTables (`sst-<seq>.sst`);
     - Flat primitive-array Sparse Block Index (`~580 KiB` RAM per `1,000,000` keys), 10-bit/key Kirsch-Mitzenmacher Bloom Filter (`~1.25 MiB` RAM per `1,000,000` keys), bounded LRU Block Cache, and K-way min-heap `MergeCursor` with `seekTo(...)` block jumping;
     - Bounded hot LRU object/size caches (`BoundedLruCacheMap`, `BoundedCommittedSizeMap`) with `O(1)` fixed-offset binary size decoding (`ReferenceBinaryCodec.readCommittedSize`) and zero-jitter background compaction (`LsmReferenceIndexMaintenanceConfig` / `S3ReferenceIndexCompactionPort`).
2. **Secondary Metadata Index (`SecondaryObjectMetadataIndex` & `GET /{bucket}?search`):**
   - Maintain atomic LSM secondary namespaces for tags (`T\0`), content-type (`C\0`), storage-class (`S\0`), 16-digit big-endian hex size (`Z\0`), and 16-digit big-endian hex mtime (`M\0`), exposing `S3ObjectQueryRepository.searchMetadata` and S3 data-plane `GET /{bucket}?search` (guarded by `s3:ListBucket` IAM/Bucket Policy authorization, keeping `/admin/...` free of object data-plane routes per EP-7) with `< 20 ms` query latency across `1,000,000+` keys.
3. **Stripe- and Window-Targeted `Range GET` (`prepareTargetedRangeReadBuffers`):**
   - Extend `ReactiveStorageOrchestrator`, `StorageEngineReactiveS3ObjectRepository`, `S3ObjectOperationsHandler` (including RFC 9110 suffix `bytes=-N` and open-ended `bytes=N-` ranges), and `SambaVfsGatewayServiceImpl.readRangeReactive` so partial `Range GET` reads, EC-reassembles, PQC-decrypts (`ML-KEM-1024` + `ML-DSA-87`), decompresses, and SHA-256-verifies **only** the Schema-4 windows, Reed-Solomon stripes/data-shards (with automatic degraded `k`-survivor fallback), or multipart chunks intersecting `[startInclusive, endInclusive]`.
4. **Dynamic Cluster Membership (`N >= 3`), Heterogeneous Capacity Weights & Admin API (`/admin/cluster/membership`):**
   - Add `capacityWeight` (default `100`) to `StorageDevice` (`StorageDeviceYaml`), `DistributedNode`, and `ClusterMember`, plus `UPDATE_VOTER_WEIGHT` and `SNAPSHOT_VERSION_12` persistence (retaining full `SNAPSHOT_VERSION_11` read compatibility);
   - Implement Weighted Rendezvous Hashing (HRW: $-\ln(u)/w$) in `VirtualDeviceResolver.selectWeightedDevice` and `DistributedPlacementPlanner.planWeighted`, and Smooth Weighted Round-Robin with single-domain survivability cap (`<= parityShards`) in `WeightedDynamicEcPlacement`;
   - Add dynamic mTLS peer admission (`GrpcReplicaServer.updateAcceptedPeers` / `admitPeer`) and lazy `GrpcReplicaClient` creation in `ClusterNodeRuntime`, background/on-demand drain & rebalance in `ClusterDynamicRebalanceService`, and `GET, POST /admin/cluster/membership` (`AdminClusterMembershipProvider`) on `AdminRouter`.

## Consequences

- `1,000,000+` keys index, persist, restart, paginate, and answer secondary tag/content-type/size/mtime queries in `< 20 ms` inside a strict `-Xmx512m` JVM heap without native JNI libraries.
- Analytical Parquet footer and column-chunk `Range GET` requests on `256 MiB` Post-Quantum `PARANOID_MODE` and `STANDARD` EC objects read only the intersecting windows/shards (`< 2%–4%` of object bytes) while preserving full cryptographic and SHA-256 window verification.
- Clusters expand and shrink live (`3 -> 4 -> 3`) via `/admin/cluster/membership` without downtime and distribute data across heterogeneous disks/nodes (`1 TB` vs `4 TB`) proportional to `capacityWeight`.
