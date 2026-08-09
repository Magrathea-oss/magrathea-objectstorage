# ADR 0068: Response-native local GetObject buffers

- Status: Accepted
- Date: 2026-08-09
- Requirement: `REQ-PERF-018`

## Context

After ADR 0067 removed scenario-recorder contamination, a bounded diagnostic JFR recording
showed two dominant allocation sites for local cache-hot GetObject. The filesystem stream
allocated one 64-KiB `byte[]` per block (42.47% of sample-weighted allocation), then
`NettyDataBufferFactory.toByteBuf` allocated and copied the complete block because
`StorageEngineReactiveS3ObjectRepository` had wrapped it in a static
`DefaultDataBufferFactory` (41.87%).

The storage block is immutable after emission and is not reused. Reactor Netty can therefore
send an unpooled native wrapper over the same array safely; copying it into another heap
buffer adds no durability, integrity, ownership, or cancellation guarantee.

## Decision

1. The S3 WebFlux auto-configuration provides one named `DataBufferFactory` implemented by
   `NettyDataBufferFactory(PooledByteBufAllocator.DEFAULT)`.
2. The local storage-engine repository receives the named factory through its composition
   constructor and wraps prepared payload blocks with that factory. The repository depends
   only on Spring's `DataBufferFactory` abstraction, not Netty types.
3. Non-web/manual repository compositions retain an explicit default-factory fallback. The
   production S3 composition does not use that fallback.
4. Wrapping a block creates a `NettyDataBuffer` over the existing array. Reactor Netty reuses
   its native `ByteBuf`; it does not allocate and copy another complete block.
5. Filesystem open remains deferred and demand controls block reads. ADR 0069 subsequently
   removes the remaining intermediate 64-KiB array with response-native asynchronous reads;
   neither decision claims kernel/filesystem zero-copy.

## Validation

- `REQ-PERF-018` statically validates the named Netty factory, repository injection, prepared
  stream mapping, absence of the default factory from the payload method, and the retained
  deferred 64-KiB filesystem bound.
- `S3ResponseDataBufferFactoryTest` proves the configured wrapper shares the original array
  and that `NettyDataBufferFactory.toByteBuf` returns the identical native buffer.
- `StorageEngineReactiveS3ObjectRepositoryTest` proves the prepared-content path uses the
  configured factory. The repository suite passes 8/8; static Phase 3 passes 9 applicable
  scenarios; Phase 3 WebTestClient passes 8 applicable scenarios; the 260-scenario
  single-node WebTestClient runner remains green.
- Clean revision `bd03973d0a3b9dff61c1551d4780b990b2c50f78` passes `REQ-PERF-014`:
  221,643 measured one-MiB operations / 216.448 GiB, zero unexpected responses, timeouts,
  admission rejections, or corruptions; 207,430 checksum-verified GET bodies including
  warm-up; 248 sampled PUT slots; and exact no-EC whole-object representation and cleanup.
- Heap reached 152,704,000 bytes (28.44% of `-Xmx512m`) and returned to 28,760,064 bytes;
  sampled RSS reached 689,188,864 bytes without a cgroup limit. Total operations fell 20.2%
  versus ADR 0067 and matched GET moved -51.4% to +14.1%, so no throughput improvement is
  attributed. The lower heap/RSS samples are likewise one ordered observation, not a causal
  memory claim.
- A separate instrumented diagnostic recording no longer contains the response conversion
  allocation site. Sample-weighted allocation fell from 611.5 GB to 355.8 GB and observed GC
  count from 4,818 to 3,575; the remaining filesystem array site represented 73.22%. These
  JFR estimates are directional architecture evidence, not exact allocation totals or a
  statistical comparison. Raw recordings are not published because they can capture process
  arguments and environment values.
- The current result is bound by SHA-256
  `f73e4e1987b870e0e6d7798477b81136ad73e5d8c5a17c3c552902587b242d24`.

## Consequences

- The local S3 response no longer performs the identified second complete-block allocation
  and copy. ADR 0069 removes the preceding intermediate filesystem array.
- Native buffer lifetime follows WebFlux/Netty reference-count ownership. The backing array is
  never reused by the filesystem publisher.
- Cluster reads and non-S3 compositions are unchanged and require separate evidence before
  adopting the same boundary.
- Manifest property parsing, route/security allocations, ranged-response copying, cluster
  buffers, and synchronous PUT verification/retirement remain follow-up work.
- The result remains cache-hot loopback characterization, not saturation, cold-read,
  disk-media, sizing, statistical, causal, or competitive evidence.
