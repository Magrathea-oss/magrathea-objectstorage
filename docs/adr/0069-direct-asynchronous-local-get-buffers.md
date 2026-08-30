# ADR 0069: Direct asynchronous local GetObject buffers

- Status: Accepted
- Date: 2026-08-09
- Requirement: `REQ-PERF-019`
- Extends: ADR 0065 and ADR 0068

## Context

ADR 0068 removed the response-conversion copy, but corrected profiling still attributed
73.22% of sample-weighted allocation to the fresh 64-KiB array created by
`FileSystemStorageNode.streamFrom`. The local path read the file into that array and then
wrapped it in a response-native buffer. This retained one complete payload allocation and
kept file reads on blocking `InputStream` workers.

The storage application already uses Spring `DataBuffer` for reactive write ownership. The
prepared read boundary can preserve the same ownership type without exposing a filesystem
path or Netty type above infrastructure.

## Decision

1. `ChunkStorePort.prepareReadBufferStream` accepts the response `DataBufferFactory` and
   returns a prepared `Flux<DataBuffer>`. Legacy byte-array methods remain compatibility
   defaults only.
2. The staged ordinary non-EC read context and prepared artifact handles retain `DataBuffer`
   ownership through manifest ordering, finite artifact concatenation, observation, and committed
   artifact-length limiting. Retained slices release the original buffer, and discarded buffers
   are released explicitly. EC reconstruction uses its separate bounded decoder/buffer contract.
3. `FileSystemStorageNode` uses `DataBufferUtils.readAsynchronousFileChannel` to fill 64-KiB
   buffers allocated by the named Netty response factory. Channel creation remains deferred
   until subscription and is initiated from `boundedElastic`; downstream demand controls
   reads, while cancellation closes the channel and releases in-flight/discarded buffers.
4. Production asynchronous reads use one lifecycle-owned `storageEngineFileReadExecutor`:
   four fixed named threads, a 128-task `ArrayBlockingQueue`, `AbortPolicy`, and Spring
   shutdown. Invalid non-positive bounds fail startup. The no-EC manifest records both bounds.
5. The local repository passes its injected factory to `prepareReadBuffers` and does not wrap
   payload arrays. Legacy orchestrator callers receive copied/released byte arrays only through
   the explicit compatibility method.
6. EC reconstruction, cluster reads, ranged response slicing, and legacy byte-array ports are separate scopes.
   This decision does not claim kernel/filesystem zero-copy.

## Validation

- `REQ-PERF-019` validates the ordinary local port, asynchronous filesystem implementation,
  bounded executor, DataBuffer ownership/release, local repository handoff, and explicit excluded scopes.
- Exact current revision `f798390b` passes application 16/16, storage infrastructure 133/133,
  repository 52/52, complete static architecture 25 selected / 67 filtered, complete Phase 1/2
  Web/AWS 9/9 and 7/4 selected, and all twelve validated transform client regressions. Broad
  Phase 3 failures at that revision reproduced at predecessor `deecb1d0`. Exact authorized-host
  revision `683b74c3` subsequently reconciles them without widening this ADR: pipeline-unit 14/14,
  Phase 3 Web 8/8, focused `REQ-PIPELINE-017` 5/5, static 25/25, runtime 1/1, and parameterized
  EC 10/10 pass. Application 16/16, storage infrastructure 133/133, and repository 52/52 also pass.
- Focused tests pass: orchestrator 14/14, filesystem consistency 7/7, finite executor 1/1,
  repository 8/8, and response factory 2/2. Static Phase 3 passes 10 applicable scenarios;
  Phase 3 WebTestClient passes 8 applicable scenarios; the 260-scenario single-node runner
  remains green. WebTestClient/AWS CLI `REQ-FS-003/004` pass 7/4 applicable scenarios.
- Clean revision `4a57368f32fe829dbf9a64c7ca53448c98c7ce2c` passes `REQ-PERF-014`:
  226,097 measured one-MiB operations / 220.798 GiB, zero unexpected responses, timeouts,
  admission rejections, or corruptions; 213,301 checksum-verified GET bodies including
  warm-up; 248 sampled PUT slots; exact no-EC whole-object representation; and complete
  cleanup. The manifest records four reader threads and queue capacity 128.
- Heap reached 108,789,760 bytes (20.26% of `-Xmx512m`) and returned to 29,003,776 bytes;
  sampled RSS reached 683,196,416 bytes without a cgroup limit. Total operations moved +2.0%
  versus ADR 0068 and matched GET moved -28.7% to +46.5%, so no throughput or causal memory
  improvement is attributed.
- A separate diagnostic JFR no longer contains either complete-block payload allocation site.
  Sample-weighted allocation moved from 355.8 GB to 99.4 GB (-72.1%) and observed GC count
  from 3,575 to 1,317 (-63.2%). All four named `storage-file-reader-*` threads were visible.
  These estimates are directional architecture evidence, not exact totals or a statistical
  comparison. Raw recordings are not published because they can capture process arguments
  and environment values.
- The current result is bound by SHA-256
  `d46951ca8d5674f1b73a1a95efa30b61e6ead23f196814f2e94ad563f2cb8b11`.

## Consequences

- Local full-object GetObject no longer allocates an intermediate payload array or a response
  conversion copy per block.
- Direct pooled-buffer memory remains bounded by request admission, response demand, the
  three-request adapter window, and the finite reader executor. `-Xmx` does not bound this
  native memory; RSS remains an explicit observation.
- The asynchronous channel still copies file bytes into a user-space direct buffer; this is
  not `sendfile` and does not bypass integrity/metadata boundaries.
- Ranged GET still copies slices, cluster GET retains its own buffer path, and legacy read
  methods retain byte arrays. Each requires requirement-first correction and evidence.
- Historical profiling emphasized per-request manifest property parsing. ADR 0065 / ADR 0083 now
  permit aggregate manifest+inverse-descriptor parse reuse only after every lookup rereads and
  checksum-verifies current bytes; file existence and integrity are never cached away.
- Current results remain cache-hot loopback characterization, not saturation, cold-read,
  disk-media, sizing, statistical, causal, or competitive evidence.
