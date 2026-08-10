# ADR 0090: Zero-copy exact payload hashing

- Status: Accepted and validated for the declared exact-payload view/copy slice
- Date: 2026-08-10
- Requirement: `REQ-PERF-036`
- Refines: ADR 0066 storage-consumed exact SigV4 payload verification and `REQ-SEC-023`
- Follows: ADR 0089 asynchronous latest-reference publication

## Context

ADR 0066 stopped authentication-time replay aggregation for eligible known-length exact-hash PutObject requests. The authenticated request decorator deferred SHA-256 verification to the same bounded `DataBuffer` stream consumed by storage, preserving one body subscription and failing a mismatch before publication could succeed.

The implementation still called `DataBuffer.toByteBuffer()` for every incoming body buffer. Under Spring 7 that method allocates a new direct `ByteBuffer` and copies the readable payload bytes. A profiling-only 185-second signed `PLAIN` run sampled 93,232,000 bytes attributed to `DirectByteBuffer` plus 54,606,400 bytes attributed to its deallocator at the verifier call site. These are JFR sampled weights, not complete allocation counts.

The exact payload hash must remain calculated from the bytes actually demanded by storage. Authentication-time aggregation, an independent verification subscription, early release, or mutation of downstream-readable positions would violate that contract.

## Decision

For eligible exact signed requests, `S3ExactPayloadVerifier` now:

1. opens `DataBuffer.readableByteBuffers()` in a try-with-resources scope;
2. feeds each readable component view to the request-scoped SHA-256 digest in encounter order;
3. closes only the iterator/view scope before returning the original `DataBuffer` downstream;
4. neither advances the `DataBuffer` read position nor retains/releases the buffer; and
5. preserves the existing terminal length/hash comparison and mismatch failure.

The digest therefore observes pooled direct, composite, and ordinary buffers without allocating a second payload-sized buffer. Backpressure and one-subscription ownership remain unchanged. Conservative ineligible and unsigned routes continue to use their existing behavior.

Here, **zero-copy** means that the verifier does not create a second payload-byte copy. It does not mean allocation-free processing or kernel/filesystem zero-copy: Spring/Netty may allocate read-only view wrappers, component arrays, digest scratch, and normal reactive objects.

This ADR does not change acknowledgement timing, persisted-byte reread, audit acknowledgement, capacity coordination, filesystem executors, publication ordering, or durability semantics.

## Rejected alternatives

- **Keep `toByteBuffer()`**: retains the measured payload copy on the request path.
- **Read into a reusable byte array**: still copies every payload byte and complicates composite/direct handling.
- **Use Netty implementation classes directly**: would couple the security contract to one `DataBuffer` implementation.
- **Verify through a second subscription**: breaks single-subscription streaming and storage-consumed-byte identity.
- **Release after hashing**: violates downstream ownership and can cause pooled-buffer use-after-release.

## Validation

Requirements-first RED/GREEN validation used shared `REQ-PERF-036` and strengthened `REQ-SEC-023` specifications.

RED evidence rejected `DataBuffer.toByteBuffer()` in production. GREEN evidence on dedicated validation hosts passed:

- direct verifier tests: 4/4, covering correct hash, mismatch, pooled direct composite views, backpressure, unchanged read position, and downstream release;
- Phase 3 static architecture suite: 23 applicable scenarios, zero failures;
- EP-1 security services suite: 19 applicable scenarios, zero failures;
- WebTestClient security requirements on `192.168.5.157`: 15/15;
- real AWS CLI security requirements on `192.168.5.157`: 15/15.

A clean MinIO-first matched comparison on `192.168.5.161`, source revision `8ec152d5478204506732dfc8c37daba315e2ad05`, discovered 14 scenarios, executed the two applicable scenarios, filtered 12, and reported zero failures. It recorded 170,586 Magrathea and 142,938 MinIO successful operations, exact convergence in 7 ms, MinIO/Magrathea PUT ratios 1.061–4.003, and GET ratios 0.498–0.830. Result SHA-256 is `c2d55dfaf0e4cac888d88db95fb6fce6c7a4e6901d29d298fd4f63ff9134aee2`; evidence-manifest SHA-256 is `8ab70737aa2a3fc89d88e7906731e3909eb08c94a2bc2f33e163836573726501`.

Versus the preceding same-host packet, six of eight Magrathea PUT rates moved +0.1% to +17.8% and two moved -2.2%/-4.9%; phase variation, changed MinIO totals, and one repetition per revision prohibit a causal throughput magnitude.

A separate profiling-only rerun (185 seconds, raw JFR SHA-256 `21dea9d8e4dc01e58e5e2b12060cbf366c55915df8ca3f3bbf8d9aa25bf37c2a`) reported no verifier-site `DirectByteBuffer` owner or deallocator samples. Read-only `DirectByteBufferR` views, `ByteBuffer[]`, digest `byte[]`, and normal reactive allocations remained. Whole-run sampled weight and GC differed materially from the earlier profile, so only disappearance of the targeted owned-copy signature is claimed. The raw JFR was deleted after sanitised extraction.

## Consequences

- Exact signed hashing remains demand-driven and tied to storage-consumed bytes.
- The verifier no longer allocates a second payload-sized direct buffer per body component.
- Pooled/composite ownership and downstream release remain explicit and regression-tested.
- View-wrapper and digest-scratch allocation remain visible and are not misreported as zero allocation.
- Scheduler/executor placement remains separate from hashing; ADR 0091 subsequently removes successful capacity dispatch and the dedicated latest-reference executor without changing this verifier.
