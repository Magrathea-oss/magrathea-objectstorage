# ADR 0036 — Authoritative current-generation clustered S3 EC reads

- Status: Accepted
- Date: 2026-07-15
- Decision owners: Storage Engine / EP-10 cluster architecture
- Requirements: `REQ-CLUSTER-030`
- Predecessors: ADR 0027, ADR 0032, ADR 0033, ADR 0035

## Context

ADR 0033 publishes one fixed schema-3 EC 4+2 stripe only after all six shard obligations are durable. ADR 0035 validates consensus-owned repair, but S3 reads still need an independent fail-closed path: a read must resolve only the current Ratis reference, collect authoritative shards from their named locations, reconstruct exact logical bytes, and never substitute a whole-object fallback or mutate repair state.

The bounded slice is one logical stripe of at most 4 MiB with six fixed 1 MiB shard obligations on A/B/C. It does not generalize geometry, multi-stripe objects, membership, or production envelopes.

## Decision

### Current-reference authority and survivor selection

`ClusterEcObjectReader` accepts only a current fixed `EC_4_2` reference containing six explicit schema-3 shard identities. It compares the complete observed reference with the current Ratis reference before survivor collection, around every candidate read, before reconstruction, and before returning a result. A generation, epoch, location, artifact, length, checksum, or layout change fails the request.

Candidates are ordered by committed stripe/shard identity. Local bytes come from the immutable published-artifact port; remote bytes use the existing grpc-java/mTLS replica-read port with the configured deadline and bounded 64 KiB transport frames. Missing, short, corrupt, duplicate, stale, wrong-location, or otherwise invalid candidates are rejected. Collection stops at exactly four distinct committed checksum-valid survivors. Fewer than four fails before reconstruction.

### Bounded reconstruction and S3 integration

`FixedEc42ClusterShardReconstructionAdapter` reconstructs missing data through GF(256) on the runtime's dedicated one-worker/four-queue scheduler. It concatenates only the four logical data shards, truncates to the committed logical length, and verifies the reconstructed object SHA-256.

The cluster-profile Storage Engine repository selects this path only for an authoritative EC reference. The bounded logical result is emitted to the existing S3 response as 64 KiB `DataBuffer` frames with committed metadata and ETag. Payload remains outside Ratis. The read path does not publish a replacement, complete a repair job, infer shard ordering, call an alternate internal object API, or fall back to a whole-object artifact.

### Failure and observability

Reference changes, insufficient survivors, and reconstruction/integrity failures terminate without a successful object body or reference rewrite. Payload-free counters report reads, local and remote survivors, reconstructions, insufficient-survivor outcomes, reference changes, and failures.

## Validation

`PhaseEp10CreateBucketRealProcessCucumberTest` executes the shared `REQ-CLUSTER-030` Business Need scenarios through both WebTestClient and the real AWS CLI against three independent Spring Boot JVMs, real three-voter Ratis, filesystem shard stores, grpc-java/mTLS reads, and the bounded committed-shard fault adapter:

- 4 executed scenarios;
- 44 executed steps;
- deterministic 4 MiB fixture with SHA-256 `575f42009c28a230e4326c31b94954d2ec21c1a860cc14f40f045301c06eca45` and ETag `6571ec0aad63dcd09f50e76da3cb20cd`;
- fixed placement A=`0,3`, B=`1,4`, C=`2,5`;
- exact reconstruction after committed shard 0 becomes unavailable;
- failure without a successful body when shards 0, 1, and 2 are unavailable;
- unchanged consensus reference and no read-path replacement publication.

## Consequences

`REQ-CLUSTER-030` is implemented and validated only for the declared one-stripe fixed EC 4+2 scope. EP-10 remains partial.

The following remain outside this decision:

- multi-stripe clustered EC reads or healing;
- S3 range, conditional, multipart, versioned, or chunked cluster semantics beyond separately declared requirements;
- read-path repair or whole-object fallback;
- shard rebalance and fenced orphan cleanup;
- dynamic membership, rolling upgrades, broad partitions, or wider topologies;
- parameterized `k/m`, generalized chaos, scale, or production readiness.

## Follow-up

Implement shard rebalance and fenced cleanup as separate requirement-first slices. Parameterized EC remains later, and generalized chaos remains final.
