# ADR 0035 — Consensus-owned fixed EC shard monitoring and healing

- Status: Accepted
- Date: 2026-07-15
- Decision owners: Storage Engine / EP-10 cluster architecture
- Requirements: `REQ-CLUSTER-029`
- Predecessors: ADR 0029, ADR 0031, ADR 0032, ADR 0033, ADR 0034

## Context

ADR 0033 publishes one fixed schema-3 EC 4+2 stripe only after all six shard obligations are durably acknowledged. ADR 0034 can deterministically make exact committed shards unavailable or corrupt in non-production validation. Neither decision owns the repair lifecycle. A process-local scanner cannot safely own distributed work because scanner memory disappears on restart and concurrent observations can duplicate reconstruction or publication.

The bounded next slice must repair one current committed shard without placing payload bytes in Ratis, without inventing a whole-object fallback, and without generalizing the validated fixed geometry.

## Decision

### Authority split

Process-local monitors discover work. Before and after probing the filesystem they compare the complete observed object reference with the current Ratis reference. They may report a healthy, missing, or invalid exact shard, but they do not own durable work state.

Ratis owns the canonical repair job and every lifecycle transition: ensure/deduplication, attempt number, claim generation, owner node, process session, lease deadline, retry, blocked, obsolete, and succeeded. Existing repair command fencing and snapshot/log recovery are reused.

Payload and reconstructed shard bytes never enter consensus. Ratis contains typed identity, checksums, lengths, epochs, claims, bounded reasons, command results, and terminal outcomes only.

### Canonical shard repair identity

`EcShardRepairIdentity` is a closed versioned identity containing:

- repair kind `EC_SHARD_V1`;
- stripe index;
- shard index;
- immutable committed artifact ID.

Its canonical encoding is stored in the existing repair specification artifact-identity field. Therefore existing repair command and snapshot codecs remain backward compatible while `RepairJobId.canonical` hashes the repair kind, bucket, key, generation, stripe, shard, artifact, and target node. The state machine parses this identity and accepts an ensure or success only when the current schema-3 EC reference contains the exact stripe/shard/artifact/location/length/SHA-256 tuple under the same topology and policy epochs. Whole-object specifications continue to use their historical unprefixed artifact identity.

### Bounded monitor and scheduler

`ClusterEcShardMonitor` inspects only shards assigned to its stable local node identity. Healthy exact shards create no job. Repeated unhealthy observations resolve to the same Ratis job.

`ClusterEcShardHealingScheduler` uses one scheduled worker, one bounded current-reference page per tick, serial reference/shard dispatch, and overlap suppression. Production composition reuses the configured anti-entropy interval and page size for this bounded first slice.

### Survivor selection and reconstruction

A claimed `ClusterEcShardRepairWorker` resolves candidates only from the exact current `EC_4_2` reference. It considers distinct committed shard identities in canonical order, rejects missing or checksum-invalid evidence, and stops after exactly four valid 1 MiB survivors.

Local survivors use the immutable filesystem source. Remote survivors use the existing bounded grpc-java/mTLS replica read path. Every survivor is checked against committed length and SHA-256 before reconstruction.

`FixedEc42ClusterShardReconstructionAdapter` runs GF(256) work on a Reactor bounded-elastic scheduler configured with one worker and four queued tasks. It supports only one fixed 4+2 stripe. The regenerated target must match its committed 1 MiB length and SHA-256.

### Atomic replacement and fencing

The worker stages replacement bytes through `LocalArtifactPort.beginRepair` with the canonical job ID and monotonic claim generation. It writes bounded 64 KiB frames, verifies the complete staging file, revalidates the exact current reference, and only then performs token-fenced atomic publication. It revalidates the reference again before proposing success.

Six typed interruption boundaries cover post-claim work before staging/transfer, survivor-frame acceptance during transfer, after verified staging, before atomic publication, after durable publication before result commit, and after committed completion before acknowledgement. A later worker either resumes consensus work or recognizes an already exact target and completes without another reconstruction or replacement. Stale claims, workers, sessions, references, locations, checksums, and generations fail closed.

### Outcomes and observability

Four valid survivors permit `SUCCEEDED`. Fewer than four valid survivors produce finite visible `BLOCKED` without replacement publication or false success.

Payload-free counters expose scans, healthy, unavailable, corrupt, ensures, deduplications, claims, survivor reads, reconstructions, replacements, retries, blocked, obsolete, and succeeded events.

## Validation

`ReqCluster029EcShardHealingCucumberTest` executes the shared `REQ-CLUSTER-029` Ability requirements against real three-node Ratis, real filesystem stores, and grpc-java/mTLS reads:

- 4 scenarios;
- 28 steps;
- exact generation-9 schema-3 A/B/C placement;
- canonical job deduplication and restart recovery;
- exactly four valid survivors and verified replacement;
- all six deterministic interruption boundaries;
- explicit recoverable and blocked plans;
- bounded activity counters and fault-state teardown.

## Consequences

The fixed one-stripe EC path now has bounded automated monitoring and self-healing. This closes only `REQ-CLUSTER-029` in its declared mode.

The following remain outside this decision and are not implied:

- clustered S3 EC reads beyond the subsequent bounded one-stripe ADR 0036 scope;
- multi-stripe objects or healing;
- rebalance or orphan cleanup;
- dynamic membership or broad partition behavior;
- parameterized `k/m` geometry;
- generalized chaos;
- scale or production readiness.

## Follow-up

ADR 0036 subsequently implements `REQ-CLUSTER-030` through shared WebTestClient/AWS CLI scenarios using authoritative current-generation shards and fail-closed behavior below four valid survivors. Rebalance and fenced cleanup remain later slices.
