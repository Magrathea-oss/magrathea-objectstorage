# ADR 0034 — Bounded committed EC shard fault test tooling

Date: 2026-07-14

## Status

Accepted — implementation-informed for the bounded internal `REQ-CLUSTER-028` test-tooling scope.

The focused `ReqCluster028CommittedEcFaultCucumberTest` passes **10 scenarios / 60 steps** using a real Ratis `EC_4_2` reference, real one-MiB filesystem shards, deterministic plan/evidence inspection, exact quarantine/corruption actions, restoration, path-safety failures, and finite executor saturation. This decision does not implement a health scanner, repair job, shard transfer, replacement publication, rebalance, cleanup, generalized chaos, or production activation. EP-10 remains partial.

## Context

ADR 0030 defines one application-owned deterministic fault vocabulary and permits an early schema-2 subset only after authoritative distributed EC placement exists. ADR 0033 now supplies that prerequisite: fixed A/B/C placement commits six schema-3 shard facts and transport-neutral locations in one `EC_4_2` reference.

The next self-healing slice needs repeatable evidence for exactly one committed shard becoming unavailable or checksum-invalid after commit. Raw-path mutation, random selection, metadata rewriting, or an unbounded fault framework would weaken rather than validate the authoritative layout.

The fault contract must be reusable by later local-pipeline actions without making an application module depend on filesystem, Reactor, Spring, gRPC, protobuf, or Ratis types.

## Decision

### Pure shared application contract

Create `storage-engine-fault-injection-application` as a zero-production-dependency module. It owns:

- `StorageFaultInjectionPort` and its allocation-free disabled singleton;
- immutable schema-2 plans, rules, exact committed-shard targets, events, decisions, outcomes, and evidence;
- canonical SHA-256 plan and decision identities;
- bounded evaluation, evidence, and one-fire-per-rule budgets; and
- dual non-production activation plus exact three-participant plan-hash agreement.

The active deterministic implementation is constructible only through `FaultInjectionActivation`. Ordinary composition receives `StorageFaultInjectionPort.disabled()`, which owns no plan, counter, scheduler, queue, evidence recorder, or side effect.

The contract contains no payload bytes, path, filesystem channel, Reactor, Spring, Ratis, protobuf, grpc-java, HTTP, or pooled-buffer type.

### Fixed schema-2 safety envelope

The early implementation supports only:

- `MAKE_COMMITTED_EC_SHARD_UNAVAILABLE`; and
- `CORRUPT_COMMITTED_EC_SHARD_BYTE`

at `AFTER_EC_MANIFEST_COMMIT_BEFORE_SHARD_HEALTH_PROBE`.

Every rule binds one stable operation, reference operation identity, generation, stripe index, shard index, artifact ID, node ID, stored length, and lowercase SHA-256. Corruption also binds one in-range absolute offset and non-zero XOR mask. A rule fires at most once; replaying the same event ID is idempotent and a conflicting reuse of that ID fails closed.

A `RECOVERABLE` plan names at most two unique shards in one EC 4+2 stripe. `EXPECT_BLOCKED` names exactly three unique shards in one stripe and declares repair publication forbidden. Duplicate targets, mixed stripes/generations/operations, malformed identifiers, unknown actions, invalid offsets, non-canonical hashes, zero/unbounded budgets, and other schemas fail closed.

### Filesystem-owned action adapter

`CommittedEcShardFaultAdapter` remains in `cluster-data-grpc-infrastructure`, beside `FileLocalArtifactStore`, because that adapter owns the physical immutable shard path and durability operations.

Before acting it independently resolves the typed target against the current `ObjectReferenceGeneration` and rejects stale generation, artifact, checksum, length, node, missing bytes, checksum drift, or symbolic-link targets. No raw path enters the application contract and no alternate target is selected.

For unavailability, the adapter writes a bounded identity sidecar, atomically moves the exact shard to an experiment-owned quarantine directory, and synchronizes affected directories. For corruption, it first creates and synchronizes a pristine quarantine copy, then mutates exactly one selected byte, forces the file, and synchronizes its directory. Neither action modifies the Ratis reference, committed checksum, location, or prior durable acknowledgement.

Lifecycle-owned restoration replaces the selected location from the checksum-verified pristine copy, synchronizes publication and quarantine directories, removes quarantine state, and is idempotent. Action failure remains visible and never broadens selection.

### Finite scheduling and evidence

Filesystem work uses one adapter-owned daemon worker and an `ArrayBlockingQueue` of four tasks. One active task plus four queued idempotent submissions is accepted; the next submission fails as `EXECUTION_SATURATED`. Repeated accepted submissions retain one decision, one fire, and one physical mutation.

Evidence is ordered by deterministic decision ID rather than callback time. It contains only bounded plan/rule/decision IDs, typed point/action/status/outcome, opaque operation and hashed target identity, stripe/shard coordinates, selected offset, and fire ordinal. It excludes payload bytes, object keys, paths, credentials, certificates, and free-form exception text.

## Consequences

- Self-healing requirements can now reproduce exact committed shard absence or corruption deterministically.
- The production default remains inert and has no fault-injection runtime allocation.
- Real Ratis authority is preserved while physical fault effects stay outside consensus.
- The application contract is reusable by later ADR 0030 version-1 pipeline actions.
- Quarantine is experiment-owned restoration state, not product repair or orphan cleanup.
- The implementation intentionally provides no scanner, daemon, consensus repair lifecycle, replacement publication, rebalance, cleanup, network/process partition, arbitrary failure, or probabilistic chaos.
- A process-crash recovery protocol for active experiment quarantine is not established by this slice; lifecycle-owned in-process teardown is the validated boundary.

## Alternatives Considered

### Put the port in cluster application

Rejected. Later local pipeline actions would then depend on a cluster-specific application module.

### Put filesystem paths in the plan

Rejected. Paths would couple the application contract to adapters and enable escape, wildcard, and alternate-target behavior.

### Corrupt without preserving pristine bytes

Rejected. Test teardown would depend on the unimplemented product repair path and could leave destructive test state.

### Permit any four durable shards as a new write baseline

Rejected. These actions occur only after the authoritative six-shard generation is committed and do not retroactively change write acknowledgement policy.

### Start self-healing in the same slice

Rejected. Detection, consensus-owned repair work, verified survivor transfer, reconstruction, fenced replacement publication, and observability require separate executable requirements.

## Evidence

Local implementation evidence:

- `ReqCluster028CommittedEcFaultCucumberTest`: **10 scenarios / 60 steps**;
- disabled/default and dual-activation failure checks;
- canonical hash, finite budget, blast-radius, unknown action, offset, selector, and replay checks;
- real Ratis generation 1 `EC_4_2` reference with A=`0,3`, B=`1,4`, C=`2,5`;
- exact one-MiB shard quarantine, corruption at offset 65,535 with XOR mask 90, and byte-exact restoration;
- stale generation/artifact/checksum/node, changed bytes, and symbolic-link rejection without fallback;
- deterministic forward/reverse evidence equality; and
- one-worker/four-queue saturation with explicit `EXECUTION_SATURATED` evidence.

Remote CI execution is not claimed until the updated workflow completes.

## Related Requirements and ADRs

- `REQ-CLUSTER-028` — implemented and validated for bounded committed-shard test tooling.
- `REQ-CLUSTER-015` — fixed distributed EC 4+2 placement/transfer/publication prerequisite.
- `REQ-CLUSTER-029` — bounded consensus-owned shard healing that consumes this test state.
- `REQ-PIPELINE-017` — local output-only EC 4+2 reconstruction prerequisite.
- ADR 0030 — deterministic storage-pipeline fault-injection architecture and sequencing.
- ADR 0032 — bounded local EC reconstruction.
- ADR 0033 — fixed distributed EC 4+2 placement and transfer.
- ADR 0035 — consensus-owned fixed EC shard monitoring and healing.
