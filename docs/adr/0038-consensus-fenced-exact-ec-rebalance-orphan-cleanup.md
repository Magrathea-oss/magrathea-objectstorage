# ADR 0038 — Consensus-fenced exact EC rebalance orphan cleanup

- Status: Accepted
- Date: 2026-07-15
- Decision owners: Storage Engine / EP-10 cluster architecture
- Requirements: `REQ-CLUSTER-032`
- Predecessors: ADR 0029, ADR 0033, ADR 0035, ADR 0037

## Context

ADR 0037 deliberately leaves the two superseded source copies after its fixed EC 4+2 placement swap. Absence from one current reference is not deletion authority: a candidate can still be current elsewhere, stale, within retention, conflicting, or eligible for later publication. A process-local scanner cannot close those races.

The first destructive slice must therefore remain narrower than general garbage collection. It covers only the two exact old locations created by the validated generation-13 to generation-14 rebalance. Temporary files, legacy artifacts, arbitrary failed uploads, broad superseded-generation collection, bucket deletion, and fleet-wide garbage collection remain outside scope.

## Decision

### Canonical retirement and permanent tombstone

`EcArtifactRetirement` binds bucket, object key, exact current replacement generation and operation, fixed stripe/shard identity, artifact ID, old location, length, SHA-256, topology epoch, and policy epoch. Its canonical identity is derived from the namespace, replacement generation, shard identity, artifact, and retired node.

Ratis accepts retirement only when:

- the named replacement generation and operation are exactly current;
- topology and policy epochs remain current;
- the current generation contains the same complete shard identity at a different location;
- no current whole-object or EC reference reaches the artifact/location pair;
- the old location is a fixed voter; and
- the five-minute minimum retention interval derived from committed replacement metadata has elapsed.

Acceptance atomically installs a permanent artifact/location publication tombstone and one `READY` cleanup job. Initial EC publication and later rebalance reject any target matching that tombstone. Payload bytes never enter Ratis.

### Claim and irreversible deletion authorization

A target-local worker claims only its local retired pair with stable node UUID, process session, finite deadline, and increasing claim generation. Before irreversible authorization it probes the exact local length and SHA-256. Conflicting bytes transition to terminal `BLOCKED` and remain untouched.

A valid or already-missing candidate can receive a canonical deletion token only through a committed `AUTHORIZE_DELETE` transition. Authorization clears the transient claim and is not reclaimed. The permanent tombstone makes later execution of that token safe across worker pauses or restart because the exact pair can never become authoritative again.

The filesystem adapter deletes only an exact regular file matching committed length and SHA-256, then fsyncs the parent directory. Already missing is idempotent success. A crash after durable deletion but before completion leaves `DELETION_AUTHORIZED`; any later target-local worker resumes the same token, observes missing bytes, and commits `SUCCEEDED`. Stale claim or completion tokens cannot alter state.

### Durable audit and scheduling

Snapshot schema version 3 persists retirement specifications/tombstones, cleanup states, attempts, claim generations, deletion tokens, reasons, and ordered payload-free events. Target-local schedulers query at most 16 eligible `READY`, expired `CLAIMED`, or `DELETION_AUTHORIZED` jobs and execute them serially. Scheduler memory is dispatch only and never deletion authority.

## Validation

`ReqCluster032EcCleanupCucumberTest` executes the shared internal Ability with real three-voter Ratis and filesystem artifact stores:

- 4 scenarios / 22 steps;
- exact cleanup of shard 0 on A and shard 1 on B after generation 14;
- current/stale/epoch rejection and conflicting-byte `BLOCKED` behavior;
- crash after delete before completion with already-missing recovery;
- stale completion-token rejection;
- all-voter snapshot/restart preservation; and
- permanent initial-publication and rebalance fencing.

## Consequences

`REQ-CLUSTER-032` is implemented and validated only for the two exact superseded source copies produced by the bounded ADR 0037 rebalance. Broad `REQ-CLUSTER-017` and EP-10 remain partial.

The following remain absent:

- discovery or cleanup of legacy and untracked artifacts;
- temporary `.incoming` or `.part` scavenging;
- arbitrary failed-upload intent retirement;
- broad superseded-generation collection;
- bucket/object deletion garbage collection;
- capacity-driven cleanup policy, dynamic membership, scale, or production readiness.

## Follow-up

General `k/m` parameterization remains deferred until the complete fixed path is stable. Generalized ADR 0030 chaos remains final.
