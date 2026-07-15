# ADR 0037 — Bounded fixed-EC two-shard placement rebalance

- Status: Accepted
- Date: 2026-07-15
- Decision owners: Storage Engine / EP-10 cluster architecture
- Requirements: `REQ-CLUSTER-031`
- Predecessors: ADR 0027, ADR 0033, ADR 0035, ADR 0036

## Context

The fixed EC 4+2 path can publish, heal, and read one schema-3 stripe, but it cannot yet change an authoritative placement. A placement-changing operation must never delete an original shard before the replacement layout is committed, count an unverified copy, weaken the four-survivor threshold, or let copied bytes become authoritative through process-local state.

Dynamic membership, capacity-driven scheduling, multi-stripe balancing, and cleanup remain later work. The bounded first rebalance therefore keeps the same three committed A/B/C failure domains and changes exactly two shard locations as one swap, preserving two shards per domain.

## Decision

### Request-scoped bounded operation

`ClusterEcRebalanceCoordinator` accepts an immutable operation ID, the complete observed current `EC_4_2` reference, and six target shard references. The target set must preserve every committed stripe/shard/parity/artifact/length/SHA-256 fact and may change locations only. Exactly two shards must move, all targets must remain current voters, and each of the three failure domains must retain exactly two obligations.

This is a request-scoped mechanism, not an automated scheduler or capacity planner. Destination filesystem or transfer failure is a typed failed operation. PA-6 planner output is not execution evidence.

### Verified copy and acknowledgement barrier

The coordinator revalidates the current reference and membership before work. It reads each of six committed source identities in canonical order. Local sources use immutable filesystem reads; remote sources use bounded grpc-java/mTLS reads. Every source must match committed length and SHA-256.

Four unchanged obligations are reverified. The two moved obligations are durably staged at their proposed targets through bounded 64 KiB filesystem or grpc-java/mTLS frames. `EcRebalancePublicationService` requires one exact durable operation-bound acknowledgement for all six target obligations. Missing, short, corrupt, wrong-node, wrong-operation, stale-epoch, or non-durable evidence fails before a control command exists.

### Consensus placement transition and fencing

A separate Ratis `RebalanceEc` command distinguishes placement changes from initial EC publication. The state machine independently verifies:

- the exact prior current generation;
- current topology and policy epochs;
- unchanged logical length, object SHA-256, ETag/metadata, and shard identities;
- exactly two changed locations;
- current-voter targets and two shards per failure domain.

Only then does Ratis atomically publish the next reference generation. The prior reference remains authoritative until commit. Payload bytes never enter the command, log, snapshot, or result.

Reference, membership, topology, policy, or target-layout changes after copy fence publication. Copied bytes remain non-authoritative and are not deleted by this slice.

### Replay and interruption

Typed execution boundaries exist after moved copies become durable, before reference publication, and after committed publication before acknowledgement. If the success response is withheld, replay of the same operation against the same observed generation recognizes the exact committed operation and returns that generation without another copy or another reference generation.

Payload-free counters expose validations, unchanged obligations, moved copies, publications, replays, failures, and fenced outcomes.

## Validation

`ReqCluster031EcRebalanceCucumberTest` executes the shared Ability requirements with real three-voter Ratis, filesystem artifact stores, and grpc-java/mTLS shard reads/transfers:

- 4 scenarios;
- 24 steps;
- generation-13 placement A=`0,3`, B=`1,4`, C=`2,5`;
- generation-14 target A=`1,3`, B=`0,4`, C=`2,5`;
- six exact acknowledgements and exact logical readback;
- destination-capacity/transfer failure without publication or original deletion;
- stale-generation fencing after both moved copies are durable;
- committed-result replay without generation 15 or repeated shard I/O.

## Consequences

`REQ-CLUSTER-031` is implemented and validated only for one request-scoped two-shard swap in one fixed EC 4+2 stripe. Broad `REQ-CLUSTER-017` and EP-10 remain partial.

The following remain outside this decision:

- deletion of old locations or any orphan cleanup;
- automated, periodic, fleet-wide, or capacity-driven rebalance scheduling;
- dynamic membership or a fourth target node;
- multi-stripe objects or multi-object plans;
- parameterized `k/m`, generalized chaos, scale, or production readiness.

## Follow-up

Implement fenced orphan cleanup with explicit reachability, retention, restart, deletion-token, and audit evidence. Old and failed-target copies remain non-authoritative until that separate destructive decision is validated.
