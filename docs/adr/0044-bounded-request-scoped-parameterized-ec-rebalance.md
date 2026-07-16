# ADR 0044 — Bounded request-scoped parameterized EC 3+4 rebalance

## Status

Accepted

- Decision date: 2026-07-16
- Evidence checked: 2026-07-16
- Requirement: `REQ-CLUSTER-037` (`@implemented-and-validated`)
- Decision baseline: commit `cc354c3`
- Related ADRs: ADR 0037, ADR 0040, ADR 0041, ADR 0042, ADR 0043

This status records acceptance of the established decision. Implementation and semantic validation evidence now supports the exact bounded `REQ-CLUSTER-037` scope described here; it does not extend the decision to broader rebalance capabilities.

## Context

At decision baseline commit `cc354c3`, the cluster could publish, heal, and read a bounded representative one-stripe `EC_PARAMETERIZED` EC 3+4 reference, while parameterized rebalance remained gated. The application rebalance coordinator and publication service accepted only historical fixed EC 4+2, the Ratis codec and state machine used unversioned command type `4` exclusively for that fixed rebalance representation, and command type `6` was unused. `REQ-CLUSTER-037` now implements and validates the separate bounded parameterized transition without changing that historical fixed representation.

ADR 0037 established the safety model for one fixed EC 4+2 placement swap: reverify every obligation, copy before authority changes, require exact durable acknowledgements, fence the transition in consensus, keep payload bytes outside Ratis, and make lost-response replay idempotent. Applying that model to EC 3+4 must retain explicit geometry and the versioned compatibility boundary introduced by ADR 0041 rather than broadening the historical fixed command.

The scope is exactly one authoritative schema-3, one-stripe `EC_PARAMETERIZED` EC 3+4 reference on the fixed sorted stable identities A/B/C. Its current deterministic modulo-three placement is:

- A = `{0,3,6}`;
- B = `{1,4}`;
- C = `{2,5}`.

The only permitted target changes are shard `0` from A to B and shard `1` from B to A. The resulting placement is:

- A = `{1,3,6}`;
- B = `{0,4}`;
- C = `{2,5}`.

Both layouts retain the same `3/2/2` failure-domain counts. Loss of A leaves four shards and loss of B or C leaves five, so every single-node loss retains at least the committed `k=3` survivors.

## Decision

### Exact request and placement boundary

Introduce a request-scoped parameterized rebalance operation dedicated to the bounded EC 3+4 case above. The request carries an immutable operation ID, the complete observed current reference, and the complete exact target reference. It is accepted only when the current authority equals the observed reference in every field and is one generation with:

- layout `EC_PARAMETERIZED`;
- exact geometry `k=3`, `m=4`;
- exactly one stripe and all seven canonical shard obligations `0..6` exactly once;
- the fixed sorted stable A/B/C membership and current topology and policy epochs;
- the exact current modulo-three placement and exact two-shard target swap stated above.

The transition preserves bucket, object key, logical length, object SHA-256, metadata including ETag, topology epoch, policy epoch, and every shard fact other than the two permitted locations. Preserved shard facts include stripe index, shard index, `k`, `m`, parity role, stripe logical length, logical data length, artifact ID, stored length, and lowercase SHA-256. Geometry cannot change. No shard may be added, omitted, substituted, or reordered into another identity.

A successful consensus transition publishes exactly the next generation. The operation ID and generation are transition facts; they do not authorize any change to the preserved logical-object or shard facts.

### Reverification, copy, and acknowledgement barrier

Before shard I/O, the application revalidates complete current-reference equality, observed generation, `EC_PARAMETERIZED` EC 3+4 geometry, topology epoch, policy epoch, fixed A/B/C membership, current placement, and the exact target. It processes all seven canonical obligations in shard order:

- the five unchanged obligations are read and reverified at their authoritative locations;
- shard `0` is copied from A to B and shard `1` from B to A;
- local reads and writes use the real filesystem artifact boundary;
- remote reads and copies use bounded grpc-java transport with UUID-bound mTLS;
- every source and resulting target is verified against its committed length and lowercase SHA-256 before it can contribute evidence.

After copy and before command creation, the application repeats complete current-reference, generation, geometry, epoch, membership, and exact-target fencing. Any changed reference, generation, epoch, membership, source fact, or target fact fails before publication. Copied bytes remain non-authoritative.

Publication requires exactly `k+m=7` unique durable acknowledgements for the complete resulting generation: one for each canonical operation/artifact/location/length/lowercase-SHA-256/topology-epoch/policy-epoch obligation. Missing, extra, duplicate, conflicting, non-durable, wrong-operation, wrong-artifact, wrong-location, wrong-length, wrong-checksum, or stale-epoch evidence fails before a Ratis command is submitted.

Payload bytes travel only through the filesystem and grpc-java data paths. They never enter the Ratis command, log, snapshot, or result.

### Versioned consensus transition and compatibility

Assign the distinct parameterized rebalance command to command type `6` with parameterized-rebalance command version `1`. Command type `6` is dedicated to this versioned command family and must not overload historical fixed rebalance command type `4`. The new command carries enough observed and target facts for the state machine to repeat the complete comparison independently.

Ratis revalidates the exact current observed reference and generation, `EC_PARAMETERIZED` layout, EC 3+4 geometry, topology epoch, policy epoch, fixed sorted A/B/C membership, all seven preserved canonical obligations, current placement, and the exact two-location target swap. Only then may it atomically publish the complete target as the next reference generation. Unknown parameterized-rebalance command versions, meaning any version other than `1`, fail closed.

Historical fixed EC 4+2 rebalance command type `4` remains unversioned, retains its historical encoding, and keeps its encoded command bytes byte-compatible. Historical committed `EC_4_2` references remain on their historical fixed shard/reference encoding, and their encoded reference bytes remain byte-compatible. Command type `6`, version `1`, is used only for parameterized rebalance and does not reinterpret either historical fixed representation. The type-`6` transition leaves `EC_PARAMETERIZED` committed-reference encoding version `1` and snapshot schema `4` unchanged because neither the parameterized committed-reference shape nor replicated state shape changes. Snapshot schemas `1` through `3` remain readable.

### Replay and retained source bytes

If the success response is lost after commit, replay of the exact same operation ID, observed generation, and exact target returns the already committed next generation. The application performs no repeated shard read, copy, or verification I/O, and Ratis creates no additional generation. A reused operation ID with different observed or target facts fails closed.

This transition performs no retirement, tombstone creation, deletion authorization, deletion, or cleanup. The old source bytes for shard `0` on A and shard `1` on B remain in place and non-authoritative after commit. Parameterized retirement and exact cleanup require separate later consensus transitions.

## Evidence

Evidence checked on 2026-07-16 establishes the following for the exact `REQ-CLUSTER-037` boundary:

- Its five source scenarios execute as 10 scenarios and 88 steps in focused real-Ratis, real-filesystem, bounded grpc-java UUID-bound mTLS, codec, and restart validation; all passed.
- The validated transition performs exactly the EC 3+4 swap shard `0` A→B and shard `1` B→A, from A=`{0,3,6}`, B=`{1,4}`, C=`{2,5}` to A=`{1,3,6}`, B=`{0,4}`, C=`{2,5}`. It requires exactly seven durable acknowledgements and atomically advances generation `21` to `22`.
- Codec and state-machine validation covers command type `6`, version `1`, and fail-closed rejection of unknown version `2`. Historical fixed type-`4` command bytes and historical fixed-reference bytes remain unchanged.
- Exact lost-response replay performs no shard I/O and creates no additional generation. Payload remains outside Ratis.
- Schema-`4` snapshot and restart validation covers all voters. The old shard `0` source on A and shard `1` source on B remain present and non-authoritative.
- The validated operation performs no retirement, tombstone creation, deletion authorization, deletion, or cleanup.
- Focused regression runs passed for `REQ-CLUSTER-031` (4 scenarios / 24 steps), `REQ-CLUSTER-034` (5 / 25), and `REQ-CLUSTER-035` (5 / 28). `REQ-CLUSTER-036` was not rerun because read code was unchanged; its prior 8 scenarios / 118 steps remain prior evidence and are not presented as a current rerun.
- Compile, module-layering, and intended-diff checks passed.

This evidence supports only `REQ-CLUSTER-037` as `@implemented-and-validated`. Broad `REQ-CLUSTER-017` and EP10 remain partial.

## Consequences

- The accepted decision extends the bounded non-destructive placement-transition model to one representative parameterized EC 3+4 stripe without changing its geometry or durability.
- The exact target retains `3/2/2` placement and single-node survivability while moving only two locations.
- Seven-obligation reverification and acknowledgement increase request work, but prevent publication of an already incomplete generation.
- Command type `6` with parameterized-rebalance command version `1` adds codec and state-machine branching only for parameterized rebalance. Historical unversioned fixed EC 4+2 command type `4` bytes and historical committed `EC_4_2` reference bytes remain byte-compatible, while `EC_PARAMETERIZED` reference version `1`, snapshot schema `4`, and existing snapshot readability remain unchanged.
- Failed or fenced copies and old source copies remain as non-authoritative bytes until later retirement and cleanup decisions.
- `REQ-CLUSTER-037` is implemented and validated only for the exact bounded transition defined by this decision.
- The next separate slices are parameterized retirement, exact cleanup, and then generalized chaos.
- This decision excludes all-geometry support, multi-stripe or multi-object rebalance, automated or broad scheduling, capacity policy, dynamic membership, scale, readiness claims, broad `REQ-CLUSTER-017`, and generalized chaos.

## Alternatives Considered

- **Reuse historical fixed rebalance command type `4` or re-encode fixed `EC_4_2` references:** rejected because both the unversioned type-`4` command bytes and historical fixed committed-reference bytes must remain byte-compatible. Command type `6`, version `1`, is reserved exclusively for parameterized rebalance and leaves both historical fixed encodings unchanged.
- **Allow any parameterized geometry or target plan:** rejected because this decision is limited to one exact EC 3+4 reference and one exact A/B location swap.
- **Acknowledge only the two copied shards or only `k` survivors:** rejected because the resulting authoritative generation must have exact durable evidence for all seven obligations.
- **Publish before copying or rely on planner output:** rejected because target intent and deterministic planning are not durable artifact evidence.
- **Put shard payload bytes in Ratis:** rejected because consensus owns metadata authority, not bulk transfer.
- **Delete the old sources as part of rebalance:** rejected because retirement, tombstone authority, and exact destructive cleanup require separate fenced consensus transitions.
- **Add scheduler, capacity, multi-stripe, wider-geometry, or generalized fault behavior now:** rejected because those concerns exceed the bounded request-scoped transition and require separate requirements and evidence.
