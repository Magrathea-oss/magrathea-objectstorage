# ADR 0041: Versioned parameterized Ratis EC publication

- Status: Accepted
- Date: 2026-07-16
- Requirement: `REQ-CLUSTER-034`
- Related: ADR 0033, ADR 0035, ADR 0036, ADR 0037, ADR 0038, ADR 0039, ADR 0040

## Context

ADR 0039 bounded local EC to 46 geometries and ADR 0040 classified 34 of them as safe for balanced placement across the fixed A/B/C failure domains. ADR 0040 deliberately stopped before authority: the historical Ratis command, committed-reference encoding, and snapshots implied EC 4+2. Publishing another geometry without explicit versioning would make replay and restart ambiguous, while reusing the legacy encoding would break existing 4+2 state.

Publication also requires a stronger boundary than placement. A complete generation must not enter consensus already degraded, and deterministic placement output is not durable acknowledgement evidence.

## Decision

Ratis may publish one complete schema-3 stripe for any ADR 0040 cluster-safe geometry when all `k+m` shard obligations have exact durable acknowledgements. Every acknowledgement is bound to operation, artifact, stable location, stored length, lowercase SHA-256, topology epoch, and policy epoch. Missing, duplicate-conflicting, non-durable, wrong-operation, wrong-location, stale-epoch, mixed-geometry, unsafe-geometry, incomplete, or non-deterministic placement evidence fails closed. Payload bytes remain outside Ratis.

The authoritative representation is versioned:

- historical fixed EC 4+2 publication remains command type `3`, layout `EC_4_2`, and its unchanged historical shard/reference encoding;
- parameterized publication uses command type `5`, parameterized-command version `1`, layout `EC_PARAMETERIZED`, and records exact `k`, `m`, and all shard facts;
- parameterized committed-reference shard encoding has version `1` and one shared exact geometry;
- snapshots containing parameterized references use snapshot schema `4`; snapshot schemas `1` through `3` remain readable;
- unknown parameterized command or reference versions fail closed.

The state machine revalidates committed A/B/C membership, topology and policy epochs, all shard indices and geometry roles, balanced modulo-three locations, and compare-and-publish generation. Replaying the exact operation after a lost success response returns the already committed generation without advancing it or rewriting geometry.

`ObjectReferenceGeneration.ec(...)` retains `EC_4_2` for 4+2 and chooses `EC_PARAMETERIZED` only for non-4+2 safe geometry. The historical `ec42(...)` factory and compatibility constructors remain.

This decision parameterizes publication authority only. Healing, S3 reconstruction, rebalance, retirement, and cleanup explicitly reject `EC_PARAMETERIZED` references before replacement, successful body, placement transition, tombstone, or deletion authorization. Their geometry-aware forms require later shared requirements.

## Consequences

### Positive

- All 34 fixed-three-node-safe geometries can become exact restart-safe Ratis references.
- Geometry is explicit across command replay, committed references, and snapshots.
- Lost-response replay is idempotent.
- Legacy fixed EC 4+2 command and state compatibility is preserved byte-for-byte.
- Publication cannot silently reduce the requested shard set or substitute whole-object replication.

### Negative

- The control codec carries two EC publication representations until legacy state can be retired safely.
- Parameterized authority can be written but cannot yet be read or healed through the clustered product lifecycle.
- The decision remains bounded to one stripe and fixed A/B/C membership.

## Rejected alternatives

- **Rewrite legacy EC 4+2 commands into the parameterized form:** rejected because historical log/snapshot and byte compatibility are explicit requirements.
- **Derive geometry from shard count:** rejected because multiple `(k,m)` pairs share the same total and parity role is authoritative identity.
- **Publish with at least `k` acknowledgements:** rejected because a new generation must not be committed already degraded.
- **Put shard payloads in Ratis:** rejected because consensus owns metadata authority, not bulk data transfer.
- **Generalize the entire lifecycle in one slice:** rejected because healing, reads, rebalance, retirement, and destructive cleanup require separate geometry-fenced evidence.

## Evidence

`ReqCluster034ParameterizedEcPublicationCucumberTest` passes 5 scenarios / 24 steps. The focused gate publishes all 34 safe geometries through the exact acknowledgement barrier, commits representative EC 3+4 authority in a real three-voter Ratis cluster, snapshots and restarts all voters from their original non-empty identity and Ratis roots, replays a lost response without generation advance, restores parameterized and legacy 4+2 references together, rejects contradictory geometry/placement/epoch/generation evidence, verifies unknown command-version rejection and historical fixed command encoding, and proves then-unvalidated lifecycle operations fail closed. ADR 0042 subsequently enables representative EC 3+4 healing while retaining the remaining gates.

Existing `REQ-CLUSTER-015`, `029`, `031`, `032`, and `033` remain separate fixed or placement-scoped evidence. EP-10 remains partial.

## Next decision

ADR 0042 subsequently supplied representative EC 3+4 healing, and ADR 0043 now supplies representative parameterized clustered S3 reads under `REQ-CLUSTER-036`. Bounded parameterized rebalance is the next requirement-first slice. Retirement and cleanup remain separate later consensus transitions. Generalized ADR 0030 chaos remains final.
