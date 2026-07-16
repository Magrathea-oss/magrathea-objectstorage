# ADR 0040: Bounded parameterized three-node EC geometry and placement

- Status: Accepted
- Date: 2026-07-15
- Requirement: `REQ-CLUSTER-033`
- Related: ADR 0033, ADR 0035, ADR 0036, ADR 0037, ADR 0038, ADR 0039, ADR 0041

## Context

ADR 0039 parameterizes local encoding and reconstruction across 46 bounded `(k,m)` geometries. A local MDS geometry is not automatically safe for the fixed A/B/C cluster. With balanced placement over three failure domains, losing the node with the most obligations leaves `k+m-ceil((k+m)/3)` shards. The requested geometry survives any one node loss only when `ceil((k+m)/3) <= m`.

The existing clustered lifecycle remains fixed EC 4+2. Its prepared and placed shard types did not carry explicit geometry because their constants implied it. Before Ratis publication can be parameterized, geometry must become immutable schema-3 identity and the cluster-safe subset must be explicit without allowing planning output to bypass the fixed publication boundary.

## Decision

`ClusterEcGeometry` is the canonical cluster-application geometry identity. It reuses ADR 0039's local bounds:

- `2 <= k <= 8`;
- `1 <= m <= 8`;
- `k + m <= 12`;
- one MiB per shard.

For fixed three-node balanced placement, a geometry is cluster-safe only when `ceil((k+m)/3) <= m`. Exactly 34 of the 46 local geometries satisfy that rule. The following 12 remain valid locally but are rejected for fixed A/B/C placement:

`3+1`, `4+1`, `5+1`, `5+2`, `6+1`, `6+2`, `7+1`, `7+2`, `7+3`, `8+1`, `8+2`, `8+3`.

`PreparedEcShard` and `EcShardReference` now carry exact `dataShards` and `parityShards` facts. Compatibility constructors retain 4+2 for existing callers, command encoding, snapshots, and committed references. `PreparedEcObject` requires one complete stripe, one exact geometry, all canonical indices, unique artifacts, consistent parity roles, and exact logical length.

`ThreeNodeEcPlacement` sorts the three committed stable node identities and assigns `shardIndex mod 3`. This produces floor-or-ceiling balanced counts, deterministic replay, and at most `m` obligations on any node for every cluster-safe geometry. Mixed, incomplete, duplicate, contradictory, or cluster-unsafe inputs fail before any location result is returned.

At this decision point, publication remained fixed 4+2 and parameterized plans could not become authoritative. ADR 0041 subsequently adds a distinct versioned parameterized command/reference/snapshot representation and an all-shard acknowledgement barrier while retaining the historical EC 4+2 binary representation. Rebalance identity comparison includes `k` and `m` so a placement transition cannot mutate geometry.

## Consequences

### Positive

- Geometry is no longer inferred from fixed constants in prepared or placed schema-3 shard facts.
- All 34 survivable fixed-three-node geometries have exhaustive deterministic placement and one-node-loss evidence.
- The 12 unsafe local geometries fail without silently changing `k`, `m`, or durability.
- Existing 4+2 Ratis command, snapshot, read, healing, rebalance, and cleanup behavior remains compatible.

### Negative

- Local support still exceeds clustered support because failure-domain survivability narrows the envelope.
- Parameterized placement alone is planning evidence; ADR 0041 is additionally required for authoritative publication.
- Compatibility constants and constructors remain until the complete fixed lifecycle is migrated.

## Rejected alternatives

- **Treat all 46 local geometries as cluster-safe:** rejected because 12 cannot retain `k` shards after the largest balanced node loss.
- **Reduce `k` or increase `m` during placement:** rejected because placement must not rewrite requested durability semantics.
- **Publish parameterized references through the legacy EC 4+2 codec:** rejected because legacy command and snapshot formats do not carry geometry.
- **Generalize healing, reads, rebalance, and cleanup in the same transition:** rejected because authority, restart compatibility, and destructive fencing require separate requirement-first evidence.

## Evidence

`ReqCluster033EcGeometryCucumberTest` passes 5 scenarios / 25 steps. It classifies all 46 local geometries, plans every one of the 34 safe geometries, verifies independent A/B/C loss, rejects all 12 unsafe geometries, preserves `EC_3_4` through prepared and placed facts, rejects contradictory geometry, and proves that placement without durable acknowledgements cannot invoke the publication port. `REQ-CLUSTER-015`, `029`, `031`, and `032` remain green in their fixed scopes. ADR 0041 separately supplies parameterized publication authority.

## Superseding publication decision

ADR 0041 adds the versioned parameterized Ratis publication command, committed-reference and snapshot representation, exact `(k,m)` acknowledgement barrier, restart/replay evidence, and fail-closed coexistence with legacy EC 4+2. This ADR remains authoritative for geometry classification and placement.
