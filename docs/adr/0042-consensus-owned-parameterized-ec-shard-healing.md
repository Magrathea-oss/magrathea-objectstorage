# ADR 0042: Consensus-owned parameterized EC shard healing

- Status: Accepted
- Date: 2026-07-16
- Requirement: `REQ-CLUSTER-035`
- Related: ADR 0029, ADR 0035, ADR 0039, ADR 0040, ADR 0041

## Context

ADR 0041 permits one authoritative parameterized EC stripe in Ratis, but ADR 0035 healing remained fixed EC 4+2. Reusing the historical repair identity for another geometry would make `(stripe, shard, artifact)` ambiguous because shard range, parity role, and the minimum survivor count depend on exact `(k,m)`. Selecting a fixed four survivors would either over-read geometries with smaller `k` or fail geometries with larger `k`.

The existing repair safety model remains valid: process-local monitoring discovers work, Ratis owns canonical job lifecycle and fencing, and payload moves through direct filesystem or grpc-java/mTLS paths outside consensus.

## Decision

Parameterized healing is enabled for authoritative cluster-safe references, with executable scope bounded to one EC 3+4 stripe.

`EcShardRepairIdentity` is geometry-aware:

- historical fixed EC 4+2 targets retain byte-compatible `EC_SHARD_V1:<stripe>:<shard>:<artifact>` encoding;
- non-4+2 targets use `EC_SHARD_V2:<k>:<m>:<stripe>:<shard>:<artifact>`;
- parsing V1 supplies exact 4+2 geometry, while V2 validates the configured bounds and shard index.

The monitor accepts any authoritative EC reference and derives the canonical identity from the exact committed shard. Ratis validates geometry, generation, target location, artifact, length, SHA-256, topology epoch, and policy epoch before ensuring, claiming, or completing work.

The worker derives its minimum survivor count from committed `k`, selects exactly `k` candidates in canonical shard order, and accepts only distinct committed evidence from each named location. Local and grpc-java/mTLS reads validate one-MiB length and SHA-256. Fewer than `k` accepted survivors reaches finite `BLOCKED` state without reconstruction or replacement.

`BoundedClusterShardReconstructionAdapter` uses the ADR 0039 systematic GF(256) codec. It reconstructs a missing data shard from exactly `k` survivors or regenerates a parity shard from reconstructed data. Work remains on the existing one-worker/four-queue scheduler. Replacement uses claim-token staging, exact verification, atomic publication, and current-reference revalidation before success.

Ratis persists only typed repair metadata and outcomes. Snapshot schema 4 already carries parameterized references and the existing repair-job snapshot representation stores the versioned target string; no payload or new bulk snapshot section is added.

This decision does not parameterize clustered S3 reads, rebalance, retirement, or cleanup. Those paths remain explicitly gated.

## Consequences

### Positive

- EC 3+4 data and parity shards can be restored without a fixed-four-survivor assumption.
- Geometry participates in canonical job identity and every authority check.
- Lost or invalid survivors produce a visible finite blocked result.
- Existing fixed EC 4+2 repair jobs and V1 identities remain compatible.
- The same bounded scheduler and consensus-owned lifecycle are reused.

### Negative

- Executable distributed evidence covers representative EC 3+4, not every one of the 34 publication-safe geometries.
- Test-only unavailability is injected at the exact `LocalArtifactPort` artifact boundary rather than broadening ADR 0034 fault tooling.
- Clustered reads still fail closed for parameterized references until a separate requirement is complete.

## Rejected alternatives

- **Use fixed four-survivor selection:** rejected because the required count is committed `k`.
- **Infer geometry from total shard count:** rejected because distinct `(k,m)` pairs may share the same total.
- **Rewrite V1 repair identities:** rejected because existing jobs, commands, and snapshots require compatibility.
- **Repair from whole-object replicas:** rejected because it introduces a fallback authority not named by the EC reference.
- **Commit reconstructed payload to Ratis:** rejected because consensus owns lifecycle metadata, not data-plane bytes.
- **Generalize reads and destructive lifecycle transitions in this slice:** rejected because each needs separate requirement-first fencing and observable-outcome evidence.

## Evidence

`ReqCluster035ParameterizedEcHealingCucumberTest` passes 5 scenarios / 26 steps against real three-voter Ratis, filesystem-backed shard stores, grpc-java/mTLS survivor reads, and the bounded GF(256) scheduler. It validates geometry-bound V2 job deduplication, exact three-survivor EC 3+4 data and parity reconstruction, atomic replacement, visible `BLOCKED` with only two survivors, bounded counters, all-voter snapshot/restart before claim, contradictory-fact rejection, and legacy V1 identity compatibility.

`ReqCluster029EcShardHealingCucumberTest` remains green at 4 scenarios / 28 steps, including its six interruption boundaries and fixed EC 4+2 fault-tooling scope. `REQ-CLUSTER-034` remains green after its lifecycle boundary is refreshed to point parameterized healing to this requirement.

## Next decision

A later requirement should enable authoritative clustered S3 reads for one parameterized current generation using exactly `k` valid survivors. Parameterized rebalance, retirement, and cleanup remain later separate transitions. Generalized ADR 0030 chaos remains final.
