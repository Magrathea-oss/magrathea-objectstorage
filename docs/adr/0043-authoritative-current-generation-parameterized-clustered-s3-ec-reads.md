# ADR 0043 — Authoritative current-generation parameterized clustered S3 EC reads

## Status

Accepted

- Date: 2026-07-16
- Evidence reviewed: 2026-07-16
- Requirement: `REQ-CLUSTER-036` (`@implemented-and-validated` for the bounded representative EC 3+4 scope)
- Related ADRs: ADR 0036, ADR 0039, ADR 0040, ADR 0041, ADR 0042

## Context

When this decision was accepted at commit `5cc0f21`, ADR 0036 provided authoritative clustered S3 reads only for the historical fixed EC 4+2 representation. ADR 0041 had added a distinct versioned `EC_PARAMETERIZED` Ratis command and current-reference representation, and ADR 0042 had enabled geometry-aware healing with executable evidence bounded to representative EC 3+4 on fixed nodes A/B/C. `ClusterEcObjectReader` still required `fixedEc42()`, selected four survivors, and was wired only to `FixedEc42ClusterShardReconstructionAdapter`, so parameterized reads failed closed.

The bounded read path must use committed geometry without turning a read into a repair or lifecycle transition. A parameterized reference can name a different survivor threshold and shard set from EC 4+2, so fixed-four selection, geometry inference from total shard count, or evidence gathered from another generation would violate consensus authority. Reconstructed bytes must not enter a successful S3 response before the complete current reference and logical-object integrity have been verified.

The current implementation and semantic evidence now satisfy that decision for one representative, one-stripe EC 3+4 shape on fixed A/B/C. This reconciliation records that bounded observed result; it does not generalize the decision to every cluster-safe parameterized geometry.

## Decision

Use a distinct geometry-aware clustered S3 read path that consumes only one authoritative current Ratis generation whose layout is `EC_PARAMETERIZED`. Implementation and executable validation for this slice are limited to one schema-3 EC 3+4 stripe on the fixed A/B/C membership. Other parameterized geometries remain fail closed until separately justified and semantically validated.

For each read, the path shall:

1. Resolve the authoritative current Ratis reference and validate its complete committed identity, including layout, exact `(k,m)` geometry, generation, operation and artifact identities, logical length and object SHA-256, topology and policy epochs, and every shard's stripe index, shard index and role, artifact, length, checksum, and named location.
2. Revalidate equality with that complete current reference before survivor collection, around every candidate read, before reconstruction, and before releasing the verified result to the S3 response. A legally consensus-committed changed generation/reference fails the in-progress request even when topology and policy epochs and all named placements remain unchanged; the read path does not mutate those immutable current-membership facts.
3. Visit candidates in canonical committed stripe/shard order. Accept only evidence for a distinct committed shard read from its exact named location with the committed length and checksum. Reject stale, duplicate, corrupt, wrong-location, mixed-generation, and mixed-geometry evidence.
4. Stop collection immediately after exactly the committed `k` canonical distinct checksum-valid survivors have been accepted. Fewer than `k` valid survivors fails before reconstruction; the reader neither substitutes additional authority nor lowers the threshold.
5. Reconstruct the bounded logical stripe with the ADR 0039 systematic GF(256) codec through the existing dedicated one-worker/four-queue scheduler. Concatenate only the committed logical data shards, truncate to the committed logical length, and verify the complete logical-object SHA-256.
6. Expose no partial or successful S3 body when fewer than `k` survivors are valid, when the complete reference changes, or when reconstruction or integrity validation fails. Logical bytes become eligible for the existing bounded S3 framing only after complete reconstruction, reference revalidation, and object-integrity verification succeed.

The read path remains side-effect free. It shall not repair a shard, stage or publish a replacement, complete a repair job, rewrite Ratis authority, retire or delete an artifact, or use a whole-object fallback. Payload bytes remain outside Ratis.

Historical fixed EC 4+2 command, reference, restart, repair-identity, and read compatibility remain unchanged on their existing path. This decision does not rewrite fixed references into `EC_PARAMETERIZED` or replace their fixed read codec.

Parameterized rebalance, retirement, and cleanup remain disabled. Their existing fixed-only gates must continue to reject `EC_PARAMETERIZED` references before placement publication, retirement, tombstone, or deletion authorization.

## Consequences

- One representative current EC 3+4 generation is readable through S3 without weakening Ratis authority or survivor integrity.
- Survivor count and reconstruction derive from committed `k`; the validated EC 3+4 scope remains deliberately narrower than all 34 ADR 0040 cluster-safe geometries.
- Full logical reconstruction and validation before body release retain a bounded memory cost for one stripe and prevent a partially successful body on late integrity failure.
- The existing one-worker/four-queue scheduler remains a shared finite execution boundary for clustered EC healing and reconstruction work.
- Historical EC 4+2 compatibility is preserved instead of being migrated implicitly.
- Parameterized rebalance, retirement, cleanup, multi-stripe reads, wider-geometry or wider-membership reads, scale, and production-readiness claims remain absent.
- Broad `REQ-CLUSTER-017` and EP-10 remain partial. ADR 0030 generalized chaos remains final rather than being implied by this bounded read evidence.

## Alternatives Considered

- **Reuse fixed-four survivor selection:** rejected because the authoritative threshold is committed `k`; it would over-read EC 3+4 and mis-handle other geometries.
- **Enable every cluster-safe parameterized geometry immediately:** rejected because current distributed executable evidence is representative EC 3+4, not read validation across all safe geometries.
- **Infer geometry from total shard count or candidate evidence:** rejected because `(k,m)` and shard roles are authoritative reference identity and different geometries can share a total.
- **Return frames while reconstruction or integrity validation is still in progress:** rejected because a late failure could expose a partial successful S3 body.
- **Repair, republish, or fall back to a whole-object artifact during a read:** rejected because reads consume authority; they do not create or replace it.
- **Rewrite historical EC 4+2 references onto the parameterized path:** rejected because ADR 0041 preserves their command, reference, snapshot, and lifecycle compatibility.

## Evidence

Checked 2026-07-16 in the current local working tree based on `5cc0f21`:

- The shared Business Need at `s3-reactive-api-adapter/src/test/features/requirements/phase-ep10-three-node-s3-cluster.feature` tags `REQ-CLUSTER-036` as `@implemented-and-validated`. Its four Scenario Outlines expand through WebTestClient and AWS CLI examples to 8 scenarios / 118 steps.
- `bootstrap-application/target/cucumber-json/req-cluster-036-real-process.json` records all 8 scenarios / 118 steps passed. `ReqCluster036RealProcessCucumberTest` uses real S3 requests in both a three-JVM WebTestClient mode and an actual AWS CLI mode. The fixed A/B/C processes use real Ratis, filesystem artifacts, and grpc-java transfers with UUID-bound mTLS.
- The representative schema-3 `EC_PARAMETERIZED` EC 3+4 fixture is exactly 3,145,728 bytes: three 1 MiB logical data shards in one stripe. Successful S3 reads return the exact bytes and headers in exactly 48 ordered 64 KiB response frames after complete SHA-256 verification.
- Candidate collection uses exactly `k=3` canonical distinct checksum-valid survivors from their committed named locations. The scenarios independently reject unavailable, stale-generation, corrupt, duplicate, wrong-location, and mixed-geometry evidence; fewer than `k` fails without reconstruction or a successful or partial body.
- Complete-reference fencing passed at every declared read checkpoint. The test legally consensus-commits a changed generation/reference with supported changed operation, artifact, and checksum identities; topology epoch, policy epoch, EC 3+4 geometry, and all named placements remain unchanged and legal in the fixed-membership model. The evidence does not claim that epochs or locations were mutated.
- Snapshot/restart validation restores the parameterized generation while the historical fixed EC 4+2 generation from `REQ-CLUSTER-030` coexists with unchanged command/reference encoding, bytes, four-survivor selection, and read behavior.
- Read evidence confirms no repair job, replacement staging or publication, whole-object fallback, reference rewrite, retirement, tombstone, deletion authorization, or other authority mutation.
- Production wiring now selects `BoundedClusterShardReconstructionAdapter` for the bounded parameterized path while retaining `FixedEc42ClusterShardReconstructionAdapter` for historical EC 4+2. `ClusterEcObjectReader` derives the threshold from committed `k`, enforces one-stripe EC 3+4 as the only parameterized read shape, and repeatedly compares the complete current reference.
- Focused regressions passed: `REQ-CLUSTER-030` 4 scenarios / 44 steps, `REQ-CLUSTER-034` 5 / 24, and `REQ-CLUSTER-035` 5 / 27. Their local Cucumber JSON and Surefire reports contain no failed scenario or step.
- `target/req-cluster-036/compile-final.log` records reactor `BUILD SUCCESS` across the 18 selected projects on 2026-07-16. This is compile evidence, not a claim that every test mode ran in that command.
- RefactorKit remains a known non-gating baseline of 218 errors / 24 warnings; no clean static-analysis result or baseline reduction is claimed.
- At ADR 0043's evidence point, the newly expanded combined CI selection had not run remotely or as one final combined command, so the `REQ-CLUSTER-034` 5 / 24 and `REQ-CLUSTER-035` 5 / 27 results above remain the historical evidence at that point. Later on 2026-07-16, the exact configured local EP-10 focused selector through `REQ-CLUSTER-039` passed as one command in 10:38; that selector did not include or rerun `REQ-CLUSTER-036`. No remote CI validation is claimed.
