# ADR 0045 — Bounded parameterized EC artifact retirement

## Status

Accepted

- Decision date: 2026-07-16
- Evidence checked: 2026-07-16
- Requirement: `REQ-CLUSTER-038` (`@implemented-and-validated` for the exact bounded scope)
- Pre-implementation baseline: commit `ea5cbdf`
- Evidence scope: current local working tree based on `ea5cbdf`
- Related ADRs: ADR 0038, ADR 0041, ADR 0044

This status records acceptance of the established decision. Current implementation and semantic validation evidence support only the exact bounded non-destructive `REQ-CLUSTER-038` scope described here; they do not grant parameterized cleanup or broader retirement authority.

## Context

ADR 0044 accepted one request-scoped, one-stripe `EC_PARAMETERIZED` EC 3+4 rebalance from generation `21` to generation `22`. It moves only shard `0` from A to B and shard `1` from B to A while preserving the artifact identity and every other immutable shard fact. The old shard `0` artifact on A and old shard `1` artifact on B remain physically present, byte-exact, and non-authoritative after the transition.

ADR 0038 established retirement and exact cleanup for the corresponding historical fixed EC 4+2 lifecycle. At pre-implementation baseline `ea5cbdf`, that lifecycle was intentionally fixed-only: cleanup command types `41` through `45` and query types `51` and `52` used cleanup version `1`; the retirement model rejected non-fixed geometry; its canonical identity did not encode `k,m`; and snapshot schemas through `4` persisted only the historical fixed retirement representation. The implemented bounded transition adds a separate parameterized retirement representation while retaining those fixed meanings and preventing EC 3+4 records from entering claim or destructive execution.

Absence from generation `22` alone is not retirement authority. Either old artifact/location pair could still be reachable from another current reference, the replacement or epochs could have changed, or the five-minute retention interval could still be active. Parameterized retirement therefore needs explicit geometry, complete current-reference fencing, global reachability proof, permanent publication fencing, and a persisted representation that does not reinterpret historical fixed bytes.

## Decision

### Exact retirement boundary

`REQ-CLUSTER-038` accepts retirement only for the two exact old source artifact/location pairs produced by ADR 0044 for bucket `ep10-ec-rebalance-archive` and key `evidence/2026/ec/rebalance-parameterized-3-plus-4.bin`:

- artifact `ec34-rebalance-g21-s0-shard-0`, stripe `0`, shard `0`, at retired location A, whose exact current replacement is at B; and
- artifact `ec34-rebalance-g21-s0-shard-1`, stripe `0`, shard `1`, at retired location B, whose exact current replacement is at A.

The authority transition is one `RETIRE` command per pair; it is not a batch or discovery command. The current authority must be the complete generation-`22` reference produced from generation `21` by committed operation `rebalance-parameterized-ec34-g21-swap-0-1`, including its exact bucket, object key, layout, logical-object facts, metadata, topology epoch, policy epoch, membership, geometry, and all seven shard facts. No other generation, operation, stripe, shard, source location, target location, object, or geometry is eligible.

For each pair, consensus accepts retirement only when all of the following hold atomically against replicated current state:

- the supplied complete replacement reference equals the complete current reference field-for-field, its generation is exactly `22`, and its operation is exactly the committed generation-`21` to generation-`22` rebalance operation;
- the reference is one-stripe `EC_PARAMETERIZED` with exact `k=3`, `m=4` geometry and canonical shard identities `0..6`;
- topology and policy epochs in the retirement facts, replacement reference, and current membership are exact and current;
- the retired shard and current replacement have the same geometry, stripe, shard, parity role, stripe logical length, logical data length, artifact ID, stored length, and lowercase SHA-256, and differ only in location;
- the same shard identity exists at its exact different current location: shard `0` on B or shard `1` on A;
- the exact old artifact/location pair is globally unreachable across all bucket/key namespaces from every current whole-object, historical fixed-EC, and parameterized-EC reference; and
- the deterministic command timestamp is not before the committed replacement metadata timestamp plus `EcArtifactRetirement.MINIMUM_RETENTION`, retaining the existing five-minute interval.

A missing, partial, stale, contradictory, reachable, early, differently located, or differently shaped candidate fails closed without a retirement record or publication fence.

### Canonical, idempotent, non-destructive acceptance

An accepted transition atomically inserts one immutable retirement record/job in `READY` state. That record is the permanent tombstone for the exact artifact/location pair. Exact replay returns the existing record without another job, event sequence, or state transition. Reuse of a command ID or canonical retirement ID with different immutable facts fails closed.

Every current and future initial-publication or rebalance path must reject the tombstoned pair before authority changes. This includes whole-object publication, historical fixed-EC publication and rebalance, parameterized-EC publication and rebalance, and later publication variants. The fence is global to the exact artifact/location pair; it does not retire the same artifact at its current replacement location.

`READY` records created by this slice are retirement authority only and are not executable cleanup authority. This slice must not:

- claim or dispatch the job;
- authorize deletion or issue a deletion token;
- transition it through `CLAIMED`, `DELETION_AUTHORIZED`, `SUCCEEDED`, or `BLOCKED`;
- invoke or make it eligible for the existing cleanup worker or scheduler;
- inspect for deletion, delete, or fsync payload bytes; or
- perform any other cleanup side effect.

Historical version-`1` worker queries and commands remain restricted to historical fixed EC 4+2 jobs and cannot select or mutate a parameterized version-`2` retirement record. The old files `target/ep10/three-node/node-a/objects/ec34-rebalance-g21-s0-shard-0.artifact` and `target/ep10/three-node/node-b/objects/ec34-rebalance-g21-s0-shard-1.artifact` therefore remain physically present and byte-exact after either or both retirements. Claim, deletion authorization, and exact cleanup of these records are outside `REQ-CLUSTER-038` and require separate authority and semantic validation.

### Versioned retirement identity

Historical fixed retirement identity remains version `1`. Its canonical hash preimage, textual ID, resulting bytes, and meaning are unchanged.

Parameterized retirement uses identity version `2`. Its fixture-neutral canonical SHA-256 preimage binds, in canonical length-delimited order:

- an explicit retirement domain and identity-version marker;
- bucket and object key;
- replacement generation;
- exact `k` and `m`;
- stripe index, shard index, and parity role;
- stripe logical length and logical data length;
- artifact ID, stored length, and lowercase SHA-256; and
- retired stable node identity/location.

The implementation computes this geometry- and full-shard-fact-bound identity from supplied facts; it does not use fixture-specific precomputed IDs.

The replacement operation ID, topology epoch, and policy epoch remain immutable retirement facts. They are intentionally not identity inputs: consensus compares them exactly for idempotence and rejects any conflicting record, while the canonical ID continues to identify the exact artifact/location pair under one namespace, replacement generation, geometry, and shard identity. No difference in those excluded facts may be treated as an idempotent replay.

### Cleanup command-family compatibility

The cleanup command family remains family `40` with command types `41` through `45` and query types `51` and `52`:

- type `41`, version `1`, remains the historical fixed EC 4+2 `RETIRE` command with unchanged bytes and meaning;
- type `41`, version `2`, is used only for the bounded parameterized `RETIRE` transition and carries the complete observed replacement reference plus a geometry-bearing retirement payload;
- types `42` (`CLAIM`), `43` (`AUTHORIZE_DELETE`), `44` (`COMPLETE`), and `45` (`BLOCK`) retain version-`1` fixed-lifecycle bytes and meaning and reject version `2`;
- query types `51` and `52` retain their version-`1` historical fixed-lifecycle bytes and meaning and do not make parameterized records scheduler-eligible; and
- every unsupported type/version pairing and every unknown cleanup version fails closed, including trailing or contradictory geometry data.

Version `2` does not authorize work merely because the record state is `READY`. A separate exact parameterized-cleanup requirement must explicitly version and fence query selection, claim, authorization, deletion-token issuance, deletion, completion, blocking, worker, and scheduler behavior for parameterized records.

### Snapshot compatibility

Use control snapshot schema `5` because persisted parameterized retirement state is geometry-bearing. Schema `5` stores an explicit retirement representation version for each cleanup record/job and can persist historical fixed version-`1` and parameterized version-`2` records together. Fixed version-`1` retirement bodies retain their historical encoding and are not decoded as geometry-bearing records; parameterized version-`2` bodies persist exact `k,m` and all immutable retirement facts needed to reconstruct the canonical ID and fence.

A fixed-only state continues to use the historical snapshot selection and bytes. Snapshot schemas `1` through `4` remain readable with their existing meanings. A snapshot containing any parameterized version-`2` retirement state is written as schema `5`, restores the same `READY` records and permanent publication fences across every voter restart, and cannot activate cleanup execution. Unknown snapshot schemas, unknown embedded retirement versions, mixed-version contradictions, duplicate identities with different facts, and trailing data fail closed.

There is no committed-reference encoding change. Historical fixed references remain byte-compatible, and `EC_PARAMETERIZED` committed-reference encoding remains version `1`.

## Consequences

- Consensus can mark only ADR 0044's two old EC 3+4 source pairs as permanently unreachable publication targets without granting destructive authority.
- Complete-reference, geometry, epoch, global reachability, and retention checks prevent stale or still-reachable bytes from being retired.
- Two independent canonical commands permit retry after response loss and allow one pair to be accepted while the other remains unretired, without broadening scope.
- The permanent fence and geometry-bearing state become restart-safe through schema `5`.
- The codec must retain parallel fixed version-`1` and parameterized retirement version-`2` representations. This adds branching and mixed-state snapshot complexity but preserves historical fixed command, identity, query, job, and fixed-only snapshot bytes.
- Existing fixed EC 4+2 cleanup remains behaviorally unchanged. Parameterized records remain non-claimable and non-destructive, so operators gain no reclaimed capacity from this slice.
- `REQ-CLUSTER-038` is implemented and validated only for this exact two-pair non-destructive retirement boundary.
- Broad `REQ-CLUSTER-017` and EP-10 remain partial. Exact parameterized cleanup is separately implemented and validated by `REQ-CLUSTER-039` under [ADR 0046](0046-bounded-parameterized-ec-artifact-cleanup.md), and generalized chaos remains the final EP-10 step.
- Out of scope are parameterized query selection, claim, deletion authorization and tokens, deletion, completion, blocking, byte deletion or fsync, worker/scheduler cleanup execution, broad or multi-stripe retirement, geometries other than the exact EC 3+4 case, discovery or garbage collection, dynamic membership, scale, and readiness claims.

## Alternatives Considered

- **Extend cleanup version `1` with optional geometry:** rejected because it would change or ambiguously reinterpret historical fixed EC 4+2 command, identity, and snapshot bytes.
- **Version the entire cleanup lifecycle now:** rejected because `REQ-CLUSTER-038` grants retirement authority only; claims, deletion authorization, tokens, worker execution, and destructive cleanup require separate semantic evidence.
- **Include operation and epochs in the version-`2` canonical ID:** rejected because they are exact immutable acceptance facts rather than the identity of the artifact/location pair. Conflicts still fail closed and can never become alternate jobs for the same canonical pair.
- **Retire both pairs in one batch command:** rejected because one-pair atomicity gives canonical independent replay and does not hide partial eligibility behind batch behavior.
- **Check only the generation-`22` object reference:** rejected because the same artifact/location pair could remain reachable from another current whole-object, fixed-EC, or parameterized-EC reference.
- **Reuse snapshot schema `4` and infer geometry from shard count or layout:** rejected because old snapshot bytes do not carry an unambiguous retirement geometry and must not acquire new meaning.
- **Delete the old files when retirement commits:** rejected because retirement establishes a permanent authority fence but does not prove target-local byte state or authorize irreversible I/O.
- **Generalize to all safe geometries, multiple stripes, discovery, or scheduled garbage collection:** rejected because those concerns exceed this exact early slice and require separate requirements and validation.

## Evidence

Evidence checked on 2026-07-16 in the current local working tree based on `ea5cbdf` establishes the following for the exact `REQ-CLUSTER-038` boundary:

- The five source scenarios in `s3-reactive-api-adapter/src/test/features/specs/phase-ep10-three-node-cluster-mechanisms.feature` expand to 21 scenarios / 184 steps, all passing against real three-voter Ratis in `target/reqcluster038-evidence/green-focused-final.log` with no failures or errors. The current source scenarios are tagged `@implemented-and-validated`.
- The two generation-21 old source pairs retire independently: shard `0` on A with its exact replacement on B, and shard `1` on B with its exact replacement on A. Acceptance evidence covers complete current-reference and replacement equality, exact EC 3+4 geometry and immutable shard facts, current topology and policy epochs, global unreachability across whole-object, fixed-EC, and parameterized-EC current references, and the exact five-minute retention boundary.
- Identity V2 codec evidence covers fixture-neutral, geometry- and full-shard-fact-bound canonical IDs. Cleanup family type `41`, version `2`, is accepted only for parameterized `RETIRE`; unknown command, identity, embedded-record, and snapshot versions, incompatible type/version pairings, contradictory geometry, and trailing data fail closed.
- Accepted transitions create only durable, idempotent `READY` records and permanent global publication fences. Exact command replay and canonical-identity retry return the existing record and fence; command-ID or immutable-fact conflicts fail closed without another record, event sequence, state transition, or timestamp.
- Schema `5` all-voter snapshot/restart evidence restores mixed historical fixed V1 and parameterized V2 records, command results, and permanent fences. Schemas `1` through `4` remain readable with their historical meanings, while fixed identity-V1, type-41/version-1 `RETIRE`, and fixed-only snapshot bytes remain byte-for-byte compatible with their captured manifests.
- Global current-reference inspection, codec-byte fixtures, all-voter snapshot/restart, and real filesystem inspection confirm that both old 1,048,576-byte files remain present and byte-exact. Retirement performs no payload-byte inspection, and object and shard payload bytes remain absent from the Ratis command, log, result, retirement record, and snapshot.
- Parameterized query selection, claim, authorization, deletion-token issuance, deletion, completion, blocking, scheduler dispatch, and worker cleanup remain disabled. The fixed lifecycle cannot select or mutate the V2 `READY` records.
- Current focused regression evidence passed for `REQ-CLUSTER-032` (4 scenarios / 22 steps), `REQ-CLUSTER-037` (10 / 90), `REQ-CLUSTER-034` (5 / 26), and `REQ-CLUSTER-035` (5 / 29). Repository-observed fixed publication and healing compatibility also passed for `REQ-CLUSTER-015` (5 / 40) and `REQ-CLUSTER-029` (4 / 29).

This evidence supports only the accepted bounded `REQ-CLUSTER-038` retirement decision and does not retroactively include the separately implemented-and-validated `REQ-CLUSTER-039` cleanup governed by [ADR 0046](0046-bounded-parameterized-ec-artifact-cleanup.md). Broad `REQ-CLUSTER-017` and EP-10 remain partial, and generalized chaos remains the final EP-10 step.
