# ADR 0046 — Bounded parameterized EC artifact cleanup

## Status

Accepted

- Decision date: 2026-07-16
- Evidence checked: 2026-07-16
- Requirement: `REQ-CLUSTER-039` (`@implemented-and-validated` for the exact bounded internal `Ability` scope)
- Pre-implementation baseline: commit `3760dcf`
- Evidence scope: current local working tree based on `3760dcf`
- Preceding ADR: [ADR 0045](0045-bounded-parameterized-ec-artifact-retirement.md)
- Related ADRs: [ADR 0030](0030-deterministic-storage-pipeline-fault-injection.md), [ADR 0038](0038-consensus-fenced-exact-ec-rebalance-orphan-cleanup.md), [ADR 0041](0041-versioned-parameterized-ratis-ec-publication.md), [ADR 0044](0044-bounded-request-scoped-parameterized-ec-rebalance.md), [ADR 0045](0045-bounded-parameterized-ec-artifact-retirement.md)

This status accepts the established decision. Current implementation and semantic validation evidence support only the exact two-job bounded lifecycle described here; they do not grant broader discovery, garbage-collection, geometry, membership, scale, or readiness authority.

## Context

At this decision's input boundary, committed `REQ-CLUSTER-038` and ADR 0045 leave exactly two independent retirement-representation-version-`2` records in `READY` after the bounded `EC_PARAMETERIZED` EC 3+4 generation-`21` to generation-`22` rebalance:

- old shard `0` at A for artifact `ec34-rebalance-g21-s0-shard-0`, whose current replacement is at B; and
- old shard `1` at B for artifact `ec34-rebalance-g21-s0-shard-1`, whose current replacement is at A.

At that boundary, their permanent retirement fences are already consensus-owned, but by themselves grant no claim, deletion authorization, deletion token, byte inspection, deletion, completion, blocking, worker selection, or scheduler execution. Before this cleanup, the old files remain at:

- `target/ep10/three-node/node-a/objects/ec34-rebalance-g21-s0-shard-0.artifact`; and
- `target/ep10/three-node/node-b/objects/ec34-rebalance-g21-s0-shard-1.artifact`.

The historical fixed EC 4+2 cleanup lifecycle uses retirement representation version `1`, cleanup command types `41` through `45`, query types `51` and `52`, and older snapshot meanings. ADR 0045 added only type `41`, version `2`, for parameterized `RETIRE` and snapshot schema `5` for mixed fixed-version-`1` and parameterized-version-`2` `READY` retirement state. At baseline `3760dcf`, types `42` through `45` and queries `51` and `52` reject version `2`, and the fixed worker and scheduler cannot select or mutate version-`2` jobs.

The bounded slice cleans up only those two already-retired pairs without reinterpreting historical bytes, broadening retirement authority, or placing payload in Ratis. Because deletion is irreversible and target-local filesystem state can differ from consensus state, consensus owns lifecycle authority while only the target-local worker may probe or delete payload bytes.

## Decision

### Exact two-job boundary

`REQ-CLUSTER-039` governs only the two version-`2` `READY` jobs created by committed `REQ-CLUSTER-038`. It does not discover, create, or retire another candidate.

Each job progresses independently. Shard `0` on A may become `BLOCKED` while shard `1` on B becomes `SUCCEEDED`, or conversely. No batch transition may make one pair's result depend on the other.

Successful cleanup deletes exactly the old shard-`0` file on A and old shard-`1` file on B. It must not delete, rewrite, truncate, rename, or otherwise mutate either replacement, any other shard, the generation-`22` current reference, or the current object. The replacements and current object remain byte-exact and readable.

The permanent publication fences and immutable retirement facts established by ADR 0045 remain the sole basis for cleanup authority. Type-`41` version-`2` `RETIRE`, version-`2` retirement identity, and the meaning of the two existing `READY` records do not change.

### Version-isolated query and scheduling

Query types `51` and `52` gain explicit version-`2` meanings:

- type `51`, version `2`, reads one exact version-`2` job by canonical retirement ID and fails closed if the ID resolves to a version-`1` job;
- type `52`, version `2`, returns only eligible version-`2` jobs whose retired location equals the supplied local stable node UUID, in canonical retirement-ID order; and
- version-`2` scheduler selection is bounded to at most `16` jobs per scan and includes `READY`, expired `CLAIMED`, and `DELETION_AUTHORIZED` work. Processing is serial per scheduler scan, overlapping scans are suppressed, and process-local scheduler memory carries no durable authority.

Type-`51` and type-`52` version-`1` bytes and behavior remain byte-exact. Version-`1` queries cannot return version-`2` jobs, and version-`2` queries cannot return version-`1` jobs. Unknown query versions, contradictory filters, invalid limits, and trailing data fail closed.

The scheduler only dispatches committed query results. It cannot infer retirement, authorize deletion, or perform filesystem I/O itself.

### Claim, probe, and conflict handling

Command type `42` gains a version-`2` `CLAIM` meaning. A version-`2` claim is accepted only for one of the two exact jobs when it is `READY`, or when its prior `CLAIMED` deadline has expired. The command binds:

- the exact version-`2` job;
- the retired target's stable node UUID;
- one non-blank process-session identity;
- a deterministic command time;
- a deadline after that command time and no more than `30` seconds later; and
- the next monotonically increasing claim generation.

Only the target-local worker whose stable UUID equals the retired location may claim the job. Exact command replay does not increment the attempt count or claim generation. A live claim, wrong target, stale session, stale generation, non-increasing generation, invalid deadline, or job/version mismatch fails closed.

After a committed claim, only that target-local worker probes the exact old artifact path. The probe computes actual length and SHA-256 from the local file and classifies it as exact, already missing, or conflicting. Ratis performs no probe and receives no payload bytes.

An `INVALID` probe caused by conflicting length, SHA-256, file identity, or target causes a fenced type-`45`, version-`2`, transition to terminal `BLOCKED`. A conflict detected again at delete-time validation is fenced by the current version-`2` authorization token and has the same terminal result. In either case the conflicting bytes remain unchanged. A stale claim or token cannot block the job.

### Canonical version-2 deletion authorization

Command type `43` gains a version-`2` `AUTHORIZE_DELETE` meaning. `EXACT` or `MISSING` probe evidence permits the target-local worker to propose authorization using the current owner UUID, process session, and claim generation. Consensus verifies the job is still `CLAIMED` by that exact fence.

Authorization creates one canonical version-`2` deletion token bound to the cleanup-version domain, retirement representation version `2`, canonical job ID, claim generation, and therefore the exact retired target represented by that job. Its canonical command/token identifier is `<id>-delete-v2-<generation>`; it is deterministic and cannot be supplied as an arbitrary capability. Consensus stores it, transitions the job to `DELETION_AUTHORIZED`, and clears the transient claim. An authorized job is not reclaimed; a later target-local worker resumes the same durable token.

Version-`1` token bytes and meaning remain unchanged. A version-`1` token cannot authorize a version-`2` job, a version-`2` token cannot authorize a version-`1` job, and a stale or non-canonical token fails closed.

### Exact target-local deletion and completion

Only the target-local worker presents the committed version-`2` deletion token to the local artifact adapter. Immediately before deletion, the adapter revalidates the exact regular artifact against the committed stored length and lowercase SHA-256. It deletes only that exact file and then fsyncs its parent directory before reporting durable deletion.

If the file is already missing, including after a crash that occurred after durable deletion but before consensus completion, the same committed token treats absence as idempotent deletion success. The worker then uses command type `44`, version `2`, to commit `SUCCEEDED`. Completion requires the exact canonical token and occurs only after exact deletion plus parent-directory fsync, or after the authorized already-missing recovery path.

A crash before completion leaves the job `DELETION_AUTHORIZED`. On restart, the bounded target-local scheduler selects it, the worker reuses the same token, observes the file as already missing, and commits completion without recreating or deleting any other bytes. A stale token, token from the other job, or token from another representation version cannot complete or mutate the job.

### Explicit representation version and durable command replay

Cleanup command types `42` (`CLAIM`), `43` (`AUTHORIZE_DELETE`), `44` (`COMPLETE`), and `45` (`BLOCK`) gain version-`2` meanings only for the lifecycle above. Query types `51` and `52` gain the corresponding version-`2` read and selection meanings. Type `41`, version `2`, remains unchanged from ADR 0045.

Every command must carry an explicit cleanup/representation version in its wire envelope. An internal typed command may instead infer that explicit value only from a version-bearing job or token before encoding, but the state machine always resolves the persisted job and verifies exact equality among envelope version, command/token version, and immutable retirement representation version before any replay lookup or transition. Every mismatch and unsupported type/version combination fails closed.

Historical command and query types `41` through `45` and `51` through `52` at version `1` retain their byte-exact encodings and behavior. They cannot select, claim, authorize, block, complete, or otherwise mutate a version-`2` job. Version-`2` commands cannot mutate a version-`1` job.

For every version-`2` transition, consensus durably binds the command ID to the explicit representation version, complete canonical command facts, and exact command result. Exact replay returns that recorded result without another event, timestamp, attempt, claim generation, authorization, token, filesystem action, state transition, or completion. Reuse of the command ID with any different type, version, job, fence, time, deadline, token, reason, or other command fact fails closed. These replay and conflict semantics survive every voter restart.

Payload bytes, byte excerpts, probe streams, and deleted data remain outside Ratis commands, logs, results, events, and snapshots. Consensus stores only bounded lifecycle metadata, exact immutable facts, tokens, command-result replay data, and payload-free audit events.

### Snapshot schema 6

Introduce control snapshot schema `6` for any post-`READY` version-`2` cleanup lifecycle state and its exact command-result replay ledger. Schema `6` persists at least:

- the explicit retirement representation version for every cleanup job;
- version-`2` state, attempt count, monotonically increasing claim generation, current claim and deadline where applicable, canonical deletion token, reason, timestamps, and ordered payload-free events;
- the existing permanent publication fences and immutable retirement facts; and
- the exact version-`2` command-ID bindings and command results required for replay and conflicting-ID rejection after restart.

A mixed state containing only historical version-`1` cleanup and version-`2` `READY` retirement records retains snapshot schema `5` with exactly its existing bytes and meaning. Schema `5` does not acquire post-`READY` version-`2` state or new command-result fields. Once a version-`2` job enters any post-`READY` transition, snapshots use schema `6`; schema `6` also carries forward the existing type-`41` version-`2` replay bindings.

Snapshot schemas `1` through `4` and their bytes and meanings remain unchanged and readable. Schema `5` remains readable and restores version-`2` jobs only as the `READY` retirement authority defined by ADR 0045. Unknown snapshot schemas, unknown embedded retirement or command-result versions, duplicate IDs with conflicting facts, invalid lifecycle/token combinations, non-monotonic generations, and trailing data fail closed.

## Consequences

- The exact two old EC 3+4 source files can be reclaimed without broadening retirement or garbage-collection authority.
- Consensus remains the source of lifecycle and replay authority, while irreversible payload I/O remains target-local and outside Ratis.
- Exact probe, token, length/SHA-256 revalidation, and parent-directory fsync reduce the risk of deleting changed or non-target bytes.
- One old pair can become terminally `BLOCKED` without preventing independent cleanup of the other.
- Crash recovery is safe after durable deletion and before completion because `DELETION_AUTHORIZED` and its canonical token survive restart.
- Versioned command/query isolation preserves historical fixed EC 4+2 bytes and behavior while allowing only the two version-`2` jobs to progress.
- Schema `6` adds lifecycle and exact-result replay complexity, while schema `5` remains the byte-stable mixed-`READY` compatibility boundary.
- `REQ-CLUSTER-039` is implemented and validated only for this exact bounded two-job cleanup lifecycle.
- Broad `REQ-CLUSTER-017` and EP-10 remain partial. With no other explicit bounded prerequisite in the reviewed roadmap, ADR 0030 generalized chaos is the next and final EP-10 step.
- Excluded are broad discovery or garbage collection, any other geometry or stripe, multi-object cleanup, dynamic membership, capacity or policy-driven cleanup, scale or readiness claims, and EP-10 completion.

## Alternatives Considered

- **Let version-`1` queries and commands operate on either representation:** rejected because historical bytes would acquire new meaning and could accidentally select or mutate version-`2` jobs.
- **Infer representation only from the textual job ID inside the state machine:** rejected because command/version contradictions must fail before mutation and must remain replay-auditable.
- **Reuse snapshot schema `5` for post-`READY` version-`2` state:** rejected because schema `5` is the established mixed-`READY` retirement boundary and must not acquire new lifecycle or replay meanings.
- **Store only the latest job state and reconstruct replay results from it:** rejected because a later state cannot reproduce an earlier command's exact result and cannot safely distinguish exact replay from conflicting command-ID reuse.
- **Delete directly from `READY`:** rejected because exact target-local ownership, a bounded claim, local probe, and committed irreversible authorization are required before deletion.
- **Authorize from metadata without probing local bytes:** rejected because local bytes may be missing or conflict with the committed exact length and SHA-256.
- **Treat conflicting bytes as successful cleanup or overwrite them:** rejected because the retirement token authorizes deletion only of exact old bytes; conflicts become `BLOCKED` without byte mutation.
- **Put probes or payload bytes in Ratis:** rejected because consensus owns metadata authority, not bulk data inspection or filesystem side effects.
- **Complete before parent-directory fsync:** rejected because completion must represent durable namespace deletion, not only an in-memory or unflushed unlink result.
- **Clean both pairs as one batch:** rejected because independent jobs allow one conflict to block without hiding or rolling back the other pair's success.
- **Extend this slice to discovery, other geometries/stripes, dynamic membership, scale, readiness, or generalized chaos:** rejected because those concerns exceed the exact two-job boundary and require separate requirements and evidence.

## Evidence

Evidence checked on 2026-07-16 in the current local working tree based on pre-implementation commit `3760dcf8bf64fc2e5bb1751a402ece54ac8b2677` establishes the following for the exact `REQ-CLUSTER-039` boundary:

- Seven source scenarios expand to **18 scenarios / 211 steps**, all passing against real three-voter Ratis and real target-local filesystems with V1/V2 codec fixtures, schema-`6` snapshot/restart on all voters, bounded scheduler counters, and filesystem inspection. The focused run is recorded in `target/agent-evidence/req039-hardening-final.log`.
- Exactly the two V2 jobs created by `REQ-CLUSTER-038` are in scope. Query types `51` and `52` isolate representation versions and validate current voter targets; type `52` selects only V2 `READY`, expired `CLAIMED`, or `DELETION_AUTHORIZED` jobs, at most `16` in canonical retirement-ID order. Scheduler execution is serial and non-overlapping, and process memory is not authority.
- Type-`42` V2 claims bind the explicit next generation, target stable UUID, non-blank process session, an expiry no more than `30` seconds after command time, and the exact byte probe. `INVALID` evidence commits type `45` `BLOCKED` without changing bytes; `EXACT` or `MISSING` evidence permits type `43` authorization with canonical `<id>-delete-v2-<generation>` identity. Exact length/SHA-256 deletion plus parent-directory fsync precedes type-`44` completion. The two jobs remain independent: one pair can block while the other succeeds.
- Crash evidence after durable deletion but before completion restores the durable authorization and token; retry observes the already-missing file and succeeds. Every V2 command replay is exact and idempotent across all-voter restart, while reuse of a command ID with conflicting facts fails closed.
- Schema `6` semantically validates command/result/event prefixes: malformed command-result pairs, unknown embedded versions, duplicate or conflicting facts, and trailing bytes are invalid. Schema `5` preserves mixed `READY` V1/V2 state, schemas `1` through `4` remain readable, and all fixed V1 command, query, job, token, and snapshot fixtures remain byte-exact. Type-`41` V2 retirement is unchanged.
- Ratis contains bounded metadata only and never payload bytes or byte probes. Filesystem and reference inspection confirms that the current reference, replacements, and current object remain byte-exact and readable.
- Focused regressions passed for `REQ-CLUSTER-032` (**4 scenarios / 22 steps**), `REQ-CLUSTER-037` (**10 / 90**), and `REQ-CLUSTER-038` (**21 / 184**). Latest accepted evidence remains `REQ-CLUSTER-034` (**5 / 26**) and `REQ-CLUSTER-035` (**5 / 29**). Prior `REQ-CLUSTER-036` evidence remains **8 / 118** and was not rerun.
- Late on 2026-07-16, the applicable loaded Java 21 mechanism sequence for `REQ-CLUSTER-033` through `REQ-CLUSTER-039` passed three consecutive times at the current counts: the actual sequence runners were `033` (**5 scenarios / 25 steps**), `034` (**5 / 26**), `035` (**5 / 29**), `037` (**10 / 90**), `038` (**21 / 184**), and `039` (**18 / 211**). `REQ-CLUSTER-036` remains supported by its separate prior real-process evidence (**8 / 118**) and was not part of this mechanism sequence. Fixed `REQ-CLUSTER-032` (**4 / 22**) passed three times total: two focused reruns and loaded sequence 1.
- Compile, module-layering, source-hygiene, and scoped-diff checks pass. Focused RefactorKit diagnostics are clean for the affected application and Ratis modules; the repository-wide scan was not rerun, so its known baseline remains **218 errors / 24 warnings** rather than a new result. Production source inventory remains **539** Java files.
- Final local reconciliation executed the exact configured local EP-10 focused CI selector through `REQ-CLUSTER-039` as one command. It passed in **10:38**, with the complete output logged at `target/ci-ep10/req-cluster-008-015-021-039-focused-mechanisms-local-rerun.log`, and included all **19** configured runners: control, TLS, repair; `REQ-CLUSTER-015`, `REQ-CLUSTER-024`, `REQ-CLUSTER-027`, `REQ-CLUSTER-028`, `REQ-CLUSTER-029`, `REQ-CLUSTER-031`, `REQ-CLUSTER-032`, `REQ-CLUSTER-033`, `REQ-CLUSTER-034`, `REQ-CLUSTER-035`, `REQ-CLUSTER-037`, `REQ-CLUSTER-038`, and `REQ-CLUSTER-039`; data-plane; architecture014; and coordination. The configured parameterized sub-selection for `REQ-CLUSTER-034`, `REQ-CLUSTER-035`, `REQ-CLUSTER-037`, `REQ-CLUSTER-038`, and `REQ-CLUSTER-039` remains **59 scenarios / 540 steps**. No remote GitHub Actions result exists; this local pass does not claim that remote CI is green and does not change any bounded status.

This evidence accepts only the bounded parameterized lifecycle slice. Broad `REQ-CLUSTER-017` and EP-10 remain partial; cleanup for other geometries, stripes, objects, or pairs, broad discovery or garbage collection, dynamic membership, capacity/scale behavior, and readiness remain absent. The reviewed roadmap identifies no other explicit bounded prerequisite, so generalized ADR 0030 chaos is the next and final EP-10 step; no broader completion claim follows.
