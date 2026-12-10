# ADR 0105: Bounded cluster multipart expiry through physical convergence

- Status: Accepted as a design contract by explicit user approval RXA-001. The fixed-topology `REQ-CLUSTER-057` Business Need passed its shared WebTestClient/AWS CLI real-process acceptance on 2026-10-21; this is not residual approval or general cluster readiness.
- Date: 2026-09-07
- Requirements: shared REQ-CLUSTER-057 Business Need; supplementary expiry Ability; REQ-RX-005/006/009/010 evidence contracts
- Approval record: [RXA-001](../roadmaps/reactive-execution-design-approval.json), including the exact PROP-EXPIRY envelope
- Defines the fixed-topology `REQ-CLUSTER-057` delivery boundary, now implemented and validated for its declared scope. Preserves the narrowly accepted ADR 0104 mechanism and ADR 0098 request-isolated calendar.

## Context and source findings

RX-00 followed the selected `storage-engine & cluster` bean and overload chain, not a lexical match:
`SystemHealthMaintenanceConfig` -> `ClusterMultipartExpiryTask` -> `ClusterMultipartPartReclaimStore`
-> `ReactiveObjectService.deleteObject(S3Object)` -> `ClusterReactiveS3ObjectRepository.delete`
-> `RatisControlPlaneAdapter` -> `ClusterControlStateMachine`.

At production revision `53ccd84c`, that chain removes the authoritative object reference and inserts an
`ObjectDeletionTombstone`. It does not call the physical artifact delete operation. The production caller
found for `LocalArtifactPort.deleteRetired` is the EC cleanup worker, which does not grant a whole-object
multipart cleanup authority. Counting one removed logical reference as one physical deletion is incorrect.
The in-memory page scenario cannot prove physical replica convergence and is now worded accordingly.

The expiry apply branch validates signed time, term/owner/revision and replay, but tests the **command's**
`latestActivity` against signed authoritative time. It neither recomputes activity from committed parts,
applies the configured idle age, nor rejects completed state in that branch. A revision match does not
prove a caller-supplied activity is truthful. The narrow historical scenario did not exercise these gaps.

`multipartUploads()` and the codec aggregate all uploads; each upload also carries a complete parts list.
Limiting demand or applying `take` after decoding cannot bound upstream allocation. Query paging is a
prerequisite of a bounded expiry workflow, not a separable closure claim deferred after RX-01 is called done.

## Decision

### 1. Include the required authoritative query and physical retirement paths in RX-01

The useful result is **an idle upload safely expires and its exact retired replicas are eventually removed
within per-node budgets after leader/target failure and recovery**. A typed counter, cursor codec, scheduler
factory or query-only test cannot close this vertical slice. Unrelated full-history compaction, dynamic
membership, EC authority, S3 versioning and general object-retention policy remain out of scope.

Extend the transport-neutral cluster application ports and the existing internal Ratis/gRPC adapters only
where this workflow needs them. Do not introduce another public object endpoint or rename modules as a
substitute for the outcome. All client actions remain S3; Admin reports sanitized task outcomes only.

### 2. Decide eligibility from committed state and an agreed idle-age policy

The new expiry decision must derive latest activity from the committed upload, reject completed state,
check exact expected revision and enforce `latestActivity < authoritativeSignedTime - idleAge` with a
strict boundary. Production default remains seven days; the real-process acceptance may use an explicitly
agreed ten-second policy to exercise the same rule without waiting days.

An untrusted caller cannot choose a shorter age. Bind the idle-age policy and its version/digest to
consensus-authoritative configuration and the exact expiry command/proof context. Do not treat a freely
supplied `policyEpoch` string or local property as proof of agreement. Disagreement must fail closed.
The precise versioned command/policy encoding remains an implementation prerequisite of this decision;
no new unsigned timestamp or silently reinterpreted legacy field is accepted.

Preserve historical log/snapshot replay. A new policy cannot retrospectively re-evaluate old committed
commands using today's clock or resurrect already terminal uploads. New-command admission and mixed-version
compatibility need explicit fail-closed tests before changing production encoding; no schema-4 work is implied.

### 3. Separate logical authority, physical effects and accounting

- A successful abort is an authoritative state transition, not a deleted byte count.
- Each logical part-reference retirement preserves enough exact artifact/generation/location facts to
  discover its physical obligation after restart. A missing S3 reference alone cannot prove disposal.
- A node performs physical deletion only under the appropriate committed immutable retirement authority,
  with current-generation/identity fencing. Do not reuse an EC-only token for whole-object cleanup.
- One successful local artifact-file unlink consumes one unit of that node's remaining shared health-cycle
  deletion budget. Missing is zero; failure and uncertain force/termination are separate outcomes. Reservation
  happens before an effect, accounting follows observed effects, and error after unlink cannot erase the charge.
- All uploads and other providers on the same node share the offered budget. There is **no new cluster-wide
  pool of 64 deletions**, no per-upload reset, and no implicit leader authority to spend another node's budget.
- Logical-retirement work consumes its own finite record/admission allowance, not fictional physical units.

The fixture has five currently committed expired-upload parts, each present on A/B/C: fifteen artifact
files. Their confirmed removal, preserved young/completed data and terminal S3 behavior are the acceptance
outcomes. The former fixed five-page/counter narrative is not a requirement to reproduce a fixture artifact.

### 4. Bound discovery and terminal ownership before choosing execution pools

Use ordered authoritative upload and part pages bounded **before encoding/decoding**, retaining exact
continuation across an interrupted upload. A response is limited to 64 examined records and 65536 encoded
bytes in the design-approved acceptance envelope; the page including decoded records/copies/queued work remains
within 4194304 bytes. Bound examined records as well as emitted matches. Oversized records require explicit
rejection or a versioned smaller representation, not allocating first and reporting an overflow afterward.

The offered 30-second cycle, remaining record/byte/deletion vector, no in-cycle retry, and reserved terminal
ownership from `PROP-EXPIRY` are accepted design targets, not enforced properties. No page cursor may advance past
unresolved effects or strand later uploads. Results distinguish completion, absence, pressure/fence deferral,
quota/deadline stop, failure, cancellation/uncertainty and durable continuation.

A cancelled publisher or elapsed shutdown deadline does not prove an RPC/native effect terminated. Keep
ownership until actual completion or persist an explicit uncertain outcome with safe restart reconciliation.
Native residual admission remains subject to ADR 0106 and exact provider evidence.

## Alternatives rejected

- Keep RX-01's acceptance claim while deferring all authoritative paging/physical deletion: leaves the
  promised useful workflow unbounded or incomplete.
- Declare a logical tombstone a physical deletion: produces false capacity and convergence reports.
- Use local wall time or trust the command's activity/idle age: weakens consensus authority.
- Use a process-local fence as a cross-node mutex: confuses local admission with committed revision fencing.
- Reuse unbounded aggregate replies, then slice them: bounds only the last consumer's visible list.

## Acceptance and current status

The refreshed shared REQ-CLUSTER-057 Business Need now carries `@implemented-and-validated` for its
declared fixed-topology scope. On 2026-10-21, separately isolated A/B/C JVMs, distinct persistent roots,
real listeners/Ratis/mTLS, and both WebTestClient and AWS CLI passed the same feature's full five-MiB
failure/recovery workflow, including leader loss after retirement, target restart, failed deletion, exact
persisted continuation, all 15 final replicas and S3/Admin/filesystem outcomes. Focused source, codec,
Cucumber component and JUnit tests remain supplementary. See `docs/test-report.md` for the fresh command
and Surefire/Cucumber receipts.

The user explicitly approved this scope and PROP-EXPIRY after the RX-00 decision request, responding `ok`.
RXD-003 and RXD-004 are therefore settled as design decisions, not as implemented runtime capabilities.
The exact decision/envelope and this ADR are guarded in RXA-001 to prevent stale reuse of that approval.

The RXA-001 design approval alone did not authorize implementation; the fixed-topology requirement was
subsequently delivered and passed the acceptance above. This does not approve individual native residuals
or close RXD-002/005/006 and the full RX-00 gate, which remain independent obligations. Additional runtime
behavior outside the declared REQ-CLUSTER-057 scope still requires its own implementation and semantic
acceptance.
