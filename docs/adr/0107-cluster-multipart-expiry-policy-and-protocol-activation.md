# ADR 0107: Cluster multipart expiry policy and protocol activation

- Status: Accepted — the coordinated-upgrade operational choice (section 6) was approved by explicit user decision on 2026-09-13. The shared `REQ-CLUSTER-057` Business Need passed its fixed-topology WebTestClient and AWS CLI acceptance on 2026-10-21; separately tagged Ability status and broader cluster claims remain governed by their own evidence.
- Date: 2026-09-13
- Requirements: shared REQ-CLUSTER-051/REQ-CLUSTER-057 Business Needs; young-upload expiry-safety correction (baseline CLUSTER-051-IDLE-SAFETY-001)
- Refines: ADR 0105 section 2, which accepted the design contract but explicitly deferred the precise versioned policy/command/proof encoding and mixed-version activation decision to this ADR
- Preserves: ADR 0103 signed fixed-voter time authority, ADR 0104 consensus expiry authority, ADR 0104/0105 historical replay guarantees, RXA-001

## Context

ADR 0105 requires eligibility to be decided from committed state under a consensus-agreed
positive idle age, with the policy identity bound to the command and proof. It leaves the
exact encoding and activation open. The production diagnosis confirmed three concrete gaps:

1. `MaintenanceTimeChallenge` version 1 canonical bytes (hand-written `DataOutputStream`)
   bind command/task/due/owner/session/term/deadline only. They do **not** bind upload ID,
   expected revision, or any policy identity, so a signed proof cannot distinguish two
   uploads or two idle-age policies.
2. `MultipartExpiryCommands.Expire` carries a caller-supplied `latestActivity`. The state
   machine's apply branch compares that supplied value against signed current time. A
   revision match does not authenticate the activity, and no idle age is applied.
3. The seven-day idle age lives in a local Spring property that never reaches the cluster
   provider, so the cluster expiry task has no agreed policy at all.

A naive in-place fix is not safe: voters running different builds would apply the same
committed entry with different semantics, or accept a proof one build considers valid and
another considers unverifiable. Mixed-version behavior must therefore be a designed,
fail-closed boundary, not an emergent property.

## Decision

### 1. Consensus-authoritative expiry policy, absence means disabled

A versioned policy record is committed through the existing control log by a new
admin-only consensus command and persisted in state machine state:

- `policyVersion` (integer, starts at 1), `idleAgeSeconds` (positive, bounded),
  `digest` = SHA-256 over the canonical protobuf serialization of the same record with
  the digest field cleared (no circular digest).
- **No committed policy means the V2 expiry path is disabled**: the proposer skips the
  cycle and any V2 command fails closed. There is no implicit local fallback and no
  hardcoded voter-side age.
- The production deployment explicitly commits `604800` seconds (the documented
  production default). Real-process and component acceptance explicitly commit `10`
  seconds as part of visible scenario setup. "Production default" names the deployment
  value, not a silent runtime constant.

### 2. New expiry command version without caller-supplied activity

A new `Expire` command version (V2) is added to the transport-neutral application module:

- retains `commandId`, `uploadId`, `taskId`, `owner`, `processSession`, `leaderTerm`,
  `due`, `deadline`, `fencingToken`, `expectedRevision`, time proof;
- **adds** `policyVersion` and `policyDigest`;
- **removes** caller-supplied `latestActivity`. Activity is recomputed authoritatively at
  apply time from the committed upload (creation time and committed part activity), so a
  forged activity is structurally impossible in the authoritative path.

The existing V1 `Expire` record and its encoding are frozen and remain defined solely for
historical replay.

### 3. Challenge V2 signed payload with maintained serialization

The version-1 signed bytes remain frozen for historical verification. Challenge V2
extends the v1 fields with `uploadId`, `expectedRevision`, `policyVersion`,
`policyDigest`, and its canonical signed payload is the deterministic protobuf
serialization of the V2 challenge message. Protobuf message definitions are added to the
existing `cluster-protocol` module (maintained protoc toolchain); the control codec maps
application records to and from them. No new hand-written byte layout and no new unsigned
timestamp are introduced.

### 4. Apply semantics: ordered, fail-closed, no mutation on rejection

For a V2 entry, the state machine applies, in order, with no lifecycle mutation on any
failed check: proof verification under the ADR 0103 fixed-voter mechanism; upload present;
`revision == expectedRevision`; state not completed/terminal; committed policy present and
matching the command's version and digest; strict cutoff
`committedLatestActivity < signedAuthoritativeTime - idleAgeSeconds`. Only then is the
authoritative transition performed, the revision bumped, and the exact result recorded in
the existing expiry-results state used by exact-result replay.

### 5. Proposer-side young-upload safety

The leader expiry task reads the committed policy (skip cycle if absent) and the committed
upload state, applies the same strict cutoff as a best-effort filter, and only then
attempts cleanup admission. A young upload is therefore never selected for disruptive
cleanup admission, and a race where an upload ages between proposal and apply fails closed
at apply time as a no-op. Proposer filtering supplements, never replaces, the authoritative
checks.

### 6. Activation: coordinated upgrade, no rolling upgrade, no downgrade — USER APPROVAL

V2 behavior requires both a build that supports the V2 command tag and a committed policy.
Rolling upgrade is **not supported**: one new and two old voters would diverge on V2
entries (one applies, two cannot verify), and old producers would keep issuing unsafe V1
expiry commands that new voters must reject. The smallest safe activation for the fixed
three-node cluster is a **coordinated stop**: stop all nodes, replace the build on all
nodes, restart all nodes, then commit the policy through consensus. Downgrade to a V1-only
build is not supported (snapshot V10 with the policy record is unreadable by old builds).
This is a material operational change and requires explicit user approval before
implementation. No outage, credential, or PKI change is implied by this ADR beyond the
coordinated stop itself.

After homogeneous activation: historical V1 log entries replay under frozen V1 semantics
(reproducing their already-committed results exactly, never re-evaluated with today's
clock or policy); V2 entries replay under V2 semantics; persisted exact results are
returned without re-evaluation; a live V1 expiry command, if ever presented, is
deterministically rejected without mutation.

### 7. Admin surface and scope boundary

Admin reports the committed policy (version, idle age, digest) and sanitized expiry
results; policy commit is admin-only. The S3 API is unchanged. This ADR closes only the
encoding/activation prerequisite of ADR 0105. Physical convergence, bounded paging, and
per-node deletion accounting are separately implemented and validated for the fixed
REQ-CLUSTER-057 workflow; repair and sustained HA soak remain separate capabilities under
ADR 0105 sections 1, 3 and 4.

## Alternatives rejected

- Fix the V1 apply branch in place: reinterprets historical replay semantics and still
  leaves mixed-version divergence during any partial rollout.
- Local property or feature flag as the activation boundary: old binaries ignore it, so it
  does not exclude old producers or voters and is not consensus-authoritative.
- Hardcoded 7-day constant in voters: bypasses the consensus policy identity required by
  ADR 0105 and makes the agreed 10-second test policy impossible without code changes.

## Acceptance and status

Hash-bound Gherkin scenarios must cover: young, equal-cutoff, and old activity; wrong
policy version/digest; absent policy; completed upload; stale revision; V1 historical
replay determinism; V2 exact-result replay; live V1 rejection after activation;
activation disabled before policy commit; and cross-ingress multipart continuation while
calendar maintenance runs with one backend loss (REQ-CLUSTER-051 shared acceptance).
The coordinated-upgrade choice is approved by the user. The shared `REQ-CLUSTER-057`
Business Need now passes both required real-process client modes for its declared fixed
A/B/C scope; its source scenarios carry `@implemented-and-validated`. This does not promote
separately tagged Ability scenarios or imply dynamic membership, other signed-time
consumers, broad cluster-wide budgets, repair, or sustained-soak completion.
