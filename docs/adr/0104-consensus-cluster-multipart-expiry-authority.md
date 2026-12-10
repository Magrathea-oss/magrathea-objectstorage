# ADR 0104: Consensus cluster multipart expiry authority

- Status: Accepted; consensus mechanism implemented and validated. The separate fixed-topology `REQ-CLUSTER-057` WebTestClient/AWS CLI physical-convergence workflow passed on 2026-10-21; broader cluster capabilities remain separate.
- Date: 2026-09-04
- Requirements: focused `REQ-CLUSTER-057` Business Need and supplementary Ability
- Extends: ADR 0098 calendar-owned request-isolated system-health maintenance, ADR 0103 signed fixed-voter maintenance-time authority
- Preserves: fixed A/B/C membership, actual committed-term checking, signed fixed-voter time, exact owner/process-session/token fencing, internal-only gRPC boundary, and request isolation

## Context

At the source revision that motivated this ADR, local multipart expiry was process-local and could not reclaim cluster part payloads authoritatively; `cleanupUploadPage` was still an `UnsupportedOperationException`. Cluster multipart consensus state (`ClusterMultipartUploadState`) and CAS transitions existed. A foreground UploadPart/Complete/Abort races with expiry, and a stale or unsigned expiry claim must never mint consensus authority or delete payloads.

Cluster multipart expiry must reuse the signed fixed-voter time authority: only a coherent majority's signed observation admits an expired upload's deadline, and only an exact, fenced, committed-term command durably aborts the upload before any part payload is reclaimed. Cleanup must never wait on foreground multipart mutation, and no part payload bytes or private material may enter a command, log, or snapshot.

## Decision

### 1. Expiry is a signed-voter command-bound consensus claim

`MultipartExpiryCommands.Expire` binds:

- command ID, upload ID, and maintenance task ID;
- exact UTC due identity and finite hard deadline (bounded by `MAXIMUM_EXPIRY_CLAIM_DURATION`);
- stable owner voter UUID and process-session UUID;
- declared Ratis term, which must equal the `TransactionContext` committed log-entry term;
- initial fencing token `0`;
- expected committed revision (the CAS fence);
- latest committed activity observed by the proposing leader;
- a signed fixed-voter `MaintenanceTimeProof` for a new `EXPIRE` challenge action.

The command carries no part payload bytes and no private key. The `EXPIRE` challenge requires a zero fencing token and reuses the deterministic canonical payload and X.509 attestation path of ADR 0103.

### 2. Consensus verifies time, term, owner, and CAS before abort

The Ratis state machine validates deterministically, in order:

- exact command-ID replay returns the committed result;
- declared term equals the committed log term, else `STALE_TERM`;
- owner is a fixed voter;
- the signed proof verifies to a coherent fixed-voter majority, else `UNTRUSTED_TIME`;
- the signed authoritative instant admits the due identity and finite deadline, else `INVALID_DEADLINE`;
- the upload exists, else `NOT_FOUND`;
- an accepted same-term claim by a different owner/session fails closed with `FENCED`;
- an already aborted upload returns `NO_CHANGE`;
- the expected revision equals the committed revision, else `STALE_GENERATION`;
- latest committed activity is strictly older than the signed-voter cutoff, else `NOT_EXPIRED`.

Only a claim that passes all checks commits a terminal aborted state with the next revision. A foreground UploadPart/Complete/Abort that bumps the committed revision makes a stale claim fail closed, so cleanup never waits on foreground multipart mutation.

### 3. Abort-before-delete and charged reclaim remain outside this ADR's accepted scope

Consensus durably aborts the upload first; the leader's later expiry page may then reclaim part objects through the replica object path, each charged against the physical-deletion budget. The S3-side expiry page (`ClusterMultipartPartReclaimStore.cleanupUploadPage`, composed in the bootstrap module because the S3 adapter must not depend on the cluster application) and the leader `ClusterMultipartExpiryTask` dispatcher are separate from this ADR's consensus authority. They are now implemented and validated for the declared fixed-topology `REQ-CLUSTER-057` Business Need through both real-process WebTestClient and AWS CLI acceptance (see `docs/test-report.md`); this does not extend this ADR to EC cleanup or general distributed budgets.

### 4. Codec, replay, snapshot, and evidence remain deterministic

`MultipartExpiryCommands` travel in a new command type (66) with a query type (67), reusing the versioned maintenance-time proof encoding and legacy unsigned decoding for compatibility only. Initial apply validates deterministically. Exact duplicate command replay returns the committed result. Schema-9 snapshot restore preserves the terminal aborted upload and the exact expiry command decisions; the snapshot version condition now includes the multipart-expiry result map so that a cluster with only multipart expiry activity persists schema 9.

The committed result retains only sanitized `MaintenanceTimeEvidence` (authority mode, conservative instant, selected signer UUIDs, number presented, selected skew). It omits private keys, certificates, signatures, command payloads/IDs, process sessions, workload identities, and filesystem roots.

## Rejected alternatives

- **Unsigned caller timestamp for cluster expiry:** has no voter identity, command binding, or replay-verifiable authenticity.
- **Expiry as automatic takeover:** expiry is an observation, not a fence; only an exact, same-owner/session, committed-term signed claim may abort.
- **Waiting on foreground multipart mutation:** the expected-revision CAS is a non-waiting fence; cleanup never blocks on UploadPart/Complete/Abort.
- **Reclaiming payloads before consensus abort:** would delete data without durable consensus authority and break restart safety.
- **Persisting private keys or payload bytes in commands/logs/snapshots:** violates key custody and the internal-only data boundary.

## Consequences

- One fast signer cannot advance cluster multipart expiry while B and C remain coherent.
- A foreground revision bump fences a stale claim; a different owner/session in the same term fails closed.
- Consensus aborts are deterministic, replayable, and schema-9 durable.
- Proof collection stays internal, bounded, and request-isolated; no S3/Admin request signals attestation or expiry.
- Part payload reclaim, physical-deletion budgeting, and expiry-page admission are separate from this consensus decision and are validated for the declared fixed-topology requirement; they are not generalized to other cleanup families or distributed budgets.

## Validation and accepted scope

Exact implementation revision `9da284fde794a5d6e445fdd8613fcea646c3fd6d` passed sequential gates on authorized host `192.168.5.157` from an exact-revision archive:

- the focused `MultipartExpiryCucumberTest` mechanism (216 tests, 0 failures/errors) covering signed-voter quorum, term/owner/CAS fencing, invalid-proof rejection, exact replay, schema-9 snapshot restore, and payload/private-material source inspection;
- core Ratis control, TLS, repair, lease, and signed-time regressions (`PhaseEp10ControlPlaneCucumberTest`, `PhaseEp10ControlPlaneTlsCucumberTest`, `PhaseEp10RepairControlCucumberTest`, `MaintenanceCycleLeaseCucumberTest`) with zero failures/errors.

This ADR validates only the consensus cluster multipart expiry authority. The S3-side expiry page and leader dispatcher have separate full real-process WebTestClient/AWS CLI acceptance for the fixed-topology `REQ-CLUSTER-057` workflow as of 2026-10-21, including failure/restart recovery and exact replica convergence; see `docs/test-report.md`. EC healing/cleanup leases, generalized distributed budgets, performance, packaging, and production readiness remain outside this validation.
