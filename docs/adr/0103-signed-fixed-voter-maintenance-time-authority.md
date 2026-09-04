# ADR 0103: Signed fixed-voter maintenance-time authority

- Status: Accepted; implemented and validated for focused whole-replica discovery-lease acquisition and expired-token recovery
- Date: 2026-09-01
- Requirements: focused `REQ-HEALTH-005` signed-time Business Need and supplementary Ability
- Extends: ADR 0098 calendar-owned request-isolated system-health maintenance
- Extended by: ADR 0104 consensus cluster multipart expiry authority for signed-voter multipart expiry
- Preserves: fixed A/B/C membership, actual committed-term checking, hard non-renewable page deadlines, exact owner/process-session/token fencing, target-local repair execution, and the internal-only gRPC boundary

## Context

The first three focused `REQ-HEALTH-005` outcomes established leader-scoped discovery, finite consensus page leases, higher-term replacement, hard timeout cancellation, and explicit exact-token recovery by the same owner/process session. Their expiry decision still used a timestamp supplied by the process proposing the command. A fast leader could therefore claim that an active lease had reached its deadline before the other voters' coherent time observations did.

Expiry cannot mint authority by itself. A safe extension must establish time from the fixed consensus voters, bind that evidence to the exact command, remain deterministic during Ratis apply/replay, tolerate one unavailable or skewed voter when the other two agree, and preserve request isolation. It must not introduce an external time service, an alternate object API, lease renewal, or same-term recovery after owner-session loss.

## Decision

### 1. The fixed control-plane identities attest time

Each fixed HA3 voter uses its mounted control-plane X.509 leaf and private key. The leaf must bind exactly one Magrathea node URI SAN, `urn:magrathea:node:<stable-voter-uuid>`, and chain directly to the configured common self-signed cluster trust anchor. The trust anchor must be a CA and, when key usage is present, permit certificate signing. A leaf must be non-CA, valid at its signed observation, permit digital signatures when key usage is present, and bind the attested stable voter UUID.

The private key is read only by the signer during node construction. It never enters a command, response, snapshot, Admin document, log, fixture packet, or evidence packet. The signer verifies at startup that the mounted private key matches the leaf public key.

The current fixed fault model is not Byzantine-signature tolerance. It permits one unavailable/rejected voter or one correctly signed but temporally incoherent voter only when the remaining two trusted voters form a coherent majority.

### 2. Every proof is command-bound

`MaintenanceTimeChallenge` has one canonical binary representation and binds:

- action: `ACQUIRE` or `RECOVER_EXPIRED`;
- command ID and maintenance task ID;
- exact UTC due identity;
- stable owner voter UUID and process-session UUID;
- declared Ratis term, which must still equal the `TransactionContext` committed log-entry term;
- exact recovery fencing token (`0` for ordinary acquisition);
- finite hard non-renewable deadline.

An attestation signs the domain separator, challenge bytes, signer UUID, and observed UTC instant. Altering any challenge field, signer, or instant invalidates the signature. A proof contains no more than the fixed three attestations, and certificate/signature byte lengths are finite.

### 3. Attestation is internal, bounded, and request-isolated

The existing internal `ClusterHealthService` adds unary `AttestTime`. The RPC:

- is reachable only on the UUID-bound peer-mTLS replica listener;
- verifies that the expected server UUID is local and that the challenge owner is the authenticated requesting voter;
- signs one bounded challenge and returns signer UUID, observed instant, leaf DER, and signature;
- has a configured finite client deadline;
- executes no discovery, repair, cleanup, lease command, or object operation.

The local voter invokes the same signer directly; the other two observations use the internal RPC. Collection suppresses one unavailable/rejected source but never fabricates an attestation. No PUT, GET, DELETE, Admin request, gRPC request handler, status read, startup callback, or completion event initiates proof collection. Only the lifecycle-owned calendar's lease coordinator does so.

**Executor isolation is an explicit boundary.** Each `AttestTime` handler signs one challenge inline on the gRPC server's bounded two-thread `ioExecutor` that serves the UUID-bound peer-mTLS listener. Signing is a single short, deterministic RSA operation with no unbounded queue, detached submission, or retained work, so it needs no separate signing executor; adding one would introduce hidden-worker machinery without addressing an unbounded concern. The dedicated one-worker/16-entry `AbortPolicy` `probeExecutor` is reserved for the artifact status-only probe and is never used for attestation. Under control-plane load, an attestation briefly shares the two-thread listener executor with transfer/health handlers and competes for its bounded slots; the configured finite RPC deadline and rejection behavior keep that contention bounded.

### 4. Consensus selects one deterministic conservative quorum

The Ratis state machine validates the committed proof without reading `Clock`, `Instant.now`, `System.currentTimeMillis`, filesystem state, or a network service. For every presented attestation it deterministically validates:

- exact challenge equality;
- signer membership in the fixed A/B/C voter set;
- signer uniqueness;
- trust-anchor, CA/leaf constraints, leaf validity at the signed observation, URI identity, and key usage;
- cryptographic signature.

It enumerates distinct two-voter subsets, retains only subsets whose selected observations differ by at most one second, and chooses deterministically by smallest skew, then earliest observation, then stable signer order. The earliest selected observation is authoritative. At least two selected voters are required. Invalid included evidence, insufficient majority, or no coherent subset returns `UNTRUSTED_TIME` without a lease, token, replay result that grants authority, or repair effect.

### 5. Signed time authorizes only acquisition and exact recovery

Ordinary acquisition before an active deadline returns `HELD_BY_CURRENT_TERM`. Ordinary acquisition at or after the deadline returns `EXPIRED_RECOVERY_REQUIRED` and does not mint a token. Only `RecoverExpired` may commit `RECLAIMED_EXPIRED`, and only when it cites the exact active expired token, same owner UUID, same process session, actual committed term, later due identity, and a newly signed coherent proof at or after the old deadline.

The newer lease receives a monotonic token and remains hard and non-renewable. A different owner or process session in the same term fails closed even with valid time proof. A later committed term retains the already accepted higher-term replacement rule. Completion remains exact-term/token fenced and does not decide expiry; this ADR therefore does not require signed completion time.

### 6. Codec, replay, snapshot, and evidence remain deterministic

Maintenance-command codec version 2 carries the bounded proof. Version 1 decoding remains for legacy logs/snapshots but does not create signed authority for a new command. Initial apply validates the proof deterministically. Exact duplicate command replay returns the committed result; schema-9 snapshot restore preserves lease summary and exact command decisions without consulting a process wall clock.

Committed Ratis command/log and exact-replay state necessarily retain the bounded public leaf DER and signature used to establish the decision. They retain no private key. Long-duration command-replay retention/compaction bounds remain a separate requirement.

The persisted lease contains only sanitized `MaintenanceTimeEvidence`: authority mode, conservative instant, selected signer UUIDs, number presented, and selected skew. Authorized Admin backend status exposes only those sanitized facts. It omits private keys, certificates, signatures, command payloads/IDs, process sessions, workload identities, and filesystem roots.

## Rejected alternatives

- **Leader-local wall clock:** lets one fast leader advance expiry and is not consensus time authority.
- **Unsigned median/caller timestamp:** has no voter identity, command binding, or replay-verifiable authenticity.
- **External NTP/time API inside state-machine apply:** introduces nondeterministic I/O and an external authority/failure domain.
- **Expiry as automatic takeover:** expiry is an observation, not a fence; explicit exact-token recovery remains mandatory.
- **Renewal or cross-owner same-term recovery:** broadens authority beyond the accepted owner/session/token policy.
- **Persisting private keys or exposing raw proof through Admin:** violates key custody and sanitized operator evidence.

## Consequences

- One fast signer cannot advance whole-replica discovery recovery while B and C remain coherent.
- One unavailable or rejected voter is tolerated only when two trusted coherent observations remain.
- Certificate validity is evaluated at the signed observation rather than a replaying process's current time.
- Proof collection adds at most two remote unary calls and one local signature per acquisition/recovery attempt, each under finite source/message/deadline bounds.
- Ratis apply remains deterministic and side-effect free; payload bytes and remote execution remain outside consensus.
- Mounted control-plane key custody and common trust configuration become prerequisites for cluster startup and lease progress.
- Fixed membership, static trust, and the explicit fault model remain constraints; dynamic membership, revocation/online status, key rotation, wider quorum, and Byzantine behavior need separate requirements.

## Validation and accepted scope

Exact implementation revision `0e24a4ec29457734a33bcd827ac95aea67f5b0fb` (tree `27df052990881c021d22df41de869d9e99bc10b1`) passed eleven sequential gates on authorized host `192.168.5.157` from an exact-revision archive:

- two independent focused mechanism runs covering trust, identity, validity interval, signature/challenge mutation, duplicate/unknown signers, quorum/skew, expiry, owner/session/token fencing, rejection replay, and schema-9 restore;
- the focused real three-JVM signed-time workflow in WebTestClient and AWS CLI modes, plus an independent repeat through the complete focused `REQ-HEALTH-005` runner;
- existing post-commit leader-loss, higher-term fence, and expiry-recovery real-process regressions;
- core Ratis control/TLS/repair/snapshot/replay, internal gRPC data plane, selected repair/EC, health lifecycle/readiness/budget, request-isolation architecture, and full 19-project Java test compilation.

The accepted packet is `/home/paperboy/workspace/.tmp/objectstorage-0e24a4ec-health-signed-time-evidence`. Its tracked-source manifest SHA-256 is `2fbe0ea7b775e8df33d852637756c28c04db0fe32d06d3765bb82a74a58a9885`, evidence-manifest SHA-256 is `a9c38e2333f175fbaa53e8cd42282d51a62ae1b9af0320d5340c1d6b9e3d02e3`, and deterministic archive SHA-256 is `c81e5e666fefe00289ebf4d8ab61803258212037be7374a4b0b9295cf3f74616`. The packet contains no private key, PEM certificate, signature bytes, bearer/AWS credential, or signed command payload. Revision `295bc389` promotes the two shared scenarios to `@implemented-and-validated` after acceptance without changing production source.

This ADR validates only signed time for focused whole-replica discovery-lease acquisition and explicit expired-token recovery. It does not validate renewal, cross-owner same-term takeover, cluster multipart/EC/cleanup leases, distributed budgets, generalized recovery, dynamic membership/trust lifecycle, performance, packaging, or production readiness.
