# ADR 0055 — Do not add a test-only Ratis pre-send request-delay hook

Date: 2026-07-20
Resolved: 2026-08-09

## Status

Rejected — the draft `REQ-CLUSTER-049` mechanism was not implemented and no
completion claim exists.

## Context

An earlier draft proposed using Apache Ratis 3.2.2
`CodeInjectionForTesting` at `GrpcServicesImpl.GRPC_SEND_SERVER_REQUEST` to hold one
exact A-to-B positive-entry AppendEntries request before grpc-java
`StreamObserver.onNext`. The proposed experiment would have correlated source, target,
group, term, index, and entry count while prohibiting payload inspection. It also
required JVM-global exclusive ownership, finite latches, automatic release before the
election timeout, DEBUG-log rejection, owner-checked removal, interruption handling,
and actual B log/apply state as the absence oracle.

The idea was technically feasible but implementation-sensitive. The injection registry
is JVM-global, `put` replaces an existing callback, `remove` does not release a callback
already waiting, callback arguments can be stringified on a DEBUG path, and the hook
runs after speculative leader appender bookkeeping but before the ordinary gRPC send.
Every Ratis upgrade would therefore require source-level revalidation.

More importantly, the proposal was a mechanism-only slice. It changed no production
behavior and produced no useful S3-client or operator outcome. Project policy now
requires multi-node work to begin with an outcome-sized shared Business Need and to
validate separately packaged nodes, real networking, failure, recovery, and persisted
S3/Admin outcomes. A narrow injection-point experiment cannot close such a slice.

## Decision

Do not implement the proposed global Ratis pre-send delay hook and do not create
`REQ-CLUSTER-049` merely to validate that mechanism.

The accepted evidence boundaries remain:

- ADRs 0051–0054 for their explicitly bounded, test-only, opaque transport-fault and
  uncertain-commit experiments; and
- `REQ-CLUSTER-050..052` plus ADR 0057 for the externally useful fixed-HA3 outcomes:
  signed lifecycle continuity, cross-ingress multipart continuity, and fixed-identity
  empty-volume reconstruction through one packaged TLS endpoint.

Any future need to control one exact Ratis request must first identify an externally
useful failure/recovery outcome not already covered by those requirements. Its shared
Gherkin must precede implementation. A future ADR may then select an injection
mechanism, but it must not treat the injection itself as the deliverable.

## Consequences

- No production or test source is added for `GRPC_SEND_SERVER_REQUEST`.
- No JVM-global callback owner, latch, timer, or payload-confidentiality risk is added.
- `REQ-CLUSTER-049` remains unallocated; it is not reported as absent, partial, or
  validated because no executable requirement was created.
- The rejected draft provides no evidence for broad `REQ-CLUSTER-017`, broad
  `REQ-CLUSTER-018`, availability, partition tolerance, or production readiness.
- Fixed-HA3 production-bridge acceptance supplies the relevant client-visible
  one-node failure and recovery evidence without a test-only Ratis hook.

## Alternatives considered

### Implement the original finite injection experiment

Rejected. Although it could distinguish one A-to-B pre-send request from C-to-B, the
result would remain an implementation-sensitive mechanism observation without an S3
or operator outcome.

### Keep the draft indefinitely

Rejected. A long planned ADR with no executable requirement creates false backlog
ambiguity and conflicts with the requirement-first, outcome-sized delivery policy.

### Add a production fault-control API

Rejected. It would create a new privileged production boundary and is unrelated to the
fixed-HA3 client outcome. No such API is authorized.

## Related decisions and requirements

- [ADR 0027 — Authoritative cluster control plane and direct quorum data path](0027-authoritative-cluster-control-plane-and-direct-quorum-data-path.md)
- [ADR 0051 — Ratis peer-routing target-ingress proxies](0051-bounded-test-only-tls-transparent-ratis-peer-routing-target-ingress-tcp-proxies.md)
- [ADR 0052 — Network-induced leader transition](0052-bounded-network-induced-ratis-leader-transition-and-stale-old-leader-fencing.md)
- [ADR 0053 — Total Ratis target-ingress isolation](0053-bounded-total-ratis-target-ingress-isolation-and-no-split-brain-recovery.md)
- [ADR 0054 — Established response-path loss](0054-bounded-established-ratis-peer-response-path-loss-and-uncertain-commit-reconciliation.md)
- [ADR 0057 — Fixed HA3 deployment and reconstruction](0057-fixed-ha3-single-endpoint-consensus-multipart-and-reconstruction.md)
- `REQ-CLUSTER-050..052` — implemented and validated packaged fixed-HA3 Business Needs
