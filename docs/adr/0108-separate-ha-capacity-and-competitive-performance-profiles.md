# ADR 0108 — Separate HA capacity and competitive performance profiles

Date: 2026-09-27

## Status

Accepted — resource-policy separation and requirement realignment only; no sizing target or runtime-default change. The versioned HA profile, runner adaptation and evidence wiring are now present. A fresh 900-second packaged acceptance and post-`055` candidate revalidation remain pending; `REQ-CLUSTER-055` stays `@partial`.

Supersedes only the fixed small-resource acceptance policy in ADR 0057's **Bounded runtime envelope
and soak mode** section. It does not supersede that ADR's fixed topology, S3 semantics, consensus,
replica authority, recovery rules or historical observations. It does not change `REQ-PERF-042`.

## Context

The initial HA soak introduced 768 MiB memory, 2 CPUs, 512 PIDs and a 512-MiB heap per node in
commit `26a9db35`. ADR 0057 explicitly scoped that result as a finite capacity/regression observation,
not production sizing or a competitive benchmark. The root `docker-compose.yml` still contains
those configurable defaults; the separate host-network fallback does not. Neither file is changed
by this decision.

Later accepted performance work established a different question: signed one-MiB PUT throughput
on an adequately provisioned, shared comparison host without imposed resource limits. The shared
`REQ-PERF-042` contract requires isolated sequential products, counterbalanced order and disclosed
resource use. ADR 0098 records revision `e26af4f9` leading all six matched repetitions at each
concurrency, with geometric Magrathea/MinIO ratios 2.683x, 2.834x, 2.035x and 1.502x at concurrency
1, 4, 8 and 16. Higher CPU/RSS and mixed p99 remain part of that revision-specific result.
A constrained-capacity observation cannot replace or invalidate that different experiment.

Two subsequent local HA soak attempts completed the 900-second load window but failed container
inspection: first missing Compose credential interpolation, then an unset PID-limit value parsed
as a number. These are failed whole scenarios, not complete resource/recovery acceptance. The
validator also retains sampled acknowledged writes rather than proving every retained acknowledged
object. Neither run can be relabelled as complete by changing the acceptance text after execution.

The product objective is useful S3 HA and performance on adequate hardware, not mandatory operation
within the original small-container budget. Stable resource behavior and honest capacity evidence
remain necessary; removing a hard cap alone does not establish either.

## Decision

### 1. Three explicit validation purposes

| Purpose | Contract | Permitted conclusion |
|---|---|---|
| HA capacity and recovery | Revised `REQ-CLUSTER-055`, using a predeclared versioned HA profile sized for its workload | Correctness, recovery and observed resource stability for that exact profile and finite run. |
| Competitive performance | Existing `REQ-PERF-042`, with neither product subject to imposed CPU/memory/swap/PID/heap/collector/active-processor caps | Only the declared workload/revision-specific comparison, with costs and latency disclosed. |
| Optional constrained regression | Separately identified profile/requirement if retained | Behavior under that particular constrained allocation, not general sizing or competitive superiority. |

There is no mandatory replacement RAM/CPU/heap value in this ADR. Choosing sufficiently provisioned
hardware requires an explicit profile and observation, not an invented target. An HA profile may
use declared limits or explicitly unrestricted allocations. This freedom does not alter the
unrestricted comparison protocol or silently convert the old constrained runner into the new HA
validator. No new optional constrained requirement is introduced by this decision.

### 2. Predeclared profile and evidence

Before node startup, freeze the profile identifier, version and hash. Retain a sanitized copy at
`target/ep10/production-ha/evidence/ha3-soak/resource-profile.json`. This evidence file is not a
new production configuration API or an already implemented runner option.

The profile must declare:

- intended workload and actual host CPU, RAM, swap, filesystem/device capacity and minimum free
  host memory, accounting for all three JVMs, the load balancer and the load generator;
- each node's CPU/memory/swap/PID allocation, distinguishing enforced values from explicitly absent
  limits; unknown or failed inspection is not evidence of unrestricted operation;
- configured JVM heap/collector/active-processor options or ergonomic defaults, and their effective
  startup values;
- sampling cadence and startup, steady-state, restart and post-recovery observation windows; and
- numeric acceptance bounds and their evaluation rules for resource growth, RSS/native-memory
  headroom, task retention and convergence time. Required measurements and their collection method
  must be available before the workload starts.

No threshold may be chosen or relaxed after observing the result. Missing declarations, unavailable
required measurements, mismatched configuration or insufficient declared host headroom block an
accepted run. An uncapped process must still satisfy the profile's headroom and growth checks.

The result binds the profile/hash, effective settings, source revision and exact source manifest,
immutable image identity, Compose selection, workload/seed/duration, all resource observations and
threshold verdicts. Working-tree evidence must identify its relevant uncommitted sources rather
than treating `HEAD` alone as the tested artifact. Preserve operation/retry/failure counts, latency,
restart timing, final Admin reports and artifact checksums. Never retain credentials, raw container
environments, private PKI material or object bodies in the evidence packet.

### 3. Preserve the full HA outcome

The refreshed shared Business Need retains:

- fixed A/B/C identities, separately isolated packaged JVMs, distinct persistent roots, real Ratis
  and UUID-bound mTLS replica networking, and only the single TLS S3 endpoint for client traffic;
- eight deterministic signed workers and the complete 900-second mixed-operation load window;
- graceful stop/restart of B after 300 seconds without identity, address, certificate or root changes;
- exact readback of every acknowledged PutObject/completed multipart object still retained after
  the workload, with acknowledged/verified counts reconciled and intentional overwrites/deletes
  accounted for, rather than treating a sample as exhaustive evidence;
- classified failures, zero corruptions/OOM exits/unexpected restarts, and measured resource behavior
  satisfying the predeclared profile; and
- final quorum-available, non-degraded, zero-repair-backlog N=3 convergence on every node within the
  predeclared recovery bound.

This remains finite HA acceptance, not a saturation test, indefinite leak-freedom proof, production
fleet-sizing result or MinIO comparison. Foreground durability, checksums, security and recovery
must not be weakened to improve a performance number. S3 semantics stay on the S3 API; Admin is
an observation/control surface only for its sanctioned operational capabilities.

### 4. Requirement-first transition; no runtime change in this slice

The shared `phase-ep10-s3-production-ha.feature` was refreshed before runner work and remains `@partial`.
The follow-up implementation is now present: `deploy/ha3/ha3-soak-resource-profile.json` selects the
versioned host-unrestricted profile; `Ha3ResourceProfile` validates it; `Ha3PackagedEnvironment`
preflights source/profile/host facts and available listener ports before node or volume setup; and
`Ha3SoakValidation` records effective resource settings, per-window observations, thresholds and
full retained-write verification. `Ha3ResourceProfileTest` passes 4/4 and static step-dispatch
validation covers all 15 shared `REQ-CLUSTER-055` steps. These implementation checks do not execute
the revised acceptance: the fresh 900-second packaged run has not been performed, so `055` remains
`@partial` and no post-`055` coherent-candidate claim follows.

The acceptance must still load and validate the profile before destructive setup, collect its
required observations, distinguish absent resource limits from inspection failures, reconcile full
retained-write verification and report all verdicts. A hard-coded assertion of 768 MiB/2 CPUs/512
PIDs/512-MiB heap, or replacing an unreadable value with an expected value, cannot satisfy this
contract. Preflight and runtime failures must remain visible rather than being reported only as a
secondary restart-timing failure.

Do not retrofit the old limits into the fallback merely to make its current assertions pass. Any
future deployment-default change is explicit, separately reviewed and tested. No runner, production
code, Compose file, JVM option, lifecycle action, commit or publication is changed or authorized by
this documentation realignment alone.

### 5. Historical and generated documentation

Historical accepted constrained results and subsequent failed runs retain their original identities,
observations and limitations. ADR 0057 receives a supersession notice rather than rewritten evidence.
The runbook and roadmap must expose the new contract and pending implementation without presenting
an old command/result as current acceptance. The ARC42 decision index links this decision.

The shared feature remains the source of truth. Regenerate its appendix and packaged documentation
through the existing deterministic Dockerfile-driven documentation path; generated output must not
be edited by hand or used to invent validation status.

## Consequences

- The intended performance comparison is not accidentally replaced by a low-resource contest.
- Adequate provisioning and bounded internal work/resource-growth safety remain compatible goals.
- HA capacity evidence becomes profile-specific and cannot hide missing or post-selected budgets.
- The runner and evidence wiring are implemented, but the acceptance remains open; documentation
  completion does not increase the fixed-HA3 outcome count, promote `055`/`057`, or erase historical
  failed-run observations.
- Existing MinIO evidence stays scoped to its exact workload and revision; no universal or fresh
  current-tree superiority claim follows from this decision.

## References

- [ADR 0057 — Fixed HA3](0057-fixed-ha3-single-endpoint-consensus-multipart-and-reconstruction.md)
- [ADR 0098 — Calendar-owned maintenance and accepted performance evidence](0098-calendar-owned-request-isolated-system-health-maintenance.md)
- [Shared HA requirements](../../s3-reactive-api-adapter/src/test/features/requirements/phase-ep10-s3-production-ha.feature)
- [REQ-PERF-042](../../s3-reactive-api-adapter/src/test/features/specs/phase-ep6-resource-bounds.feature)
- [Public roadmap](../roadmap.md)
- [Fixed-HA3 operations](../runbooks/fixed-ha3-s3-operations.md)
