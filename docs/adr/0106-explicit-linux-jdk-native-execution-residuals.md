# ADR 0106: Explicit Linux/JDK native execution residuals

- Status: Accepted as a design policy by explicit user approval RXA-001; no approval of individual call sites
- Date: 2026-09-07
- Requirements: REQ-RX-001..010 inventory contract and the relevant future vertical S3/Admin requirements
- Approval record: [RXA-001](../roadmaps/reactive-execution-design-approval.json)
- Preserves: ADRs 0091, 0092, 0094, 0098 and their exact validated scope

## Context

On the current Java-21/Linux stack, asynchronous file channels use workers. Open, metadata probes,
namespace changes, force and close still expose synchronous JDK/native boundaries. A `Mono` wrapper,
`boundedElastic`, virtual thread or low observed latency does not eliminate the native operation or
establish a finite system-wide resource envelope. Sampling no stall cannot certify every caller path.

Conversely, mechanically moving successful in-memory bookkeeping to another scheduler would regress
previous decisions without solving I/O. Ordinary domain value objects and bounded pure computation remain
synchronous when their input/allocation/context bounds are evidenced.

## Decision

Choose **explicitly isolated native residuals** as the Linux/JDK target, rather than claiming zero
synchronous native calls. The user accepted this policy direction by responding `ok` to the explicit
RX-00 decision request. This settles RXD-001; it does not approve any individual or unreviewed site.
A future product change requiring literally zero synchronous native calls needs a separate native-filesystem
feasibility decision; the current acceptance cannot be presented as that guarantee.

Each retained residual must have an individual source-bound closure record:

| Required fact | Acceptance condition |
|---|---|
| Primitive and callers | Exact open/read/write/probe/move/delete/force/close and every assembly, callback, error, cancellation and lifecycle caller; no implicit inherited/default exclusion |
| Provider | Named lifecycle owner and execution context; never disk work on a request/deadline thread by rejection fallback |
| Admission | Finite active/pending operations and retained input/queued bytes, with rejection before allocation/submission; no per-request/per-file pool |
| Shared roles | Explicit fairness and reserved terminal capacity across shared AIO roles; the existing 16/256 and reader 4/128 defaults are baselines, not automatic per-boundary budgets |
| Cancellation | Stop new work; distinguish requested cancellation from actual native completion; retain exclusive/fencing ownership while mutation is possible |
| Failure | Preserve typed errors and uncertain effects; error after a physical unlink/publication cannot erase already-observed side effects |
| Deadline/drain | A finite caller/admission/shutdown decision deadline, not a fictional upper bound on an uninterruptible kernel operation |
| Recovery | Durable, exact continuation or uncertainty record where required; never release a mutable generation to a stale delayed effect |
| Evidence | Shared semantic workflow plus thread/resource/queue/buffer and failure/recovery observations for the actual selected profile |

Reuse the shared filesystem AIO provider when appropriate. A separate native or CPU lane requires a
justified role budget within a useful vertical workflow, not another default executor factory. Do not
allocate numeric per-role splits merely to make the inventory gate pass; RXD-006 remains open until those
splits and byte/time/terminal dimensions are justified and validated.

## Long stalls and shutdown

Java cancellation and `shutdownNow()` do not guarantee that a native syscall has returned. At the finite
drain deadline, report incomplete/uncertain shutdown and stop admission rather than falsely declaring
termination, releasing a protected fence or accepting another operation into the same mutable slot.
A process/operator recovery procedure and generation-safe persisted state must handle this boundary.
This policy makes no fixed physical-termination latency, power-loss durability or hard real-time claim.

The historical force/rename/visibility ordering is preserved. This policy cannot authorize deleting force
calls, making consensus apply nondeterministic or treating an unconfirmed deletion as already missing.

## Acceptance scope and remaining evidence

The accepted **policy direction** leaves every exact residual's runtime acceptance pending. The checked
RXA-001 record binds this ADR and the decision, but does not cryptographically authenticate the conversation;
changes to the record itself still require human review. No caller can inherit residual acceptance from it.

The method inventory, source-review catalog and library defaults are evidence inputs only. RXD-002/005/006
and RX-00's remaining caller/profile/terminal and numerical review gates remain open. RX-01 is not started
or authorized by this approval. No production executor, lifecycle, storage format or API is changed here.
