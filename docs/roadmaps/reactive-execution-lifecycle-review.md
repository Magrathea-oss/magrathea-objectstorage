# RX-00 accepted design and remaining lifecycle review

**RX-00 remains partial; RX-01 is not started.** Explicit user confirmation `ok` accepted
[ADR 0105](../adr/0105-bounded-cluster-multipart-expiry-and-physical-convergence.md),
[ADR 0106](../adr/0106-explicit-linux-jdk-native-execution-residuals.md) and the exact `PROP-EXPIRY`
envelope as **design contracts**. [RXA-001](reactive-execution-design-approval.json) records the
question's scope and response, with content guards. It does not authenticate whoever edits the record;
changing the approval record itself still needs human review.

RXD-001/003/004 are settled design decisions. RXD-002/005/006 remain technical gates. This approval
does not validate any individual native operation, lift another held track or authorize RX-01 implementation.
The historical source/default reviews and their passing tests are not retroactively tests of this approval.

## Source-review coverage and meaning

The lifecycle increment attached **491 scopes**, reaching **26 groups / 797 unique exact scopes**.
The later single-bean/alias bootstrap repair removes one redundant factory scope, leaving **796**
current reviewed scopes; other reviewed bodies and their boundary conclusions are unchanged. Supporting source/POM guards cover **72 files**; targeted scopes occupy **47 of
659 production Java files**. **111 of 145 ledger files have no targeted scope review**. Some of these
were read as supporting callers; supporting guards are not a full target review.

**11707 syntax scopes lack attached manual review**, and all **12503 generated runtime contexts remain pending**.
Counts include fields and types, not just executable methods; they are neither a defect count nor a
substitute for inspecting relevant inherited/library behavior. File ownership was already complete and
is a different metric. The JSON gate now lists the actual outstanding decisions and target-review gaps
instead of continuing to describe accepted decisions as awaiting approval.

The new groups bind all AST scopes of the named, read files. They document source conclusions and
remaining gaps, not compiler-resolved dispatch or runtime placement. RefactorKit class references
corroborated Ratis construction; parse-only AST IDs still carry the documented resolution limitations.

## Control-plane client, voter and identity ownership

| Group | Important boundary and result |
|---|---|
| `RXB-CONSENSUS-CLIENT` | All `RatisControlPlaneAdapter` methods: most encode before creating the RPC publisher; the three deferred publication methods encode at subscription, not necessarily on the RPC worker. The per-call client owns synchronous send and close; decoded aggregate collections precede Flux emission. |
| `RXB-VOTER-LIFECYCLE` | `ClusterNodeRuntime` directly calls `SingleNodeRatisVoter.startBlocking`, not its boundedElastic wrapper. Start/close/leadership transfer and role/index observations share the voter monitor. The separate `FixedThreeNodeRatisCluster` main-source helper owns three voters in one JVM and is not the selected production runtime. |
| `RXB-NODE-UUID` | New UUID persistence performs write, file force, atomic move, best-effort directory force and finally temporary cleanup. Existing `node.uuid` is read in full before validation. An atomic-move API name is not evidence of identical target-exists behavior on every provider. |
| `RXB-CONTROL-TLS` | Record construction probes paths and parses a certificate synchronously; inbound relocated-gRPC callbacks check URI UUID and reflectively bind server-protocol requestor IDs. Messages without that generated server-request accessor skip the additional requestor comparison. Outbound Ratis authorization remains CA/hostname-based, distinct from inbound UUID checks. |

The adapter's 30/100-ms retry-policy arguments are source observations, not the one total application
attempt accepted for expiry, a complete elapsed deadline or process-wide admission. Client construction,
command copies, UTF-8 replies, decoder allocation and teardown need distinct accounting.

`SingleNodeRatisVoter.close` clears its fields before best-effort server close and suppresses IOException;
its comment about ownership cannot establish actual termination. `running()` means a server reference
exists, not a complete health/drain proof. Monitor-protected role reads can contend with lifecycle/RPC
work even when their own method bodies are short. Runtime-level monitors add another composition layer.

The fixed helper catches startup RuntimeException after constructing the current voter; construction
itself occurs outside that catch. The production runtime's existing start-failure cleanup is preserved,
but does not establish rollback for every constructor/later-library failure. No lifecycle was changed.

## Signed-time values, crypto and allocation

`RXB-SIGNED-TIME` includes `MaintenanceTimeChallenge`, `MaintenanceTimeAttestation`,
`MaintenanceTimeProof`, `X509MaintenanceTimeAttestationSigner` and `X509MaintenanceTimeProofVerifier`.
It traces mounted key/trust construction, local and remote signing, consensus verification and compatibility.

| Source observation | Limit and precise interpretation |
|---|---|
| Challenge text | Three checked fields each allow 256 **UTF-16 code units**, not bytes. Canonical encoding has structurally bounded fixed fields and those strings; this does not bound surrounding command/protobuf allocation. |
| Attestation | 8192 decoded certificate bytes and 1024 decoded signature bytes; `requireBase64` decodes the supplied value **before** enforcing length. This is not ingress/preallocation safety. Accessors decode again. |
| Proof | At most three attestations in a valid record, but `List.copyOf` occurs **before** the size check. Compatibility `unsigned` remains an empty representation; production verification rejects absent quorum. |
| Signing key and trust file | Separate 65536-byte size checks precede open/read/parser operations. A probe followed by an uncapped read is not a race-safe capped stream. Private key/certificate objects remain in signer fields. |
| Selected skew | Current challenge default is one second. Selection over accepted fixed-voter proofs is deterministic; no configured multipart idle age is thereby enforced. |

`ClusterNodeRuntime` merges one local `Mono.fromCallable` signer with two deferred remote RPCs.
Only remote errors are converted to empty; fewer than two collected responses fails. Local signing has
no private scheduler boundary. The verifier runs where the state machine invokes it. JCA/native provider,
key parsing, signature and RNG execution still require actual placement, byte and terminal evidence.
Three accepted attestations bound quorum combinations, not the allocation preceding construction or
native crypto latency. No command encoding or historical replay behavior changed.

## Calendar, budget and task composition

`RXB-HEALTH-LIFECYCLE` covers the complete coordinator, task/context/result contract, cycle budget and
timeliness policy. `RXB-HEALTH-COMPOSITION` covers every scope in `SystemHealthMaintenanceConfig`, not
every called provider implementation.

- The worker is explicitly **1 active / 1 queued**, with AbortPolicy; the one timer also owns the deadline.
  The delayed queue's data type alone is not a measured queue/retained-byte limit for the selected lifecycle.
- Four-dimensional budget bookkeeping and timeliness arithmetic are bounded pure work, not candidates
  for a scheduler merely for uniformity. `Result` already rejects negative counters: a second missing
  negative check in `requireWithin` must not be reported as a defect.
- `accept` checks a returned result after provider effects. It cannot reserve those effects beforehand.
  Exhaustion in any dimension defers later tasks. `Mono.empty` produces no per-task result, while a
  deferred/incomplete task without failures can still count toward a successful cycle.
- Start creates resources before scheduling without universal rollback. Synchronized stop awaits the
  worker for five seconds but ignores the returned boolean, does not explicitly await the timer and
  clears references. Publisher cancellation/CAS terminal bookkeeping is not physical termination.
- Timeout/failure can leave `lastObservation` from the preceding completed cycle alongside new failure
  metadata; it is not persisted progress for the failed cycle.
- Four cluster wrappers still use eager `thenReturn(runtime status/snapshot)` for discovery, repair,
  shard healing and EC cleanup. Their supposed after-snapshot is taken before publisher completion.
  Expiry preserves the existing lazy `then(Mono.fromSupplier(provider::status))` correction.
- Expiry maps `aborted` to scanned, `reclaimed` to repaired and deleted to zero. Those counter mappings
  cannot establish correct shared physical-deletion/repair units. Underlying authority, paging and
  physical convergence remain future RX-01 work, not a runtime change in this review.
- Admin status is observation-only by contract but calls provider snapshots and pressure suppliers.
  The coordinator alone cannot certify every implementation as atomic/non-blocking.

## Numerical evidence, gates and validation

There are now **39 checked numeric observations**, up from 26. Added observations cover signed-time
limits/units, health worker/timer/await and Ratis retry arguments. They remain source-text bindings, not
general Java constant/type resolution, globally enforced admission or measured heap. The 4-GiB PUT and
1-GiB part calculations remain configured input allowances. None of these numbers silently fills a
missing byte/fairness/native-termination vector.

The approved expiry envelope remains exactly 1/0 cycles, 64 examined records, 65536 encoded response
bytes, 4194304 retained page bytes and the documented per-node remaining health/terminal vector.
Its 30000-ms shutdown value is a **decision deadline**, not a guaranteed syscall completion time.
Legacy JSON keys `proposals`/`blocking_decisions` retain stable references; explicit entry status and
computed open-decision lists govern approval state.

REQ-RX-009/010 validate that consent is source-bound and cannot be silently widened. REQ-RX-007 also
checks the text/byte/post-allocation distinctions. These requirements were refreshed before tooling
changes. Neither passing them nor accepting the design satisfies the remaining RX-00 technical gates:

1. **RXD-002:** complete relevant caller/profile/terminal and inherited/generated review, not just targets
   already attached in this registry.
2. **RXD-005:** concrete shaded transport/DNS/native/logging/exporter resources, actual selected-profile
   composition and complete partial-start/drain observations.
3. **RXD-006:** justified per-boundary admission, bytes, deadlines, retries and reserved terminal vectors;
   accepted expiry targets do not authorize generic numbers for all other providers.

See [the validation receipt](../reports/rx00-design-approval-review.md) for observed results, historical
versus current input identity, RED/GREEN controls and exclusions. Regeneration is Docker-driven and
functional validation uses isolated `.157` archives; `.161`, deployment and publication remain untouched.
