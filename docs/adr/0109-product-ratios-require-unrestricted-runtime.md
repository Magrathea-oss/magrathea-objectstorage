# ADR 0109: Product ratios require an unrestricted, runtime-recorded comparison

- Status: Accepted
- Date: 2026-09-27
- Last-Verified: 2026-09-27
- Requirement: `REQ-PERF-022` (rescoped), `REQ-PERF-042` (comparison of record),
  `REQ-PERF-044` (new runtime-policy and interference obligation)
- Depends on: ADR 0074 (matched same-host comparison protocol),
  ADR 0098 (calendar-owned request-isolated system health maintenance),
  ADR 0108 (separate HA capacity and competitive performance profiles)
- Partially supersedes: ADR 0074 clauses 2 and 3 for cross-product ratio publication
- Related: ADR 0092 (provider-owned asynchronous security audit),
  ADR 0094 (stateless S3 security and shared bounded filesystem AIO)

## Context

### A declared budget was used as if it were neutral hardware

ADR 0074 clause 2 fixes "exactly 4 CPUs, 768 MiB memory and swap ceiling, and 512 PIDs" for both
products, and clause 3 states that "Magrathea additionally uses `-Xmx512m` and
`-XX:ActiveProcessorCount=4`". The shared spec admitted that sentence as a valid comparison rule
because the *ceiling* looked equal. A ceiling is not neutral:

- a JVM derives its maximum heap from the cgroup limit when one is present, at roughly 25% of
  container memory, and selects the serial collector at low available processors;
- the Go runtime reaches its ceiling through `GOGC`/`GOMEMLIMIT` behaviour that is not a fixed
  reservation and does not change collector choice;
- `-XX:ActiveProcessorCount=4` is a Java-only option with no MinIO counterpart, and the matched
  runner sets it while giving the MinIO container only credential, browser, storage-class, and
  `MINIO_CI_CD` variables.

So "the same cgroup limits" is a nominal symmetry. Under it the products do not run under the same
conditions, and the measured ratio is dominated by how hard the ceiling throttles each runtime.

### The recorded numbers show the envelope selecting the winner

At production source `f0533834`, under the equal 4-CPU / 768 MiB / 512-PID envelope, Magrathea led
only **1/8** PUT phases. The same product, unrestricted, led **6/6** matched observations at
`e26af4f9` with geometric ratios **2.683×, 2.834×, 2.035×, 1.502×**, and at `51a5560c` led **all
twelve phases by 1.360–5.480× (median 3.311×, geometric mean 2.930×)** on 111,040 versus 39,118
measured one-MiB PUTs. The envelope flips the outcome. It is not a measurement of either product's
footprint.

### What the corrected claim must not become

The direction "compare at a budget where each product operates normally" is correct. Two details
must stay precise:

- **Magnitude.** The repository's accepted unrestricted evidence supports a geometric mean of
  **2.930×** with a per-phase maximum of **5.480×**. A "20×" figure is not present in the accepted
  evidence; the largest recorded MinIO-favouring ratio under any envelope is **7.063×** in the
  historical `REQ-PERF-033` packet. A corrected claim must not replace one unsupported number with
  another.
- **A budget is still a budget.** Two GiB of container memory does not restore Java's
  characteristics either: the JVM's default maximum heap inside a 2 GiB cgroup is about 512 MiB,
  the same heap the constrained envelope forced. Any fixed deployment budget must therefore be
  declared as a profile with its runtime consequences recorded, never assumed neutral.

### Blocking and thread anomalies were masked, and were found elsewhere

The constrained envelope converts a footprint difference into CPU-throttling delay. With 1.228
documented slow force events, 40.4 seconds of cgroup throttling inside a 185-second window, 2,093
sampled garbage collections, and 67.867 GiB of sampled allocation weight, event-loop blocking and
worker growth present as generic slowdown. The real blocking defects were found through dedicated
mechanisms instead: ADR 0092 removed an application-owned `s3-audit-writer` bounded-elastic
Scheduler that wrapped a blocking `FileChannel.write` and re-dispatched through
`Schedulers.parallel()`, and recorded that the recording started 33 unnamed default-AIO workers;
ADR 0094 supplied the shared bounded AIO pool and a thread census that reduced maximum JVM threads
from 127 to 80 and peak Linux tasks from 130 to 92. The capped comparison neither revealed nor
validated those findings.

### Two recording gaps in the comparison of record

The host-unrestricted runner asserts the *absence* of ceilings — it writes `resourceEnvelope` with
zeroed CPU, memory, swap, PID, heap, collector, and processor values — but it does not record the
runtime values that absence produced. On a host with 124.9 GiB total memory, the JVM's default
maximum heap is an unrecorded multi-gibibyte figure, which is as uninterpretable as an unrecorded
192 MiB heap. It also samples host interference into `host-interference.tsv` artefacts without
vetoing a phase whose samples contain a foreign CPU-active process, although the protocol requires
zero foreign process and earlier packets were contaminated by `llama-server` at 180–187% CPU.

## Decision

1. **The comparison of record is the host-unrestricted signed PUT gate.** `REQ-PERF-042` is the
   only scenario whose cross-product ratios may be published: both products run alone, from clean
   roots, on the same host and filesystem, in counterbalanced order, with no imposed ceiling.
2. **No cross-product ratio is published under an imposed ceiling.** A shared Gherkin Rule now
   states that a publishable ratio requires the absence of CPU, memory, swap, PID, heap, collector,
   and active-processor limits, and that a constrained-cgroup run characterizes each product under
   its declared budget only.
3. **`REQ-PERF-022` becomes a non-comparative constrained characterization.** It keeps the declared
   4-CPU / 768 MiB / 512-PID profile as a bounded-behavior budget, requires each product's effective
   runtime policy at startup, and reports per-product observations separately with no PUT or GET
   ratio. Its Gherkin tag moves from `@implemented-and-validated` to `@partial` because the runner
   still publishes ratios and does not yet capture runtime policy.
4. **`REQ-PERF-044` is added as a new obligation.** The unrestricted gate must record the JVM's
   effective maximum heap, the collector actually selected, the container-derived default heap for
   host memory, and the Go runtime's effective memory-target and collection percentage, including
   defaults; it must name every foreign CPU-active process in each interference sample and invalidate
   that phase's ratio, with no threshold change permitted after observation. It is admitted
   `@partial` until implemented.
5. **Deployment budgets are profiles, not comparisons.** A budget such as two GiB may be used to
   characterize a deployment shape under ADR 0108's profile contract, with runtime consequences
   recorded. It cannot be a comparison and cannot establish a product's natural footprint.
6. **ADR 0074 remains authoritative for protocol mechanics.** Its clean roots, pinned image, signed
   payloads, one client, phase schedule, integrity checks, standalone no-replication/no-EC scope,
   cleanup, and checksummed evidence stay in force. Only its equal-ceiling clause and ratio
   publication are superseded.

## Validation effects

- `REQ-PERF-042` keeps `@implemented-and-validated`; its accepted packets remain the throughput
  evidence for the declared signed one-MiB PUT-only workload.
- `REQ-PERF-022` is downgraded from `@implemented-and-validated` to `@implemented-not-e2e-validated`.
- `REQ-PERF-044` was executed on the designated host `192.168.5.161` with the host otherwise left as
  found, and is now `@implemented-and-validated`. Its first execution voided all twenty-four
  observations, its second voided seventeen, and in both cases the "interference" that voided them was
  the measurement's own client or the measured product, because the sampler could not recognise
  container processes; neither run therefore tested a product under real contention. The third
  execution, after the naming scope and the materiality limits were corrected, recorded twenty-four
  interference-valid observations with background contamination between 0.2 and 0.6 percent of one
  core and satisfied the predeclared criterion at every concurrency (geometric ratios 3.378x, 3.342x,
  2.076x and 1.721x at concurrency 1, 4, 8 and 16, six wins from six valid observations each, exact
  one-sided sign probability 0.015625). That is a workload-scoped measurement on one host and one
  revision, not a universal performance claim, and it does not validate `REQ-PERF-022`.
  Its runner no longer computes or publishes cross-product ratios and does record each product's
  effective runtime policy, resolved from live processes and the pinned image environment. The
  opt-in matched profile has not been re-executed since the rescoping, and re-execution requires a
  designated test host rather than a development machine.
- `REQ-PERF-044` is `@implemented-not-e2e-validated`. Its contract is implemented in the matched and
  ABBA runners and has never been executed. The cgroup phase observer records epoch-millisecond
  windows per measured phase; the host-interference sampler must declare a `foreignProcesses` column
  and name every CPU-active foreign process as `name=pid=cpuPercent`, with malformed or non-positive
  entries rejected; any named process overlapping either product's phase window vetoes that paired
  observation; wins, the geometric mean and the exact one-sided sign probability are computed only
  over surviving observations; and a concurrency satisfies the predeclared criterion only with six
  surviving observations and no veto. Evidence gains `interferenceVetoPolicy`, whose
  `thresholdFixedBeforeObservation` is recorded true so that no threshold may be relaxed after the
  observation, and `verdictValidity`, which publishes a verdict only when every observation survived
  and both runtime policies resolved. Packet `schemaVersion` is 4 for the matched runner and 2 for
  the ABBA runner; historical packets keep their recorded versions.
- The sampler naming contract is written into `docs/runbooks/performance-capacity.md` as part of the
  harness contract rather than as an operator note, and historical packets whose sampler recorded
  only a count cannot satisfy it.
- Historical ratio packets recorded under the superseded ceiling stay in time-scoped evidence
  reports, must not be cited as product efficiency, and are labelled as constrained-envelope
  observations where they are re-presented.
- Throughput and resource observations remain separate: no ratio in this repository establishes
  resource efficiency, statistical superiority, saturation, cold-media behaviour, or production
  sizing.

## Consequences

- The repository's comparative claim becomes defensible: it is made at an unrestricted runtime for
  both products, with the runtime settings that produced it recorded and host interference vetoed.
- Java's runtime characteristics are no longer suppressed by an acceptance criterion, and neither
  is the JVM given an unrecorded implicit budget that would flatter the result.
- The constrained profile keeps its value: bounded pools, queues, and budgets remain product
  requirements, and the ceiling remains a legitimate stress characterization — now labelled as one.
- Requirement-first ordering applies: the shared spec changed before any runner change, so the two
  downgraded tags are the expected RED state, not a regression.
- The 768 MiB deployment default in the top-level Compose file is a separate sizing decision to be
  based on measured headroom; this ADR does not change it.
