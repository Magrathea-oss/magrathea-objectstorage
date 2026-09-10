# RX-00 Ratis shared-executor ownership characterization

**Diagnostic result, not a repair.** REQ-RX-014 in the shared runtime-resources Ability characterizes
`ratis-thirdparty-misc:1.0.11` as shipped in the unchanged Docker JAR
`8307e26ac734bddc6cbdd1a87dc1b8b328baea34eff0b14a24c320a9e9650294`.
All 659 production Java hashes still match that artifact. No application, library, dependency version,
deployment script, RXA-001, numerical budget or RX-01 implementation changes.

## Question and method

The [previous review](rx00-remaining-obligations.md) found a non-terminated Ratis callback/TLS pool and
a class-local unmatched borrow in shipped ServerTlsHandler source and bytecode. The missing evidence
was a controlled runtime attribution, not another executor census.

The new shared Cucumber characterization was written before extending the existing packaged harness.
It starts real isolated A/B/C JVMs on `.157`, with distinct persistent roots and the real S3/Admin and
control/data mTLS listeners. Normal S3 PUT/GET and Admin liveness run before the diagnostic sessions;
every node reads the exact 8192-byte object again afterwards. No diagnostic public endpoint or Ratis
command is introduced. The calendar remains enabled on the prior annual diagnostic schedule.

`RatisExecutorOwnership.java` observes the three existing Ratis service bindings and the actual
SharedResourceHolder entry by object identity. It reads each ServerImpl lock separately, then the holder
lock, never nesting them. It invokes no resource get/return, shutdown, field mutation or garbage collection.
Snapshots are not globally atomic. Java object references retained by the observer are not counted pool borrows.

Four sequential connections use B's configured control certificate to A's real control listener with
ALPN h2. During each connection, only that listener gains one transport; after client disconnect its
transport count returns to the stable baseline. Adjacent samples must agree before acceptance; the
assertions reject unexpected refcount or other-listener transport deltas rather than subtracting noise.
The existing server callbacks and negotiators continue to identify the same shared executor/resource.
This exercises certificate-level mTLS, not the requestor-UUID RPC interceptor: no RPC is sent by the probe.

After normal context close, retained server handles show terminated listeners, zero transports and
cleared server callback executor fields. Holder counts, destruction scheduling and executor states
are sampled at return, after 2 seconds and after 10 seconds. Those are observation delays, not new
production deadlines or a claim about arbitrary native-operation termination.

## RED and development evidence

- Requirements-first RED: 1801-file archive SHA-256
  `d6f5e6b2d7a44c8561781efc6390033b937d5ecd4f1b637e79a0ef060d29e5e1`; the old harness rejects the
  missing ownership mode. One scenario: 2 passed / 1 failed / 8 skipped steps, Maven exit 1.
- Initial implementation archive SHA-256
  `9ddca1e4a84540243cce1eb60643314422c8c6e55b2859d3677b09ad41f82ac9` reaches the real cluster and
  reads the existing holder, but Python's strict X509 verifier rejects the generated CA's missing
  signing key-usage extension. That failed attempt and its three forced process cleanups are retained.
- The correction precreates a stronger **temporary test CA** with critical CA/signing-key usages;
  the unchanged deployment helper then issues the ordinary node certificates from it. No certificate,
  hostname or strict-X509 verification is disabled. Correction archive SHA-256
  `1c52c0f0bc4afda205d794e1f351c8a94f3e287861c4026cc3cc4295b2c73489`.
- Corrected development passes the full 11-step scenario. Four disconnected sessions advance A's
  counter 39 → 40 → 41 → 42 → 43 while transports return to 2 after each probe. At context-close return,
  after 2 seconds and after 10 seconds, remaining counters are A=34/B=3/C=3, all with zero transports,
  no destruction task and an executor still neither shutdown nor terminated. All three JVMs exit 0
  without forced cleanup. Absolute counts are run-specific; only the controlled deltas are the oracle.

## Interpretation and limits

The four-session experiment confirms **one unreleased shared-executor reference per disconnected
control TLS session** in this packaged implementation. This is no longer explained merely by the
one-second delayed destroyer: the holder count stays positive and no destruction task is scheduled.
It agrees with the shipped handler's separate getObject without a corresponding return. Server callback
and protocol-negotiator lifetimes are separate owners; retaining their Java objects in the observer
must not be mistaken for keeping counted borrows alive.

The experiment attributes those four extra references, not every absolute reference acquired by peer
channels, transient clients or earlier S3 operations. It does not establish per-connection retained
heap/native growth, descriptor leakage, an unlimited-duration result, or a complete correction strategy.
A positive counter prevents ordinary shared-resource destruction within the observed process lifetime;
natural process exit is not an explicit executor drain. Batches L2/L4 and RXD-005 remain open for their
full scope. Other batches, full HA 050/051/052/055, physical expiry and all held tracks remain unchanged.

The characterization deliberately records the current defect. GREEN means the evidence workflow
passes, **not that executor release is correct**. A future authorized correction must refresh the
shared requirement to demand balanced release and verify real error/close semantics, not keep this
expected-retention oracle or hide the defect by manually releasing the observed pool.

## Final validation

Fresh `.157` checkout: `/home/paperboy/workspace/.tmp/rx00-ratis-ownership-final-q2NV1e2X`.
The 1803-file input archive is SHA-256
`0aa54bc926667adddfd9cab6411ba1f24e44431154299e69b124aee7f231aeed`.

- **5 runtime scenarios / 44 passed steps**, including ordinary java -jar, the unchanged single-node
  and bind-failure baselines, shared-store identity and the ownership characterization.
- **30 reporting scenarios / 156 passed steps**. Total: **35 scenarios / 200 passed steps**;
  Surefire 35 executed, no failures, errors or skipped tests. Both reactors contain 16 projects.
- Docker documentation export, three freshness checks, Docker/host inventory byte comparison,
  source hygiene, layering, actionlint, archive/source comparison and final driver all exit 0.
- All **11 application JVMs** finish without forced cleanup or a remaining live process. Ordinary
  launcher A/B/C exit 143 after requested SIGTERM; the other eight exit 0.
- In the final ownership run, A's four disconnected-session counters are **11 → 12 → 13 → 14 → 15**;
  each session temporarily changes only its selected listener's transport count, **2 → 3 → 2**.
  At close, 2s and 10s the remaining counts are **A=9/B=28/C=2**, with zero transports and sampled
  active/queued executor work zero. All Ratis listener handles are terminated, callback fields cleared,
  and the same holder payload remains neither shutdown nor terminated, without a scheduled destroyer.
  Development's different absolute counts were not substituted for these observations.

The final evidence archive is SHA-256
`ebb51ba02a68ecb07cdb597783840ad48eb26dc81a278eda90914aeea5b98b94`:
100 files, 99 manifest entries hash-verified after transfer. RED and development exports are also retained
and verified. No private configuration, credentials, PKI, dependency binary or full inventory JSON is exported.
The [JSON receipt](rx00-ratis-executor-ownership.json) binds the source, exact artifact, commands, failures,
observations and preservation checks. Only the two Docker-generated source reports changed during validation;
this report and its new JSON receipt were finalized afterwards. No production, test or harness byte changed
after that run. The generated appendix now contains 804 source scenarios in 41 features; checked execution
review remains 796 scopes / 26 groups, not enlarged by the diagnostic.

No full-root verify, new production image, performance run, publication, commit or deployment occurred.
The existing final artifact is reused without repackaging; RXD-002/005/006 stay open and RX-01 is not authorized.
